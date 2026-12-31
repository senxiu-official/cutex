//! Uninstall keeps R locked while removing I, including the old lock file.
//! Receipt targets and the data-removal choice are sealed before the worker starts.
use super::super::layout::{self, InstallRecord};
use super::*;
use crate::config::identity::{self as roots, Intent, Request};

const PHASE: &str = "uninstallPhase";

fn preparing(p: &Pending) -> bool {
    p.extra.len() == 1
        && p.extra.get(PHASE).and_then(serde_json::Value::as_str) == Some("preparing")
}

pub(in crate::upgrade) struct Removal {
    operation: Option<(OperationLock, Layout)>,
    guard: store::Guard,
    id: String,
}

impl Removal {
    pub fn start(
        layout: &Layout,
        data: &Path,
        record: &InstallRecord,
        id: &str,
        seal: &str,
        resume: bool,
    ) -> Result<Self> {
        Self::start_for(
            Request::current(Intent::Uninstall)?,
            layout,
            data,
            record,
            id,
            seal,
            resume,
        )
    }
    pub(super) fn start_for(
        mut req: Request,
        layout: &Layout,
        data: &Path,
        record: &InstallRecord,
        id: &str,
        seal: &str,
        resume: bool,
    ) -> Result<Self> {
        req.explicit_base = Some(layout.base.clone());
        ensure!(
            req.intent == Intent::Uninstall && valid_label(id),
            "invalid uninstall request"
        );
        let mut guard = store::Guard::acquire(&req.user_home)?
            .context("another operation holds the identity lock")?;
        let existing = guard.index.pending.as_ref();
        if let Some(p) = existing {
            ensure!(
                resume
                    && p.uninstall
                    && p.run.run_id == id
                    && p.prepared.as_deref() == Some(seal)
                    && p.install_path.as_ref() == Some(&layout.base)
                    && p.data_path == data,
                "uninstall receipt changed or another operation is pending"
            );
        } else {
            ensure!(
                !guard.index.completed.iter().any(|c| c.run.run_id == id),
                "uninstall already completed"
            );
            ensure!(
                resume || !claims::previous_uninstall(&req.user_home)?,
                "another uninstall is pending"
            );
        }
        let mut operation = None;
        let present = layout::checked_directory(&layout.base)?;
        if present {
            if let Some(p) = existing {
                ensure!(
                    p.install_root.as_ref() == Some(&Root::open(&layout.base)?),
                    "installation changed"
                )
            }
            let registered = guard
                .index
                .default_binding
                .as_ref()
                .and_then(|b| b.install.as_ref());
            ensure!(
                layout::candidate_base(&req, registered)? == layout.base,
                "wrong installation"
            );
            if existing.is_none() || layout::checked_directory(&layout.upgrade_dir())? {
                ensure!(
                    claims::read_state(layout)?.is_none_or(|r| !r.blocks_upgrade()),
                    "upgrade pending"
                );
                let lock = OperationLock::try_acquire(layout)?.context("upgrade running")?;
                ensure!(
                    claims::read_state(layout)?.is_none_or(|r| !r.blocks_upgrade()),
                    "upgrade pending"
                );
                operation = Some((lock, layout.clone()));
            }
        }
        if existing.is_none() {
            ensure!(
                present && layout.verify_install()? == *record,
                "installation changed before uninstall"
            );
            super::super::stage::require_public_upgrade(layout)?;
            let facts = roots::probe(&req)?;
            ensure!(
                facts.scope == Scope::Default && facts.blocked.is_none() && facts.pending.is_none(),
                "conflicting instance"
            );
            let root = facts.data.context("missing instance")?;
            ensure!(root.path == data, "wrong data directory");
            let binding = Binding {
                scope: Scope::Default,
                instance_id: facts.instance_id.context("missing instance id")?,
                data: root,
                install: Some(Root::open(&layout.base)?),
                install_id: claims::install_id(record.extra.get("installId"))?,
                origin: Origin::Public,
            };
            check_binding(&binding)?;
            ensure!(
                facts.registered.as_ref().is_none_or(|b| b == &binding),
                "installation differs from registry"
            );
            if !resume {
                compat::restore_missing(&guard, &req.user_home, &binding)?;
            }
            let mut extra = Extra::new();
            extra.insert(
                PHASE.into(),
                if resume { "adopted" } else { "preparing" }.into(),
            );
            let pending = Pending {
                run: RunRef {
                    run_id: id.into(),
                    from_release: record.active_release.clone(),
                    to_release: record.active_release.clone(),
                    origin: Origin::Public,
                    binding: Some(binding.clone()),
                },
                instance_id: binding.instance_id,
                install_id: binding.install_id,
                data_path: data.into(),
                install_path: Some(layout.base.clone()),
                data_parent: Root::open(data.parent().context("missing data parent")?)?,
                install_parent: Some(Root::open(
                    layout
                        .base
                        .parent()
                        .context("missing installation parent")?,
                )?),
                install_root: binding.install,
                entries: Vec::new(),
                outcome: None,
                verified: None,
                uninstall: true,
                prepared: Some(seal.into()),
                extra,
            };
            guard.update(|i| {
                i.pending = Some(pending);
                Ok(())
            })?;
        }
        let this = Self {
            operation,
            guard,
            id: id.into(),
        };
        this.verify()?;
        Ok(this)
    }

    /// Publish no removal intent until a complete worker and receipt exist.
    /// A failed preparation never unlinks a partial or unrecognized file.
    pub fn prepare(mut self, work: impl FnOnce() -> Result<()>) -> Result<()> {
        self.verify()?;
        if let Err(error) = work() {
            if let Err(abort) = self.abort_preparation(false) {
                return Err(error.context(format!(
                    "uninstall {} preparation interrupted, retry recovery: {abort:#}",
                    self.id
                )));
            }
            return Err(error);
        }
        self.verify()?;
        self.guard.update(|index| {
            let p = index.pending.as_mut().context("missing uninstall")?;
            ensure!(
                preparing(p) && p.entries.is_empty(),
                "unexpected uninstall phase"
            );
            p.extra.insert(PHASE.into(), "ready".into());
            Ok(())
        })
    }

    pub fn pending_id(user: &Path) -> Result<Option<uuid::Uuid>> {
        let Some(p) = store::read(user)?.pending.filter(|p| p.uninstall) else {
            return Ok(None);
        };
        let id = uuid::Uuid::parse_str(&p.run.run_id)?;
        ensure!(
            id.to_string() == p.run.run_id,
            "invalid uninstall identifier"
        );
        Ok(Some(id))
    }

    /// Explicit repair of the gap before worker launch, including old clients.
    /// Never manufacture an uninstall claim from a receipt or execute its plan.
    pub fn recover_preparation(
        user: &Path,
        layout: &Layout,
        id: &str,
        incomplete: impl FnOnce(&str) -> Result<bool>,
    ) -> Result<()> {
        let guard =
            store::Guard::acquire(user)?.context("another operation holds the identity lock")?;
        let p = guard
            .index
            .pending
            .as_ref()
            .context("no pending uninstall")?;
        ensure!(
            p.uninstall
                && p.run.run_id == id
                && p.entries.is_empty()
                && (preparing(p) || p.extra.is_empty())
                && p.run.origin == Origin::Public
                && p.install_path.as_ref() == Some(&layout.base)
                && p.install_root.as_ref() == Some(&Root::open(&layout.base)?),
            "uninstall {id} is not in the requested preparation phase"
        );
        ensure!(
            layout::checked_directory(&layout.upgrade_dir())?
                && std::fs::symlink_metadata(layout.lock_path())?.is_file(),
            "uninstall {id} lost its installation lock"
        );
        let lock = OperationLock::try_acquire(layout)?.context("upgrade running")?;
        let sealed_receipt = incomplete(p.prepared.as_deref().context("missing uninstall seal")?)?;
        ensure!(
            !p.extra.is_empty() || sealed_receipt,
            "uninstall {id} has no preparation marker or verified receipt; cannot safely cancel"
        );
        Self {
            operation: Some((lock, layout.clone())),
            guard,
            id: id.into(),
        }
        .abort_preparation(sealed_receipt)
    }

    fn abort_preparation(&mut self, sealed_receipt: bool) -> Result<()> {
        self.verify()?;
        let (_, layout) = self
            .operation
            .as_ref()
            .context("installation unavailable")?;
        let p = self
            .guard
            .index
            .pending
            .as_ref()
            .context("missing uninstall")?;
        let binding = p.run.binding.as_ref().context("unbound uninstall")?;
        check_binding(binding)?;
        let record = layout.verify_install()?;
        // Legacy adoption and preparation had the same record format.
        // Without a phase marker require the sealed, unstarted receipt.
        ensure!(
            uuid::Uuid::parse_str(&self.id)?.to_string() == self.id
                && p.prepared.as_ref().is_some_and(|seal| {
                    seal.len() == 64 && seal.bytes().all(|b| b.is_ascii_hexdigit())
                })
                && (preparing(p) || (p.extra.is_empty() && sealed_receipt))
                && p.entries.is_empty()
                && p.outcome.is_none()
                && p.verified.is_none(),
            "uninstall {} cannot be proven unstarted",
            self.id
        );
        ensure!(
            p.run.origin == Origin::Public
                && binding.origin == Origin::Public
                && self
                    .guard
                    .index
                    .default_binding
                    .as_ref()
                    .is_none_or(|b| b == binding)
                && p.install_path.as_ref() == Some(&layout.base)
                && p.data_path == binding.data.path
                && p.data_parent == Root::open(p.data_path.parent().context("no data parent")?)?
                && p.install_parent.as_ref()
                    == Some(&Root::open(
                        layout.base.parent().context("no install parent")?
                    )?)
                && p.run.from_release == record.active_release
                && p.run.to_release == record.active_release
                && claims::install_id(record.extra.get("installId"))? == binding.install_id
                && claims::read_state(layout)?.is_none_or(|run| !run.blocks_upgrade()),
            "uninstall {} installation changed",
            self.id
        );
        self.guard.update(|index| {
            let pending = index.pending.take().context("missing uninstall")?;
            index.completed.push(Completed {
                verified: Some(Evidence::new(
                    "uninstall",
                    "aborted-before-worker",
                    &pending.run.run_id,
                )),
                run: pending.run,
                outcome: Outcome::Aborted,
            });
            Ok(())
        })
    }

    pub(super) fn aborted(index: &Index, id: &str) -> bool {
        index.completed.iter().any(|c| {
            c.run.run_id == id
                && c.run.origin == Origin::Public
                && c.run.from_release == c.run.to_release
                && c.run.binding.is_some()
                && c.outcome == Outcome::Aborted
                && c.verified.as_ref()
                    == Some(&Evidence::new("uninstall", "aborted-before-worker", id))
        })
    }

    pub fn verify(&self) -> Result<()> {
        self.guard.verify()?;
        let pending = self
            .guard
            .index
            .pending
            .as_ref()
            .context("uninstall no longer pending")?;
        ensure!(
            pending.run.run_id == self.id && pending.uninstall,
            "wrong uninstall"
        );
        if let Some((lock, layout)) = &self.operation {
            lock.verify(layout)?;
            ensure!(
                pending.install_root.as_ref() == Some(&Root::open(&layout.base)?),
                "installation changed"
            );
        }
        if layout::checked_directory(&pending.data_path)? {
            let bound = pending.run.binding.as_ref().context("unbound uninstall")?;
            ensure!(
                Root::open(&pending.data_path)? == bound.data,
                "data directory changed"
            );
            if let Some(id) = read_instance_id(&pending.data_path)? {
                ensure!(id == bound.instance_id, "instance changed")
            }
        }
        Ok(())
    }

    pub fn unlock_install(&mut self) -> Result<()> {
        self.verify()?;
        self.operation.take();
        Ok(())
    }

    pub fn mark(&mut self, key: &str, done: bool) -> Result<()> {
        self.verify()?;
        let evidence = Evidence::new(key, "remove", &self.id);
        self.guard.update(|i| {
            let p = i.pending.as_mut().context("missing uninstall")?;
            if let Some(e) = p.entries.iter_mut().find(|e| e.before == evidence) {
                if done {
                    e.after = Some(evidence)
                }
            } else {
                ensure!(!done, "missing removal intent");
                p.entries.push(Entry {
                    step: Step::Finish,
                    before: evidence,
                    after: None,
                    extra: Extra::new(),
                });
            }
            Ok(())
        })
    }

    pub fn confirmed(&self, key: &str) -> bool {
        let e = Evidence::new(key, "remove", &self.id);
        self.guard.index.pending.as_ref().is_some_and(|p| {
            p.entries
                .iter()
                .any(|entry| entry.after.as_ref() == Some(&e))
        })
    }

    pub fn finish(&mut self, remove_data: bool) -> Result<()> {
        self.verify()?;
        self.guard.update(|i| {
            let p = i.pending.take().context("missing uninstall")?;
            ensure!(
                p.entries.iter().all(|e| e.after.is_some()),
                "unconfirmed removal"
            );
            i.retained_parent = (!remove_data).then_some(p.data_parent);
            i.default_binding = if remove_data {
                None
            } else {
                let mut b = p.run.binding.clone().context("missing retained instance")?;
                b.install = None;
                b.install_id = None;
                b.origin = Origin::Unmanaged;
                check_binding(&b)?;
                Some(b)
            };
            i.completed.push(Completed {
                run: p.run,
                outcome: Outcome::Committed,
                verified: Some(Evidence::new("uninstall", "complete", &self.id)),
            });
            Ok(())
        })
    }
}

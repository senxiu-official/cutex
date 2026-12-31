//! Read first, re-evaluate under R, then attach the old operation lock.
//! A queued runner can cross the lock-free handoff with its original ID.
use super::super::{
    layout::{self, checked_directory},
    service::{Exec, RealExec, ServiceNames},
    service_identity, stage,
    state::{self, Phase, Run, State},
};
use super::*;
use crate::config::identity::{self as roots, Decision, Intent, Request};
use std::fs;

fn anchor(path: &Path) -> Result<Root> {
    for parent in path.ancestors().skip(1) {
        if checked_directory(parent)? {
            return Root::open(parent);
        }
    }
    anyhow::bail!("unavailable installation parent")
}

fn failed(path: &Path) -> Result<bool> {
    for item in fs::read_dir(path)? {
        let name = item?.file_name();
        if name.to_string_lossy().starts_with(".cutex-failed-") || name == ".cutex-bootstrap-failed"
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn previous_uninstall(user: &Path) -> Result<bool> {
    #[cfg(windows)]
    let root = layout::windows::uninstall_receipts(user)?;
    #[cfg(not(windows))]
    let root = user.join(".cutex-uninstall");
    if !checked_directory(&root)? {
        return Ok(false);
    }
    let index = store::read(user)?;
    for item in fs::read_dir(&root)? {
        let dir = item?.path();
        let id = dir
            .file_name()
            .and_then(|s| s.to_str())
            .context("invalid uninstall operation")?;
        if id
            .strip_suffix(".lock")
            .is_some_and(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
            && fs::symlink_metadata(&dir)?.is_file()
        {
            continue;
        }
        ensure!(
            uuid::Uuid::parse_str(id)?.to_string() == id && checked_directory(&dir)?,
            "invalid uninstall operation"
        );
        // A failed pre-launch write can leave even the receipt itself absent.
        // Only the registry's durable, operation-specific abort retires it.
        if Removal::aborted(&index, id) {
            continue;
        }
        let file = dir.join("receipt.json");
        let meta = fs::symlink_metadata(&file)?;
        ensure!(
            meta.is_file() && !layout::linked(&meta) && meta.len() <= 16 * 1024 * 1024,
            "invalid uninstall receipt"
        );
        let receipt: serde_json::Value = serde_json::from_slice(&fs::read(file)?)?;
        ensure!(
            receipt["schema"] == "cutex/uninstall/v1" && receipt["operationId"] == id,
            "unrecognized uninstall receipt"
        );
        if receipt["status"] != "completed" {
            return Ok(true);
        }
    }
    Ok(false)
}

fn same_plan(a: &RunRef, b: &RunRef) -> bool {
    a.run_id == b.run_id
        && a.origin == b.origin
        && a.from_release == b.from_release
        && a.to_release == b.to_release
}
fn agrees(a: &RunRef, b: &Run) -> bool {
    a.run_id == b.run_id && a.from_release == b.from_release && a.to_release == b.to_release
}
fn as_ref(run: &Run, binding: Option<Binding>) -> RunRef {
    RunRef {
        run_id: run.run_id.clone(),
        from_release: run.from_release.clone(),
        to_release: run.to_release.clone(),
        origin: Origin::Public,
        binding,
    }
}

pub(super) fn read_state(layout: &Layout) -> Result<Option<Run>> {
    read_state_for(layout, None)
}
fn read_state_for(layout: &Layout, reservation: Option<&Run>) -> Result<Option<Run>> {
    if !checked_directory(&layout.upgrade_dir())? {
        return Ok(None);
    }
    let Some(run) = State::try_load(layout)?.run else {
        return Ok(None);
    };
    ensure!(valid_label(&run.run_id), "invalid legacy run");
    if checked_directory(&layout.run_dir(&run.run_id))? {
        if let Some(other) = state::try_read_run(layout, &run.run_id)? {
            ensure!(
                agrees(&as_ref(&run, None), &other)
                    && run.kind == other.kind
                    && run.mode == other.mode
                    && run.class == other.class,
                "conflicting run records"
            );
        } else {
            ensure!(
                !run.blocks_upgrade() || reservation == Some(&run),
                "unfinished run record missing"
            );
        }
    } else {
        ensure!(
            !run.blocks_upgrade() || reservation == Some(&run),
            "unfinished run directory missing"
        );
    }
    Ok(Some(run))
}

fn idle(run: &Run) -> bool {
    let Ok(created) = chrono::DateTime::parse_from_rfc3339(&run.created_at) else {
        return false;
    };
    (chrono::Utc::now() - created.with_timezone(&chrono::Utc)).num_seconds() >= 120
        && !run
            .runner_pid
            .is_some_and(crate::platform::process::process_is_running)
}

pub(super) fn install_id(value: Option<&serde_json::Value>) -> Result<Option<String>> {
    value
        .map(|v| {
            v.as_str()
                .filter(|s| valid_label(s))
                .map(str::to_owned)
                .context("invalid install ID")
        })
        .transpose()
}

pub fn plan(request: &Request) -> Result<Decision> {
    plan_with(request, &RealExec)
}
pub fn plan_with(request: &Request, exec: &dyn Exec) -> Result<Decision> {
    observe(request, exec, false)
}

fn observe(request: &Request, exec: &dyn Exec, own_lock: bool) -> Result<Decision> {
    observe_inner(request, exec, own_lock, false, None)
}

pub(super) fn isolated_first_use(request: &Request, exec: &dyn Exec) -> Result<Decision> {
    ensure!(
        request.intent == Intent::Use && super::daemon::isolated(&request.user_home)?,
        "not an isolated first use"
    );
    observe_inner(request, exec, false, true, None)
}
// A planned directory can be absent. Compare its direct parent by physical
// identity and its leaf literally, then check the actual root if materialized.
// Older reservations used HOME's spelling, without a Windows verbatim prefix.
pub(crate) fn default_slot(user: &Path, data: &Path) -> Result<bool> {
    Ok(
        data.file_name() == Some(std::ffi::OsStr::new(roots::DATA_NAME))
            && data.is_absolute()
            && !data
                .components()
                .any(|c| c == std::path::Component::ParentDir)
            && Root::open(data.parent().context("missing data parent")?)? == Root::open(user)?,
    )
}

fn reserved_data_matches(
    user: &Path,
    data: &Path,
    parent: &Root,
    observed: Option<&Root>,
) -> Result<bool> {
    if data
        .components()
        .any(|c| c == std::path::Component::ParentDir)
        || Root::open(data.parent().context("missing reserved parent")?)? != *parent
    {
        return Ok(false);
    }
    match fs::symlink_metadata(data) {
        Ok(meta) if meta.is_dir() && !layout::linked(&meta) => {
            let actual = Root::open(data)?;
            Ok(observed == Some(&actual))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            Ok(observed.is_none() && default_slot(user, data)?)
        }
        Err(e) => Err(e.into()),
        _ => Ok(false),
    }
}

// A completed decision can select a canonical installation spelling while
// the original reservation used the OS spelling. Never follow an install link.
fn reserved_install_matches(p: &Pending, base: &Path) -> Result<bool> {
    let Some(path) = p.install_path.as_deref() else {
        return Ok(false);
    };
    if path == base {
        return Ok(true);
    }
    let Some(expected) = &p.install_root else {
        return Ok(false);
    };
    Ok(checked_directory(path)?
        && checked_directory(base)?
        && Root::open(path)? == *expected
        && Root::open(base)? == *expected)
}

pub(super) fn observe_inner(
    request: &Request,
    exec: &dyn Exec,
    own_lock: bool,
    isolated: bool,
    manual_seed: Option<&Root>,
) -> Result<Decision> {
    let user = &request.user_home;
    let index = store::read(user)?;
    let registered = index
        .default_binding
        .as_ref()
        .and_then(|b| b.install.as_ref());
    let mut req = request.clone();
    let base = layout::candidate_base(request, registered)?;
    if !base.starts_with(user)
        && !checked_directory(base.parent().context("missing installation parent")?)?
    {
        return Ok(Decision::Blocked(Block::Unavailable));
    }
    req.explicit_base = Some(base.clone());
    let mut facts = roots::probe(&req)?;
    if facts.scope != Scope::Default || facts.blocked.is_some() {
        return Ok(roots::resolve(&req, &facts));
    }
    ensure!(
        facts.registered == index.default_binding
            && facts.pending.as_ref() == index.pending.as_ref().map(|p| &p.run),
        "identity changed during discovery"
    );
    if previous_uninstall(user)? {
        return Ok(Decision::Blocked(Block::InProgress));
    }
    let layout = Layout::at(&base);
    let present = checked_directory(&base)?;
    if let Some(seed) = manual_seed {
        ensure!(req.intent == Intent::Use && !present && index.pending.is_none()
            && index.default_binding.is_none() && index.legacy_data_link.is_none()
            && facts.instance_id.is_none() && facts.data.as_ref() == Some(seed),
            "existing instance needs identity recovery");
        roots::check_manual_seed(user, seed)?;
    }
    if isolated {
        // A marker-fenced test profile has no host controller. It can only
        // inspect its own service files. Never launch a real manager here.
        ensure!(
            !present
                && index.pending.is_none()
                && index.default_binding.is_none()
                && facts.data.as_ref() == manual_seed,
            "isolated first use conflicts with an existing installation"
        );
    }
    let reserved = if index
        .pending
        .as_ref()
        .is_some_and(|p| !p.uninstall && p.prepared.is_some())
    {
        reserved_runner_for(&req, &layout)?
    } else {
        None
    };
    let old = if present {
        read_state_for(&layout, reserved.as_ref())?
    } else {
        None
    };
    let busy = present && !own_lock && OperationLock::try_held(&layout)?;
    if let Some(p) = &index.pending {
        if p.uninstall {
            return Ok(Decision::Blocked(Block::InProgress));
        }
        if p.outcome == Some(Outcome::NeedsOwner) {
            return Ok(Decision::Blocked(Block::NeedsOwner));
        }
        ensure!(
            reserved_install_matches(p, &base)?
                && Root::open(&p.data_parent.path)? == p.data_parent
                && reserved_data_matches(user, &p.data_path, &p.data_parent, facts.data.as_ref())?
                && facts
                    .instance_id
                    .as_ref()
                    .is_none_or(|id| id == &p.instance_id),
            "reserved roots changed"
        );
        if let Some(r) = &p.install_root {
            ensure!(
                present && Root::open(&base)? == *r,
                "reserved installation changed"
            );
        }
        if let Some(b) = &p.run.binding {
            check_binding(b)?;
            if b.origin == Origin::Public
                && p.outcome.is_none()
                && !p
                    .entries
                    .iter()
                    .any(|e| matches!(e.step, Step::Switch | Step::Rollback))
            {
                let record = layout.verify_install()?;
                let release = if p.run.from_release.is_empty() {
                    &p.run.to_release
                } else {
                    &p.run.from_release
                };
                ensure!(
                    &record.active_release == release,
                    "predecessor changed before handoff"
                );
                let current_id = install_id(record.extra.get("installId"))?;
                ensure!(
                    current_id.is_none() || current_id == p.install_id,
                    "install identity changed before handoff"
                );
                stage::require_public_upgrade(&layout)?;
                service_identity::verify(&layout, exec)?;
            }
        }
        if let Some(run) = old.as_ref().filter(|run| run.blocks_upgrade()) {
            ensure!(
                agrees(&p.run, run),
                "legacy operation conflicts with reservation"
            );
            if run.phase == Phase::NeedsOwner {
                return Ok(Decision::Blocked(Block::NeedsOwner));
            }
        }
        facts.resume = !busy
            && req.run_id.as_ref() == Some(&p.run.run_id)
            && old.as_ref().filter(|r| agrees(&p.run, r)).is_none_or(idle);
        return Ok(roots::resolve(&req, &facts));
    }
    if let (Some(data), Some(id)) = (&facts.data, &facts.instance_id) {
        // Discovery is read-only. Reject occupied slots here, but leave an
        // absent link for the verified writer holding the identity lock.
        compat::missing(user, data, id)?;
    }
    if failed(user)?
        || failed(&anchor(&base)?.path)?
        || facts.data.as_ref().is_some_and(|d| {
            !fs::symlink_metadata(d.path.join(".cutex-bootstrap-failed"))
                .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
        })
    {
        return Ok(Decision::Blocked(Block::NeedsOwner));
    }
    if present {
        let record = layout.verify_install()?;
        stage::require_public_upgrade(&layout)?;
        ServiceNames::checked(&record)?;
        service_identity::verify(&layout, exec)?;
        facts.install = Some(Root::open(&base)?);
        facts.install_id = install_id(record.extra.get("installId"))?;
        facts.origin = Origin::Public;
        if let Some(b) = &facts.registered {
            if b.install != facts.install
                || b.install_id != facts.install_id
                || b.origin != Origin::Public
            {
                return Ok(Decision::Blocked(Block::Conflict));
            }
        }
        if let Some(run) = old.as_ref().filter(|r| r.blocks_upgrade()) {
            if run.phase == Phase::NeedsOwner || run.extra.contains_key("pendingOnlineRestoration")
            {
                return Ok(Decision::Blocked(Block::NeedsOwner));
            }
            let Decision::Existing(binding) = roots::resolve(&req, &facts) else {
                return Ok(Decision::Blocked(Block::Conflict));
            };
            let op = as_ref(run, Some(binding));
            check_run(&op)?;
            if !busy && run.phase != Phase::Queued {
                return Ok(Decision::Blocked(Block::NeedsOwner));
            }
            facts.resume = !busy && idle(run) && req.run_id.as_ref() == Some(&op.run_id);
            facts.pending = Some(op);
        } else if busy {
            return Ok(Decision::Blocked(Block::InProgress));
        }
    } else {
        if registered.is_some() {
            return Ok(Decision::Blocked(Block::Unavailable));
        }
        if isolated {
            #[cfg(unix)]
            {
                let dir = user.join(if cfg!(target_os = "macos") {
                    "Library/LaunchAgents"
                } else {
                    ".config/systemd/user"
                });
                checked_directory(&dir)?;
                service_identity::check_vacant(&dir, &ServiceNames::for_install()?, false, exec)?;
            }
        } else {
            service_identity::verify_absent(&layout, exec)?;
        }
        if facts.data.is_some() && facts.registered.is_none() && req.intent == Intent::Install {
            return Ok(Decision::Blocked(Block::Unmanaged));
        }
    }
    if let Some(seed) = manual_seed {
        return Ok(Decision::Fresh(roots::FreshPlan {
            scope: Scope::Default, data: seed.path.clone(),
            parent: Root::open(user)?, install: Some(base),
        }));
    }
    facts.services_checked = true;
    Ok(roots::resolve(&req, &facts))
}

fn paired(req: &Request, layout: &Layout) -> Result<Request> {
    if let Some(path) = req.install_base() {
        ensure!(
            path == layout.base || roots::same_root(&path, &layout.base)?,
            "conflicting installation override"
        );
    }
    let mut req = req.clone();
    req.explicit_base = Some(layout.base.clone());
    Ok(req)
}
fn check_reservation(run: &Run, layout: &Layout) -> Result<()> {
    check_run(&as_ref(run, None))?;
    ensure!(
        run.phase == Phase::Queued
            && run.finished_at.is_none()
            && run.waiting_for.is_empty()
            && run.error.is_none()
            && run.needs_owner.is_none()
            && run.runner_pid.is_none()
            && run.displaced.is_empty()
            && run.backup_dir.is_none()
            && run.package_run_id.is_none()
            && run.downtime_ms.is_none()
            && run.timeline.len() == 1
            && run.timeline[0].phase == Phase::Queued
            && run.timeline[0].detail.is_none()
            && run.timeline[0].at == run.created_at
            && chrono::DateTime::parse_from_rfc3339(&run.created_at).is_ok()
            && run
                .requested_by
                .as_deref()
                .is_none_or(|s| matches!(s, "bootstrap" | "cli" | "management-api" | "auto-apply"))
            && run
                .confirm_one_way
                .as_ref()
                .is_none_or(|v| v == &run.to_release)
            && run.native_version.as_deref().is_none_or(valid_label)
            && run
                .previous_native_version
                .as_deref()
                .is_none_or(valid_label),
        "invalid prepared run"
    );
    for (key, value) in &run.extra {
        if matches!(
            key.as_str(),
            "runnerSourceSha256" | "runnerManifestSha256" | "runnerChannelSha256"
        ) {
            ensure!(
                value.as_str().is_some_and(|s| s.len() == 64
                    && s.bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))),
                "invalid prepared fingerprint"
            );
            continue;
        }
        let path = Path::new(value.as_str().context("invalid preparation field")?);
        ensure!(
            key == "selectionBackup"
                && path.starts_with(layout.upgrade_dir())
                && checked_directory(path)?,
            "unverified selection backup"
        );
    }
    Ok(())
}

pub fn pending_runner(layout: &Layout) -> Result<Option<String>> {
    pending_runner_for(&Request::current(Intent::Recover)?, layout)
}
pub fn pending_runner_for(req: &Request, layout: &Layout) -> Result<Option<String>> {
    Ok(pending(req, layout)?.map(|p| p.run.run_id))
}
fn pending(req: &Request, layout: &Layout) -> Result<Option<Pending>> {
    let req = paired(req, layout)?;
    let Some(p) = store::read(&req.user_home)?.pending else {
        return Ok(None);
    };
    ensure!(
        !p.uninstall
            && p.run.origin == Origin::Public
            && reserved_install_matches(&p, &layout.base)?
            && p.install_root.as_ref() == Some(&Root::open(&layout.base)?),
        "another operation is pending"
    );
    if let Some(b) = &p.run.binding {
        check_binding(b)?;
    }
    Ok(Some(p))
}
pub fn reserved_runner(layout: &Layout) -> Result<Option<Run>> {
    reserved_runner_for(&Request::current(Intent::Recover)?, layout)
}
pub fn reserved_runner_for(req: &Request, layout: &Layout) -> Result<Option<Run>> {
    let Some(p) = pending(req, layout)? else {
        return Ok(None);
    };
    let Some(hash) = p.prepared else {
        return Ok(None);
    };
    let run: Run = serde_json::from_slice(&store::prepared(&req.user_home, &p.run.run_id, &hash)?)?;
    check_reservation(&run, layout)?;
    ensure!(agrees(&p.run, &run), "reservation mismatch");
    Ok(Some(run))
}

pub fn reserve_runner(layout: &Layout, run: &Run) -> Result<Claim> {
    reserve_runner_for(&Request::current(Intent::Upgrade)?, layout, run, &RealExec)
}
pub fn reserve_runner_for(
    req: &Request,
    layout: &Layout,
    run: &Run,
    exec: &dyn Exec,
) -> Result<Claim> {
    check_reservation(run, layout)?;
    let req = paired(req, layout)?;
    acquire(&req, &as_ref(run, None), Some(run), true, exec)
}
pub fn claim_runner(layout: &Layout, run: &Run) -> Result<Claim> {
    claim_runner_for(&Request::current(Intent::Recover)?, layout, run, &RealExec)
}
pub fn claim_runner_for(
    req: &Request,
    layout: &Layout,
    run: &Run,
    exec: &dyn Exec,
) -> Result<Claim> {
    let req = paired(req, layout)?;
    acquire(&req, &as_ref(run, None), Some(run), false, exec)
}

pub fn claim(req: &Request, run: &RunRef) -> Result<Claim> {
    claim_with(req, run, &RealExec)
}
pub fn claim_with(req: &Request, run: &RunRef, exec: &dyn Exec) -> Result<Claim> {
    acquire(req, run, None, false, exec)
}

fn observer(old: &RunRef, new: &RunRef) -> Claim {
    if old.origin == new.origin
        && old.to_release == new.to_release
        && old.from_release == new.from_release
        && new.binding.as_ref().is_none_or(|b| {
            old.binding
                .as_ref()
                .is_some_and(|o| b.data == o.data && b.instance_id == o.instance_id)
        })
    {
        Claim::Follow(old.clone())
    } else {
        Claim::Blocked(Block::InProgress)
    }
}

fn private_plan(req: &Request, op: &RunRef) -> Result<Decision> {
    // The private controller supplies a verified predecessor, not an arbitrary
    // directory to adopt. Check its local kit receipt and bytes independently.
    let binding = op.binding.as_ref().context("missing private binding")?;
    check_binding(binding)?;
    let install = binding
        .install
        .as_ref()
        .context("missing private installation")?;
    ensure!(
        req.install_base().as_ref() == Some(&install.path)
            && binding.origin == Origin::PrivateKit
            && !op.from_release.is_empty()
            && checked_directory(&install.path)?,
        "wrong private installation"
    );
    let facts = roots::probe(req)?;
    ensure!(
        facts.scope == Scope::Default
            && facts.blocked.is_none()
            && facts.data.as_ref() == Some(&binding.data)
            && facts.instance_id.as_ref() == Some(&binding.instance_id)
            && facts.registered.as_ref().is_none_or(|b| b == binding)
            && !previous_uninstall(&req.user_home)?,
        "unverified private instance"
    );
    let layout = Layout::at(&install.path);
    ensure!(
        layout::candidate_base(req, Some(install))? == install.path,
        "conflicting private roots"
    );
    if let Some(old) = facts.pending {
        ensure!(
            old.origin == Origin::PrivateKit && old.binding.as_ref() == Some(binding),
            "private controller changed"
        );
        return Ok(Decision::Follow(old));
    }
    ensure!(
        read_state(&layout)?.is_none_or(|r| !r.blocks_upgrade()),
        "legacy run pending"
    );
    let receipt = crate::components::private_kit_release(&layout, &op.from_release)?
        .context("unverified private predecessor")?;
    ensure!(
        receipt.files == super::super::integrity::file_hashes(&layout, &op.from_release)?,
        "private predecessor changed"
    );
    Ok(Decision::Existing(binding.clone()))
}

fn acquire(
    request: &Request,
    op: &RunRef,
    runner: Option<&Run>,
    reserve: bool,
    exec: &dyn Exec,
) -> Result<Claim> {
    check_run(op)?;
    ensure!(
        matches!(
            request.intent,
            Intent::Install | Intent::Upgrade | Intent::Recover
        ) && request.run_id.as_ref().is_none_or(|id| id == &op.run_id)
            && op.origin != Origin::Unmanaged,
        "invalid claim"
    );
    let mut req = request.clone();
    req.run_id = Some(op.run_id.clone());
    let decide = |own| {
        if op.origin == Origin::PrivateKit {
            private_plan(&req, op)
        } else {
            observe(&req, exec, own)
        }
    };
    let mut decision = decide(false)?;
    if let Decision::Blocked(block) = decision {
        // A duplicate click may have generated its own prospective ID before
        // seeing a concurrent reservation. Never publish that second ID.
        if block == Block::InProgress && request.run_id.is_none() && op.origin == Origin::Public {
            if let Decision::Follow(old) = observe(request, exec, false)? {
                return Ok(observer(&old, op));
            }
        }
        return Ok(Claim::Blocked(block));
    }
    if let Decision::Follow(old) | Decision::Resume(old) = &decision {
        if reserve
            || !same_plan(old, op)
            || (runner.is_none()
                && matches!(decision, Decision::Follow(_))
                && op.origin == Origin::Public)
        {
            return Ok(observer(old, op));
        }
    }
    // Reject a mismatched caller before even creating R or upgrade.lock.
    // Under the locks below we validate the new observation all over again.
    if op.origin == Origin::Public {
        super::super::program_pair::ProgramPair::for_release(&op.to_release)?;
    }
    match &decision {
        Decision::Fresh(plan) => ensure!(
            plan.scope == Scope::Default
                && req.intent == Intent::Install
                && runner.is_none()
                && op.from_release.is_empty()
                && op.binding.is_none(),
            "invalid fresh claim"
        ),
        Decision::Existing(b) => {
            ensure!(
                b.scope == Scope::Default && op.binding.as_ref().is_none_or(|claim| claim == b),
                "incorrect operation scope"
            );
            if let Some(root) = &b.install {
                ensure!(
                    b.origin == op.origin && (runner.is_some() || op.binding.is_some()),
                    "wrong operation origin"
                );
                if op.origin == Origin::Public {
                    ensure!(
                        Layout::at(&root.path).verify_install()?.active_release == op.from_release,
                        "incorrect predecessor"
                    );
                    ensure!(
                        runner.is_none() || reserve,
                        "no queued operation to execute"
                    );
                }
            } else {
                ensure!(
                    req.intent == Intent::Install
                        && op.from_release.is_empty()
                        && runner.is_none()
                        && store::read(&req.user_home)?.default_binding.as_ref() == Some(b),
                    "cannot adopt unmanaged data"
                );
            }
        }
        _ => {}
    }
    let Some(mut registry) = store::Guard::acquire(&req.user_home)? else {
        return Ok(store::read(&req.user_home)?
            .pending
            .as_ref()
            .map_or(Claim::Blocked(Block::InProgress), |p| observer(&p.run, op)));
    };
    if let Some(done) = registry
        .index
        .completed
        .iter()
        .find(|c| c.run.run_id == op.run_id)
    {
        return Ok(observer(&done.run, op));
    }
    ensure!(decide(false)? == decision, "identity changed before lock");
    let base = layout::candidate_base(
        &req,
        registry
            .index
            .default_binding
            .as_ref()
            .and_then(|b| b.install.as_ref()),
    )?;
    let layout = Layout::at(&base);
    let mut lock = None;
    let existing = registry.index.pending.as_ref();
    if existing.is_some_and(|p| {
        !same_plan(&p.run, op) || p.uninstall || p.outcome == Some(Outcome::NeedsOwner)
    }) {
        return Ok(Claim::Blocked(Block::InProgress));
    }
    if checked_directory(&base)? {
        let expected = match &decision {
            Decision::Existing(b) => b.install.as_ref(),
            Decision::Follow(r) | Decision::Resume(r) => r
                .binding
                .as_ref()
                .and_then(|b| b.install.as_ref())
                .or_else(|| existing?.install_root.as_ref()),
            _ => None,
        }
        .context("unverified installation appeared")?;
        ensure!(Root::open(&base)? == *expected, "unverified installation");
        let Some(acquired) = OperationLock::try_acquire(&layout)? else {
            return Ok(existing.map_or(Claim::Blocked(Block::InProgress), |p| observer(&p.run, op)));
        };
        let under_lock = decide(true)?;
        ensure!(decision == under_lock, "installation changed before lock");
        lock = Some((acquired, layout.clone()));
        if let Some(run) = runner {
            let saved = reserved_runner_for(&req, &layout)?;
            let current = read_state_for(&layout, saved.as_ref())?;
            if !reserve {
                if let Some(old) = current.filter(|r| r.run_id == run.run_id) {
                    ensure!(old == *run, "runner state changed");
                    if existing.is_none() {
                        ensure!(
                            old.phase == Phase::Queued
                                && state::try_read_run(&layout, &run.run_id)?.as_ref() == Some(run),
                            "cannot adopt legacy mutation"
                        );
                    }
                    if old.runner_pid.is_some_and(|pid| {
                        pid != std::process::id()
                            && crate::platform::process::process_is_running(pid)
                    }) {
                        return Ok(Claim::Follow(op.clone()));
                    }
                } else {
                    ensure!(
                        saved.as_ref() == Some(run)
                            && existing
                                .is_some_and(|p| p.entries.is_empty() && p.outcome.is_none()),
                        "missing runner plan"
                    );
                }
                if let Some(saved) = saved {
                    ensure!(
                        saved.kind == run.kind
                            && saved.mode == run.mode
                            && saved.class == run.class
                            && saved.package_run == run.package_run
                            && saved.confirm_one_way == run.confirm_one_way
                            && [
                                "selectionBackup",
                                "runnerSourceSha256",
                                "runnerManifestSha256",
                                "runnerChannelSha256"
                            ]
                            .iter()
                            .all(|key| saved.extra.get(*key) == run.extra.get(*key)),
                        "runner plan changed"
                    );
                }
            } else {
                ensure!(
                    current.is_none_or(|r| !r.blocks_upgrade()),
                    "another upgrade is pending"
                );
            }
        }
    } else {
        ensure!(runner.is_none(), "runner installation missing")
    }
    if let Some(pending) = existing {
        if let Some(binding) = pending
            .run
            .binding
            .as_ref()
            .filter(|_| op.origin == Origin::Public)
        {
            compat::restore_missing(&registry, &req.user_home, binding)?;
        }
    } else {
        if let Decision::Follow(r) | Decision::Resume(r) = &decision {
            ensure!(
                runner.is_some() && !reserve && same_plan(r, op),
                "unverified legacy run"
            );
            decision = Decision::Existing(r.binding.clone().context("legacy binding missing")?);
        }
        let mut run = op.clone();
        let (data_path, data_parent, instance_id, install_root, install_id) = match decision {
            Decision::Existing(b) => {
                check_binding(&b)?;
                ensure!(
                    b.scope == Scope::Default
                        && op.binding.as_ref().is_none_or(|claim| claim == &b),
                    "wrong operation binding"
                );
                if b.install.is_none() {
                    ensure!(
                        req.intent == Intent::Install
                            && op.from_release.is_empty()
                            && registry.index.default_binding.as_ref() == Some(&b),
                        "cannot adopt unmanaged data"
                    );
                    run.binding = None;
                } else {
                    ensure!(
                        b.origin == op.origin && (runner.is_some() || op.binding.is_some()),
                        "wrong operation origin"
                    );
                    if b.origin == Origin::Public {
                        ensure!(
                            layout.verify_install()?.active_release == op.from_release,
                            "incorrect predecessor"
                        )
                    }
                    run.binding = Some(b.clone());
                }
                if op.origin == Origin::Public {
                    compat::restore_missing(&registry, &req.user_home, &b)?;
                }
                (
                    b.data.path.clone(),
                    anchor(&b.data.path)?,
                    b.instance_id,
                    b.install,
                    b.install_id,
                )
            }
            Decision::Fresh(plan) => {
                ensure!(
                    plan.scope == Scope::Default
                        && op.from_release.is_empty()
                        && op.binding.is_none()
                        && req.intent == Intent::Install,
                    "invalid fresh claim"
                );
                ensure!(
                    default_slot(&req.user_home, &plan.data)?
                        && Root::open(&req.user_home)? == plan.parent,
                    "invalid fresh data parent"
                );
                (
                    plan.parent.path.join(roots::DATA_NAME),
                    plan.parent,
                    format!("ci-{}", uuid::Uuid::new_v4().simple()),
                    None,
                    None,
                )
            }
            _ => anyhow::bail!("identity unavailable"),
        };
        let install_id = install_id.or_else(|| {
            (op.origin == Origin::Public).then(|| format!("ti-{}", uuid::Uuid::new_v4().simple()))
        });
        if let Some(b) = run.binding.as_mut() {
            b.install_id = install_id.clone();
        }
        let prepared = if reserve {
            Some(store::prepare(
                &registry,
                &run.run_id,
                &serde_json::to_vec(runner.context("missing prepared run")?)?,
            )?)
        } else {
            None
        };
        let pending = Pending {
            run,
            instance_id,
            install_id,
            data_path,
            install_path: Some(base.clone()),
            data_parent,
            install_parent: Some(anchor(&base)?),
            install_root,
            entries: Vec::new(),
            outcome: None,
            verified: None,
            uninstall: false,
            prepared,
            extra: Extra::new(),
        };
        registry.update(|i| {
            i.pending = Some(pending);
            Ok(())
        })?;
    }
    let lease = Lease {
        last: registry
            .index
            .pending
            .clone()
            .context("missing reservation")?,
        lock,
        registry,
        run_id: op.run_id.clone(),
    };
    lease.verify()?;
    Ok(Claim::Execute(lease))
}

#[cfg(test)]
mod reservation_tests {
    use super::*;

    #[test]
    fn fresh_slot_matches_the_reserved_parent_before_and_after_creation() -> Result<()> {
        let root = std::env::temp_dir().join(format!("slot-{}", uuid::Uuid::new_v4()));
        let user = root.join("user");
        let other = root.join("other");
        fs::create_dir_all(&user)?;
        fs::create_dir(&other)?;
        let parent = Root::open(&user)?;
        #[cfg(unix)]
        let spelling = {
            let link = root.join("via-home");
            std::os::unix::fs::symlink(&user, &link)?;
            link
        };
        #[cfg(windows)]
        let spelling = {
            let path = user.to_string_lossy();
            PathBuf::from(path.strip_prefix(r"\\?\").unwrap_or(&path))
        };
        let data = spelling.join(roots::DATA_NAME);
        assert!(reserved_data_matches(&user, &data, &parent, None)?);
        assert!(!reserved_data_matches(
            &user,
            &other.join(roots::DATA_NAME),
            &parent,
            None
        )?);
        assert!(!reserved_data_matches(
            &user,
            &spelling.join(".cutex"),
            &parent,
            None
        )?);
        fs::create_dir(&data)?;
        let observed = Root::open(&data)?;
        assert_ne!(observed.path, data);
        assert!(reserved_data_matches(
            &user,
            &data,
            &parent,
            Some(&observed)
        )?);
        assert!(!reserved_data_matches(&user, &data, &parent, None)?);
        fs::rename(&data, user.join("previous"))?;
        fs::create_dir(&data)?;
        assert!(!reserved_data_matches(
            &user,
            &data,
            &parent,
            Some(&observed)
        )?);
        fs::remove_dir_all(root)?;
        Ok(())
    }
}

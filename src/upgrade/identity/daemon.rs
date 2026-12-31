//! Ordinary daemon startup. Service children already have a verified instance
//! when the runner starts them. They must not reacquire the runner's long lock.
//! A new, unmanaged default instead needs negative service evidence twice.
use super::super::service::Exec;
use super::*;
use crate::config::identity::{self as roots, Decision, Intent, Request};

mod discovery;

/// Called after CLI instance validation, before the daemon lock or migrations.
pub fn ensure_daemon_identity() -> Result<()> {
    let request = Request::current(Intent::Use)?;
    let queries = discovery::Queries::default();
    admit(&request, &queries, isolated(&request.user_home)?)
}

pub fn ensure_daemon_identity_with(req: &Request, exec: &dyn Exec) -> Result<()> {
    admit(req, exec, false)
}

pub(super) fn isolated(user: &Path) -> Result<bool> {
    use crate::config::paths;
    let Some(boundary) = crate::config::env::var_os("CUTEX_TEST_PRIVATE_HOME").map(PathBuf::from)
    else {
        return Ok(false);
    };
    let home = paths::home_dir().context("missing private test home")?;
    ensure!(
        boundary.is_absolute()
            && !paths::is_real_user_home(user)
            && !paths::is_real_user_home(&boundary)
            && matches_request_home(&home, user)?
            && std::fs::symlink_metadata(boundary.join(paths::PRIVATE_HOME_MARKER))?.is_file(),
        "invalid private user boundary"
    );
    Ok(true)
}

fn matches_request_home(home: &Path, user: &Path) -> Result<bool> {
    // Match Request::current's Unix spelling, including /var -> /private/var.
    #[cfg(unix)]
    let home = Root::open(home)?.path;
    Ok(home == user)
}

#[cfg(all(test, unix))]
#[test]
fn isolated_home_accepts_canonical_parent_spelling_only_for_the_same_home() -> Result<()> {
    let dir = std::env::temp_dir().join(format!("home-spelling-{}", uuid::Uuid::new_v4()));
    let home = dir.join("physical/home");
    std::fs::create_dir_all(&home)?;
    std::os::unix::fs::symlink("physical", dir.join("alias"))?;
    let via_alias = dir.join("alias/home");
    assert!(matches_request_home(&via_alias, &Root::open(&home)?.path)?);
    assert!(!matches_request_home(&via_alias, &Root::open(&dir)?.path)?);
    std::fs::remove_dir_all(dir)?;
    Ok(())
}

#[derive(PartialEq, Eq)]
enum Selection {
    Independent,
    Existing(Binding, Option<RunRef>),
    Legacy(Binding),
    Missing,
}

/// The supervisor must not initialize an instance. Its children only start
/// after the controller has separately authenticated the service definition.
pub fn ensure_supervisor_identity(layout: &Layout) -> Result<()> {
    supervisor_for(&Request::current(Intent::Use)?, layout)
}

pub(super) fn supervisor_for(request: &Request, layout: &Layout) -> Result<()> {
    with_mapping(request, || supervisor_selection(request, layout)).map(drop)
}

fn supervisor_selection(request: &Request, layout: &Layout) -> Result<Selection> {
    use super::super::{layout::candidate_base, service_identity, stage};
    let mut req = request.clone();
    if let Some(path) = req.install_base() {
        ensure!(
            super::super::layout::checked_directory(&path)?
                && roots::same_root(&layout.base, &path)?,
            "supervisor installation override mismatch"
        );
    }
    req.explicit_base = Some(layout.base.clone());
    let root = Root::open(&layout.base)?;
    ensure!(
        candidate_base(&req, Some(&root))? == layout.base,
        "wrong supervisor installation"
    );
    let record = layout.verify_install()?;
    ensure!(
        service_identity::read_record(layout)?.as_ref() == Some(&record),
        "supervisor installation changed"
    );
    stage::require_public_upgrade(layout)?;
    let recorded = claims::install_id(record.extra.get("installId"))?;
    let selection = existing(&req)?;
    match &selection {
        Selection::Existing(b, pending) => {
            ensure!(
                b.origin == Origin::Public && b.install.as_ref() == Some(&root),
                "supervisor belongs to a different installation"
            );
            if let Some(op) = pending {
                ensure!(
                    op.origin == Origin::Public
                        && (op.from_release == record.active_release
                            || op.to_release == record.active_release)
                        && (recorded == b.install_id
                            || (recorded.is_none() && !op.from_release.is_empty())),
                    "supervisor outside authorized handoff"
                );
            } else {
                ensure!(
                    recorded == b.install_id,
                    "supervisor installation ID mismatch"
                );
            }
        }
        Selection::Legacy(_) => ensure!(recorded.is_none(), "supervisor binding missing"),
        Selection::Missing | Selection::Independent => {
            anyhow::bail!("supervisor requires an existing default instance")
        }
    }
    ensure!(
        Root::open(&layout.base)? == root,
        "supervisor installation replaced"
    );
    Ok(selection)
}

// A service started under the runner's lease must never reacquire R. Only a
// missing link on a stable default requires a write. Repeat the entire admission
// (including supervisor installation checks) before touching the legacy slot.
fn with_mapping(req: &Request, select: impl Fn() -> Result<Selection>) -> Result<Selection> {
    let selected = select()?;
    let binding = match &selected {
        Selection::Existing(b, None) | Selection::Legacy(b) => b,
        Selection::Existing(b, Some(_)) => {
            compat::require_mapped(&req.user_home, &b.data, &b.instance_id)?;
            return Ok(selected);
        }
        Selection::Missing | Selection::Independent => return Ok(selected),
    };
    let user = &req.user_home;
    if compat::missing(user, &binding.data, &binding.instance_id)? {
        let guard = store::Guard::acquire(user)?.context("identity initialization in progress")?;
        ensure!(
            guard.index.pending.is_none()
                && !claims::previous_uninstall(user)?
                && select()? == selected,
            "default instance changed before legacy link recovery"
        );
        compat::restore_missing(&guard, user, binding)?;
    }
    Ok(selected)
}

fn existing(req: &Request) -> Result<Selection> {
    ensure!(req.intent == Intent::Use, "wrong daemon identity intent");
    let facts = roots::probe(req)?;
    if let Some(reason) = facts.blocked {
        anyhow::bail!(
            "daemon instance unavailable: {reason:?}{}",
            if reason == Block::Unavailable {
                roots::DEVICE_HINT
            } else {
                ""
            }
        )
    }
    if matches!(facts.scope, Scope::Independent(_)) {
        // CLI preflight enforces the instance marker, port and local permissions.
        // Only explicit instance init may create an independent directory.
        ensure!(facts.data.is_some(), "independent instance not initialized");
        return Ok(Selection::Independent);
    }
    let user = &req.user_home;
    let index = store::read(user)?;
    ensure!(
        facts.registered == index.default_binding
            && facts.pending.as_ref() == index.pending.as_ref().map(|p| &p.run),
        "identity changed during daemon discovery"
    );
    if let Some(p) = &index.pending {
        ensure!(
            !p.uninstall
                && p.outcome != Some(Outcome::NeedsOwner)
                && req.run_id.as_ref().is_none_or(|id| id == &p.run.run_id),
            "daemon start blocked by pending operation"
        );
        let candidate = p
            .run
            .binding
            .as_ref()
            .context("unverified pending installation")?;
        verify_selected(req, &facts, candidate)?;
        if let Some(stable) = &facts.registered {
            ensure!(
                stable.data == candidate.data
                    && stable.instance_id == candidate.instance_id
                    && stable
                        .install
                        .as_ref()
                        .is_none_or(|r| Some(r) == candidate.install.as_ref()),
                "pending daemon binding changed"
            );
        }
        return Ok(Selection::Existing(candidate.clone(), Some(p.run.clone())));
    }
    if let Some(binding) = &facts.registered {
        verify_selected(req, &facts, binding)?;
        if binding.origin == Origin::Public {
            let root = binding
                .install
                .as_ref()
                .context("missing managed installation")?;
            let record = Layout::at(&root.path).verify_install()?;
            ensure!(
                claims::install_id(record.extra.get("installId"))? == binding.install_id,
                "registered installation changed"
            );
        }
        return Ok(Selection::Existing(binding.clone(), None));
    }
    if facts.data.is_some() {
        // A valid legacy ID suffices for ordinary use. Existing data without
        // its marker is not an invitation to assign a different identity.
        let Decision::Existing(binding) = roots::resolve(req, &facts) else {
            anyhow::bail!("existing instance needs identity recovery")
        };
        verify_selected(req, &facts, &binding)?;
        return Ok(Selection::Legacy(binding));
    }
    Ok(Selection::Missing)
}

fn admit(req: &Request, exec: &dyn Exec, private: bool) -> Result<()> {
    if !matches!(with_mapping(req, || existing(req))?, Selection::Missing) {
        return Ok(());
    }
    first_use(req, exec, private, None)
}

// Called only after the CLI has checked service vacancy and ruled out
// repair/dry-run. Preserve the normal runtime and upgrade recovery rules.
pub(in crate::upgrade) fn manual_install(base: &Path, exec: &dyn Exec) -> Result<()> {
    let mut req = Request::current(Intent::Use)?;
    req.explicit_base = Some(base.to_owned());
    manual_with(&req, exec, isolated(&req.user_home)?)
}

pub(super) fn manual_with(req: &Request, exec: &dyn Exec, private: bool) -> Result<()> {
    let facts = roots::probe(req)?;
    ensure!(facts.blocked.is_none() && facts.pending.is_none(), "instance unavailable");
    if facts.scope != Scope::Default || facts.instance_id.is_some() || facts.registered.is_some() {
        existing(req)?;
        return Ok(());
    }
    first_use(req, exec, private, facts.data.as_ref())
}

fn first_use(req: &Request, exec: &dyn Exec, private: bool, seed: Option<&Root>) -> Result<()> {
    let user = &req.user_home;
    let discover = || {
        if seed.is_some() {
            return claims::observe_inner(req, exec, false, private, seed);
        }
        if private {
            claims::isolated_first_use(req, exec)
        } else {
            plan_with(req, exec)
        }
    };
    let Decision::Fresh(fresh) = discover()? else {
        anyhow::bail!("new daemon instance could not be authorized")
    };
    ensure!(fresh.scope == Scope::Default, "invalid default instance");
    let guard = store::Guard::acquire(user)?.context("identity initialization in progress")?;
    ensure!(
        guard.index.pending.is_none() && guard.index.default_binding.is_none(),
        "new operation appeared during daemon discovery"
    );
    ensure!(
        discover()? == Decision::Fresh(fresh.clone()),
        "installation changed during daemon discovery"
    );
    guard.verify()?;
    ensure!(
        Root::open(&fresh.parent.path)? == fresh.parent,
        "default parent changed"
    );
    let id = match seed {
        Some(root) => roots::ensure_manual_under_lock(user, &fresh.data, Some(root))?,
        None => roots::ensure_default_under_lock(user, &fresh.data)?,
    };
    guard.verify()?;
    compat::map_legacy(user, &Root::open(&fresh.data)?, &id)?;
    guard.verify()?;
    ensure!(
        read_instance_id(&fresh.data)?.as_ref() == Some(&id)
            && roots::same_root(&roots::default_data_root(user)?, &fresh.data)?,
        "default instance publication changed"
    );
    // Do not register a manual deployment as data retained by uninstall.
    Ok(())
}

fn verify_selected(req: &Request, facts: &roots::Facts, binding: &Binding) -> Result<()> {
    ensure!(
        facts.data.as_ref() == Some(&binding.data)
            && facts.instance_id.as_ref() == Some(&binding.instance_id)
            && req
                .expected_instance
                .as_ref()
                .is_none_or(|id| id == &binding.instance_id),
        "daemon binding mismatch"
    );
    check_binding(binding)?;
    if let (Some(explicit), Some(bound)) = (req.install_base(), &binding.install) {
        ensure!(
            super::super::layout::checked_directory(&explicit)?
                && Root::open(&explicit)?.same_object(bound),
            "wrong daemon installation"
        );
    }
    Ok(())
}

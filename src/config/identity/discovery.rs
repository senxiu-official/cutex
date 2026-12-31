//! Pure arbitration over a read-only filesystem snapshot. Inspection of
//! service registration and install metadata belongs to the upgrade layer.
use super::*;
use crate::config::instance::{comparable, is_within, select_home, Selection};

#[derive(Clone, Debug)]
pub struct Facts {
    pub registered: Option<Binding>,
    pub pending: Option<RunRef>,
    pub resume: bool,
    pub blocked: Option<Block>,
    pub services_checked: bool,
    pub install: Option<Root>,
    pub install_id: Option<String>,
    pub origin: Origin,
    pub scope: Scope,
    pub data: Option<Root>,
    pub instance_id: Option<String>,
    fresh: Option<FreshPlan>,
}

fn metadata(path: &Path) -> Result<Option<fs::Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(meta) => Ok(Some(meta)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

fn owned(meta: &fs::Metadata) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        // SAFETY: geteuid has no preconditions.
        ensure!(
            meta.uid() == unsafe { libc::geteuid() },
            "foreign data directory"
        );
    }
    #[cfg(not(unix))]
    let _ = meta;
    Ok(())
}

fn empty(path: &Path) -> Result<bool> {
    Ok(fs::read_dir(path)?.next().transpose()?.is_none())
}

/// A user could already have an independent instance at the future default
/// name. Only inspect its instance declaration, never load global config or
/// select ports during discovery.
pub(in crate::config) fn independent_marker(data: &Path) -> Result<bool> {
    #[derive(Deserialize)]
    struct Declaration {
        instance: Option<crate::config::instance::InstanceSettings>,
    }
    let Some(meta) = metadata(data)? else {
        return Ok(false);
    };
    if linked(&meta) {
        return Ok(false);
    }
    ensure!(meta.is_dir(), "instance target is not a directory");
    owned(&meta)?;
    let Some(raw) = read_regular(&data.join("config.json"), 16 * 1024 * 1024)? else {
        return Ok(false);
    };
    let declaration: Declaration =
        serde_json::from_slice(&raw).context("invalid instance declaration")?;
    Ok(declaration.instance.is_some_and(|i| i.isolated))
}

fn default_candidates(user: &Path, approved: Option<&(Root, String)>) -> Result<Vec<Root>> {
    absolute(user)?;
    let base = Root::open(user)?;
    let paths = [user.join(LEGACY_DATA_NAME), user.join(DATA_NAME)];
    let mut roots = Vec::new();
    for (index, path) in paths.iter().enumerate() {
        super::super::paths::ensure_not_real_state(path)?;
        let meta = metadata(path)?;
        if index == 0 {
            if let Some((expected, id)) = approved {
                let meta = meta.context("approved legacy link is missing")?;
                owned(&meta)?;
                ensure!(linked(&meta), "approved legacy link was replaced");
                let actual = Root::open(path)?;
                ensure!(
                    actual == *expected,
                    "legacy link changed; preview instance repair{}",
                    DEVICE_HINT
                );
                validate_external(user, &actual, id)?;
                roots.push(actual);
                continue;
            }
        }
        let Some(meta) = meta else {
            continue;
        };
        owned(&meta)?;
        if linked(&meta) {
            let sibling = &paths[1 - index];
            let sibling_meta = metadata(sibling)?.context(
                "unverified default home link; preview instance repair with its physical data directory, or instance forget-missing --data-dir <physical-root> after uninstall and manual deletion")?;
            let target = fs::read_link(path)?;
            let target = if target.is_absolute() {
                target
            } else {
                user.join(target)
            };
            let strip = super::super::instance::strip_verbatim;
            ensure!(
                !linked(&sibling_meta)
                    && sibling_meta.is_dir()
                    && (strip(target.clone()) == strip(sibling.clone())
                        || strip(target) == strip(base.path.join(sibling.file_name().unwrap())))
                    && Root::open(path)? == Root::open(sibling)?,
                "unverified default home link"
            );
            owned(&sibling_meta)?;
        }
        let root = Root::open(path)?;
        ensure!(
            root.path.parent() == Some(base.path.as_path()),
            "unexpected home target"
        );
        roots.push(root);
    }
    Ok(roots)
}

// Do not follow an arbitrary index path. The caller opened the real legacy
// slot and matched its canonical target to a user-confirmed directory.
fn validate_external(user: &Path, root: &Root, id: &str) -> Result<()> {
    let base = Root::open(user)?;
    #[cfg(unix)]
    ensure!(
        super::private_write_path_ok(&base.path, &fs::metadata(&base.path)?),
        "unsafe legacy link parent"
    );
    ensure!(
        !base.path.starts_with(&root.path)
            && ![
                DATA_NAME,
                REGISTRY_NAME,
                ".cutex-uninstall",
                ".codex",
                ".claude",
                ".codez-cli",
                ".codex-codez"
            ]
            .iter()
            .any(|name| overlaps(&root.path, &user.join(name))),
        "unsafe external data location"
    );
    super::super::instance::verify_private_home(&root.path)?;
    ensure!(
        read_instance_id(&root.path)?.as_deref() == Some(id)
            && metadata(&root.path.join("config.json"))?.is_some()
            && !independent_marker(&root.path)?,
        "external default instance identity mismatch"
    );
    Ok(())
}

/// Authorize only an already populated default slot. Supplying an arbitrary
/// directory never creates a mapping to it or selects an independent home.
pub(crate) fn repair_candidate(user: &Path, data: &Path, id: &str) -> Result<(Root, bool)> {
    absolute(data)?;
    let requested = Root::open(data)?;
    let expected = super::super::instance::strip_verbatim(requested.path.clone());
    ensure!(
        super::super::instance::strip_verbatim(data.to_owned()) == expected,
        "specify the canonical physical directory for --data-dir: {}",
        if expected.to_string_lossy().contains(char::is_control) {
            format!("{expected:?}")
        } else {
            expected.display().to_string()
        }
    );
    let legacy = user.join(LEGACY_DATA_NAME);
    let external = metadata(&legacy)?.as_ref().is_some_and(linked)
        && requested.path != Root::open(user)?.path.join(DATA_NAME);
    let pin = external.then(|| (requested.clone(), id.to_owned()));
    let roots = default_candidates(user, pin.as_ref())?;
    ensure!(
        !roots.is_empty() && roots.iter().all(|root| *root == requested),
        "conflicting or unrelated data directories"
    );
    super::super::instance::verify_private_home(&requested.path)?;
    ensure!(
        read_instance_id(&requested.path)?.as_deref() == Some(id)
            && !independent_marker(&requested.path)?,
        "default instance identity mismatch"
    );
    Ok((requested, external))
}

/// Only a direct sibling link, with both slots present and at the same root.
pub(crate) fn mapped_default(user: &Path, data: &Root) -> Result<bool> {
    let slots = default_candidates(user, None)?;
    Ok(slots.len() == 2 && slots.iter().all(|root| root == data))
}

pub(crate) fn overlaps(a: &Path, b: &Path) -> bool {
    let (a, b) = (comparable(a), comparable(b));
    a == b || is_within(&a, &b) || is_within(&b, &a)
}

fn choose(mut roots: Vec<Root>) -> Result<std::result::Result<Option<Root>, Block>> {
    if roots.len() == 2 {
        if roots[0].id == roots[1].id {
            return Ok(Ok(Some(roots.remove(0))));
        }
        let old_empty = empty(&roots[0].path)?;
        let new_empty = empty(&roots[1].path)?;
        if old_empty == new_empty {
            return Ok(Err(Block::Conflict));
        }
        roots.remove(if old_empty { 0 } else { 1 });
    }
    Ok(Ok(roots.pop()))
}

/// Recheck arbitration under the lease before a pending or stable binding
/// is published. Unlike an existing reader, a writer may not ignore a fork.
pub(crate) fn check_default_writer(
    user: &Path,
    approved: Option<&(Root, String)>,
    binding: &Binding,
) -> Result<()> {
    let slots = default_candidates(user, approved)?;
    let selected = confirmed(&slots, binding)?;
    ensure!(
        choose(slots)? == Ok(Some(selected.clone())) && !independent_marker(&selected.path)?,
        "default instance conflict before binding"
    );
    Ok(())
}

fn confirmed(roots: &[Root], binding: &Binding) -> Result<Root> {
    let root = roots
        .iter()
        .find(|r| **r == binding.data)
        .with_context(|| format!("registered data directory missing or changed; preview instance repair, or instance forget-missing --data-dir <physical-root> after uninstall and manual deletion{DEVICE_HINT}"))?;
    ensure!(
        binding.scope == Scope::Default
            && read_instance_id(&root.path)?.as_ref() == Some(&binding.instance_id),
        "registered identity mismatch"
    );
    Ok(root.clone())
}

/// No database, migration, directory creation or service inspection here.
/// A pending replacement cannot redirect clients away from a stable binding.
pub fn default_data_root(user_home: &Path) -> Result<PathBuf> {
    let (registered, pending, link) = publication::projection_with_link(user_home)?;
    let roots = default_candidates(user_home, link.as_ref())?;
    if let Some(binding) = registered
        .as_ref()
        .or_else(|| pending.as_ref()?.binding.as_ref())
    {
        return Ok(confirmed(&roots, binding)?.path);
    }
    let selected =
        choose(roots)?.map_err(|_| anyhow::anyhow!("ambiguous default instance directories"))?;
    ensure!(pending.is_none(), "unfinished operation requires recovery");
    if let Some(root) = selected {
        return Ok(root.path);
    }
    Ok(user_home.join(DATA_NAME))
}

fn pair_conflict(values: &[Option<OsString>; 2]) -> bool {
    match values {
        [Some(a), Some(b)] if !a.is_empty() && !b.is_empty() && a != b => {
            !same_root(Path::new(a), Path::new(b)).unwrap_or(false)
        }
        _ => false,
    }
}

fn parent_for(path: &Path) -> Result<Root> {
    for parent in path.ancestors().skip(1) {
        if let Some(meta) = metadata(parent)? {
            ensure!(!linked(&meta) && meta.is_dir(), "unsafe data parent");
            return Root::open(parent);
        }
    }
    anyhow::bail!("data parent unavailable")
}

pub fn probe(request: &Request) -> Result<Facts> {
    let user = &request.user_home;
    absolute(user)?;
    let raw = request
        .explicit_home
        .as_ref()
        .map(|p| p.as_os_str())
        .or_else(|| request.home.iter().flatten().next().map(|v| v.as_os_str()));
    let scope = match select_home(raw, Some(user))? {
        Selection::Default => Scope::Default,
        Selection::Custom(path) => Scope::Independent(path),
    };
    let mut facts = Facts {
        registered: None,
        pending: None,
        resume: false,
        blocked: None,
        services_checked: false,
        install: None,
        install_id: None,
        origin: Origin::Unmanaged,
        scope: scope.clone(),
        data: None,
        instance_id: None,
        fresh: None,
    };
    let (candidate, planned) = match &scope {
        Scope::Default => {
            let (registered, pending, link) = publication::projection_with_link(user)?;
            facts.registered = registered;
            facts.pending = pending;
            let roots = default_candidates(user, link.as_ref())?;
            for root in &roots {
                if independent_marker(&root.path)? {
                    facts.blocked = Some(Block::WrongScope)
                }
            }
            if let Some(binding) = &facts.registered {
                if confirmed(&roots, binding).is_err() {
                    facts.blocked = Some(Block::Unavailable);
                }
            }
            let mut chosen = match choose(roots)? {
                Ok(root) => root,
                Err(reason) => {
                    facts.blocked = Some(reason);
                    None
                }
            };
            if let (Some(root), Some(bound)) = (&mut chosen, &facts.registered) {
                if root.same_object(&bound.data) && facts.blocked.is_none() {
                    *root = bound.data.clone();
                }
            }
            if chosen.is_none() {
                for name in [".codez-cli", ".codex-codez"] {
                    if metadata(&user.join(name))?.is_some() {
                        facts.blocked = Some(Block::NeedsOwner);
                    }
                }
            }
            (chosen, user.join(DATA_NAME))
        }
        Scope::Independent(path) => {
            absolute(path)?;
            let existing = match metadata(path)? {
                None => None,
                Some(meta) => {
                    ensure!(
                        !linked(&meta) && meta.is_dir(),
                        "invalid independent data directory"
                    );
                    owned(&meta)?;
                    Some(Root::open(path)?)
                }
            };
            (existing, path.clone())
        }
    };
    let path = candidate.as_ref().map(|r| &r.path).unwrap_or(&planned);
    let base = request.install_base();
    if let Some(base) = &base {
        absolute(base)?;
        if overlaps(path, base)
            || [DATA_NAME, LEGACY_DATA_NAME, REGISTRY_NAME]
                .iter()
                .any(|name| overlaps(base, &user.join(name)))
        {
            facts.blocked = Some(Block::Conflict);
        }
        if let Some(meta) = metadata(base)? {
            ensure!(!linked(&meta) && meta.is_dir(), "invalid install directory");
        }
    }
    if !matches!(request.intent, Intent::Use | Intent::Inspect)
        && (pair_conflict(&request.home) || pair_conflict(&request.base))
    {
        facts.blocked = Some(Block::Conflict);
    }
    if let Some(root) = candidate {
        facts.instance_id = read_instance_id(&root.path)?;
        facts.data = Some(root);
    } else if facts.blocked.is_none() && facts.registered.is_none() {
        facts.fresh = Some(FreshPlan {
            scope,
            data: planned.clone(),
            parent: if facts.scope == Scope::Default {
                Root::open(user)?
            } else {
                parent_for(&planned)?
            },
            install: base,
        });
    }
    Ok(facts)
}

pub fn resolve(request: &Request, facts: &Facts) -> Decision {
    use Decision::*;
    if let Some(block) = facts.blocked {
        return Blocked(block);
    }
    if let Some(op) = &facts.pending {
        if op.run_id.is_empty() || op.to_release.is_empty() {
            return Blocked(Block::NeedsOwner);
        }
        if request.run_id.as_ref().is_some_and(|id| id != &op.run_id) {
            return Blocked(Block::InProgress);
        }
        if let Some(b) = &op.binding {
            if facts.scope != b.scope
                || facts.data.as_ref().is_some_and(|r| !r.same_object(&b.data))
                || facts
                    .instance_id
                    .as_ref()
                    .is_some_and(|id| id != &b.instance_id)
                || request
                    .expected_instance
                    .as_ref()
                    .is_some_and(|id| id != &b.instance_id)
            {
                return Blocked(Block::Conflict);
            }
        }
        return if facts.resume {
            Resume(op.clone())
        } else {
            Follow(op.clone())
        };
    }
    if request
        .expected_instance
        .as_ref()
        .is_some_and(|id| Some(id) != facts.instance_id.as_ref())
    {
        return Blocked(Block::Conflict);
    }
    if matches!(facts.scope, Scope::Independent(_))
        && !matches!(
            request.intent,
            Intent::InitIndependent | Intent::Use | Intent::Inspect
        )
    {
        return Blocked(Block::WrongScope);
    }
    if request.intent == Intent::InitIndependent && facts.scope == Scope::Default {
        return Blocked(Block::WrongScope);
    }
    if let Some(data) = &facts.data {
        let Some(instance_id) = facts.instance_id.clone() else {
            return Blocked(Block::NeedsOwner);
        };
        if let Some(bound) = &facts.registered {
            if bound.scope != facts.scope
                || bound.instance_id != instance_id
                || !bound.data.same_object(data)
                || facts
                    .install
                    .as_ref()
                    .is_some_and(|i| bound.install.as_ref().is_some_and(|b| !b.same_object(i)))
                || facts
                    .install_id
                    .as_ref()
                    .is_some_and(|i| bound.install_id.as_ref().is_some_and(|b| b != i))
            {
                return Blocked(Block::Conflict);
            }
            return Existing(bound.clone());
        }
        return Existing(Binding {
            scope: facts.scope.clone(),
            data: data.clone(),
            instance_id,
            install: facts.install.clone(),
            install_id: facts.install_id.clone(),
            origin: facts.origin,
        });
    }
    if facts.registered.is_some() || facts.install.is_some() || facts.install_id.is_some() {
        return Blocked(Block::NeedsOwner);
    }
    match (&facts.fresh, request.intent) {
        (Some(fresh), Intent::Install | Intent::Use)
            if facts.services_checked && fresh.scope == Scope::Default =>
        {
            Fresh(fresh.clone())
        }
        (Some(fresh), Intent::InitIndependent) if matches!(fresh.scope, Scope::Independent(_)) => {
            Fresh(fresh.clone())
        }
        _ => Blocked(Block::Unavailable),
    }
}

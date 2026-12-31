use super::*;
use std::os::unix::fs::{symlink, DirBuilderExt, MetadataExt};

pub(super) const EXTENSIONS: &[&str] = &[""];

pub(super) fn id(path: &Path) -> Result<Id> {
    let m = fs::symlink_metadata(path)?;
    stamp(path, &m)
}

pub(super) fn stamp(path: &Path, m: &fs::Metadata) -> Result<Id> {
    #[cfg(target_os = "linux")]
    return linux::stamp(path, m);
    #[cfg(not(target_os = "linux"))]
    {
        let _ = path;
        Ok([m.dev(), m.ino()])
    }
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct Entries {
    bin: Option<Id>,
    before: [Option<Id>; 2],
    original: Option<usize>,
    planned: Option<usize>,
    installed: Option<[Option<Id>; 2]>,
    #[serde(default)]
    skipped: [bool; 2],
    // Diagnostic only. Applying or recovering a snapshot may use a different
    // environment. The original skipped flags remain authoritative.
    #[cfg(target_os = "linux")]
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) login_path_unavailable: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) deferred: bool,
}

fn target(scope: &Scope, i: usize) -> Result<PathBuf> {
    Ok(scope
        .layout
        .current_link()
        .join(COMMANDS.get(i).context("invalid CLI selector")?))
}

// Only this exact contract was previously managed by uninstall. Resolving to
// the same executable through an arbitrary user-written link is not ownership.
fn link(path: &Path, expected: &Path) -> Result<Option<Id>> {
    let Some(m) = metadata(path)? else {
        return Ok(None);
    };
    // SAFETY: geteuid has no arguments or preconditions.
    ensure!(
        m.is_symlink()
            && m.uid() == unsafe { libc::geteuid() }
            && m.nlink() == 1
            && fs::read_link(path)?.as_os_str() == expected.as_os_str(),
        "foreign CLI entry, refusing to replace {}",
        path.display()
    );
    Ok(Some(stamp(path, &m)?))
}

// A skipped name must stay unclaimed even if a user later creates an
// identical-looking link. Only the old direct cutex link predates receipts.
#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct Ownership {
    base: Id,
    bin: Id,
    managed: [Option<Id>; 2],
}

fn marker(scope: &Scope) -> PathBuf {
    scope.layout.upgrade_dir().join("aliases-unix.json")
}

fn read_ownership(scope: &Scope) -> Result<Option<Ownership>> {
    if !directory(&scope.layout.upgrade_dir())? {
        return Ok(None);
    }
    read(&marker(scope))
}

fn ownership(scope: &Scope) -> Result<Option<Ownership>> {
    let saved = read_ownership(scope)?;
    #[cfg(target_os = "linux")]
    let saved = if let Some(mut m) = saved {
        if scope.check_bin()? {
            m.base = m.base.observed(id(&scope.layout.base)?);
            m.bin = m.bin.observed(id(&scope.bin)?);
            observe_links(scope, &mut m.managed)?;
        }
        Some(m)
    } else {
        None
    };
    Ok(saved)
}

// A replaced or already switched link must not acquire the old stamp.
// Target, owner and link count are still checked by link() before use.
#[cfg(target_os = "linux")]
fn observe_links(scope: &Scope, links: &mut [Option<Id>; 2]) -> Result<()> {
    for (saved, name) in links.iter_mut().zip(COMMANDS) {
        if let Some(old) = saved {
            let path = scope.bin.join(name);
            if let Some(m) = metadata(&path)?.filter(|m| m.is_symlink()) {
                *old = old.observed(stamp(&path, &m)?);
            }
        }
    }
    Ok(())
}

fn owned(
    scope: &Scope,
    prior: Option<&Ownership>,
    i: usize,
    expected: &Path,
) -> Result<Option<Id>> {
    let Some(stamp) = link(&scope.bin.join(COMMANDS[i]), expected).ok().flatten() else {
        return Ok(None);
    };
    let matches = match prior {
        Some(m) => {
            m.base == id(&scope.layout.base)?
                && m.bin == id(&scope.bin)?
                && m.managed[i] == Some(stamp)
        }
        None => i == 0,
    };
    #[cfg(target_os = "linux")]
    if !matches && prior.is_some_and(|m| m.managed[i].is_some()) {
        eprintln!("tethys-une-core: {}: {}", COMMANDS[i], linux::HINT);
    }
    Ok(matches.then_some(stamp))
}

fn original(scope: &Scope) -> Result<Option<usize>> {
    metadata(&scope.layout.install_record_path())?
        .map(|_| scope.primary())
        .transpose()
}

pub(super) fn check_markers(scope: &Scope) -> Result<()> {
    read_ownership(scope)?;
    short::check_marker(scope)
}

pub(super) fn deferred(scope: &Scope) -> Result<Entries> {
    check_markers(scope)?;
    Ok(Entries {
        bin: None,
        before: [None; 2],
        original: original(scope)?,
        planned: None,
        installed: None,
        skipped: [true; 2],
        #[cfg(target_os = "linux")]
        login_path_unavailable: false,
        deferred: true,
    })
}

impl Entries {
    #[cfg(target_os = "linux")]
    pub(super) fn observe(&mut self, scope: &Scope) -> Result<()> {
        let Some(bin) = self.bin else {
            return Ok(());
        };
        ensure!(scope.check_bin()?, "CLI directory missing");
        let actual = id(&scope.bin)?;
        ensure!(bin.observed(actual) == actual, "{}", linux::HINT);
        self.bin = Some(actual);
        observe_links(scope, &mut self.before)?;
        if let Some(installed) = &mut self.installed {
            observe_links(scope, installed)?;
        }
        Ok(())
    }

    pub(super) fn defer(&mut self, scope: &Scope, restore: bool) -> Result<bool> {
        check_markers(scope)?;
        if restore {
            // Fresh bootstrap may already have removed the install record.
            let active = original(scope)?;
            ensure!(
                self.original.is_none() || active == self.original,
                "original CLI selector changed"
            );
            return Ok(false);
        }
        let active = scope.primary()?;
        if let Some(planned) = self.planned {
            ensure!(planned == active, "CLI switch target changed");
            return Ok(false);
        }
        // No writes yet. Persist the veto even if the directory becomes
        // trusted before a retry. Never discard a partially applied plan.
        self.deferred = true;
        self.planned = Some(active);
        Ok(true)
    }
}

pub(super) fn snapshot(scope: &Scope) -> Result<Entries> {
    let bin = scope.check_bin()?.then(|| id(&scope.bin)).transpose()?;
    let original = original(scope)?;
    let prior = ownership(scope)?;
    let mut before = [None; 2];
    let mut skipped = [false; 2];
    for (i, name) in COMMANDS.iter().enumerate() {
        let path = scope.bin.join(name);
        if let Some(active) = original {
            before[i] = owned(scope, prior.as_ref(), i, &target(scope, active)?)?;
        }
        skipped[i] =
            before[i].is_none() && (scope.occupied(i) || !matches!(metadata(&path), Ok(None)));
    }
    Ok(Entries {
        bin,
        before,
        original,
        planned: None,
        installed: None,
        skipped,
        #[cfg(target_os = "linux")]
        login_path_unavailable: scope.denied.is_none(),
        deferred: false,
    })
}

pub(super) fn prepare(scope: &Scope, entries: &mut Entries) -> Result<()> {
    let active = scope.primary()?;
    if entries.planned.is_none() {
        for (i, name) in COMMANDS.iter().enumerate() {
            let path = scope.bin.join(name);
            let unchanged = match entries.before[i] {
                Some(stamp) => {
                    let original = entries.original.context("missing original CLI selector")?;
                    link(&path, &target(scope, original)?).ok().flatten() == Some(stamp)
                }
                None => matches!(metadata(&path), Ok(None)) && !scope.occupied(i),
            };
            entries.skipped[i] |= !unchanged;
        }
    }
    ensure!(
        *entries.planned.get_or_insert(active) == active,
        "CLI switch target changed"
    );
    Ok(())
}

fn bound_bin(scope: &Scope, entries: &Entries) -> Result<()> {
    ensure!(
        scope.check_bin()? && Some(id(&scope.bin)?) == entries.bin,
        "CLI directory changed"
    );
    Ok(())
}

pub(super) fn bind(scope: &Scope, entries: &mut Entries) -> Result<()> {
    if entries.bin.is_none() {
        for path in [scope.home.join(".local"), scope.bin.clone()] {
            if !directory(&path)? {
                fs::DirBuilder::new().mode(0o700).create(&path)?;
                crate::config::atomic::sync_parent_dir_after_atomic_replace(&path)?;
            }
        }
        entries.bin = Some(id(&scope.bin)?);
    }
    bound_bin(scope, entries)
}

fn state(scope: &Scope, entries: &Entries, i: usize, restore: bool) -> Result<Option<usize>> {
    let path = scope.bin.join(COMMANDS[i]);
    let Some(m) = metadata(&path)? else {
        return Ok(None);
    };
    let stamp = stamp(&path, &m)?;
    if entries.before[i].is_some() && (restore || entries.before[i] == Some(stamp)) {
        let old = entries.original.context("missing original CLI selector")?;
        if m.is_symlink()
            && fs::read_link(&path)? == target(scope, old)?
            && link(&path, &target(scope, old)?)? == Some(stamp)
        {
            #[cfg(target_os = "linux")]
            if entries.before[i] != Some(stamp) {
                // A previous rollback may already have re-created this link.
                // Require its published ownership before claiming a new ID.
                let prior = ownership(scope)?.context(linux::HINT)?;
                ensure!(
                    owned(scope, Some(&prior), i, &target(scope, old)?)? == Some(stamp),
                    "{}",
                    linux::HINT
                );
            }
            return Ok(Some(old));
        }
    }
    let planned = entries.planned.context("missing planned CLI selector")?;
    if let Some(installed) = entries.installed {
        ensure!(
            installed[i] == Some(stamp),
            "CLI entry replaced after switch: {}",
            path.display()
        );
    }
    ensure!(
        link(&path, &target(scope, planned)?)? == Some(stamp),
        "CLI entry changed"
    );
    Ok(Some(planned))
}

pub(super) fn change(scope: &Scope, entries: &mut Entries, restore: bool) -> Result<()> {
    let Some(planned) = entries.planned else {
        return Ok(());
    };
    if restore && entries.bin.is_none() {
        return Ok(());
    }
    bound_bin(scope, entries)?;
    let mut managed = [None; 2];
    for (i, name) in COMMANDS.iter().enumerate() {
        let wanted = if restore {
            entries.before[i].and(entries.original)
        } else {
            Some(planned)
        };
        if entries.skipped[i] {
            if !restore {
                // A previously managed link can only have been skipped
                // because it changed, not because the login PATH was missing.
                let code = if entries.before[i].is_some() {
                    OCCUPIED
                } else {
                    entries.skip_code()
                };
                report_skip(i, code);
            }
            continue;
        }
        if !restore && entries.before[i].is_some() && scope.occupied(i) {
            report_notice(
                KEEP_MANAGED,
                format_args!("{name} is also present elsewhere, keeping the existing managed link"),
            );
        }
        let path = scope.bin.join(name);
        bound_bin(scope, entries)?;
        // A user can replace a link between the initial check, switch and
        // rollback. Never displace that object to complete an optional step.
        let Ok(actual) = state(scope, entries, i, restore) else {
            entries.skipped[i] = true;
            report_skip(i, OCCUPIED);
            continue;
        };
        if actual != wanted {
            if (entries.installed.is_some() && !restore)
                || (actual.is_none() && wanted.is_some() && scope.occupied(i))
                || state(scope, entries, i, restore).ok() != Some(actual)
            {
                entries.skipped[i] = true;
                report_skip(i, OCCUPIED);
                continue;
            }
            if actual.is_some() {
                fs::remove_file(&path)?;
            }
            if let Some(which) = wanted {
                // Exclusive creation is important when another writer races
                // this process after an old, verified link is removed.
                if let Err(error) = symlink(target(scope, which)?, &path) {
                    if error.kind() != ErrorKind::AlreadyExists {
                        return Err(error.into());
                    }
                    entries.skipped[i] = true;
                    report_skip(i, OCCUPIED);
                    continue;
                }
            }
            crate::config::atomic::sync_parent_dir_after_atomic_replace(&path)?;
        }
        if let Some(which) = wanted {
            managed[i] =
                Some(link(&path, &target(scope, which)?)?.context("CLI entry disappeared")?);
        }
    }
    entries.installed = Some(managed);
    save(
        &marker(scope),
        &Ownership {
            base: id(&scope.layout.base)?,
            bin: id(&scope.bin)?,
            managed,
        },
    )
}

// The old marker may predate the snapshot by a mount cycle. For a link
// already switched, the old object no longer exists to observe on disk.
// Compare the two historical witnesses only to classify the marker. The
// actual links still need independent validation below.
fn original_marker(marker: &Ownership, entries: &Entries) -> bool {
    #[cfg(target_os = "linux")]
    {
        marker
            .managed
            .iter()
            .zip(entries.before)
            .all(|(a, b)| match (*a, b) {
                (Some(old), Some(recorded)) => old.observed(recorded) == recorded,
                (None, None) => true,
                _ => false,
            })
    }
    #[cfg(not(target_os = "linux"))]
    {
        marker.managed == entries.before
    }
}

// Only while swapping to a verified target. A final receipt always requires
// normal verification of the published links against their ownership marker.
pub(super) fn verify_unpublished(scope: &Scope, entries: &Entries) -> Result<bool> {
    if entries.installed.is_some() {
        return Ok(false);
    }
    let original = entries.original.context("missing original CLI selector")?;
    let prior = ownership(scope)?;
    let record = scope.layout.verify_install()?;
    let previous = record.previous_release.context("missing predecessor")?;
    let name = crate::upgrade::program_pair::ProgramPair::for_release(&previous)?.main_name();
    ensure!(
        COMMANDS.get(original) == Some(&name)
            && scope.check_bin()?.then(|| id(&scope.bin)).transpose()? == entries.bin,
        "original CLI directory or selector changed"
    );
    if let Some(planned) = entries.planned {
        ensure!(scope.primary()? == planned, "CLI switch target changed");
        short::check_marker(scope)?;
        if let Some(marker) = &prior {
            ensure!(
                marker.base == id(&scope.layout.base)? && Some(marker.bin) == entries.bin,
                "CLI ownership directory changed"
            );
            // change() saves the new marker before the final run receipt.
            // A newer marker must already describe the published links.
            if !original_marker(marker, entries) {
                let expected = target(scope, planned)?;
                for i in 0..COMMANDS.len() {
                    if entries.skipped[i] {
                        ensure!(marker.managed[i].is_none(), "skipped CLI link claimed");
                    } else {
                        ensure!(
                            marker.managed[i].is_some()
                                && owned(scope, prior.as_ref(), i, &expected)?.is_some(),
                            "published CLI link changed"
                        );
                    }
                }
                return Ok(true);
            }
        } else {
            // The direct legacy cutex link is the only pre-marker exception.
            ensure!(entries.before[1].is_none(), "missing CLI ownership marker");
        }
        for i in 0..COMMANDS.len() {
            if entries.skipped[i] {
                continue;
            }
            // Before publication the marker still holds the old stamps. Use
            // the forward check: rollback tolerates re-created original links.
            let actual = state(scope, entries, i, false)?;
            if let Some(stamp) = entries.before[i] {
                ensure!(actual.is_some(), "missing original CLI link");
                if original == planned {
                    ensure!(
                        id(&scope.bin.join(COMMANDS[i]))? == stamp,
                        "original CLI link replaced"
                    );
                }
            }
        }
        return Ok(true);
    }
    let expected = target(scope, original)?;
    for i in 0..COMMANDS.len() {
        ensure!(
            owned(scope, prior.as_ref(), i, &expected)? == entries.before[i]
                && prior
                    .as_ref()
                    .is_none_or(|o| o.managed[i] == entries.before[i]),
            "original CLI link changed"
        );
    }
    Ok(true)
}

pub(super) fn verify(scope: &Scope) -> Result<()> {
    let expected = target(scope, scope.primary()?)?;
    if let Some(ownership) = ownership(scope)? {
        for (i, name) in COMMANDS.iter().enumerate() {
            if ownership.managed[i].is_none() {
                continue;
            }
            let path = scope.bin.join(name);
            ensure!(
                owned(scope, Some(&ownership), i, &expected)?.is_some()
                    && same_file::is_same_file(&path, &expected)?,
                "missing or incorrect managed CLI entry: {}. Restore the original mount and retry with the verified installation executable. Preserve links and receipts for review if ownership cannot be verified.",
                path.display()
            );
        }
    }
    Ok(())
}

pub(super) fn uninstall(scope: &Scope, remove: bool) -> Result<Vec<PathBuf>> {
    if !scope.check_bin()? {
        return Ok(vec![]);
    }
    let bin = id(&scope.bin)?;
    let mut paths = vec![];
    let expected = target(scope, scope.primary()?)?;
    let prior = ownership(scope)?;
    for (i, name) in COMMANDS.iter().enumerate() {
        let path = scope.bin.join(name);
        let Some(stamp) = owned(scope, prior.as_ref(), i, &expected)? else {
            continue;
        };
        if remove {
            ensure!(
                scope.check_bin()?
                    && id(&scope.bin)? == bin
                    && link(&path, &expected)? == Some(stamp),
                "CLI entry changed during uninstall"
            );
            fs::remove_file(&path)?;
            crate::config::atomic::sync_parent_dir_after_atomic_replace(&path)?;
        }
        paths.push(path);
    }
    Ok(paths)
}

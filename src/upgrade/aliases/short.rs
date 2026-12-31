//! Optional entry. Unlike cutex, a pre-existing short command is never adopted,
//! even if its destination happens to be the correct program.
use super::*;

fn entry(scope: &Scope) -> PathBuf {
    scope
        .bin
        .join(command_name(std::env::consts::EXE_EXTENSION))
}

fn command_name(extension: &str) -> PathBuf {
    Path::new(SHORT_COMMAND).with_extension(extension)
}

#[test]
fn derives_platform_specific_optional_filename() {
    assert_eq!(command_name(""), Path::new(SHORT_COMMAND));
    assert_eq!(
        command_name("exe"),
        PathBuf::from(format!("{SHORT_COMMAND}.exe"))
    );
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
pub(super) enum Before {
    Occupied,
    Free,
    Owned(usize),
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct Marker {
    base: Id,
    bin: Id,
    file: Id,
    pending: Option<uuid::Uuid>,
    primary: usize,
    #[cfg(unix)]
    changed: [i64; 2],
}

#[cfg(target_os = "linux")]
impl Marker {
    fn observe(mut self, current: &Self) -> Self {
        self.base = self.base.observed(current.base);
        self.bin = self.bin.observed(current.bin);
        self.file = self.file.observed(current.file);
        self
    }
}

fn marker(scope: &Scope) -> PathBuf {
    scope.layout.upgrade_dir().join("aliases-short.json")
}

#[cfg(unix)]
pub(super) fn check_marker(scope: &Scope) -> Result<()> {
    if directory(&scope.layout.upgrade_dir())? {
        read::<Marker>(&marker(scope))?;
    }
    Ok(())
}

fn stamp(scope: &Scope, path: &Path, primary: usize) -> Result<Marker> {
    let m = fs::symlink_metadata(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let command = COMMANDS
            .get(primary)
            .context("invalid short command selector")?;
        let target = scope.layout.current_link().join(command);
        // SAFETY: geteuid takes no arguments.
        ensure!(
            m.is_symlink()
                && m.uid() == unsafe { libc::geteuid() }
                && fs::read_link(path)?.as_os_str() == target.as_os_str(),
            "short command changed"
        );
    }
    #[cfg(windows)]
    ensure!(m.is_file() && regular(&m), "short command changed");
    Ok(Marker {
        base: platform::id(&scope.layout.base)?,
        bin: platform::id(&scope.bin)?,
        #[cfg(unix)]
        file: platform::stamp(path, &m)?,
        #[cfg(windows)]
        file: platform::id(path)?,
        pending: None,
        primary,
        #[cfg(unix)]
        changed: {
            use std::os::unix::fs::MetadataExt;
            [m.ctime(), m.ctime_nsec()]
        },
    })
}

fn owned(scope: &Scope) -> Result<Option<Marker>> {
    if !scope.check_bin()? || !directory(&scope.layout.upgrade_dir())? {
        return Ok(None);
    }
    let Some(m) = read::<Marker>(&marker(scope))? else {
        return Ok(None);
    };
    let Ok(observed) = stamp(scope, &entry(scope), m.primary) else {
        return Ok(None);
    };
    #[cfg(target_os = "linux")]
    let m = {
        let m = m.observe(&observed);
        if observed.base != m.base || observed.bin != m.bin || observed.file != m.file {
            eprintln!("tethys-une-core: {SHORT_COMMAND}: {}", linux::HINT);
            return Ok(None);
        }
        m
    };
    Ok((m.primary < 2
        && (observed == m
            || (m.pending.is_some()
                && observed.bin == m.bin
                && observed.base == m.base
                && observed.file == m.file)))
        .then_some(m))
}

// Persist the identity before exposing a command. If interrupted after
// linking, the inode still proves ownership even though link count and ctime
// changed. A pre-existing command of the same spelling is never enough.
fn staging(scope: &Scope, token: uuid::Uuid) -> PathBuf {
    scope.bin.join(format!(".cli-{token}.pending"))
}

fn recover(scope: &Scope) -> Result<()> {
    let Some(m) = read::<Marker>(&marker(scope))? else {
        return Ok(());
    };
    let Some(token) = m.pending else {
        return Ok(());
    };
    let stage = staging(scope, token);
    #[cfg(target_os = "linux")]
    let m = {
        let mut m = m;
        ensure!(scope.check_bin()?, "short command directory missing");
        m.base = m.base.observed(platform::id(&scope.layout.base)?);
        m.bin = m.bin.observed(platform::id(&scope.bin)?);
        ensure!(id_matches(scope, &m)?, "{}", linux::HINT);
        if metadata(&stage)?.is_some() {
            m.file = m.file.observed(stamp(scope, &stage, m.primary)?.file);
        }
        m
    };
    ensure!(id_matches(scope, &m)?, "short command directory changed");
    if metadata(&stage)?.is_some() {
        ensure!(
            stamp(scope, &stage, m.primary)?.file == m.file,
            "short command staging file changed"
        );
        fs::remove_file(&stage)?;
        crate::config::atomic::sync_parent_dir_after_atomic_replace(&stage)?;
    }
    if owned(scope)?.is_some() {
        save(&marker(scope), &stamp(scope, &entry(scope), m.primary)?)?;
    } else {
        fs::remove_file(marker(scope))?;
    }
    Ok(())
}

fn id_matches(scope: &Scope, m: &Marker) -> Result<bool> {
    Ok(platform::id(&scope.layout.base)? == m.base && platform::id(&scope.bin)? == m.bin)
}

fn occupied(scope: &Scope) -> bool {
    scope.occupied(COMMANDS.len())
}

pub(super) fn snapshot(scope: &Scope) -> Result<Before> {
    if let Some(m) = owned(scope)? {
        return Ok(Before::Owned(m.primary));
    }
    if occupied(scope) || !matches!(metadata(&entry(scope)), Ok(None)) {
        return Ok(Before::Occupied);
    }
    Ok(Before::Free)
}

pub(super) fn installed(scope: &Scope) -> Result<bool> {
    if owned(scope)?.is_none() {
        return Ok(false);
    }
    let name = COMMANDS[scope.primary()?];
    let dir = if cfg!(windows) {
        scope.bin.clone()
    } else {
        scope.layout.current_link()
    };
    Ok(same_file::is_same_file(entry(scope), dir.join(name))?)
}

pub(super) fn uninstall(scope: &Scope, remove: bool) -> Result<Option<PathBuf>> {
    if remove && scope.check_bin()? && directory(&scope.layout.upgrade_dir())? {
        recover(scope)?;
    }
    let Some(previous) = owned(scope)? else {
        return Ok(None);
    };
    let path = entry(scope);
    if remove && owned(scope)?.as_ref() == Some(&previous) {
        fs::remove_file(&path)?;
        crate::config::atomic::sync_parent_dir_after_atomic_replace(&path)?;
        fs::remove_file(marker(scope))?;
    }
    Ok(Some(path))
}

fn report_conflict() {
    report_skip(COMMANDS.len(), OCCUPIED);
}

pub(super) fn change(scope: &Scope, receipt: &Receipt, restore: bool) -> Result<()> {
    let before = &receipt.short;
    if matches!(before, Before::Occupied) {
        if !restore {
            report_skip(COMMANDS.len(), receipt.entries.skip_code());
        }
        return Ok(());
    }
    if !scope.check_bin()? {
        return Ok(());
    }
    recover(scope)?;
    let current = owned(scope)?;
    let primary = if restore {
        match before {
            Before::Owned(i) => Some(*i),
            _ => None,
        }
    } else if current.is_none() && occupied(scope) {
        // A collision vetoes creating a new entry, including one lost since
        // the snapshot. An existing verified link still follows the selector.
        report_conflict();
        return Ok(());
    } else {
        Some(scope.primary()?)
    };
    if let Some(m) = current {
        if Some(m.primary) == primary && installed(scope)? {
            return Ok(());
        }
        if uninstall(scope, true)?.is_none() {
            report_conflict();
            return Ok(());
        }
    }
    let Some(i) = primary else { return Ok(()) };
    let path = entry(scope);
    let command = COMMANDS.get(i).context("invalid short command selector")?;
    if !matches!(metadata(&path), Ok(None)) {
        report_conflict();
        return Ok(());
    }
    let token = uuid::Uuid::new_v4();
    let stage = staging(scope, token);
    #[cfg(unix)]
    std::os::unix::fs::symlink(scope.layout.current_link().join(command), &stage)?;
    #[cfg(windows)]
    fs::hard_link(scope.bin.join(command), &stage)?;
    let mut intent = stamp(scope, &stage, i)?;
    intent.pending = Some(token);
    save(&marker(scope), &intent)?;
    let created = fs::hard_link(&stage, &path);
    recover(scope)?;
    match created {
        Ok(()) => ensure!(installed(scope)?, "short command verification failed"),
        Err(e) if e.kind() == ErrorKind::AlreadyExists => report_conflict(),
        Err(e) => return Err(e.into()),
    }
    Ok(())
}

#[cfg(all(test, unix))]
#[test]
fn recover_linked_short_command_with_unfinished_marker() -> Result<()> {
    let f = super::tests::Fixture::new()?;
    f.switch(0)?;
    let scope = f.scope()?;
    fs::create_dir_all(&scope.bin)?;
    let token = uuid::Uuid::new_v4();
    let tmp = staging(&scope, token);
    let program = scope.layout.current_link().join(COMMANDS[0]);
    std::os::unix::fs::symlink(&program, scope.bin.join(COMMANDS[0]))?;
    std::os::unix::fs::symlink(&program, &tmp)?;
    let mut intent = stamp(&scope, &tmp, 0)?;
    intent.pending = Some(token);
    save(&marker(&scope), &intent)?;
    fs::hard_link(&tmp, entry(&scope))?;
    recover(&scope)?;
    recover(&scope)?;
    assert!(!tmp.exists() && installed(&scope)?);
    uninstall(&scope, true)?;
    assert!(!entry(&scope).exists());
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn short_command_pending_link_recovers_after_remount() -> Result<()> {
    use crate::config::identity::with_device;
    let f = super::tests::Fixture::new()?;
    f.switch(0)?;
    let scope = f.scope()?;
    fs::create_dir_all(&scope.bin)?;
    let token = uuid::Uuid::new_v4();
    let tmp = staging(&scope, token);
    with_device(1, || -> Result<()> {
        std::os::unix::fs::symlink(scope.layout.current_link().join(COMMANDS[0]), &tmp)?;
        let mut intent = stamp(&scope, &tmp, 0)?;
        intent.pending = Some(token);
        save(&marker(&scope), &intent)?;
        fs::hard_link(&tmp, entry(&scope))?;
        Ok(())
    })?;
    with_device(2, || -> Result<()> {
        recover(&scope)?;
        assert!(metadata(&tmp)?.is_none());
        assert!(installed(&scope)?);
        Ok(())
    })
}

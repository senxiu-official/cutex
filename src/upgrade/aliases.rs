//! CLI entry points of a verified, default public installation.
//!
//! The caller owns the identity and operation locks, validates the installation
//! and signed program pair, and switches the selector. These entry points are
//! never used to find a service, to choose an instance or to launch a runner.
//! snapshot precedes the switch, apply follows it, rollback follows restoration
//! of the original selector. A run key can only address a local receipt.
use super::layout::{self, Layout};
use super::manifest::sha256_hex;
use crate::store::upgrade::{receipt, ALIAS_BYTES};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::fs;
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};

#[cfg(target_os = "linux")]
mod linux;
#[cfg(any(windows, test))]
mod path_delta;
#[cfg(unix)]
#[path = "aliases/unix.rs"]
mod platform;
#[cfg(windows)]
#[path = "aliases/windows.rs"]
mod platform;
mod short;
#[cfg(test)]
mod tests;

/// Optional on every platform. Never claim an existing command of this name.
pub const SHORT_COMMAND: &str = "tethys1";

const COMMANDS: [&str; 2] = if cfg!(windows) {
    ["cutex.exe", "tethys-une-core.exe"]
} else {
    ["cutex", "tethys-une-core"]
};

#[cfg(target_os = "linux")]
type Id = linux::Stamp;
#[cfg(not(target_os = "linux"))]
type Id = [u64; 2];

fn metadata(path: &Path) -> Result<Option<fs::Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(m) => Ok(Some(m)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e).with_context(|| format!("inspect {}", path.display())),
    }
}

fn regular(m: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if m.file_attributes() & 0x400 != 0 {
            return false;
        }
    }
    !m.is_symlink()
}

fn directory(path: &Path) -> Result<bool> {
    let Some(m) = metadata(path)? else {
        return Ok(false);
    };
    ensure!(
        m.is_dir() && regular(&m),
        "expected non-link directory: {}",
        path.display()
    );
    #[cfg(unix)]
    ensure!(
        crate::config::identity::private_write_path_ok(path, &m),
        "unsafe owner or write access on {}",
        path.display()
    );
    Ok(true)
}

#[cfg(unix)]
pub(super) fn optional_bin_available(home: &Path) -> Result<bool> {
    use std::os::unix::fs::MetadataExt;
    let local = home.join(".local");
    let bin = local.join("bin");
    for path in [&local, &bin] {
        let Some(m) = metadata(path)? else {
            break;
        };
        // A user-managed bin (e.g. Stow) is outside our authority. Inspect
        // only the link itself. Its parent may also contain the installation.
        if path == &bin && m.is_symlink() {
            // SAFETY: the uid queries take no arguments.
            let uid = unsafe { libc::geteuid() };
            ensure!(
                uid == unsafe { libc::getuid() } && m.uid() == uid,
                "unsafe owner on {}",
                path.display()
            );
            report_notice(
                SKIP_SYMLINK,
                format_args!("skipped optional CLI entries ({} is a symlink)", path.display()),
            );
            return Ok(false);
        }
        ensure!(
            m.is_dir() && regular(&m),
            "expected non-link directory: {}",
            path.display()
        );
        // For real directories only a failed private-group proof is optional.
        let proven = crate::config::identity::private_write_path_ok(path, &m);
        #[cfg(test)]
        let proven = proven && !(m.mode() & 0o020 != 0 && tests::DENY_GROUP.get());
        if !proven {
            // SAFETY: the uid queries take no arguments.
            let uid = unsafe { libc::geteuid() };
            ensure!(
                uid == unsafe { libc::getuid() } && m.uid() == uid && m.mode() & 0o022 == 0o020,
                "unsafe owner or write access on {}",
                path.display()
            );
            report_notice(
                SKIP_GROUP_UNVERIFIED,
                format_args!(
                    "skipped optional CLI entries (cannot verify private group write access on {})",
                    path.display()
                ),
            );
            return Ok(false);
        }
    }
    Ok(true)
}

fn read<T: serde::de::DeserializeOwned>(path: &Path) -> Result<Option<T>> {
    let Some(m) = metadata(path)? else {
        return Ok(None);
    };
    ensure!(
        m.is_file() && regular(&m) && m.len() <= ALIAS_BYTES as u64,
        "invalid CLI receipt"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        // SAFETY: geteuid has no arguments or preconditions.
        ensure!(
            m.uid() == unsafe { libc::geteuid() } && m.mode() & 0o077 == 0 && m.nlink() == 1,
            "unsafe CLI receipt"
        );
    }
    Ok(Some(
        receipt(path, ALIAS_BYTES).context("invalid CLI receipt")?,
    ))
}

fn save<T: Serialize + serde::de::DeserializeOwned + PartialEq>(
    path: &Path,
    value: &T,
) -> Result<()> {
    crate::config::atomic::write_private_pretty_json_atomic(path, value, "CLI entry receipt")?;
    ensure!(
        read::<T>(path)?.as_ref() == Some(value),
        "CLI receipt readback failed"
    );
    Ok(())
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Receipt {
    version: u8,
    key: String,
    base: Id,
    home: Id,
    entries: platform::Entries,
    short: short::Before,
}

struct Scope<'a> {
    layout: &'a Layout,
    home: PathBuf,
    bin: PathBuf,
    search: Vec<PathBuf>,
    // None means no usable login PATH evidence. Veto every new name.
    denied: Option<u8>,
    #[cfg(windows)]
    user_search: Vec<PathBuf>,
}

impl<'a> Scope<'a> {
    fn current(layout: &'a Layout) -> Result<Self> {
        #[cfg(test)]
        if let Some(home) = TEST_HOME.with(|v| v.borrow().clone()) {
            let mut s = Self::new(layout, &home)?;
            s.search = vec![s.bin.clone()];
            return Ok(s);
        }
        let home = crate::config::paths::home_dir()
            .context("cannot determine user home for CLI entries")?;
        Self::new(layout, &home)
    }

    fn new(layout: &'a Layout, home: &Path) -> Result<Self> {
        for path in [home, &layout.base] {
            ensure!(
                path.is_absolute()
                    && path.parent().is_some()
                    && !path.components().any(|c| matches!(c, Component::ParentDir)),
                "invalid CLI root"
            );
        }
        #[cfg(windows)]
        let home = &layout::windows::default_parent(home)?;
        ensure!(directory(home)?, "missing user home");
        directory(&layout.base)?;
        let bin = if cfg!(windows) {
            layout.bin_dir()
        } else {
            home.join(".local/bin")
        };
        let search: Vec<PathBuf> = std::env::var_os("PATH")
            .map(|s| std::env::split_paths(&s).collect())
            .unwrap_or_default();
        Ok(Self {
            layout,
            home: home.to_owned(),
            bin,
            search,
            denied: Some(0),
            #[cfg(windows)]
            user_search: platform::search(home)?,
        })
    }

    // Only the Unix login directory is optional. Windows bin also contains
    // the supervisor. Keep check_bin strict at every actual write boundary.
    #[cfg(unix)]
    fn allow_entries(&self) -> Result<bool> {
        optional_bin_available(&self.home)
    }

    fn check_bin(&self) -> Result<bool> {
        #[cfg(unix)]
        if !directory(&self.home.join(".local"))? {
            return Ok(false);
        }
        directory(&self.bin)
    }

    // Callers have already verified the release and its integrity. Re-read the
    // selector here as a separate check, never run a PATH discovery result.
    fn primary(&self) -> Result<usize> {
        let meta = fs::symlink_metadata(self.layout.install_record_path())?;
        ensure!(
            regular(&meta) && meta.is_file(),
            "not a regular install record"
        );
        let record = self.layout.read_install()?;
        layout::ensure_label(&record.active_release, "active release")?;
        let release = self.layout.release_dir(&record.active_release);
        ensure!(
            directory(&self.layout.releases_dir())? && directory(&release)?,
            "missing active release"
        );
        #[cfg(unix)]
        {
            let target = fs::read_link(self.layout.current_link())?;
            ensure!(
                self.layout.base.join(target) == release,
                "unexpected current selector"
            );
        }
        let mut primary = None;
        for (i, name) in COMMANDS.iter().enumerate() {
            if let Some(m) = metadata(&release.join(name))? {
                ensure!(
                    regular(&m) && m.is_file() && primary.is_none(),
                    "ambiguous CLI release"
                );
                #[cfg(unix)]
                {
                    use std::os::unix::fs::MetadataExt;
                    ensure!(m.mode() & 0o111 != 0, "CLI target is not executable");
                }
                primary = Some(i);
            }
        }
        let i = primary.context("active release has no CLI executable")?;
        #[cfg(windows)]
        platform::verify_primary(self, &release, i)?;
        Ok(i)
    }

    // A collision only vetoes creating that public command. An existing
    // verified entry still follows the selector, without changing PATH order.
    fn occupied(&self, index: usize) -> bool {
        if self.denied.is_none_or(|mask| mask & (1 << index) != 0) {
            return true;
        }
        let name = COMMANDS.get(index).copied().unwrap_or(SHORT_COMMAND);
        let dirs = self.search.iter();
        #[cfg(windows)]
        let dirs = dirs.chain(&self.user_search);
        // These common login-only directories can be missing from a user
        // manager's environment. Do not execute shell profiles to find them.
        #[cfg(target_os = "linux")]
        let login = [self.home.join("bin"), self.home.join(".cargo/bin")];
        #[cfg(target_os = "linux")]
        let dirs = dirs.chain(&login);
        let occupied = dirs.chain([&self.bin]).any(|dir| {
            let own = dir == &self.bin || same_file::is_same_file(dir, &self.bin).unwrap_or(false);
            if dir == &self.layout.current_link() && index < COMMANDS.len() {
                return false;
            }
            platform::EXTENSIONS.iter().any(|&ext| {
                if own && ext == std::env::consts::EXE_EXTENSION {
                    return false;
                }
                !matches!(metadata(&dir.join(name).with_extension(ext)), Ok(None))
            })
        });
        occupied
    }

    fn capture_cli_entries(&self) -> Result<(platform::Entries, short::Before)> {
        #[cfg(unix)]
        if !self.allow_entries()? {
            return Ok((platform::deferred(self)?, short::Before::Occupied));
        }
        Ok((platform::snapshot(self)?, short::snapshot(self)?))
    }

    fn receipt(&self, run_id: &str, create: bool) -> Result<(PathBuf, Receipt)> {
        ensure!(!run_id.is_empty(), "empty CLI operation id");
        let key = sha256_hex(run_id.as_bytes());
        let base = platform::id(&self.layout.base)?;
        let home = platform::id(&self.home)?;
        let dir = self.layout.upgrade_dir();
        directory(&dir)?;
        let path = dir.join(format!("aliases-{key}.json"));
        let receipt = if let Some(r) = read::<Receipt>(&path)? {
            #[cfg(target_os = "linux")]
            let r = linux::receipt(r, base, home)?;
            ensure!(
                r.version == 1 && r.key == key && r.base == base && r.home == home,
                "CLI receipt does not match this operation, installation or home"
            );
            r
        } else {
            ensure!(create, "missing CLI snapshot");
            let (entries, short) = self.capture_cli_entries()?;
            let r = Receipt {
                version: 1,
                key,
                base,
                home,
                entries,
                short,
            };
            #[cfg(unix)]
            if !directory(&dir)? {
                use std::os::unix::fs::DirBuilderExt;
                fs::DirBuilder::new().mode(0o700).create(&dir)?;
                crate::config::atomic::sync_parent_dir_after_atomic_replace(&dir)?;
            }
            save(&path, &r)?;
            r
        };
        Ok((path, receipt))
    }

    fn change(&self, run_id: &str, restore: bool) -> Result<()> {
        let (path, mut r) = self.receipt(run_id, false)?;
        #[cfg(unix)]
        if !self.allow_entries()? || r.entries.deferred {
            if r.entries.defer(self, restore)? {
                save(&path, &r)?;
            }
            return Ok(());
        }
        #[cfg(target_os = "linux")]
        r.entries.observe(self)?;
        #[cfg(windows)]
        self.check_bin()?;
        if !restore {
            platform::prepare(self, &mut r.entries)?;
            save(&path, &r)?;
            platform::bind(self, &mut r.entries)?;
            save(&path, &r)?;
        }
        platform::change(self, &mut r.entries, restore)?;
        short::change(self, &r, restore)?;
        if !restore {
            #[cfg(windows)]
            platform::publish_path(self, &mut r.entries)?;
            save(&path, &r)?;
            self.verify()?;
        }
        Ok(())
    }

    #[cfg(unix)]
    fn verify_optional_directory(&self) -> Result<bool> {
        if !self.allow_entries()? {
            self.primary()?;
            platform::check_markers(self)?;
            return Ok(false);
        }
        Ok(true)
    }

    fn verify(&self) -> Result<bool> {
        #[cfg(unix)]
        if !self.verify_optional_directory()? {
            return Ok(false);
        }
        #[cfg(windows)]
        self.check_bin()?;
        platform::verify(self)?;
        Ok(true)
    }
}

/// Read-only. Safe before creating the installation.
pub fn preflight(layout: &Layout) -> Result<()> {
    Scope::current(layout)?.capture_cli_entries().map(drop)
}

pub fn snapshot(layout: &Layout, run_id: &str) -> Result<()> {
    Scope::current(layout)?.receipt(run_id, true).map(drop)
}

// Carry only a veto mask or an unavailable marker into the detached service.
// Never use the shell's search path for the runner or send it to systemd.
#[cfg(target_os = "linux")]
pub(super) const RUNNER_SKIP: &str = "TETHYS_UNE_RUNNER_SKIP_ALIASES";
#[cfg(target_os = "linux")]
const SKIP_ALL: u8 = 0b111;

#[cfg(target_os = "linux")]
fn vetoes(scope: &Scope) -> u8 {
    if !scope.allow_entries().unwrap_or(false) {
        return SKIP_ALL;
    }
    (0..=COMMANDS.len()).fold(0, |mask, i| mask | (u8::from(scope.occupied(i)) << i))
}

#[cfg(target_os = "linux")]
pub(super) fn runner_skip(layout: &Layout) -> String {
    // A service caller cannot attest to the interactive login PATH.
    if std::env::var_os("INVOCATION_ID").is_some() {
        return runner_hint(None);
    }
    runner_hint(Scope::current(layout).ok().as_ref())
}

#[cfg(target_os = "linux")]
fn runner_hint(caller: Option<&Scope>) -> String {
    // Older runners also veto all names for any non-numeric value. Keep
    // numeric 7 for a caller that actually observed three vetoes.
    caller
        .filter(|s| s.search.iter().any(|dir| !dir.as_os_str().is_empty()))
        .map(|s| vetoes(s).to_string())
        .unwrap_or_else(|| "unavailable".to_owned())
}

#[cfg(target_os = "linux")]
fn parse_vetoes(value: Option<&str>) -> Option<u8> {
    value
        .and_then(|s| s.parse().ok())
        .filter(|mask| *mask <= SKIP_ALL)
}

pub(super) fn snapshot_for_runner(layout: &Layout, run_id: &str) -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        let mut scope = Scope::current(layout)?;
        scope.denied = parse_vetoes(std::env::var(RUNNER_SKIP).ok().as_deref());
        scope.receipt(run_id, true).map(drop)
    }
    #[cfg(not(target_os = "linux"))]
    snapshot(layout, run_id)
}

// Stable stderr codes for upgrade kits. See tools/release-kit/cli-notices.md.
const OCCUPIED: &str = "alias-skip-occupied";
const LOGIN_PATH_UNAVAILABLE: &str = "alias-skip-login-path-unavailable";
#[cfg(any(unix, test))]
const SKIP_SYMLINK: &str = "alias-skip-symlink";
#[cfg(any(unix, test))]
const SKIP_GROUP_UNVERIFIED: &str = "alias-skip-group-unverified";
#[cfg(any(unix, test))]
const KEEP_MANAGED: &str = "alias-keep-managed";
#[cfg(any(windows, test))]
const PATH_SKIP_UNCLAIMED: &str = "path-skip-unclaimed";
#[cfg(any(windows, test))]
const PATH_SKIP_CHANGED: &str = "path-skip-changed";

fn cli_notice(code: &str, detail: impl std::fmt::Display) -> String {
    format!("tethys-une-core: [{code}] {detail}")
}

fn report_notice(code: &str, detail: impl std::fmt::Display) {
    eprintln!("{}", cli_notice(code, detail));
}

impl platform::Entries {
    fn skip_code(&self) -> &'static str {
        #[cfg(target_os = "linux")]
        if self.login_path_unavailable {
            return LOGIN_PATH_UNAVAILABLE;
        }
        OCCUPIED
    }
}

fn alias_skip_message(i: usize, code: &str) -> String {
    let name = COMMANDS.get(i).copied().unwrap_or(SHORT_COMMAND);
    let reason = match code {
        OCCUPIED => "occupied",
        LOGIN_PATH_UNAVAILABLE => "login PATH unavailable",
        _ => "unknown reason",
    };
    cli_notice(code, format_args!("skipped {name} ({reason})"))
}

fn report_skip(i: usize, code: &str) {
    eprintln!("{}", alias_skip_message(i, code));
}

#[test]
fn skip_notices_keep_stable_codes_and_unknown_reasons_visible() {
    for (code, expected) in [
        (OCCUPIED, "alias-skip-occupied"),
        (LOGIN_PATH_UNAVAILABLE, "alias-skip-login-path-unavailable"),
        (SKIP_SYMLINK, "alias-skip-symlink"),
        (SKIP_GROUP_UNVERIFIED, "alias-skip-group-unverified"),
        (KEEP_MANAGED, "alias-keep-managed"),
        (PATH_SKIP_UNCLAIMED, "path-skip-unclaimed"),
        (PATH_SKIP_CHANGED, "path-skip-changed"),
    ] {
        assert_eq!(
            cli_notice(code, "detail"),
            format!("tethys-une-core: [{expected}] detail")
        );
    }
    for (code, reason) in [
        (OCCUPIED, "occupied"),
        (LOGIN_PATH_UNAVAILABLE, "login PATH unavailable"),
        ("alias-skip-future", "unknown reason"),
    ] {
        assert_eq!(
            alias_skip_message(COMMANDS.len(), code),
            format!("tethys-une-core: [{code}] skipped tethys1 ({reason})")
        );
    }
}

pub fn apply(layout: &Layout, run_id: &str) -> Result<()> {
    Scope::current(layout)?.change(run_id, false)
}

/// The caller has verified the active pair. The Windows task still names
/// cutex.exe, even when the installation record already names the new main.
#[cfg(windows)]
pub(super) fn supervisor_matches(layout: &Layout, release: &str) -> Result<bool> {
    let pair = super::program_pair::ProgramPair::for_release(release)?;
    let bin = layout.bin_dir();
    let command = bin.join(layout::CUTEX_EXE);
    if !metadata(&command)?.is_some_and(|m| m.is_file() && regular(&m)) {
        return Ok(false);
    }
    Ok(platform::id(&command)? == platform::id(&bin.join(pair.main_name()))?)
}

pub(super) fn verify_rollback_receipt(layout: &Layout, run_id: &str, swapping: bool) -> Result<()> {
    let scope = Scope::current(layout)?;
    let (_, receipt) = scope.receipt(run_id, false)?;
    #[cfg(unix)]
    {
        // The swap may have committed before CLI publication. A deferred
        // receipt never authorizes inspecting or changing optional entries.
        if !scope.allow_entries()? || receipt.entries.deferred {
            scope.primary()?;
            return platform::check_markers(&scope);
        }
        if swapping {
            #[cfg(target_os = "linux")]
            let receipt = {
                let mut receipt = receipt;
                receipt.entries.observe(&scope)?;
                receipt
            };
            if platform::verify_unpublished(&scope, &receipt.entries)? {
                return Ok(());
            }
        }
    }
    #[cfg(windows)]
    let _ = (swapping, receipt);
    scope.verify().map(drop)
}

pub fn rollback(layout: &Layout, run_id: &str) -> Result<()> {
    Scope::current(layout)?.change(run_id, true)
}

pub fn verify(layout: &Layout) -> Result<()> {
    Scope::current(layout)?.verify().map(drop)
}

/// A fresh shell may be needed. Do not edit a shell profile or process PATH.
pub fn on_current_path(layout: &Layout) -> Result<bool> {
    let scope = Scope::current(layout)?;
    if !scope.verify()? {
        return Ok(false);
    }
    let primary = COMMANDS[scope.primary()?];
    let dir = if cfg!(windows) {
        scope.bin.clone()
    } else {
        layout.current_link()
    };
    if !same_file::is_same_file(scope.bin.join(COMMANDS[1]), dir.join(primary)).unwrap_or(false) {
        return Ok(false);
    }
    Ok(scope
        .search
        .iter()
        .any(|dir| same_file::is_same_file(dir, &scope.bin).unwrap_or(false)))
}

/// Display only. These are never recursive deletion targets.
pub fn uninstall_preview(layout: &Layout, user_home: &Path) -> Result<Vec<PathBuf>> {
    let scope = Scope::new(layout, user_home)?;
    #[cfg(unix)]
    if !scope.verify_optional_directory()? {
        return Ok(vec![]);
    }
    let mut items = platform::uninstall(&scope, false)?;
    items.extend(short::uninstall(&scope, false)?);
    Ok(items)
}

pub fn uninstall(layout: &Layout, user_home: &Path) -> Result<()> {
    let scope = Scope::new(layout, user_home)?;
    #[cfg(unix)]
    if !scope.verify_optional_directory()? {
        return Ok(());
    }
    platform::uninstall(&scope, true)?;
    short::uninstall(&scope, true).map(drop)
}

/// The short command is optional. Only report an entry we installed ourselves.
pub fn short_installed(layout: &Layout) -> Result<bool> {
    let scope = Scope::current(layout)?;
    #[cfg(unix)]
    if !scope.verify_optional_directory()? {
        return Ok(false);
    }
    short::installed(&scope)
}

#[cfg(test)]
thread_local! {
    static TEST_HOME: std::cell::RefCell<Option<PathBuf>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn with_test_home<T>(home: &Path, f: impl FnOnce() -> T) -> T {
    struct Restore(Option<PathBuf>);
    impl Drop for Restore {
        fn drop(&mut self) {
            TEST_HOME.with(|v| v.replace(self.0.take()));
        }
    }
    let _restore = Restore(TEST_HOME.with(|v| v.replace(Some(home.to_owned()))));
    f()
}

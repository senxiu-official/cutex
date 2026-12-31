//! New-install layout (cutex-desktop backend-auto-update RFC §4.1):
//!
//! ```text
//! <base>/                    Linux $XDG_DATA_HOME/cutex (~/.local/share/cutex)
//!                            Windows %LOCALAPPDATA%\cutex
//!   install.json             InstallRecord (written by `cutex service install`)
//!   releases/<release>/      cutex[.exe], cutex-mcp[.exe], manifest.json(+.minisig);
//!                            immutable: pinned agents' bundles point into it
//!   natives/<version>/       codex, codex-app-server, codex-code-mode-host, schema
//!   runtimes/claude-rN/      (P1: not installed by cutex yet)
//!   current -> releases/<r>  Linux: symlink, swapped atomically
//!   bin/cutex.exe            Windows: fixed path, rename swap (RFC §10.10)
//!   staging/<id>/            downloads and unpacking
//!   upgrade/                 settings.json, state.json, history.jsonl, runs/<id>/
//!   run/                     supervisor status / control (Windows)
//! ~/.cutex/                  state, layout unchanged
//! ```
//!
//! Only a base with `install.json` is a managed install. Upgrades refuse to
//! act on anything else, so the owner's manually deployed hosts (P3) are
//! never touched by this code.

use std::path::{Path, PathBuf};

use super::program_pair::ProgramPair;
use crate::config::identity::{Intent, Request, Root};
use anyhow::{bail, ensure, Context};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[cfg(windows)]
pub(super) mod windows;

pub const INSTALL_BASE_ENV: &str = "CUTEX_INSTALL_BASE";
pub const INSTALL_RECORD_FILE: &str = "install.json";
pub const INSTALL_SCHEMA: &str = "cutex/install/v1";

pub const CUTEX_EXE: &str = if cfg!(windows) { "cutex.exe" } else { "cutex" };
pub const FACADE_EXE: &str = if cfg!(windows) {
    "cutex-mcp.exe"
} else {
    "cutex-mcp"
};

/// What `cutex service install` recorded. Unknown fields are kept on
/// rewrite (`extra`), so an older binary never drops a newer one's fields.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstallRecord {
    pub schema: String,
    /// `linux` | `windows`.
    pub os: String,
    /// `systemd` | `cutex-supervisor`.
    pub service_manager: String,
    /// `release` | `main`.
    pub channel: String,
    pub created_at: String,
    /// The release the services run (Linux: also `current`).
    pub active_release: String,
    /// The release that ran before the last swap (rollback target).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_release: Option<String>,
    /// systemd unit directory used at install (Linux).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit_dir: Option<String>,
    /// Task Scheduler task name (Windows).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_name: Option<String>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Layout {
    pub base: PathBuf,
}

/// A release / native version / run label usable as one path component.
pub fn valid_label(label: &str) -> bool {
    !label.is_empty()
        && label.len() <= 64
        && label != "."
        && label != ".."
        && label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

pub fn ensure_label(label: &str, what: &str) -> anyhow::Result<()> {
    ensure!(
        valid_label(label),
        "invalid {what} `{label}` (expected [A-Za-z0-9._-], at most 64 chars)"
    );
    Ok(())
}

/// Both names are candidates for a single install. A custom base is never
/// selected by falling back from a malformed or unavailable explicit value.
pub(crate) fn candidate_base(
    request: &Request,
    registered: Option<&Root>,
) -> anyhow::Result<PathBuf> {
    let custom = request.install_base();
    let user = &request.user_home;
    let test = cfg!(test) || crate::config::env::var_os("CUTEX_TEST_PRIVATE_HOME").is_some();
    let parent = if cfg!(windows) {
        if test {
            user.join("AppData/Local")
        } else {
            std::env::var_os("LOCALAPPDATA")
                .map(PathBuf::from)
                .context("LOCALAPPDATA unavailable")?
        }
    } else {
        (!test)
            .then(|| std::env::var_os("XDG_DATA_HOME"))
            .flatten()
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
            .unwrap_or_else(|| user.join(".local/share"))
    };
    // Resolve only the OS defaults. Neither an explicit base nor a stored
    // installation path is allowed to borrow this authority.
    #[cfg(windows)]
    let parent = windows::application_data(user, &parent, custom.as_deref())?;
    if !parent.starts_with(user) {
        ensure!(
            checked_directory(&parent)?,
            "external application data directory unavailable"
        );
    }
    let current = parent.join("tethys-une-core");
    let legacy = parent.join("cutex");
    if let Some(path) = custom.as_ref() {
        ensure!(
            !user.starts_with(path)
                && ![
                    ".cutex",
                    ".tethys-une",
                    ".tethys-une-registry",
                    ".cutex-uninstall"
                ]
                .iter()
                .any(|n| {
                    let protected = user.join(n);
                    path.starts_with(&protected) || protected.starts_with(path)
                }),
            "protected installation path"
        );
    }
    let mut chosen = custom.or_else(|| registered.map(|r| r.path.clone()));
    if let Some(path) = &chosen {
        checked_directory(path)?;
    }
    for path in [&current, &legacy] {
        if checked_directory(path)? {
            if let Some(selected) = &chosen {
                ensure!(
                    crate::config::identity::same_root(selected, path)?,
                    "multiple installation candidates"
                );
            } else {
                chosen = Some(path.clone());
            }
        }
    }
    let path = chosen.unwrap_or(current);
    if let Some(root) = registered {
        ensure!(
            Root::open(&path)?.same_object(root),
            "registered install unavailable or changed{}", crate::config::identity::DEVICE_HINT
        );
    }
    Ok(path)
}

pub(crate) fn linked(meta: &std::fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        meta.file_attributes() & 0x400 != 0
    }
    #[cfg(not(windows))]
    meta.is_symlink()
}

#[cfg(unix)]
fn verify_owner(path: &Path, meta: &std::fs::Metadata) -> anyhow::Result<()> {
    ensure!(
        crate::config::identity::private_write_path_ok(path, meta),
        "installation has an unsafe owner or permissions"
    );
    Ok(())
}

/// No directory in a managed installation path may redirect traversal.
pub(crate) fn checked_directory(path: &Path) -> anyhow::Result<bool> {
    ensure!(
        path.is_absolute()
            && path.parent().is_some()
            && !path
                .components()
                .any(|part| part == std::path::Component::ParentDir),
        "invalid install base"
    );
    crate::config::paths::ensure_not_real_state(path)?;
    let mut prefix = PathBuf::new();
    for part in path.components() {
        prefix.push(part);
        if !matches!(part, std::path::Component::Normal(_)) {
            continue;
        }
        match std::fs::symlink_metadata(&prefix) {
            Ok(m) => ensure!(
                m.is_dir() && !linked(&m),
                "invalid or redirected installation directory"
            ),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(e.into()),
        }
    }
    Ok(true)
}

pub fn default_base_checked() -> anyhow::Result<PathBuf> {
    let request = Request::current(Intent::Inspect)?;
    let (binding, pending) = super::identity::projection(&request.user_home)?;
    let install = binding
        .as_ref()
        .and_then(|b| b.install.as_ref())
        .or_else(|| pending.as_ref()?.binding.as_ref()?.install.as_ref());
    candidate_base(&request, install)
}

pub fn default_base() -> Option<PathBuf> {
    default_base_checked().ok()
}

impl Layout {
    pub fn at(base: impl Into<PathBuf>) -> Self {
        Self { base: base.into() }
    }

    /// The default base (managed or not).
    pub fn default_layout() -> Option<Self> {
        default_base().map(Self::at)
    }

    /// The managed install this process belongs to: `CUTEX_INSTALL_BASE`,
    /// else derived from the running executable (`<base>/releases/<r>/cutex`,
    /// `<base>/current/cutex`, `<base>/bin/cutex.exe`); only when its
    /// `install.json` exists. Never the platform default by itself: a
    /// hand-deployed binary (owner hosts) is unmanaged even when a managed
    /// install exists elsewhere on the machine.
    pub fn detect() -> Option<Self> {
        Self::detect_checked().ok().flatten()
    }

    pub fn detect_checked() -> anyhow::Result<Option<Self>> {
        Self::detect_inner(false)
    }

    /// Runtime inventory can also identify a running, receipt-bound private kit.
    /// Upgrade, uninstall and ownership checks keep requiring the normal selector.
    pub(crate) fn detect_runtime_checked() -> anyhow::Result<Option<Self>> {
        Self::detect_inner(true)
    }

    pub(crate) fn detect_runtime() -> Option<Self> {
        Self::detect_runtime_checked().ok().flatten()
    }

    fn detect_inner(runtime: bool) -> anyhow::Result<Option<Self>> {
        let request = Request::current(Intent::Inspect)?;
        let explicit = request.install_base();
        let exe = std::env::current_exe()?;
        let from_exe = explicit.is_none();
        let Some(layout) = explicit
            .map(Self::at)
            .or_else(|| Self::from_executable(&exe))
        else {
            return Ok(None);
        };
        if !checked_directory(&layout.base)? {
            return Ok(None);
        }
        match std::fs::symlink_metadata(layout.install_record_path()) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            result => {
                result?;
            }
        }
        let record = layout.verify_install_for(runtime.then_some(exe.as_path()))?;
        if from_exe {
            let pair = ProgramPair::for_release(&record.active_release)?;
            let main = layout.release_executable(&record.active_release);
            #[cfg(unix)]
            ensure!(
                std::fs::canonicalize(&exe)? == std::fs::canonicalize(main)?
                    || std::fs::canonicalize(&exe)?
                        == std::fs::canonicalize(
                            layout
                                .release_dir(&record.active_release)
                                .join(pair.facade_name())
                        )?,
                "executable is outside the active program pair"
            );
            #[cfg(windows)]
            {
                use crate::platform::private_fs::identity;
                let this = identity(&std::fs::File::open(&exe)?)?;
                let mut active = false;
                for dir in [layout.bin_dir(), layout.release_dir(&record.active_release)] {
                    for name in pair.names() {
                        active |= this == identity(&std::fs::File::open(dir.join(name))?)?;
                    }
                }
                ensure!(active, "executable is outside the active program pair");
                let _ = main;
            }
        }
        Ok(Some(layout))
    }

    pub fn verify_install(&self) -> anyhow::Result<InstallRecord> {
        self.verify_install_for(None)
    }

    fn verify_install_for(&self, runtime_exe: Option<&Path>) -> anyhow::Result<InstallRecord> {
        #[cfg(not(target_os = "linux"))]
        let _ = runtime_exe;
        ensure!(checked_directory(&self.base)?, "missing installation root");
        let record = self.read_install()?;
        ensure!(
            record.os == std::env::consts::OS,
            "install record belongs to another OS"
        );
        let pair = ProgramPair::for_release(&record.active_release)?;
        let dir = self.release_dir(&record.active_release);
        ensure!(checked_directory(&dir)?, "missing release directory");
        pair.verify(&dir)?;
        #[cfg(unix)]
        for path in [
            &self.base,
            &self.releases_dir(),
            &dir,
            &dir.join(pair.main_name()),
            &dir.join(pair.facade_name()),
        ] {
            verify_owner(path, &std::fs::symlink_metadata(path)?)?;
        }
        #[cfg(unix)]
        {
            let target = match std::fs::read_link(self.current_link()) {
                Ok(target) => target,
                #[cfg(target_os = "linux")]
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    let Some(exe) = runtime_exe else {
                        return Err(error.into());
                    };
                    self.verify_private_runtime(&record, exe)?;
                    return Ok(record);
                }
                Err(error) => return Err(error.into()),
            };
            ensure!(
                target == dir || target == Path::new("releases").join(&record.active_release),
                "current selector mismatch"
            );
        }
        #[cfg(windows)]
        {
            ensure!(
                checked_directory(&self.bin_dir())?,
                "missing stable installation"
            );
            for name in [pair.main_name(), pair.facade_name()] {
                let stable = self.bin_dir().join(name);
                let meta = std::fs::symlink_metadata(&stable)?;
                ensure!(meta.is_file() && !linked(&meta), "invalid stable program");
                ensure!(
                    super::manifest::file_sha256_hex(&stable)?
                        == super::manifest::file_sha256_hex(&dir.join(name))?,
                    "installed program pair mismatch"
                );
            }
        }
        Ok(record)
    }

    // The old Linux kit swaps an external shortcut directly to the release
    // binary. There is no base/current. Even an explicit base must describe
    // the daemon that is actually running, never a neighbouring installation.
    #[cfg(target_os = "linux")]
    fn verify_private_runtime(&self, record: &InstallRecord, exe: &Path) -> anyhow::Result<()> {
        use super::{integrity, stage::MANIFEST_FILE};
        let release = &record.active_release;
        let dir = self.release_dir(release);
        ensure!(
            record.channel == "main"
                && record.service_manager == "systemd"
                && release
                    .strip_prefix('r')
                    .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
                && exe == dir.join(CUTEX_EXE),
            "not the running private kit daemon"
        );
        let receipt = integrity::record_path(self, release);
        for parent in [self.upgrade_dir(), self.upgrade_dir().join("release-files")] {
            ensure!(checked_directory(&parent)?, "missing private kit inventory");
            verify_owner(&parent, &std::fs::symlink_metadata(&parent)?)?;
        }
        for path in [dir.join(MANIFEST_FILE), receipt] {
            let meta = std::fs::symlink_metadata(&path)?;
            ensure!(
                meta.is_file() && meta.len() <= 1024 * 1024,
                "invalid private kit evidence"
            );
            verify_owner(&path, &meta)?;
        }
        let inventory = crate::components::private_kit_release(self, release)?
            .context("missing private kit manifest")?;
        ensure!(
            inventory.files.len() == 2,
            "unexpected private kit inventory"
        );
        for name in [CUTEX_EXE, FACADE_EXE] {
            let hash = crate::agent_management::file_sha256(&dir.join(name))?;
            ensure!(
                inventory.files.get(name).map(String::as_str) == Some(hash.as_str()),
                "private kit program mismatch: {name}"
            );
        }
        Ok(())
    }

    /// The base an executable path implies, if it sits in a layout position.
    pub fn from_executable(exe: &Path) -> Option<Self> {
        let dir = exe.parent()?;
        let name = dir.file_name()?.to_str()?;
        let parent = dir.parent()?;
        if name == "bin" || name == "current" {
            return Some(Self::at(parent));
        }
        if parent.file_name()?.to_str()? == "releases" {
            return Some(Self::at(parent.parent()?));
        }
        None
    }

    pub fn is_managed(&self) -> bool {
        self.install_record_path().is_file()
    }

    pub fn install_record_path(&self) -> PathBuf {
        self.base.join(INSTALL_RECORD_FILE)
    }
    pub fn releases_dir(&self) -> PathBuf {
        self.base.join("releases")
    }
    pub fn release_dir(&self, release: &str) -> PathBuf {
        self.releases_dir().join(release)
    }
    pub fn natives_dir(&self) -> PathBuf {
        self.base.join("natives")
    }
    pub fn native_dir(&self, version: &str) -> PathBuf {
        self.natives_dir().join(version)
    }
    pub fn runtimes_dir(&self) -> PathBuf {
        self.base.join("runtimes")
    }
    pub fn current_link(&self) -> PathBuf {
        self.base.join("current")
    }
    pub fn bin_dir(&self) -> PathBuf {
        self.base.join("bin")
    }
    pub fn staging_dir(&self) -> PathBuf {
        self.base.join("staging")
    }
    pub fn upgrade_dir(&self) -> PathBuf {
        self.base.join("upgrade")
    }
    pub fn settings_path(&self) -> PathBuf {
        self.upgrade_dir().join("settings.json")
    }
    pub fn state_path(&self) -> PathBuf {
        self.upgrade_dir().join("state.json")
    }
    pub fn history_path(&self) -> PathBuf {
        self.upgrade_dir().join("history.jsonl")
    }
    pub fn runs_dir(&self) -> PathBuf {
        self.upgrade_dir().join("runs")
    }
    pub fn run_dir(&self, run_id: &str) -> PathBuf {
        self.runs_dir().join(run_id)
    }
    pub fn lock_path(&self) -> PathBuf {
        self.upgrade_dir().join("upgrade.lock")
    }
    pub fn supervisor_dir(&self) -> PathBuf {
        self.base.join("run")
    }

    /// Where the services start cutex from: `current/cutex` (Linux) or
    /// `bin\cutex.exe` (Windows).
    pub fn service_executable(&self) -> PathBuf {
        let dir = if cfg!(windows) {
            self.bin_dir()
        } else {
            self.current_link()
        };
        // Before the very first record, service installation still uses the
        // bridge release's executable. An invalid record cannot select one.
        let release = match std::fs::symlink_metadata(self.install_record_path()) {
            Ok(_) => self.read_install().ok().map(|r| r.active_release),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return dir.join(CUTEX_EXE),
            Err(_) => None,
        };
        release
            .and_then(|r| ProgramPair::for_release(&r).ok())
            .map_or_else(|| dir.clone(), |p| dir.join(p.main_name()))
    }

    pub fn release_executable(&self, release: &str) -> PathBuf {
        let dir = self.release_dir(release);
        ProgramPair::for_release(release).map_or_else(|_| dir.clone(), |p| dir.join(p.main_name()))
    }

    pub fn read_install(&self) -> anyhow::Result<InstallRecord> {
        let path = self.install_record_path();
        let meta = std::fs::symlink_metadata(&path)?;
        ensure!(
            meta.is_file() && !linked(&meta),
            "invalid installation record"
        );
        #[cfg(unix)]
        verify_owner(&path, &meta)?;
        ensure!(meta.len() <= 1024 * 1024, "oversized installation record");
        let bytes = std::fs::read(&path).with_context(|| format!("read {}", path.display()))?;
        let record: InstallRecord = serde_json::from_slice(&bytes)
            .with_context(|| format!("invalid {}", path.display()))?;
        ensure!(
            record.schema == INSTALL_SCHEMA,
            "unsupported install record schema `{}`",
            record.schema
        );
        ensure_label(&record.active_release, "active release")?;
        Ok(record)
    }

    pub fn write_install(&self, record: &InstallRecord) -> anyhow::Result<()> {
        crate::config::atomic::write_private_pretty_json_atomic(
            &self.install_record_path(),
            record,
            "cutex install record",
        )
    }

    /// The release the services run now: the `current` link target on
    /// Unix (when present), else the install record.
    pub fn active_release(&self) -> anyhow::Result<String> {
        #[cfg(unix)]
        if let Ok(target) = std::fs::read_link(self.current_link()) {
            if let Some(name) = target.file_name().and_then(|n| n.to_str()) {
                return Ok(name.to_string());
            }
        }
        Ok(self.read_install()?.active_release)
    }

    /// Releases present under `releases/`, by name.
    pub fn installed_releases(&self) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(self.releases_dir())
            .into_iter()
            .flatten()
            .flatten()
            .filter(|entry| {
                entry
                    .file_name()
                    .to_str()
                    .is_some_and(|r| valid_label(r) && self.release_executable(r).is_file())
            })
            .filter_map(|entry| entry.file_name().to_str().map(str::to_string))
            .filter(|name| valid_label(name))
            .collect();
        names.sort();
        names
    }
}

/// Atomically point `current` at `releases/<release>` (Unix symlink:
/// `current.tmp` then rename over `current`).
#[cfg(unix)]
pub fn point_current(layout: &Layout, release: &str) -> anyhow::Result<()> {
    super::program_pair::point_current(layout, release)?;
    crate::config::atomic::sync_parent_dir_after_atomic_replace(&layout.current_link())?;
    Ok(())
}

/// Copy `src` to `dst` through a temp file in `dst`'s directory (never a
/// partially written executable at `dst`); keeps the executable bit.
pub fn copy_file_atomic(src: &Path, dst: &Path) -> anyhow::Result<()> {
    let parent = dst.parent().context("destination without parent")?;
    std::fs::create_dir_all(parent)?;
    let tmp = parent.join(format!(
        ".{}.tmp-{}",
        dst.file_name().and_then(|n| n.to_str()).unwrap_or("file"),
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::copy(src, &tmp)
        .with_context(|| format!("copy {} to {}", src.display(), tmp.display()))?;
    if let Err(error) = std::fs::rename(&tmp, dst) {
        let _ = std::fs::remove_file(&tmp);
        bail!("install {}: {error}", dst.display());
    }
    Ok(())
}

/// Windows fixed-path swap (RFC §4.4 / §10.10): the running `bin\cutex.exe`
/// cannot be overwritten or deleted but can be renamed. Moves `dst` aside to
/// `<dst>.old-<tag>` (an older leftover of the same name is replaced) and
/// copies `src` in. Returns the aside path when there was a file to move.
/// Portable (also used on Unix in tests).
pub fn rename_swap(src: &Path, dst: &Path, tag: &str) -> anyhow::Result<Option<PathBuf>> {
    ensure_label(tag, "swap tag")?;
    let aside = dst.with_file_name(format!(
        "{}.old-{tag}",
        dst.file_name()
            .and_then(|n| n.to_str())
            .context("destination name")?
    ));
    let moved = if dst.exists() {
        if aside.exists() {
            // A leftover from an earlier swap; if it is still mapped by a
            // running process, keep it under a unique name instead.
            if std::fs::remove_file(&aside).is_err() {
                let unique =
                    aside.with_extension(format!("stale-{}", uuid::Uuid::new_v4().simple()));
                std::fs::rename(&aside, unique).context("move stale swap leftover")?;
            }
        }
        std::fs::rename(dst, &aside).with_context(|| format!("rename {} aside", dst.display()))?;
        Some(aside)
    } else {
        None
    };
    if let Err(error) = copy_file_atomic(src, dst) {
        if let Some(aside) = &moved {
            let _ = std::fs::rename(aside, dst);
        }
        return Err(error);
    }
    Ok(moved)
}

/// Best-effort removal of earlier swap leftovers in `dir` (`<exe>.old-<tag>`
/// and `.stale-<uuid>` names from [`rename_swap`]) except `keep` (the files just
/// moved aside). A leftover still mapped by a running process cannot be
/// deleted on Windows; it stays and goes on a later swap. Rollback never needs
/// these (it re-activates from `releases/<r>/`). Returns how many were removed.
pub fn prune_swap_leftovers(dir: &Path, keep: &[PathBuf]) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    let mut removed = 0;
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let leftover = [CUTEX_EXE, FACADE_EXE].iter().any(|exe| {
            name.starts_with(&format!("{exe}.old-")) || name.starts_with(&format!("{exe}.stale-"))
        });
        if !leftover || keep.iter().any(|k| k == &path) || !path.is_file() {
            continue;
        }
        if std::fs::remove_file(&path).is_ok() {
            removed += 1;
        }
    }
    removed
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "cutex-layout-{tag}-{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn record(release: &str) -> InstallRecord {
        InstallRecord {
            schema: INSTALL_SCHEMA.into(),
            os: std::env::consts::OS.into(),
            service_manager: "systemd".into(),
            channel: "release".into(),
            created_at: "2026-10-15T00:00:00Z".into(),
            active_release: release.into(),
            previous_release: None,
            unit_dir: None,
            task_name: None,
            extra: Default::default(),
        }
    }

    #[cfg(any(target_os = "linux", windows))]
    #[test]
    fn private_r362_runtime_requires_the_active_pair_and_preserves_strict_install_checks() {
        use crate::upgrade::{integrity, stage::MANIFEST_FILE};
        use std::fs;
        let root = temp("private-r362");
        let layout = Layout::at(&root);
        let mut install = record("r362");
        install.channel = "main".into();
        install.service_manager = if cfg!(windows) {
            "runtime-host"
        } else {
            "systemd"
        }
        .into();
        install.previous_release = Some("r361".into());
        layout.write_install(&install).unwrap();
        let dir = layout.release_dir("r362");
        fs::create_dir_all(&dir).unwrap();
        for name in [CUTEX_EXE, FACADE_EXE] {
            fs::write(dir.join(name), name).unwrap();
        }
        let files = integrity::file_hashes(&layout, "r362").unwrap();
        let manifest = serde_json::to_vec(&serde_json::json!({
            "schema":"cutex/private-kit-release-manifest/v1",
            "release":"r362", "version":"0.2.11-r362", "files":files
        }))
        .unwrap();
        let path = dir.join(MANIFEST_FILE);
        fs::write(&path, &manifest).unwrap();
        integrity::record(
            &layout,
            "r362",
            integrity::SOURCE_SERVICE_INSTALL,
            files,
            Some(&manifest),
            None,
        )
        .unwrap();
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::{symlink, PermissionsExt};
            let exe = dir.join(CUTEX_EXE);
            let check = || layout.verify_install_for(Some(&exe));
            let err = layout.verify_install().unwrap_err();
            assert_eq!(
                err.downcast_ref::<std::io::Error>().unwrap().kind(),
                std::io::ErrorKind::NotFound
            );
            assert_eq!(check().unwrap(), install);
            assert!(layout
                .verify_install_for(Some(&root.join(CUTEX_EXE)))
                .is_err());
            assert!(fs::symlink_metadata(layout.current_link()).is_err());
            symlink("releases/r361", layout.current_link()).unwrap();
            assert!(check().is_err());
            fs::remove_file(layout.current_link()).unwrap();
            fs::write(&path, b"{}").unwrap();
            assert!(check().is_err());
            fs::write(&path, &manifest).unwrap();
            fs::set_permissions(&exe, fs::Permissions::from_mode(0o777)).unwrap();
            assert!(check().is_err());
            fs::set_permissions(&exe, fs::Permissions::from_mode(0o700)).unwrap();
            assert_eq!(check().unwrap(), install);
            fs::write(dir.join(FACADE_EXE), "drift").unwrap();
            assert!(check().is_err());
            fs::remove_file(dir.join(FACADE_EXE)).unwrap();
            assert!(check().is_err());
        }
        #[cfg(windows)]
        {
            let stable = layout.bin_dir();
            fs::create_dir(&stable).unwrap();
            let exe = stable.join(CUTEX_EXE);
            let check = || layout.verify_install_for(Some(&exe));
            fs::copy(dir.join(CUTEX_EXE), &exe).unwrap();
            assert!(check().is_err());
            fs::copy(dir.join(FACADE_EXE), stable.join(FACADE_EXE)).unwrap();
            assert_eq!(check().unwrap(), install);
            fs::write(&exe, "drift").unwrap();
            assert!(check().is_err());
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn labels() {
        for ok in ["r240", "0.162.1-r53", "claude-r12", "dev-5f30a7c"] {
            assert!(valid_label(ok), "{ok}");
        }
        for bad in ["", ".", "..", "a/b", "a\\b", "r 1", &"x".repeat(65)] {
            assert!(!valid_label(bad), "{bad}");
        }
    }

    #[test]
    fn executable_positions_imply_the_base() {
        let base = PathBuf::from("/opt/x/cutex");
        assert_eq!(
            Layout::from_executable(&base.join("releases/r240/cutex")),
            Some(Layout::at(&base))
        );
        assert_eq!(
            Layout::from_executable(&base.join("current/cutex")),
            Some(Layout::at(&base))
        );
        assert_eq!(
            Layout::from_executable(&base.join("bin/cutex.exe")),
            Some(Layout::at(&base))
        );
        assert_eq!(
            Layout::from_executable(Path::new("/usr/local/lib/cutex")),
            None
        );
    }

    #[test]
    fn install_record_round_trips_unknown_fields() {
        let dir = temp("record");
        let layout = Layout::at(&dir);
        assert!(!layout.is_managed());
        let mut rec = record("r240");
        rec.extra
            .insert("futureField".into(), serde_json::json!({"a": 1}));
        layout.write_install(&rec).unwrap();
        assert!(layout.is_managed());
        let back = layout.read_install().unwrap();
        assert_eq!(back, rec);
        let text = std::fs::read_to_string(layout.install_record_path()).unwrap();
        assert!(text.contains("futureField"));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn current_link_swaps_atomically() {
        let dir = temp("current");
        let layout = Layout::at(&dir);
        for release in ["r1", "r2"] {
            std::fs::create_dir_all(layout.release_dir(release)).unwrap();
            std::fs::write(layout.release_executable(release), release).unwrap();
            std::fs::write(layout.release_dir(release).join(FACADE_EXE), release).unwrap();
        }
        layout.write_install(&record("r1")).unwrap();
        point_current(&layout, "r1").unwrap();
        assert_eq!(layout.active_release().unwrap(), "r1");
        point_current(&layout, "r2").unwrap();
        assert_eq!(layout.active_release().unwrap(), "r2");
        assert_eq!(
            std::fs::read_to_string(layout.service_executable()).unwrap(),
            "r2"
        );
        assert!(point_current(&layout, "r3").is_err());
        assert!(point_current(&layout, "../x").is_err());
        assert_eq!(
            layout.installed_releases(),
            vec!["r1".to_string(), "r2".to_string()]
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn rename_swap_keeps_the_old_file_aside() {
        let dir = temp("swap");
        let new = dir.join("new");
        std::fs::write(&new, "new").unwrap();
        let dst = dir.join("bin/cutex.exe");
        assert_eq!(rename_swap(&new, &dst, "r1").unwrap(), None);
        assert_eq!(std::fs::read_to_string(&dst).unwrap(), "new");
        std::fs::write(&new, "newer").unwrap();
        let aside = rename_swap(&new, &dst, "r1").unwrap().unwrap();
        assert_eq!(std::fs::read_to_string(&aside).unwrap(), "new");
        assert_eq!(std::fs::read_to_string(&dst).unwrap(), "newer");
        // A second swap with the same tag replaces the leftover.
        std::fs::write(&new, "newest").unwrap();
        rename_swap(&new, &dst, "r1").unwrap();
        assert_eq!(std::fs::read_to_string(&aside).unwrap(), "newer");
        assert!(rename_swap(&new, &dst, "../x").is_err());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn prune_removes_older_leftovers_but_keeps_the_new_aside() {
        let dir = temp("prune");
        let old1 = dir.join(format!("{CUTEX_EXE}.old-r1"));
        let stale = dir.join(format!("{FACADE_EXE}.stale-abc"));
        let keep = dir.join(format!("{CUTEX_EXE}.old-r2"));
        let other = dir.join("notes.old-r1");
        for path in [&old1, &stale, &keep, &other] {
            std::fs::write(path, "x").unwrap();
        }
        assert_eq!(prune_swap_leftovers(&dir, &[keep.clone()]), 2);
        assert!(!old1.exists() && !stale.exists());
        assert!(keep.exists() && other.exists());
        std::fs::remove_dir_all(dir).unwrap();
    }
}

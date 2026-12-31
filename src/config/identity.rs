//! Local instance identity. Discovery never creates a home, an ID or a lock.
//! Journal and service code supply evidence without becoming dependencies of
//! the config path lookup used by those same subsystems.

use std::ffi::OsString;
use std::fs;
use std::io::{self, Read};
use std::path::{Component, Path, PathBuf};

use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};

pub const DATA_NAME: &str = ".tethys-une";
pub const LEGACY_DATA_NAME: &str = ".cutex";
pub const REGISTRY_NAME: &str = ".tethys-une-registry";
pub const HOME_ENV: &str = "TETHYS_UNE_HOME";
pub const INSTALL_BASE_ENV: &str = "TETHYS_UNE_INSTALL_BASE";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Scope {
    Default,
    Independent(PathBuf),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Intent {
    Inspect,
    Use,
    InitIndependent,
    Install,
    Upgrade,
    Recover,
    Uninstall,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Origin {
    Public,
    PrivateKit,
    Unmanaged,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum FileId {
    Unix { dev: u64, ino: u64 },
    Windows { volume: u64, id: [u8; 16] },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Root {
    pub path: PathBuf,
    pub id: FileId,
    // Supplemental evidence for comparing a recorded directory across boots.
    // Keep live equality strict, including st_dev, throughout an operation.
    #[cfg(target_os = "linux")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) linux_proof: Option<String>,
}

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
pub(crate) use linux::linux_object;
#[cfg(all(test, target_os = "linux"))]
pub(crate) use linux::with_device;

#[cfg(target_os = "linux")]
pub(crate) const DEVICE_HINT: &str = ". Check the original mount, then preview with tethys-une-core instance repair-device. A changed device requires previously recorded filesystem and directory evidence";
#[cfg(not(target_os = "linux"))]
pub(crate) const DEVICE_HINT: &str = "";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    pub user_home: PathBuf,
    pub intent: Intent,
    /// New, old. Some(empty) is deliberate, not absence.
    pub home: [Option<OsString>; 2],
    pub base: [Option<OsString>; 2],
    pub explicit_home: Option<PathBuf>,
    pub explicit_base: Option<PathBuf>,
    pub expected_instance: Option<String>,
    pub run_id: Option<String>,
}

impl Request {
    pub fn current(intent: Intent) -> Result<Self> {
        let home = [HOME_ENV, super::instance::HOME_ENV].map(std::env::var_os);
        ensure!(
            super::paths::private_home_boundary().is_none()
                || home
                    .iter()
                    .flatten()
                    .next()
                    .is_none_or(|value| value.is_empty()),
            "an independent instance selector cannot be combined with a private test home"
        );
        let user_home = super::paths::home_dir().context("cannot resolve OS user home")?;
        // Anchor the OS home once. Explicit installation paths remain subject
        // to strict, component-by-component rejection of links.
        #[cfg(unix)]
        let user_home = Root::open(&user_home)?.path;
        Ok(Self {
            user_home,
            intent,
            home,
            base: [INSTALL_BASE_ENV, "CUTEX_INSTALL_BASE"].map(std::env::var_os),
            explicit_home: None,
            explicit_base: None,
            expected_instance: None,
            run_id: None,
        })
    }

    pub fn install_base(&self) -> Option<PathBuf> {
        self.explicit_base.clone().or_else(|| {
            self.base
                .iter()
                .flatten()
                .next()
                .filter(|p| !p.is_empty())
                .map(PathBuf::from)
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Binding {
    pub scope: Scope,
    pub data: Root,
    pub instance_id: String,
    pub install: Option<Root>,
    pub install_id: Option<String>,
    pub origin: Origin,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunRef {
    pub run_id: String,
    pub from_release: String,
    pub to_release: String,
    pub origin: Origin,
    pub binding: Option<Binding>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Block {
    Conflict,
    Unavailable,
    Foreign,
    Unmanaged,
    WrongScope,
    NeedsOwner,
    InProgress,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FreshPlan {
    pub scope: Scope,
    pub data: PathBuf,
    pub parent: Root,
    pub install: Option<PathBuf>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Decision {
    Existing(Binding),
    Fresh(FreshPlan),
    Follow(RunRef),
    Resume(RunRef),
    Blocked(Block),
}

pub fn registry_root(user_home: &Path) -> PathBuf {
    user_home.join(REGISTRY_NAME).join("v1")
}

fn absolute(path: &Path) -> Result<()> {
    ensure!(
        path.is_absolute()
            && path.parent().is_some()
            && !path.components().any(|part| part == Component::ParentDir),
        "expected absolute non-root path without parent traversal"
    );
    super::paths::ensure_not_real_state(path)
}

impl Root {
    /// Match a historical witness against a current registration without
    /// modifying the history or changing live equality.
    pub(crate) fn recorded_as(&self, current: &Self) -> bool {
        #[cfg(target_os = "linux")]
        {
            let mut observed = self.clone();
            observed.project_from(current);
            observed == *current
        }
        #[cfg(not(target_os = "linux"))]
        {
            self == current
        }
    }

    /// Open an existing directory by physical identity. Callers accepting
    /// aliases must authorize their targets separately.
    pub fn open(path: &Path) -> Result<Self> {
        absolute(path)?;
        let path = fs::canonicalize(path).context("cannot locate directory")?;
        absolute(&path)?;
        #[cfg(target_os = "linux")]
        return linux::open(&path);
        #[cfg(not(target_os = "linux"))]
        Self::open_native(path)
    }

    #[cfg(not(target_os = "linux"))]
    fn open_native(path: PathBuf) -> Result<Self> {
        let meta = fs::metadata(&path)?;
        ensure!(meta.is_dir(), "expected a directory");
        #[cfg(unix)]
        let id = {
            use std::os::unix::fs::MetadataExt;
            FileId::Unix {
                dev: meta.dev(),
                ino: meta.ino(),
            }
        };
        #[cfg(windows)]
        let id = {
            use std::os::windows::fs::OpenOptionsExt;
            use windows_sys::Win32::Storage::FileSystem::{
                FILE_FLAG_BACKUP_SEMANTICS, FILE_READ_ATTRIBUTES,
            };
            let handle = fs::OpenOptions::new()
                .access_mode(FILE_READ_ATTRIBUTES)
                .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
                .open(&path)?;
            let file = crate::platform::private_fs::identity(&handle)
                .map_err(|e| anyhow::anyhow!("cannot identify directory: {e:?}"))?;
            FileId::Windows {
                volume: file.volume,
                id: file.file_id,
            }
        };
        Ok(Self { path, id })
    }
}

impl Root {
    pub(crate) fn same_object(&self, other: &Root) -> bool {
        #[cfg(target_os = "linux")]
        if self.linux_proof != other.linux_proof {
            return false;
        }
        self.id == other.id
    }
}

pub fn same_root(a: &Path, b: &Path) -> Result<bool> {
    Ok(Root::open(a)?.id == Root::open(b)?.id)
}

fn linked(meta: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        meta.file_attributes() & 0x400 != 0
    }
    #[cfg(not(windows))]
    meta.is_symlink()
}

/// Missing is distinct from unreadable, malformed and redirected.
fn read_regular(path: &Path, limit: u64) -> Result<Option<Vec<u8>>> {
    let meta = match fs::symlink_metadata(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        result => result?,
    };
    ensure!(!linked(&meta) && meta.is_file(), "invalid identity file");
    let mut opts = fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        opts.custom_flags(windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT);
    }
    let file = opts.open(path)?;
    let meta = file.metadata()?;
    ensure!(meta.is_file() && !linked(&meta), "invalid identity file");
    let mut bytes = Vec::new();
    file.take(limit + 1).read_to_end(&mut bytes)?;
    ensure!(bytes.len() as u64 <= limit, "identity file too large");
    Ok(Some(bytes))
}

pub fn read_instance_id(data: &Path) -> Result<Option<String>> {
    let data = Root::open(data)?;
    let Some(bytes) = read_regular(&data.path.join("instance-id"), 256)? else {
        return Ok(None);
    };
    let id = std::str::from_utf8(&bytes)?.trim();
    ensure!(
        crate::management::instance::valid(id) && !id.starts_with("ci-tmp-"),
        "invalid persistent instance ID"
    );
    Ok(Some(id.to_owned()))
}

#[cfg(unix)]
mod private_group;
#[cfg(unix)]
pub use private_group::private_write_path_ok;

mod publication;
pub(crate) use publication::{check_manual_seed, ensure_default_under_lock, ensure_manual_under_lock};
pub use publication::{ensure_instance_id, projection, publish_instance_id};

mod discovery;
pub(super) use discovery::independent_marker;
pub(crate) use discovery::{check_default_writer, mapped_default, overlaps, repair_candidate};
pub use discovery::{default_data_root, probe, resolve, Facts};

#[cfg(test)]
mod tests;

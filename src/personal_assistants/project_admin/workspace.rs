use std::{
    fs::File,
    io,
    path::{Component, Path},
};

use anyhow::Result;
use serde::{Deserialize, Serialize};

use super::{fault, require, ProjectCreationPolicy};
use crate::agent_management::canonical_workspace_root;

/// A path the owner sees on the approval card, bound to a directory identity.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct DirectoryAnchor {
    path: String,
    identity: String,
}

impl DirectoryAnchor {
    pub(super) fn existing(policy: &ProjectCreationPolicy, requested: &str) -> Result<Self> {
        let path = Path::new(requested);
        require(
            path.is_absolute() && !path.components().any(|part| part == Component::ParentDir),
            "invalid_workspace_root",
        )?;
        let candidates = || {
            policy
                .allowed_workspace_roots
                .iter()
                .filter(|root| path.starts_with(root.path()))
        };
        require(
            candidates().next().is_some(),
            "project_workspace_outside_allowed_roots",
        )?;
        let canonical = canonical_workspace_root(requested)?;
        let mut within_roots = candidates()
            .filter(|root| Path::new(&canonical).starts_with(root.path()))
            .peekable();
        require(
            within_roots.peek().is_some(),
            "project_workspace_outside_allowed_roots",
        )?;
        let (root, _held_root) = within_roots
            .find_map(|root| root.reopen().ok().map(|held| (root, held)))
            .ok_or_else(|| fault("project_workspace_changed"))?;
        let anchor = Self::capture(canonical)?;
        root.reopen()?;
        Ok(anchor)
    }

    pub(super) fn capture(path: String) -> Result<Self> {
        let held = open_directory(Path::new(&path))?;
        Ok(Self {
            identity: identity(&held)?,
            path,
        })
    }

    pub(super) fn reopen(&self) -> Result<File> {
        let confirm = || -> Result<File> {
            require(
                canonical_workspace_root(&self.path)? == self.path,
                "project_workspace_changed",
            )?;
            let held = open_directory(Path::new(&self.path))?;
            require(
                identity(&held)? == self.identity,
                "project_workspace_changed",
            )?;
            Ok(held)
        };
        confirm().map_err(|_| fault("project_workspace_changed"))
    }

    pub(crate) fn path(&self) -> &str {
        &self.path
    }
}

/// An unpublished directory and its identity. Commit this receipt before
/// publishing: recovery can recognize the same directory at either name.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct StagedWorkspace {
    parent: DirectoryAnchor,
    source_name: String,
    target_name: String,
    identity: String,
}

impl StagedWorkspace {
    pub(crate) fn prepare(parent: &DirectoryAnchor, target_name: &str) -> Result<Self> {
        super::ProjectWorkspace::New {
            directory_name: target_name.into(),
        }
        .validate()?;
        let dir = ParentDirectory::open(parent)?;
        match std::fs::symlink_metadata(dir.path.join(target_name)) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
            Ok(_) => return Err(fault("project_workspace_already_exists")),
        }
        let source_name = format!(".cutex-project-{}", uuid::Uuid::new_v4().simple());
        dir.create_child(&source_name)?;
        let staged = dir.child(&source_name)?;
        parent.reopen()?;
        Ok(Self {
            parent: parent.clone(),
            source_name,
            target_name: target_name.into(),
            identity: staged.identity,
        })
    }

    pub(crate) fn publish(&self) -> Result<DirectoryAnchor> {
        super::ProjectWorkspace::New {
            directory_name: self.target_name.clone(),
        }
        .validate()?;
        require(
            self.source_name
                .strip_prefix(".cutex-project-")
                .is_some_and(|id| {
                    id.len() == 32 && id.bytes().all(|byte| byte.is_ascii_hexdigit())
                }),
            "project_workspace_changed",
        )?;
        let parent = ParentDirectory::open(&self.parent)?;
        let target = parent.path.join(&self.target_name);
        match std::fs::symlink_metadata(target) {
            Ok(_) => return self.verify_published(&parent),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        require(
            parent.child(&self.source_name)?.identity == self.identity,
            "project_workspace_changed",
        )?;
        match parent.publish_child(&self.source_name, &self.target_name) {
            Ok(()) => self.verify_published(&parent),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                self.verify_published(&parent)
            }
            Err(error) => Err(error.into()),
        }
    }

    fn verify_published(&self, parent: &ParentDirectory) -> Result<DirectoryAnchor> {
        self.parent.reopen()?;
        let directory = parent.child(&self.target_name)?;
        require(
            directory.identity == self.identity,
            "project_workspace_already_exists",
        )?;
        #[cfg(unix)]
        parent.handle.sync_all()?;
        Ok(directory)
    }
}

/// The default project root belongs to the daemon's home. Reopen the home
/// by identity before creating its fixed child and refuse a replacement link.
pub(crate) fn managed_project_root(home: &DirectoryAnchor) -> Result<DirectoryAnchor> {
    let parent = ParentDirectory::open(home)?;
    let name = "project-workspaces";
    match parent.create_child(name) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error.into()),
    }
    let child = parent.child(name)?;
    home.reopen()?;
    Ok(child)
}

pub(crate) fn existing_managed_project_root(
    home: &DirectoryAnchor,
) -> Result<Option<DirectoryAnchor>> {
    let parent = ParentDirectory::open(home)?;
    let name = "project-workspaces";
    match std::fs::symlink_metadata(parent.path.join(name)) {
        Ok(_) => Ok(Some(parent.child(name)?)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

struct ParentDirectory {
    path: std::path::PathBuf,
    #[cfg_attr(windows, allow(dead_code))] // The open guard denies moving the parent while used.
    handle: File,
}

impl ParentDirectory {
    fn open(anchor: &DirectoryAnchor) -> Result<Self> {
        Ok(Self {
            path: anchor.path().into(),
            handle: anchor.reopen()?,
        })
    }

    fn child(&self, name: &str) -> Result<DirectoryAnchor> {
        let path = self.path.join(name);
        #[cfg(unix)]
        let file = {
            use std::os::fd::{AsRawFd, FromRawFd};
            let name = std::ffi::CString::new(name)?;
            let fd = unsafe {
                libc::openat(
                    self.handle.as_raw_fd(),
                    name.as_ptr(),
                    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                )
            };
            if fd < 0 {
                return Err(io::Error::last_os_error().into());
            }
            unsafe { File::from_raw_fd(fd) }
        };
        #[cfg(windows)]
        let file = open_directory(&path)?;
        let path = path
            .into_os_string()
            .into_string()
            .map_err(|_| fault("invalid_workspace_root"))?;
        Ok(DirectoryAnchor {
            path,
            identity: identity(&file)?,
        })
    }

    #[cfg(windows)]
    fn create_child(&self, name: &str) -> io::Result<()> {
        std::fs::create_dir(self.path.join(name))
    }

    #[cfg(unix)]
    fn create_child(&self, name: &str) -> io::Result<()> {
        use std::os::fd::AsRawFd;
        let name = std::ffi::CString::new(name)?;
        if unsafe { libc::mkdirat(self.handle.as_raw_fd(), name.as_ptr(), 0o700) } != 0 {
            return Err(io::Error::last_os_error());
        }
        self.handle.sync_all()
    }

    #[cfg(windows)]
    fn publish_child(&self, source: &str, target: &str) -> io::Result<()> {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::Storage::FileSystem::{MoveFileExW, MOVEFILE_WRITE_THROUGH};
        let as_wide = |name: &str| {
            let path = self.path.join(name);
            let text = path.to_string_lossy();
            let verbatim = match text.strip_prefix("\\\\") {
                Some(unc) => format!(r"\\?\UNC\{unc}"),
                None => format!(r"\\?\{text}"),
            };
            std::ffi::OsStr::new(&verbatim)
                .encode_wide()
                .chain([0])
                .collect::<Vec<_>>()
        };
        let source = as_wide(source);
        let target = as_wide(target);
        if unsafe { MoveFileExW(source.as_ptr(), target.as_ptr(), MOVEFILE_WRITE_THROUGH) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    #[cfg(unix)]
    fn publish_child(&self, source: &str, target: &str) -> io::Result<()> {
        use std::os::fd::AsRawFd;
        let source = std::ffi::CString::new(source)?;
        let target = std::ffi::CString::new(target)?;
        let parent = self.handle.as_raw_fd();
        #[cfg(target_os = "linux")]
        let status = unsafe {
            libc::syscall(
                libc::SYS_renameat2,
                parent,
                source.as_ptr(),
                parent,
                target.as_ptr(),
                libc::RENAME_NOREPLACE,
            )
        };
        #[cfg(target_os = "macos")]
        let status = unsafe {
            libc::renameatx_np(
                parent,
                source.as_ptr(),
                parent,
                target.as_ptr(),
                libc::RENAME_EXCL,
            )
        };
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        let status = return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "exclusive project directory publication",
        ));
        if status != 0 {
            return Err(io::Error::last_os_error());
        }
        self.handle.sync_all()
    }
}

#[cfg(unix)]
fn open_directory(path: &Path) -> Result<File> {
    use std::os::unix::fs::OpenOptionsExt;
    Ok(std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(path)?)
}

#[cfg(windows)]
fn open_directory(path: &Path) -> Result<File> {
    use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
        FILE_READ_ATTRIBUTES, FILE_SHARE_READ, FILE_SHARE_WRITE,
    };

    let file = std::fs::OpenOptions::new()
        .access_mode(FILE_READ_ATTRIBUTES)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    let attrs = file.metadata()?;
    require(
        attrs.is_dir() && attrs.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT == 0,
        "project_workspace_changed",
    )?;
    Ok(file)
}

#[cfg(unix)]
fn identity(file: &File) -> Result<String> {
    use std::os::unix::fs::MetadataExt;
    let metadata = file.metadata()?;
    let created = metadata
        .created()
        .ok()
        .map(|value| format!("{value:?}"))
        .unwrap_or_default();
    Ok(format!(
        "{:x}:{:x}:{created}",
        metadata.dev(),
        metadata.ino()
    ))
}

#[cfg(windows)]
fn identity(file: &File) -> Result<String> {
    let (volume, index) = crate::platform::private_fs::identity(file)?.publication_key();
    Ok(format!("{volume:016x}:{index:016x}"))
}

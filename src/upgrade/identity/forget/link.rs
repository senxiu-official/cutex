//! Inspect only the compatibility entry itself, including when dangling.
use super::*;
use roots::FileId;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(super) struct Link {
    path: PathBuf,
    target: PathBuf,
    id: FileId,
    #[cfg(unix)]
    changed: (i64, i64),
}

pub(super) fn inspect(path: &Path, data: &Path) -> Result<Option<Link>> {
    match fs::symlink_metadata(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
        Ok(meta) => ensure!(layout::linked(&meta), "occupied compatibility slot"),
    }
    let link = read(path)?;
    // Compare literal targets. No canonicalization through a dead link, no
    // traversal or implicit acceptance of another alias to the same name.
    ensure!(
        !link
            .target
            .components()
            .any(|part| matches!(part, std::path::Component::ParentDir))
            && (link.target.is_absolute() || !link.target.has_root()),
        "indirect compatibility link"
    );
    let target = path
        .parent()
        .context("missing link parent")?
        .join(&link.target);
    ensure!(
        clean_windows_path(target) == clean_windows_path(data.to_owned()),
        "compatibility link points elsewhere"
    );
    Ok(Some(link))
}

#[cfg(unix)]
fn read(path: &Path) -> Result<Link> {
    use std::os::unix::fs::MetadataExt;
    let meta = fs::symlink_metadata(path)?;
    ensure!(
        meta.is_symlink() && meta.nlink() == 1 && meta.uid() == unsafe { libc::geteuid() },
        "untrusted compatibility link"
    );
    Ok(Link {
        path: path.into(),
        target: fs::read_link(path)?,
        id: FileId::Unix {
            dev: meta.dev(),
            ino: meta.ino(),
        },
        changed: (meta.ctime(), meta.ctime_nsec()),
    })
}

#[cfg(all(unix, not(any(target_os = "linux", target_os = "macos"))))]
fn move_new(_: &Path, _: &Path) -> Result<()> {
    anyhow::bail!("exclusive rename unavailable; verify and remove the dangling symlink manually")
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn move_new(from: &Path, to: &Path) -> Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let from = std::ffi::CString::new(from.as_os_str().as_bytes())?;
    let to = std::ffi::CString::new(to.as_os_str().as_bytes())?;
    #[cfg(target_os = "linux")]
    let rc = unsafe {
        libc::renameat2(
            libc::AT_FDCWD,
            from.as_ptr(),
            libc::AT_FDCWD,
            to.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    #[cfg(target_os = "macos")]
    let rc = unsafe { libc::renamex_np(from.as_ptr(), to.as_ptr(), libc::RENAME_EXCL) };
    if rc != 0 {
        return Err(io::Error::last_os_error().into());
    }
    Ok(())
}

#[cfg(unix)]
impl Link {
    pub(super) fn remove(&self, home: &Root) -> Result<()> {
        ensure!(
            Root::open(&home.path)? == *home && read(&self.path)? == *self,
            "link changed"
        );
        // POSIX unlink cannot compare an inode. Move to a fresh private name
        // under R and verify what actually moved. Never unlink a replacement
        // at the public name, even if it raced the preceding check.
        let stage =
            roots::registry_root(&home.path).join(format!(".forget-{}", uuid::Uuid::new_v4()));
        move_new(&self.path, &stage)?;
        if !read(&stage).is_ok_and(|link| link.id == self.id && link.target == self.target) {
            move_new(&stage, &self.path)
                .with_context(|| format!("entry changed; preserved at {}", stage.display()))?;
            anyhow::bail!("compatibility link changed");
        }
        fs::remove_file(&stage).with_context(|| format!("staged link at {}", stage.display()))?;
        crate::config::atomic::sync_parent_dir_after_atomic_replace(&self.path)?;
        Ok(())
    }
}

#[cfg(windows)]
fn open_link(path: &Path, access: u32) -> Result<(Link, fs::File)> {
    use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_ATTRIBUTE_DIRECTORY, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
        FILE_READ_ATTRIBUTES, FILE_SHARE_READ,
    };
    let file = fs::OpenOptions::new()
        .access_mode(FILE_READ_ATTRIBUTES | access)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .share_mode(FILE_SHARE_READ)
        .open(path)?;
    let meta = file.metadata()?;
    ensure!(
        layout::linked(&meta) && meta.file_attributes() & FILE_ATTRIBUTE_DIRECTORY != 0,
        "expected directory reparse point"
    );
    let id = crate::platform::private_fs::identity(&file)
        .map_err(|e| anyhow::anyhow!("cannot identify junction: {e:?}"))?;
    let link = Link {
        path: path.into(),
        target: fs::read_link(path)?,
        id: FileId::Windows {
            volume: id.volume,
            id: id.file_id,
        },
    };
    Ok((link, file))
}

#[cfg(windows)]
fn read(path: &Path) -> Result<Link> {
    Ok(open_link(path, 0)?.0)
}

#[cfg(windows)]
impl Link {
    pub(super) fn remove(&self, home: &Root) -> Result<()> {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::Storage::FileSystem::{
            FileDispositionInfo, SetFileInformationByHandle, DELETE, FILE_DISPOSITION_INFO,
        };
        let (actual, file) = open_link(&self.path, DELETE)?;
        ensure!(
            Root::open(&home.path)? == *home && actual == *self,
            "junction changed"
        );
        let info = FILE_DISPOSITION_INFO { DeleteFile: true };
        // The verified handle pins the reparse point, never its target.
        if unsafe {
            SetFileInformationByHandle(
                file.as_raw_handle(),
                FileDispositionInfo,
                (&info as *const FILE_DISPOSITION_INFO).cast(),
                std::mem::size_of::<FILE_DISPOSITION_INFO>() as u32,
            )
        } == 0
        {
            return Err(io::Error::last_os_error().into());
        }
        Ok(())
    }
}

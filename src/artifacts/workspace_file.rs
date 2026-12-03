//! Validate the actual file descriptor before using the PA workspace exception.
use std::{
    fs::File,
    io,
    path::{Path, PathBuf},
};

use super::PrivateWorkspace;

impl PrivateWorkspace {
    pub(crate) fn sharing_conflict(error: &io::Error) -> bool {
        cfg!(windows) && matches!(error.raw_os_error(), Some(32 | 33))
    }

    pub(crate) fn open_for_publish(&self, path: &Path) -> Result<File, super::PathError> {
        self.open(path).map_err(|error| {
            if Self::sharing_conflict(&error) {
                super::PathError::Busy(
                    "the artifact source is busy; retry after its writer releases it".into(),
                )
            } else {
                super::PathError::Forbidden(error.to_string())
            }
        })
    }
    pub(crate) fn contains(&self, path: &Path) -> bool {
        super::within(path, &self.root)
    }

    pub(crate) fn validate_file(&self, file: &File) -> io::Result<()> {
        let denied = || {
            io::Error::new(io::ErrorKind::PermissionDenied, "the PA artifact must be a regular file with one link in its registered private workspace")
        };
        if !file.metadata()?.is_file() || links(file)? != 1 {
            return Err(denied());
        }
        let path = super::strip_verbatim(opened_path(file)?);
        super::validate_local_path(&path).map_err(|_| denied())?;
        if !self.covers(&path)
            || super::forbidden_reason_with_workspace(&path, Some(self)).is_some()
        {
            return Err(denied());
        }
        Ok(())
    }

    pub(crate) fn open(&self, path: &Path) -> io::Result<File> {
        let mut options = std::fs::OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            use windows_sys::Win32::Storage::FileSystem::{
                FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE,
            };
            options
                .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
                .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
        }
        let file = options.open(path)?;
        self.validate_file(&file)?;
        Ok(file)
    }
}

#[cfg(unix)]
fn links(file: &File) -> io::Result<u64> {
    use std::os::unix::fs::MetadataExt;
    Ok(file.metadata()?.nlink())
}

#[cfg(windows)]
fn links(file: &File) -> io::Result<u64> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{
        GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION, FILE_ATTRIBUTE_REPARSE_POINT,
    };
    let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
    if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(
        if info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT == 0 {
            info.nNumberOfLinks as u64
        } else {
            0
        },
    )
}

#[cfg(target_os = "linux")]
fn opened_path(file: &File) -> io::Result<PathBuf> {
    use std::os::fd::AsRawFd;
    std::fs::read_link(format!("/proc/self/fd/{}", file.as_raw_fd()))
}

#[cfg(target_os = "macos")]
fn opened_path(file: &File) -> io::Result<PathBuf> {
    use std::os::{fd::AsRawFd, unix::ffi::OsStringExt};
    let mut bytes = [0u8; libc::PATH_MAX as usize];
    if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETPATH, bytes.as_mut_ptr()) } < 0 {
        return Err(io::Error::last_os_error());
    }
    let end = bytes
        .iter()
        .position(|b| *b == 0)
        .ok_or_else(|| io::Error::other("opened artifact path is too long"))?;
    Ok(std::ffi::OsString::from_vec(bytes[..end].to_vec()).into())
}

#[cfg(windows)]
fn opened_path(file: &File) -> io::Result<PathBuf> {
    use std::os::windows::{ffi::OsStringExt, io::AsRawHandle};
    use windows_sys::Win32::Storage::FileSystem::GetFinalPathNameByHandleW;
    let mut buffer = vec![0u16; 32768];
    let len = unsafe {
        GetFinalPathNameByHandleW(
            file.as_raw_handle(),
            buffer.as_mut_ptr(),
            buffer.len() as u32,
            0,
        )
    };
    if len == 0 {
        return Err(io::Error::last_os_error());
    }
    if len as usize >= buffer.len() {
        return Err(io::Error::other("opened artifact path is too long"));
    }
    Ok(std::ffi::OsString::from_wide(&buffer[..len as usize]).into())
}

#[cfg(not(any(windows, target_os = "linux", target_os = "macos")))]
fn opened_path(_file: &File) -> io::Result<PathBuf> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "opened artifact path validation is unavailable",
    ))
}

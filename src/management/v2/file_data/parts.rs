use super::model::{self, Fault, Result};
use std::{fs::File, path::Path};

/// All part operations take an opaque generated name relative to a private
/// directory. The SQLite index and the payloads live under the same root.
pub(super) struct PartFiles {
    directory: File,
    path: std::path::PathBuf,
    #[cfg(windows)]
    identity: crate::platform::private_fs::FileIdentity,
}

impl PartFiles {
    #[cfg(windows)]
    pub fn open(path: &Path) -> Result<Self> {
        crate::management::client_tokens::ensure_private_dir(path)?;
        let (directory, identity) =
            crate::platform::private_fs::secure_directory(path).map_err(anyhow::Error::from)?;
        Ok(Self {
            directory,
            path: path.into(),
            identity,
        })
    }

    #[cfg(unix)]
    pub fn open(path: &Path) -> Result<Self> {
        use std::os::unix::fs::OpenOptionsExt;
        crate::management::client_tokens::ensure_private_dir(path)?;
        let directory = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY)
            .open(path)?;
        Ok(Self {
            directory,
            path: path.into(),
        })
    }

    pub fn create(&self, id: &str) -> Result<File> {
        self.file(id, libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL)
    }

    pub fn read(&self, id: &str) -> Result<File> {
        match self.file(id, libc::O_RDONLY) {
            Err(Fault::Storage(error))
                if error
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) =>
            {
                Err(Fault::Corrupt)
            }
            result => result,
        }
    }

    #[cfg(windows)]
    fn file(&self, id: &str, flags: i32) -> Result<File> {
        if !model::id(id) {
            return Err(Fault::Corrupt);
        }
        crate::platform::private_fs::open_child(&self.path, self.identity, id, flags, true).map_err(
            |error| match error {
                crate::platform::private_fs::PrivateFsError::Io(error) => Fault::from(error),
                other => Fault::Storage(other.into()),
            },
        )
    }

    #[cfg(unix)]
    fn file(&self, id: &str, flags: i32) -> Result<File> {
        use std::os::fd::{AsRawFd, FromRawFd};
        let name = part_name(id)?;
        let fd = unsafe {
            libc::openat(
                self.directory.as_raw_fd(),
                name.as_ptr(),
                flags | libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK,
                0o600,
            )
        };
        if fd < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        let file = unsafe { File::from_raw_fd(fd) };
        let metadata = file.metadata()?;
        use std::os::unix::fs::MetadataExt;
        if !metadata.is_file() || metadata.nlink() != 1 {
            return Err(Fault::Corrupt);
        }
        Ok(file)
    }

    pub fn sync(&self) -> Result<()> {
        #[cfg(windows)]
        crate::platform::private_fs::sync_directory(&self.directory)
            .map_err(anyhow::Error::from)?;
        #[cfg(unix)]
        self.directory.sync_all()?;
        Ok(())
    }

    pub fn entries(&self) -> Result<std::fs::ReadDir> {
        Ok(std::fs::read_dir(&self.path)?)
    }

    #[cfg(windows)]
    pub fn remove(&self, id: &str) -> Result<()> {
        if !model::id(id) {
            return Err(Fault::Corrupt);
        }
        use crate::platform::private_fs::{self, PrivateFsError};
        match private_fs::unlink_child(&self.path, self.identity, id) {
            Ok(()) => Ok(()),
            Err(PrivateFsError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                Ok(())
            }
            Err(error) => Err(Fault::Storage(error.into())),
        }
    }

    #[cfg(unix)]
    pub fn remove(&self, id: &str) -> Result<()> {
        use std::os::fd::AsRawFd;
        let name = part_name(id)?;
        if unsafe { libc::unlinkat(self.directory.as_raw_fd(), name.as_ptr(), 0) } != 0 {
            let error = std::io::Error::last_os_error();
            if error.kind() != std::io::ErrorKind::NotFound {
                return Err(error.into());
            }
        }
        Ok(())
    }
}

#[cfg(unix)]
fn part_name(id: &str) -> Result<std::ffi::CString> {
    if !model::id(id) {
        return Err(Fault::Corrupt);
    }
    std::ffi::CString::new(id).map_err(|_| Fault::Corrupt)
}

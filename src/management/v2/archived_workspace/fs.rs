//! Directory handles fence inspection from symlink and junction traversal.
use std::{
    ffi::{OsStr, OsString},
    io,
    path::{Path, PathBuf},
};

#[derive(Clone, Copy)]
pub(super) enum Kind {
    Dir,
    File,
    Link,
    Other,
}

pub(super) struct Meta {
    pub kind: Kind,
    pub len: u64,
    pub modified: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Debug)]
pub(super) struct LinkComponent {
    pub parent: bool,
}

impl std::fmt::Display for LinkComponent {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str("workspace path contains a link or reparse point")
    }
}

impl std::error::Error for LinkComponent {}

fn link_error(parent: bool) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, LinkComponent { parent })
}

pub(super) fn is_link_error(error: &io::Error) -> Option<&LinkComponent> {
    error.get_ref()?.downcast_ref::<LinkComponent>()
}

#[cfg(unix)]
mod imp {
    use super::*;
    use rustix::fs::{self, AtFlags, Dir, FileType, Mode, OFlags, Stat};
    use std::os::{
        fd::{AsRawFd, OwnedFd},
        unix::ffi::OsStrExt,
    };

    fn metadata(stat: Stat) -> Meta {
        Meta {
            kind: match FileType::from_raw_mode(stat.st_mode) {
                FileType::Directory => Kind::Dir,
                FileType::RegularFile => Kind::File,
                FileType::Symlink => Kind::Link,
                _ => Kind::Other,
            },
            len: u64::try_from(stat.st_size).unwrap_or(0),
            modified: chrono::DateTime::from_timestamp(
                stat.st_mtime as i64,
                stat.st_mtime_nsec as u32,
            ),
        }
    }

    pub(crate) struct Directory(OwnedFd);

    const FLAGS: OFlags = OFlags::RDONLY
        .union(OFlags::DIRECTORY)
        .union(OFlags::NOFOLLOW)
        .union(OFlags::CLOEXEC);

    impl Directory {
        pub(crate) fn open(path: &Path) -> io::Result<Self> {
            use std::path::Component;
            if !path.is_absolute() {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            let mut dir = Self(fs::open("/", FLAGS, Mode::empty())?);
            let mut parts = path.components().peekable();
            while let Some(part) = parts.next() {
                match part {
                    Component::RootDir => (),
                    Component::Normal(name) => {
                        dir = dir.child_unrestricted_volume(name).map_err(|error| {
                            if (error.kind() == io::ErrorKind::NotADirectory
                                || error.raw_os_error() == Some(libc::ELOOP))
                                && dir
                                    .meta(name)
                                    .is_ok_and(|meta| matches!(meta.kind, Kind::Link))
                            {
                                link_error(parts.peek().is_some())
                            } else {
                                error
                            }
                        })?;
                    }
                    _ => return Err(io::ErrorKind::InvalidInput.into()),
                }
            }
            Ok(dir)
        }

        fn child_unrestricted_volume(&self, name: &OsStr) -> io::Result<Self> {
            Ok(Self(fs::openat(&self.0, name, FLAGS, Mode::empty())?))
        }

        pub(crate) fn child(&self, name: &OsStr) -> io::Result<Self> {
            #[cfg(target_os = "linux")]
            match fs::openat2(
                &self.0,
                name,
                FLAGS,
                Mode::empty(),
                fs::ResolveFlags::NO_XDEV | fs::ResolveFlags::NO_SYMLINKS,
            ) {
                Ok(fd) => return Ok(Self(fd)),
                Err(rustix::io::Errno::NOSYS) => (),
                Err(error) => return Err(error.into()),
            }
            self.child_unrestricted_volume(name)
        }

        pub(crate) fn modified(&self) -> Option<chrono::DateTime<chrono::Utc>> {
            fs::fstat(&self.0)
                .ok()
                .and_then(|stat| metadata(stat).modified)
        }

        pub(crate) fn entries(&self) -> io::Result<impl Iterator<Item = io::Result<OsString>>> {
            Ok(Dir::read_from(&self.0)?.filter_map(|entry| match entry {
                Ok(entry) if matches!(entry.file_name().to_bytes(), b"." | b"..") => None,
                Ok(entry) => Some(Ok(
                    OsStr::from_bytes(entry.file_name().to_bytes()).to_owned()
                )),
                Err(error) => Some(Err(error.into())),
            }))
        }

        pub(in crate::management::v2::archived_workspace) fn meta(
            &self,
            name: &OsStr,
        ) -> io::Result<Meta> {
            Ok(metadata(fs::statat(
                &self.0,
                name,
                AtFlags::SYMLINK_NOFOLLOW,
            )?))
        }

        pub(crate) fn link(&self, name: &OsStr) -> io::Result<PathBuf> {
            let target = fs::readlinkat(&self.0, name, Vec::new())?;
            Ok(PathBuf::from(OsStr::from_bytes(target.to_bytes())))
        }

        pub(crate) fn identity(&self) -> io::Result<(u64, u64)> {
            let stat = fs::fstat(&self.0)?;
            Ok((stat.st_dev as u64, stat.st_ino as u64))
        }

        pub(crate) fn command_cwd(&self, command: &mut std::process::Command) -> io::Result<()> {
            use std::os::unix::process::CommandExt;
            let fd = rustix::io::fcntl_dupfd_cloexec(&self.0, 3)?;
            // SAFETY: this closure only calls the async-signal-safe fchdir in
            // the child. It owns the directory descriptor until exec.
            unsafe {
                command.pre_exec(move || {
                    if libc::fchdir(fd.as_raw_fd()) < 0 {
                        Err(io::Error::last_os_error())
                    } else {
                        Ok(())
                    }
                });
            }
            Ok(())
        }
    }
}

#[cfg(windows)]
mod imp {
    use super::*;
    use std::{
        fs::{self, File, OpenOptions},
        os::windows::{
            fs::{MetadataExt, OpenOptionsExt},
            io::AsRawHandle,
        },
    };
    use windows_sys::Win32::Storage::FileSystem::{
        GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION, FILE_ATTRIBUTE_REPARSE_POINT,
        FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ,
        FILE_SHARE_WRITE,
    };

    pub(crate) struct Directory {
        path: PathBuf,
        handle: File,
        // Keep all ancestors open without FILE_SHARE_DELETE while paths are used.
        ancestors: Vec<std::sync::Arc<File>>,
    }

    fn no_follow(path: &Path) -> io::Result<File> {
        let file = OpenOptions::new()
            .read(true)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS)
            .open(path)?;
        let info = file.metadata()?;
        if info.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(link_error(false));
        }
        if !info.is_dir() {
            return Err(io::ErrorKind::NotADirectory.into());
        }
        Ok(file)
    }

    impl Directory {
        pub(crate) fn open(path: &Path) -> io::Result<Self> {
            use std::path::Component;
            let mut parts = path.components().peekable();
            let Some(Component::Prefix(prefix)) = parts.next() else {
                return Err(io::ErrorKind::InvalidInput.into());
            };
            if parts.next() != Some(Component::RootDir) {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            let mut base = PathBuf::from(prefix.as_os_str());
            base.push(r"\");
            let mut handles = Vec::new();
            let mut handle = no_follow(&base).map_err(|error| {
                if is_link_error(&error).is_some() {
                    link_error(parts.peek().is_some())
                } else {
                    error
                }
            })?;
            while let Some(part) = parts.next() {
                let Component::Normal(name) = part else {
                    return Err(io::ErrorKind::InvalidInput.into());
                };
                base.push(name);
                let child = no_follow(&base).map_err(|error| {
                    if is_link_error(&error).is_some() {
                        link_error(parts.peek().is_some())
                    } else {
                        error
                    }
                })?;
                handles.push(std::sync::Arc::new(handle));
                handle = child;
            }
            Ok(Self {
                path: base,
                handle,
                ancestors: handles,
            })
        }

        pub(crate) fn child(&self, name: &OsStr) -> io::Result<Self> {
            let path = self.path.join(name);
            let mut ancestors = self.ancestors.clone();
            ancestors.push(std::sync::Arc::new(self.handle.try_clone()?));
            Ok(Self {
                handle: no_follow(&path)?,
                path,
                ancestors,
            })
        }

        pub(crate) fn entries(&self) -> io::Result<impl Iterator<Item = io::Result<OsString>>> {
            Ok(fs::read_dir(&self.path)?.map(|entry| entry.map(|value| value.file_name())))
        }

        pub(in crate::management::v2::archived_workspace) fn meta(
            &self,
            name: &OsStr,
        ) -> io::Result<Meta> {
            let meta = fs::symlink_metadata(self.path.join(name))?;
            Ok(Meta {
                kind: if meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
                    Kind::Link
                } else if meta.is_dir() {
                    Kind::Dir
                } else if meta.is_file() {
                    Kind::File
                } else {
                    Kind::Other
                },
                len: meta.len(),
                modified: meta.modified().ok().map(Into::into),
            })
        }

        pub(crate) fn link(&self, name: &OsStr) -> io::Result<PathBuf> {
            fs::read_link(self.path.join(name))
        }

        pub(crate) fn identity(&self) -> io::Result<(u64, u64)> {
            let mut info = BY_HANDLE_FILE_INFORMATION::default();
            // SAFETY: the owned handle stays live and the output allocation is writable.
            if unsafe { GetFileInformationByHandle(self.handle.as_raw_handle(), &mut info) } == 0 {
                return Err(io::Error::last_os_error());
            }
            Ok((
                info.dwVolumeSerialNumber.into(),
                (u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow),
            ))
        }

        pub(crate) fn modified(&self) -> Option<chrono::DateTime<chrono::Utc>> {
            self.handle.metadata().ok()?.modified().ok().map(Into::into)
        }

        pub(crate) fn command_cwd(&self, command: &mut std::process::Command) -> io::Result<()> {
            command.current_dir(&self.path);
            Ok(())
        }
    }
}

pub(super) use imp::Directory;

//! Watch first, then validate the observed version or read the file outside
//! every transaction and file fence. Any queued notification
//! invalidates the proof, including overflow, without draining or parsing it.
//! Presence also watches directory entries to cover absent paths. For a
//! required device store, watch the file and its parent directory's own
//! lifetime on Unix. Windows notifications cover the whole directory.
use crate::platform::file_stamp::FileStamp;
use std::{io, path::Path};

pub(crate) struct Proof(os::Watch);

impl Proof {
    /// Arm before reading a required store. Recheck after the read and on
    /// both sides of the speculative edit. No earlier stamp is trusted.
    pub(crate) fn before_read(path: &Path) -> io::Result<Self> {
        let parent = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
        let watch = os::Watch::new(parent, Some(path), false)?;
        if !std::fs::symlink_metadata(path)?.is_file() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Ok(Self(watch))
    }

    pub(crate) fn prepare(path: &Path, stamp: Option<&FileStamp>) -> io::Result<Option<Self>> {
        let parent = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
        let watch = match os::Watch::new(parent, stamp.map(|_| path), true) {
            Ok(watch) => watch,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        // Never infer absence from an unreadable path or a dangling symlink.
        let matches = match std::fs::symlink_metadata(path) {
            Ok(meta) => meta.is_file() && stamp.is_some() && FileStamp::of(path).as_ref() == stamp,
            Err(e) if e.kind() == io::ErrorKind::NotFound => stamp.is_none(),
            Err(e) => return Err(e),
        };
        Ok((matches && watch.quiet()).then_some(Self(watch)))
    }

    /// Monitor directory entry replacement, not database writes. The caller
    /// validates the live instance after installing this watch. Parent rename,
    /// deletion, child replacement and notification overflow invalidate it.
    pub(crate) fn database(path: &Path) -> io::Result<Self> {
        let parent = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
        #[cfg(target_os = "linux")]
        let watch = os::Watch::arm_paths(parent, Some(path), false, true)?;
        #[cfg(not(target_os = "linux"))]
        let watch = os::Watch::new(parent, None, true)?;
        if !std::fs::symlink_metadata(path)?.is_file() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Ok(Self(watch))
    }

    pub(crate) fn current(&self) -> bool {
        self.0.quiet()
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod os {
    use super::*;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

    pub(super) struct Watch {
        queue: OwnedFd,
        #[cfg(target_os = "macos")]
        _files: Vec<std::fs::File>,
    }

    impl Watch {
        pub(super) fn quiet(&self) -> bool {
            let mut event = libc::pollfd {
                fd: self.queue.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: one initialized pollfd for the live queue. No wait, no
            // read. An interrupted poll or a descriptor error also rejects.
            unsafe { libc::poll(&mut event, 1, 0) == 0 }
        }

        #[cfg(target_os = "linux")]
        pub(super) fn new(parent: &Path, file: Option<&Path>, children: bool) -> io::Result<Self> {
            Self::arm_paths(parent, file, children, false)
        }

        #[cfg(target_os = "linux")]
        pub(super) fn arm_paths(parent: &Path, file: Option<&Path>, children: bool, database: bool) -> io::Result<Self> {
            use std::os::unix::ffi::OsStrExt;
            // SAFETY: successful init returns a new fd, owned exactly once.
            let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
            if fd < 0 {
                return Err(io::Error::last_os_error());
            }
            let queue = unsafe { OwnedFd::from_raw_fd(fd) };
            let arm = |path: &Path, mask| -> io::Result<()> {
                let path = std::ffi::CString::new(path.as_os_str().as_bytes())?;
                // SAFETY: queue and NUL-terminated path remain live during the call.
                if unsafe { libc::inotify_add_watch(queue.as_raw_fd(), path.as_ptr(), mask) } < 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            };
            if database {
                // A second opener may chmod the directory or create WAL
                // siblings. Only the two watched names need to stay bound.
                let moves = libc::IN_DONT_FOLLOW | libc::IN_DELETE_SELF | libc::IN_MOVE_SELF;
                arm(parent, moves | libc::IN_ONLYDIR)?;
                // Removing an open inode changes its link count before the
                // last descriptor closes and DELETE_SELF can be delivered.
                arm(file.ok_or(io::ErrorKind::InvalidInput)?, moves | libc::IN_ATTRIB)?;
                return Ok(Self { queue });
            }
            // A required file has its own watch. Atomic replacement changes
            // that inode's link count (IN_ATTRIB), deletes it or moves it.
            // Directory-wide child events would also catch usage.json.
            let mut mask =
                libc::IN_ONLYDIR | libc::IN_DONT_FOLLOW | libc::IN_MOVE_SELF | libc::IN_DELETE_SELF;
            if children {
                mask |= libc::IN_ATTRIB
                    | libc::IN_CREATE
                    | libc::IN_DELETE
                    | libc::IN_MOVED_FROM
                    | libc::IN_MOVED_TO;
            }
            arm(parent, mask)?;
            if let Some(file) = file {
                arm(
                    file,
                    libc::IN_DONT_FOLLOW
                        | libc::IN_ATTRIB
                        | libc::IN_MODIFY
                        | libc::IN_DELETE_SELF
                        | libc::IN_MOVE_SELF,
                )?;
            }
            Ok(Self { queue })
        }

        #[cfg(target_os = "macos")]
        pub(super) fn new(parent: &Path, file: Option<&Path>, children: bool) -> io::Result<Self> {
            use std::os::unix::fs::OpenOptionsExt;
            // SAFETY: successful kqueue() returns a new fd, owned exactly once.
            let fd = unsafe { libc::kqueue() };
            if fd < 0 {
                return Err(io::Error::last_os_error());
            }
            let queue = unsafe { OwnedFd::from_raw_fd(fd) };
            let mut files = Vec::new();
            for path in std::iter::once(parent).chain(file) {
                let handle = std::fs::OpenOptions::new()
                    .read(true)
                    .custom_flags(libc::O_EVTONLY | libc::O_NOFOLLOW)
                    .open(path)?;
                let mut notes = libc::NOTE_DELETE | libc::NOTE_RENAME | libc::NOTE_REVOKE;
                if children || path != parent {
                    notes |=
                        libc::NOTE_WRITE | libc::NOTE_EXTEND | libc::NOTE_ATTRIB | libc::NOTE_LINK;
                }
                let change = libc::kevent {
                    ident: handle.as_raw_fd() as _,
                    filter: libc::EVFILT_VNODE,
                    flags: libc::EV_ADD,
                    fflags: notes,
                    data: 0,
                    udata: std::ptr::null_mut(),
                };
                // SAFETY: submit just the registration with no output slots.
                // The descriptors outlive the watch and no callback is used.
                if unsafe {
                    libc::kevent(fd, &change, 1, std::ptr::null_mut(), 0, std::ptr::null())
                } < 0
                {
                    return Err(io::Error::last_os_error());
                }
                files.push(handle);
            }
            Ok(Self {
                queue,
                _files: files,
            })
        }
    }
}

#[cfg(windows)]
mod os {
    use super::*;
    use std::os::windows::{
        ffi::OsStrExt,
        fs::{MetadataExt, OpenOptionsExt},
    };
    use windows_sys::Win32::{
        Foundation::{HANDLE, INVALID_HANDLE_VALUE, WAIT_TIMEOUT},
        Storage::FileSystem::{
            FindCloseChangeNotification, FindFirstChangeNotificationW,
            FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
            FILE_NOTIFY_CHANGE_ATTRIBUTES, FILE_NOTIFY_CHANGE_FILE_NAME,
            FILE_NOTIFY_CHANGE_LAST_WRITE, FILE_NOTIFY_CHANGE_SIZE, FILE_READ_ATTRIBUTES,
            FILE_SHARE_READ, FILE_SHARE_WRITE,
        },
        System::Threading::WaitForSingleObject,
    };

    pub(super) struct Watch {
        handle: HANDLE,
        _parent: std::fs::File,
    }

    impl Watch {
        pub(super) fn new(parent: &Path, file: Option<&Path>, _children: bool) -> io::Result<Self> {
            // Pin the directory name. The child marker itself remains replaceable.
            let pin = std::fs::OpenOptions::new()
                .access_mode(FILE_READ_ATTRIBUTES)
                .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
                .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
                .open(parent)?;
            if pin.metadata()?.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            let wide: Vec<u16> = parent.as_os_str().encode_wide().chain(Some(0)).collect();
            let mut events = FILE_NOTIFY_CHANGE_FILE_NAME;
            if file.is_some() {
                events |= FILE_NOTIFY_CHANGE_ATTRIBUTES
                    | FILE_NOTIFY_CHANGE_LAST_WRITE
                    | FILE_NOTIFY_CHANGE_SIZE;
            }
            // SAFETY: wide is NUL terminated and live for this call.
            let handle = unsafe { FindFirstChangeNotificationW(wide.as_ptr(), 0, events) };
            if handle == INVALID_HANDLE_VALUE || handle.is_null() {
                return Err(io::Error::last_os_error());
            }
            Ok(Self {
                handle,
                _parent: pin,
            })
        }
        pub(super) fn quiet(&self) -> bool {
            // SAFETY: this watch owns the handle. Never reset a signalled event.
            unsafe { WaitForSingleObject(self.handle, 0) == WAIT_TIMEOUT }
        }
    }
    impl Drop for Watch {
        fn drop(&mut self) {
            // SAFETY: a single close for each successfully created notification.
            unsafe {
                FindCloseChangeNotification(self.handle);
            }
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
mod os {
    use super::*;
    pub(super) struct Watch;
    impl Watch {
        pub(super) fn new(_: &Path, _: Option<&Path>, _: bool) -> io::Result<Self> {
            Err(io::ErrorKind::Unsupported.into())
        }
        pub(super) fn quiet(&self) -> bool {
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, path::PathBuf};

    fn root() -> PathBuf {
        let dir = std::env::temp_dir().join(format!("presence-proof-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&dir).unwrap();
        dir
    }

    #[test]
    fn creation_and_removal_cannot_restore_a_missing_proof() {
        let dir = root();
        let path = dir.join("marker.json");
        let proof = Proof::prepare(&path, None).unwrap().unwrap();
        assert!(proof.current());
        fs::write(&path, b"[]").unwrap();
        fs::remove_file(&path).unwrap();
        assert!(!proof.current());
        drop(proof);
        fs::create_dir(&path).unwrap();
        assert!(Proof::prepare(&path, None).unwrap().is_none());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn replacement_and_in_place_writes_invalidate_marker() {
        let dir = root();
        let path = dir.join("marker.json");
        let tmp = dir.join("replacement");
        fs::write(&path, b"aa").unwrap();
        fs::write(&tmp, b"bb").unwrap();
        let arm = || {
            let stamp = FileStamp::of(&path).unwrap();
            Proof::prepare(&path, Some(&stamp)).unwrap().unwrap()
        };
        let old = arm();
        assert!(old.current());
        fs::rename(tmp, &path).unwrap();
        assert!(!old.current());
        drop(old);
        let next = arm();
        fs::write(&path, b"cc").unwrap();
        assert!(!next.current());
        drop(next);
        fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn required_store_detects_replace_while_old_inode_is_open_and_linked() {
        let dir = root();
        let path = dir.join("tokens.json");
        let temp = dir.join("replacement");
        fs::write(&path, b"old").unwrap();
        fs::hard_link(&path, dir.join("old-link")).unwrap();
        let _open = fs::File::open(&path).unwrap();
        let proof = Proof::before_read(&path).unwrap();
        fs::write(&temp, b"new").unwrap();
        assert!(proof.current());
        fs::rename(&temp, &path).unwrap();
        assert!(!proof.current());
        let edited = Proof::before_read(&path).unwrap();
        fs::write(&path, b"old").unwrap();
        assert!(!edited.current());
        let removed = Proof::before_read(&path).unwrap();
        fs::remove_file(&path).unwrap();
        assert!(!removed.current());
        fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn replaced_directory_link_cannot_redirect_a_watch() {
        let dir = root();
        let target = dir.join("real");
        let link = dir.join("alias");
        fs::create_dir(&target).unwrap();
        std::os::unix::fs::symlink(&target, &link).unwrap();
        // A watch following the link would stay on "real" if "alias" moved.
        assert!(!matches!(
            Proof::prepare(&link.join("marker"), None),
            Ok(Some(_))
        ));
        fs::write(target.join("store"), b"current").unwrap();
        assert!(Proof::before_read(&link.join("store")).is_err());
        let alias = target.join("alias");
        std::os::unix::fs::symlink(target.join("store"), &alias).unwrap();
        assert!(Proof::before_read(&alias).is_err());
        fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn dangling_marker_is_not_absence() {
        let dir = root();
        let path = dir.join("marker.json");
        std::os::unix::fs::symlink(dir.join("missing"), &path).unwrap();
        assert!(Proof::prepare(&path, None).unwrap().is_none());
        fs::remove_dir_all(dir).unwrap();
    }
}

use super::*;
use rustix::fs::{openat2, Mode, OFlags, ResolveFlags, CWD};
use std::{
    ffi::{CString, OsString},
    fs::File,
    io::{self, Read},
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        unix::{ffi::OsStrExt, fs::MetadataExt},
    },
    path::Path,
    sync::Arc,
};

pub(super) struct Signal(Arc<OwnedFd>);
impl Signal {
    pub fn new(cancel: &Cancel) -> Check<Self> {
        // SAFETY: eventfd returns a new fd on success.
        let fd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        if fd < 0 {
            return Err(IO);
        }
        let signal = Arc::new(unsafe { OwnedFd::from_raw_fd(fd) });
        let weak = Arc::downgrade(&signal);
        cancel.on_cancel(move || {
            if let Some(fd) = weak.upgrade() {
                let one = 1_u64.to_ne_bytes();
                // SAFETY: the eventfd stays live across this eight-byte write.
                while unsafe { libc::write(fd.as_raw_fd(), one.as_ptr().cast(), one.len()) } < 0
                    && io::Error::last_os_error().kind() == io::ErrorKind::Interrupted
                {
                }
            }
        });
        Ok(Self(signal))
    }

    fn ready(&self, fd: &impl AsRawFd, ctx: &Context) -> Check<bool> {
        let mut fds = [self.0.as_raw_fd(), fd.as_raw_fd()].map(|fd| libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        });
        loop {
            let remaining = left(ctx);
            if remaining.is_zero() {
                return Ok(false);
            }
            let millis = remaining.as_millis().clamp(1, i32::MAX as u128) as i32;
            // SAFETY: both descriptors are borrowed, fds has two writable entries.
            let n = unsafe { libc::poll(fds.as_mut_ptr(), 2, millis) };
            if n < 0 {
                if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(IO);
            }
            if n == 0 {
                continue;
            }
            if fds[0].revents != 0 {
                return Ok(false);
            }
            if fds[1].revents & libc::POLLIN != 0 {
                return Ok(true);
            }
            return Err(IO);
        }
    }
}

pub(super) fn boot() -> Check<String> {
    let id = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").map_err(|_| PROCESS)?;
    uuid::Uuid::parse_str(id.trim())
        .map(|v| v.to_string())
        .map_err(|_| PROCESS)
}

pub(super) struct Process {
    fd: OwnedFd,
    pub started: u64,
}

pub(super) fn process(pid: u32) -> Check<Option<Process>> {
    // SAFETY: two integer arguments; the new pidfd is owned only on success.
    let raw = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0u32) };
    if raw < 0 {
        return match io::Error::last_os_error().raw_os_error() {
            Some(libc::ESRCH) => Ok(None),
            _ => Err(PROCESS),
        };
    }
    let fd = unsafe { OwnedFd::from_raw_fd(raw as i32) };
    let identity = (|| {
        let status = std::fs::read_to_string(format!("/proc/{pid}/status")).map_err(|_| PROCESS)?;
        let uids = status
            .lines()
            .find_map(|line| line.strip_prefix("Uid:"))
            .ok_or(PROCESS)?;
        let uid = unsafe { libc::geteuid() }.to_string();
        if uids.split_whitespace().count() != 4 || uids.split_whitespace().any(|id| id != uid) {
            return Err(DENIED);
        }
        crate::platform::process::process_start_ticks(pid).map_err(|_| PROCESS)
    })();
    // A concurrent exit or PID replacement must not bind a new /proc entry
    // to the original pidfd. A zombie already counts as exited.
    let mut state = libc::pollfd {
        fd: fd.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    if unsafe { libc::poll(&mut state, 1, 0) } < 0 {
        return Err(PROCESS);
    }
    if state.revents & libc::POLLIN != 0 {
        return Ok(None);
    }
    if state.revents != 0 {
        return Err(PROCESS);
    }
    Ok(Some(Process {
        fd,
        started: identity?,
    }))
}

impl Process {
    pub fn wait(&self, ctx: &Context, cancel: &Cancel) -> Check<()> {
        Signal::new(cancel)?.ready(&self.fd, ctx)?;
        Ok(())
    }
}

const WITHIN: ResolveFlags = ResolveFlags::NO_SYMLINKS
    .union(ResolveFlags::BENEATH)
    .union(ResolveFlags::NO_XDEV);

pub(super) struct Parent {
    dir: File,
    path: PathBuf,
    name: OsString,
}

impl Parent {
    pub fn open(root: &Path, relative: &Path) -> Check<Self> {
        let flags = OFlags::CLOEXEC | OFlags::DIRECTORY | OFlags::RDONLY;
        let base = openat2(CWD, root, flags, Mode::empty(), ResolveFlags::NO_SYMLINKS)
            .map_err(|_| DENIED)?;
        let parent = relative.parent().ok_or(INVALID)?;
        let dir = if parent.as_os_str().is_empty() {
            base
        } else {
            openat2(&base, parent, flags, Mode::empty(), WITHIN).map_err(|_| DENIED)?
        };
        Ok(Self {
            dir: dir.into(),
            path: root.join(parent),
            name: relative.file_name().ok_or(INVALID)?.to_owned(),
        })
    }

    pub fn stamp(&self) -> Check<Option<Stamp>> {
        // Refuse an ancestor moved out of the workspace during setup.
        let link = format!("/proc/self/fd/{}", self.dir.as_raw_fd());
        if std::fs::read_link(&link).map_err(|_| DENIED)? != self.path {
            return Err(DENIED);
        }
        let stamp = self.current()?;
        if std::fs::read_link(&link).map_err(|_| DENIED)? != self.path {
            return Err(DENIED);
        }
        Ok(stamp)
    }

    fn current(&self) -> Check<Option<Stamp>> {
        // O_PATH does not activate a FIFO or device. Check readability only
        // through the already verified regular file descriptor.
        let fd = match openat2(
            &self.dir,
            &self.name,
            OFlags::CLOEXEC | OFlags::PATH,
            Mode::empty(),
            WITHIN,
        ) {
            Ok(fd) => File::from(fd),
            Err(rustix::io::Errno::NOENT) => return Ok(None),
            Err(_) => return Err(DENIED),
        };
        let meta = fd.metadata().map_err(|_| IO)?;
        if !meta.is_file() || meta.nlink() != 1 {
            return Err(DENIED);
        }
        let _readable =
            File::open(format!("/proc/self/fd/{}", fd.as_raw_fd())).map_err(|_| DENIED)?;
        Ok(Some(Stamp {
            volume: meta.dev(),
            file: meta.ino(),
            size: meta.size(),
            modified: meta.mtime(),
            fraction: meta.mtime_nsec(),
        }))
    }

    pub fn watch(&self) -> Check<Watch> {
        let path =
            CString::new(format!("/proc/self/fd/{}", self.dir.as_raw_fd())).map_err(|_| IO)?;
        // SAFETY: ownership of the new inotify queue is transferred to File.
        let fd = unsafe { libc::inotify_init1(libc::IN_CLOEXEC | libc::IN_NONBLOCK) };
        if fd < 0 {
            return Err(IO);
        }
        let queue = unsafe { File::from_raw_fd(fd) };
        let mask = libc::IN_ATTRIB
            | libc::IN_CREATE
            | libc::IN_DELETE
            | libc::IN_MOVE
            | libc::IN_MODIFY
            | libc::IN_CLOSE_WRITE
            | libc::IN_DELETE_SELF
            | libc::IN_MOVE_SELF
            | libc::IN_ONLYDIR;
        if unsafe { libc::inotify_add_watch(fd, path.as_ptr(), mask) } < 0 {
            return Err(IO);
        }
        Ok(Watch {
            queue,
            name: self.name.clone(),
        })
    }
}

pub(super) struct Watch {
    queue: File,
    name: OsString,
}
impl Watch {
    pub fn wait(&mut self, ctx: &Context, signal: &Signal) -> Check<()> {
        let mut data = [0_u8; 16 * 1024];
        while signal.ready(&self.queue, ctx)? {
            let n = match self.queue.read(&mut data) {
                Ok(0) => return Err(IO),
                Ok(n) => n,
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
                    ) =>
                {
                    continue
                }
                Err(_) => return Err(IO),
            };
            let mut bytes = &data[..n];
            while !bytes.is_empty() {
                let len = std::mem::size_of::<libc::inotify_event>();
                if bytes.len() < len {
                    return Err(IO);
                }
                // SAFETY: the fixed-size header is present, alignment unspecified.
                let event = unsafe {
                    bytes
                        .as_ptr()
                        .cast::<libc::inotify_event>()
                        .read_unaligned()
                };
                let end = len.checked_add(event.len as usize).ok_or(IO)?;
                let name = bytes
                    .get(len..end)
                    .ok_or(IO)?
                    .split(|b| *b == 0)
                    .next()
                    .ok_or(IO)?;
                // Nameless events include queue overflow and changes of the parent.
                if name.is_empty() || name == self.name.as_bytes() {
                    return Ok(());
                }
                bytes = &bytes[end..];
            }
        }
        Ok(())
    }
}

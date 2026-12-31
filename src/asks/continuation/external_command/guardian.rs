//! The daemon may die after cancellation was durably recorded. The direct
//! child's parent-death signal cannot cover grandchildren. A tiny independent
//! waiter therefore holds one already-opened cgroup.kill and a daemon pidfd.
//! It has no executable command or user input to interpret.
use super::*;
use std::ffi::CString;
use std::os::{
    fd::FromRawFd,
    unix::{ffi::OsStrExt, net::UnixStream},
};

pub(super) struct Guardian {
    channel: UnixStream,
    pid: libc::pid_t,
}

impl Guardian {
    pub(super) fn arm(kill: &File, path: &Path) -> Check<Self> {
        let name = CString::new(path.as_os_str().as_bytes()).map_err(|_| ISOLATION)?;
        let (channel, peer) = UnixStream::pair().map_err(|_| ISOLATION)?;
        let pid = std::process::id();
        // SAFETY: pidfd_open returns an owned fd or -1, never a borrowed fd.
        let owner = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0u32) };
        if owner < 0 {
            return Err(ISOLATION);
        }
        let owner = unsafe { File::from_raw_fd(owner as i32) };
        let fds = [owner.as_raw_fd(), peer.as_raw_fd(), kill.as_raw_fd()];
        if fds.iter().any(|&fd| fd < 3) {
            return Err(ISOLATION);
        }
        let name_ptr = name.as_ptr();
        // SAFETY: child executes only raw, async-signal-safe operations,
        // never returns to Rust and does not allocate or acquire locks.
        let pid = checked_operation!(ProcessStart, unsafe { libc::fork() });
        if pid < 0 {
            return Err(ISOLATION);
        }
        if pid == 0 {
            unsafe { watch(fds, name_ptr) }
        }
        drop(peer);
        let mut guard = Self { channel, pid };
        let mut armed = [0];
        guard
            .channel
            .set_read_timeout(Some(Duration::from_secs(2)))
            .map_err(|_| ISOLATION)?;
        guard
            .channel
            .read_exact(&mut armed)
            .map_err(|_| ISOLATION)?;
        if armed != [1] {
            return Err(ISOLATION);
        }
        Ok(guard)
    }
}

impl Drop for Guardian {
    fn drop(&mut self) {
        // Ordinary teardown has already stopped the tree. Wake and reap
        // even if another concurrent fork briefly holds a copy of the socket.
        let _ = self.channel.shutdown(std::net::Shutdown::Both);
        loop {
            // SAFETY: this instance owns exactly this direct child.
            if checked_operation!(ProcessWait, unsafe {
                libc::waitpid(self.pid, std::ptr::null_mut(), 0)
            }) >= 0
                || io::Error::last_os_error().kind() != io::ErrorKind::Interrupted
            {
                break;
            }
        }
    }
}

unsafe fn watch(fds: [i32; 3], name: *const libc::c_char) -> ! {
    // SAFETY: called only in the post-fork child, all three fds are above
    // stderr, and name points into the forked copy of a live CString.
    unsafe {
        if libc::prctl(libc::PR_SET_DUMPABLE, 0, 0, 0, 0) != 0
            || libc::dup2(fds[0], 0) < 0
            || libc::dup2(fds[1], 1) < 0
            || libc::dup2(fds[2], 2) < 0
            || libc::syscall(libc::SYS_close_range, 3u32, u32::MAX, 0u32) != 0
            || libc::send(1, [1u8].as_ptr().cast(), 1, libc::MSG_NOSIGNAL) != 1
        {
            libc::_exit(1);
        }
        let mut events = [
            libc::pollfd {
                fd: 0,
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: 1,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        while libc::poll(events.as_mut_ptr(), 2, -1) < 0 && *libc::__errno_location() == libc::EINTR
        {
        }
        // A removed cgroup rejects a write through its old descriptor. Never
        // resolve a replacement cgroup, look up a PID or traverse other jobs.
        if libc::write(2, b"1".as_ptr().cast(), 1) == 1 {
            let pause = libc::timespec {
                tv_sec: 0,
                tv_nsec: 10_000_000,
            };
            for _ in 0..200 {
                if libc::rmdir(name) == 0 || *libc::__errno_location() != libc::EBUSY {
                    break;
                }
                libc::nanosleep(&pause, std::ptr::null_mut());
            }
        }
        libc::_exit(0);
    }
}

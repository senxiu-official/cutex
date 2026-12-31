//! Per-session, cross-process launch lock (audit3 P2-2, W4-stock review 2).
//!
//! A stock start or exact replay may run in the Agent Bus process while the
//! launch-claim sweep runs in Management. Session lanes and the execution
//! lock are process-local, and the start releases the host fence while it
//! waits for readiness, so none of them keeps the sweep from stopping a
//! runtime that a replay is bringing back. This kernel lock does:
//!
//! - a stock start/replay holds it from reading its receipt until Ready is
//!   committed or the failure is settled, readiness wait included;
//! - the sweep holds it from its pre-stop check until the stop is committed.
//!
//! Nobody ever waits for it: both sides only try, and a busy lock is a
//! retryable hostBusy with nothing stopped or written. Taking it therefore
//! fits under any other lock (lane, execution lock, host fence) without an
//! ordering cycle; holding it, the sweep may block on the execution lock and
//! the host fence because no holder of those waits for this lock.
//!
//! The kernel drops the lock when the holding process exits; the lock file
//! itself carries no state. The descriptor is close-on-exec, so a runtime
//! child never inherits it once it executes (the stock publication lease is
//! the opposite: the child inherits it, so it cannot tell a replay apart
//! from a live wedged child and is not reused here).
use crate::role_revision::CutexSessionId;
use anyhow::Context;
use fs2::FileExt;
use sha2::Digest;
use std::path::{Path, PathBuf};

/// A held per-session launch lock. Dropping it releases the lock.
#[derive(Debug)]
pub struct SessionLaunchLock {
    file: std::fs::File,
    timer: crate::platform::lock_accounting::runtime::Timer,
}

impl Drop for SessionLaunchLock {
    fn drop(&mut self) {
        if FileExt::unlock(&self.file).is_ok() { self.timer.finish(); }
    }
}

/// Where the lock for `id` lives, next to the session store at `store_path`.
pub fn session_launch_lock_path(store_path: &Path, id: &CutexSessionId) -> anyhow::Result<PathBuf> {
    let root = store_path
        .parent()
        .context("session store parent missing")?
        .join("runtime/stock-launch-locks");
    let digest = sha2::Sha256::digest(id.as_str().as_bytes());
    let name: String = digest.iter().take(16).map(|b| format!("{b:02x}")).collect();
    Ok(root.join(format!("{name}.lock")))
}

/// Try the per-session launch lock without waiting. `None`: another start,
/// replay or sweep (in this or another process) holds it.
pub fn try_session_launch_lock(
    store_path: &Path,
    id: &CutexSessionId,
) -> anyhow::Result<Option<SessionLaunchLock>> {
    let path = session_launch_lock_path(store_path, id)?;
    let dir = path.parent().context("launch lock directory")?;
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    }
    builder.create(dir).context("creating the stock launch lock directory")?;
    let mut options = std::fs::OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        // std opens close-on-exec; refuse a planted symlink.
        options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    let file = options
        .open(&path)
        .with_context(|| format!("opening the stock launch lock {}", path.display()))?;
    let wait = crate::platform::lock_accounting::runtime::Wait::start();
    match FileExt::try_lock_exclusive(&file) {
        Ok(()) => Ok(Some(SessionLaunchLock { file, timer: wait.acquired("session_launch", "exclusive") })),
        Err(error) if lock_contended(&error) => Ok(None),
        Err(error) => Err(anyhow::Error::new(error).context("locking the stock launch lock")),
    }
}

/// Contention only, by OS error code (lock-slim-da3d suggestion 2): on
/// Windows LockFileEx reports ERROR_LOCK_VIOLATION, whose `ErrorKind` is
/// uncategorized like many real failures; on Unix flock reports EWOULDBLOCK.
/// Any other error is a failure, never "busy".
fn lock_contended(error: &std::io::Error) -> bool {
    let Some(code) = error.raw_os_error() else { return false };
    if Some(code) == fs2::lock_contended_error().raw_os_error() {
        return true;
    }
    #[cfg(unix)]
    {
        code == libc::EWOULDBLOCK || code == libc::EAGAIN
    }
    #[cfg(windows)]
    {
        // ERROR_LOCK_VIOLATION (33), ERROR_SHARING_VIOLATION (32).
        code == 33 || code == 32
    }
    #[cfg(not(any(unix, windows)))]
    {
        false
    }
}

/// The lock was busy: a launch of this agent is in progress (or its failed
/// runtime is being stopped) in this or another process. Nothing was done.
/// Wraps [`crate::asks::pause_admission::Deferred`] (retryable hostBusy).
pub fn session_launch_busy(id: &CutexSessionId) -> anyhow::Error {
    anyhow::Error::new(crate::asks::pause_admission::Deferred).context(format!(
        "host_busy: a launch of agent {} is in progress or its failed runtime is being stopped; retry shortly",
        id.as_str()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn independent_handles_exclude_each_other_and_release_on_drop() {
        let root = std::env::temp_dir().join(format!("cutex-launch-lock-{}", uuid::Uuid::new_v4()));
        let store = root.join("cutex-sessions.json");
        let id = CutexSessionId::new("cutex.launch-lock-a").unwrap();
        let other = CutexSessionId::new("cutex.launch-lock-b").unwrap();
        let held = try_session_launch_lock(&store, &id).unwrap().expect("free");
        // A second, independently opened handle (as another process has) is refused.
        assert!(try_session_launch_lock(&store, &id).unwrap().is_none());
        // Per session: another agent is unaffected.
        let other_held = try_session_launch_lock(&store, &other).unwrap().expect("other session free");
        drop(held);
        assert!(try_session_launch_lock(&store, &id).unwrap().is_some(), "released on drop");
        drop(other_held);
        let busy = session_launch_busy(&id);
        assert!(crate::asks::pause_admission::is_deferred(&busy));
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn only_contention_codes_count_as_busy() {
        assert!(lock_contended(&fs2::lock_contended_error()));
        assert!(!lock_contended(&std::io::Error::new(std::io::ErrorKind::Other, "no code")));
        assert!(!lock_contended(&std::io::Error::from(std::io::ErrorKind::PermissionDenied)));
        #[cfg(unix)]
        assert!(!lock_contended(&std::io::Error::from_raw_os_error(libc::EBADF)));
    }

    const CHILD_STORE: &str = "CUTEX_TEST_LAUNCH_LOCK_CHILD_STORE";
    const CHILD_ID: &str = "CUTEX_TEST_LAUNCH_LOCK_CHILD_ID";

    /// Helper for the two-process test: a no-op unless the parent test
    /// re-runs this binary with the variables set. Then it holds the launch
    /// lock (as an Agent Bus start/replay does) until stdin closes.
    #[test]
    fn launch_lock_child_process() {
        let (Ok(store), Ok(id)) = (crate::config::env::var(CHILD_STORE), crate::config::env::var(CHILD_ID)) else { return };
        let id = CutexSessionId::new(id).unwrap();
        let held = try_session_launch_lock(std::path::Path::new(&store), &id).unwrap();
        println!("{}", if held.is_some() { "LAUNCH_LOCK_HELD" } else { "LAUNCH_LOCK_BUSY" });
        use std::io::Write;
        std::io::stdout().flush().unwrap();
        let mut sink = Vec::new();
        let _ = std::io::Read::read_to_end(&mut std::io::stdin(), &mut sink);
        drop(held);
    }

    /// Wait at most 30 s for an owned test child; kill it past that.
    fn wait_bounded(child: &mut std::process::Child) -> bool {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                return status.success();
            }
            if std::time::Instant::now() > deadline {
                let _ = child.kill();
                let _ = child.wait();
                return false;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    }

    /// Two processes of the same version: a start/replay holding the lock in
    /// one process keeps the other from taking it (and the reverse); when the
    /// holder exits, or is killed, the kernel releases it. The child is this
    /// test binary, started and ended by this test only.
    #[test]
    fn the_launch_lock_excludes_another_process_and_dies_with_it() {
        use std::io::{BufRead, BufReader};
        let root = std::env::temp_dir().join(format!("cutex-launch-lock-2p-{}", uuid::Uuid::new_v4()));
        let store = root.join("cutex-sessions.json");
        let id = CutexSessionId::new("cutex.launch-lock-two-process").unwrap();
        let start_child = || {
            let mut child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["agent_management::launch_lock::tests::launch_lock_child_process", "--exact", "--nocapture", "--test-threads=1"])
                .env_remove(crate::config::env::current_name(CHILD_STORE).as_ref())
                .env(CHILD_STORE, &store)
                .env_remove(crate::config::env::current_name(CHILD_ID).as_ref())
                .env(CHILD_ID, id.as_str())
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::null())
                .spawn()
                .unwrap();
            // libtest prints "test <name> ... " before the child's own
            // output on the same line: search the line. A reader thread and
            // a deadline keep parent and child from waiting on each other
            // forever (the child waits for stdin EOF).
            let stdout = child.stdout.take().unwrap();
            let (found, seen) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                for line in BufReader::new(stdout).lines() {
                    let Ok(line) = line else { break };
                    for state in ["LAUNCH_LOCK_HELD", "LAUNCH_LOCK_BUSY"] {
                        if line.contains(state) {
                            let _ = found.send(state);
                            // Keep the pipe open for libtest's final status after stdin EOF.
                            // Closing it here makes a successful child fail with BrokenPipe.
                            break;
                        }
                    }
                }
            });
            match seen.recv_timeout(std::time::Duration::from_secs(60)) {
                Ok(state) => (child, state.to_string()),
                Err(_) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("the launch-lock child process reported no state within 60 s");
                }
            }
        };
        // The other process holds it: this one cannot take it.
        let (mut child, state) = start_child();
        assert_eq!(state, "LAUNCH_LOCK_HELD");
        assert!(try_session_launch_lock(&store, &id).unwrap().is_none(), "held in another process");
        drop(child.stdin.take()); // the child settles and exits
        assert!(wait_bounded(&mut child), "the child exits once its stdin closes");
        let mine = try_session_launch_lock(&store, &id).unwrap().expect("released when the holder exited");
        // The reverse: this process holds it, the other sees it busy.
        let (mut child, state) = start_child();
        assert_eq!(state, "LAUNCH_LOCK_BUSY");
        drop(child.stdin.take());
        assert!(wait_bounded(&mut child), "the child exits once its stdin closes");
        drop(mine);
        // A holder killed mid-launch leaves no stale lock.
        let (mut child, state) = start_child();
        assert_eq!(state, "LAUNCH_LOCK_HELD");
        child.kill().unwrap();
        let _ = child.wait();
        assert!(try_session_launch_lock(&store, &id).unwrap().is_some(), "released by the kernel");
        let _ = std::fs::remove_dir_all(root);
    }
}

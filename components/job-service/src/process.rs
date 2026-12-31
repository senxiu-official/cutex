use crate::model::{ExecutionObservation, JobError};
use std::collections::{BTreeMap, HashSet};
use std::fs::File;
use std::io::{Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::thread;
use std::time::Duration;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

pub(crate) const EXECUTION_OBSERVATION_BASIS: &str = "runner_release_to_wait_v1";

pub(crate) struct ExecutionStart {
    pub monotonic: Instant,
    pub wall_epoch_millis: Option<u64>,
}

pub(crate) fn epoch_millis(value: SystemTime) -> Option<u64> {
    value
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| u64::try_from(duration.as_millis()).ok())
}

pub(crate) fn complete_observation(
    observation: &mut ExecutionObservation,
    exit_wall: SystemTime,
    elapsed: Duration,
) {
    let exit = epoch_millis(exit_wall);
    observation.exit_observed_at_epoch_millis =
        match (observation.start_observed_at_epoch_millis, exit) {
            (Some(start), Some(end)) if end < start => None,
            (_, value) => value,
        };
    observation.observed_run_duration_millis = u64::try_from(elapsed.as_millis()).ok();
}

pub(crate) struct LiveProcess {
    pub pid: u32,
    pub start_ticks: u64,
    liveness_write: Option<OwnedFd>,
    pub cancelled: Arc<AtomicBool>,
}

pub(crate) struct Spawned {
    pub child: Child,
    pub launcher_status: File,
    pub live: LiveProcess,
    pub stdout_observed: Arc<AtomicU64>,
    pub stderr_observed: Arc<AtomicU64>,
    pub stdout_drain: thread::JoinHandle<std::io::Result<()>>,
    pub stderr_drain: thread::JoinHandle<std::io::Result<()>>,
    pub execution_start: ExecutionStart,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_contained(
    current_exe: &Path,
    launcher: &str,
    sandbox_json: &str,
    argv: &[String],
    cwd: &str,
    env: &BTreeMap<String, String>,
    stdout_path: &Path,
    stderr_path: &Path,
    output_limit: u64,
    cancel_grace: Duration,
) -> Result<Spawned, JobError> {
    let (gate_read, gate_write) = pipe()?;
    let (live_read, live_write) = pipe()?;
    let (report_read, report_write) = pipe()?;
    let gate_fd = gate_read.as_raw_fd();
    let live_fd = live_read.as_raw_fd();
    let report_fd = report_write.as_raw_fd();

    let mut command = Command::new(current_exe);
    command
        .arg("__supervisor")
        .arg(live_fd.to_string())
        .arg(report_fd.to_string())
        .arg(cancel_grace.as_millis().to_string())
        .arg(gate_fd.to_string())
        .arg(launcher)
        .arg(sandbox_json)
        .arg(cwd)
        .arg("--")
        .args(argv)
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .envs(env)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);
    unsafe {
        command.pre_exec(move || {
            set_cloexec(gate_fd, false)?;
            set_cloexec(live_fd, false)?;
            set_cloexec(report_fd, false)
        });
    }
    let mut child = command.spawn()?;
    drop(gate_read);
    drop(live_read);
    drop(report_write);
    let mut launcher_status = File::from(report_read);
    let setup = (|| -> Result<_, JobError> {
        let mut pid_bytes = [0; 4];
        launcher_status.read_exact(&mut pid_bytes)?;
        let pid = u32::from_ne_bytes(pid_bytes);
        let start_ticks = process_start_ticks(pid)?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| JobError::Invalid("runner stdout unavailable".into()))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| JobError::Invalid("runner stderr unavailable".into()))?;
        let stdout_observed = Arc::new(AtomicU64::new(0));
        let stderr_observed = Arc::new(AtomicU64::new(0));
        let stdout_drain = drain_bounded(
            stdout,
            stdout_path,
            output_limit,
            Arc::clone(&stdout_observed),
        )?;
        let stderr_drain = drain_bounded(
            stderr,
            stderr_path,
            output_limit,
            Arc::clone(&stderr_observed),
        )?;
        let execution_start = ExecutionStart {
            monotonic: Instant::now(),
            wall_epoch_millis: epoch_millis(SystemTime::now()),
        };
        File::from(gate_write).write_all(&[1])?;
        Ok((
            pid,
            start_ticks,
            stdout_observed,
            stderr_observed,
            stdout_drain,
            stderr_drain,
            execution_start,
        ))
    })();
    let (
        pid,
        start_ticks,
        stdout_observed,
        stderr_observed,
        stdout_drain,
        stderr_drain,
        execution_start,
    ) = match setup {
        Ok(setup) => setup,
        Err(error) => {
            drop(live_write);
            let _ = child.wait();
            return Err(error);
        }
    };
    Ok(Spawned {
        child,
        launcher_status,
        live: LiveProcess {
            pid,
            start_ticks,
            liveness_write: Some(live_write),
            cancelled: Arc::new(AtomicBool::new(false)),
        },
        stdout_observed,
        stderr_observed,
        stdout_drain,
        stderr_drain,
        execution_start,
    })
}

pub(crate) fn drain_bounded<R: Read + Send + 'static>(
    mut input: R,
    path: &Path,
    limit: u64,
    observed: Arc<AtomicU64>,
) -> Result<thread::JoinHandle<std::io::Result<()>>, JobError> {
    let mut output = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(path)?;
    let tail_path = path.with_file_name(format!(
        "{}.tail",
        path.file_name().expect("output filename").to_string_lossy()
    ));
    Ok(thread::spawn(move || {
        let mut tail = std::collections::VecDeque::new();
        let tail_limit = (limit / 2) as usize;
        let mut kept = 0u64;
        let mut buffer = [0u8; 8192];
        loop {
            let n = input.read(&mut buffer)?;
            if n == 0 {
                break;
            }
            observed.fetch_add(n as u64, Ordering::Relaxed);
            tail.extend(&buffer[..n]);
            if tail.len() > tail_limit {
                tail.drain(..tail.len() - tail_limit);
            }
            if kept < limit {
                let take = n.min((limit - kept) as usize);
                output.write_all(&buffer[..take])?;
                kept += take as u64;
            }
        }
        let total = observed.load(Ordering::Relaxed);
        if total > limit {
            // Sidecar starts with the original byte offset, followed by the final tail.
            // Publish only once drained; running reads retain their prefix semantics.
            let temporary = tail_path.with_extension("tail.tmp");
            let mut saved = std::fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o600)
                .open(&temporary)?;
            saved.write_all(&(total - tail.len() as u64).to_le_bytes())?;
            saved.write_all(tail.make_contiguous())?;
            saved.sync_all()?;
            output.set_len(limit - tail_limit as u64)?;
            std::fs::rename(temporary, tail_path)?;
        }
        output.flush()?;
        output.sync_all()
    }))
}

pub(crate) fn cancel(process: &mut LiveProcess) -> Result<(), JobError> {
    if process.cancelled.load(Ordering::Acquire) {
        return Ok(());
    }
    if process_start_ticks(process.pid)? != process.start_ticks {
        return Err(JobError::Conflict("process birth identity changed".into()));
    }
    process.cancelled.store(true, Ordering::Release);
    // EOF also requests cleanup if the service exits unexpectedly.
    drop(process.liveness_write.take());
    Ok(())
}

pub(crate) fn supervisor_main(args: &[String]) -> Result<(), JobError> {
    if args.len() < 9 {
        return Err(JobError::Invalid("invalid private supervisor invocation".into()));
    }
    let liveness = inherited_file(&args[0])?;
    let mut report = inherited_file(&args[1])?;
    let grace = Duration::from_millis(args[2].parse().map_err(|_| {
        JobError::Invalid("invalid cancel grace".into())
    })?);
    let gate = inherited_file(&args[3])?;
    let gate_fd = gate.as_raw_fd();

    // Keep any orphaned sandbox descendants under this job, including those
    // that move to a new session and cannot be signalled via the launcher PGID.
    if unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    // The cleanup loop uses this task's own child list. Verify procfs before launch.
    File::open("/proc/thread-self/children")?;

    let mut command = Command::new(std::env::current_exe()?);
    command
        .arg("__runner")
        .args(&args[3..])
        .process_group(0);
    unsafe {
        command.pre_exec(move || set_cloexec(gate_fd, false));
    }
    let mut launcher = command.spawn()?;
    drop(gate);
    let _ = report.write_all(&launcher.id().to_ne_bytes());

    let mut asked_to_exit = HashSet::new();
    let status = wait_for_launcher(&mut launcher, &liveness, grace, &mut asked_to_exit);
    let deadline = match status {
        Ok((status, deadline)) => {
            // Report the actual launcher wait before sweeping descendants or draining output.
            let _ = report.write_all(&status.into_raw().to_ne_bytes());
            deadline
        }
        Err(_) => {
            let _ = launcher.kill();
            let _ = launcher.wait();
            None
        }
    };
    reap_descendants(deadline, &mut asked_to_exit)?;
    status?;
    Ok(())
}

fn wait_for_launcher(
    launcher: &mut Child,
    liveness: &File,
    grace: Duration,
    asked_to_exit: &mut HashSet<libc::pid_t>,
) -> std::io::Result<(ExitStatus, Option<Instant>)> {
    let interval = Duration::from_millis(20);
    let mut watch = libc::pollfd {
        fd: liveness.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    // Do not reap the launcher before signalling its group. Its unreaped PID
    // pins the PGID even when the launcher is already a zombie.
    loop {
        match unsafe { libc::poll(&mut watch, 1, interval.as_millis() as i32) } {
            -1 => {
                let error = std::io::Error::last_os_error();
                if error.kind() != std::io::ErrorKind::Interrupted {
                    return Err(error);
                }
            }
            0 => {}
            _ => break,
        }
        if let Some(status) = launcher.try_wait()? {
            return Ok((status, None));
        }
    }

    let pgid = launcher.id();
    let deadline = Instant::now() + grace;
    signal_group(pgid, libc::SIGTERM)?;
    signal_group(pgid, libc::SIGCONT)?;
    signal_owned_children(libc::SIGTERM, Some(pgid), asked_to_exit)?;
    loop {
        if let Some(status) = launcher.try_wait()? {
            return Ok((status, Some(deadline)));
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            signal_group(pgid, libc::SIGKILL)?;
            return launcher.wait().map(|status| (status, Some(deadline)));
        }
        thread::sleep(remaining.min(interval));
        // Orphans can be adopted while the launcher is still stopping.
        if Instant::now() < deadline {
            signal_owned_children(libc::SIGTERM, Some(pgid), asked_to_exit)?;
        }
    }
}

fn reap_descendants(
    deadline: Option<Instant>,
    asked_to_exit: &mut HashSet<libc::pid_t>,
) -> std::io::Result<()> {
    loop {
        match unsafe { libc::waitpid(-1, std::ptr::null_mut(), libc::WNOHANG) } {
            -1 => {
                let error = std::io::Error::last_os_error();
                match error.raw_os_error() {
                    Some(libc::ECHILD) => return Ok(()),
                    Some(libc::EINTR) => continue,
                    _ => return Err(error),
                }
            }
            0 => {
                // Each newly adopted child gets the remainder of the original
                // grace window, even if it left the launcher's process group.
                let graceful = deadline.is_some_and(|deadline| Instant::now() < deadline);
                let signal = if graceful { libc::SIGTERM } else { libc::SIGKILL };
                signal_owned_children(signal, None, asked_to_exit)?;
                thread::sleep(Duration::from_millis(5));
            }
            reaped => {
                asked_to_exit.remove(&reaped);
            }
        }
    }
}

fn signal_owned_children(
    signal: libc::c_int,
    launcher: Option<u32>,
    asked_to_exit: &mut HashSet<libc::pid_t>,
) -> std::io::Result<()> {
    // This single-threaded supervisor is the only reaper. The kernel keeps
    // each listed direct child's PID occupied until the supervisor waits.
    let children = std::fs::read_to_string("/proc/thread-self/children")?;
    for child in children.split_whitespace() {
        let pid: libc::pid_t = child.parse().expect("procfs child PID");
        if launcher == Some(pid as u32)
            || (signal == libc::SIGTERM && !asked_to_exit.insert(pid))
        {
            continue;
        }
        if unsafe { libc::kill(pid, signal) } != 0 {
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() != Some(libc::ESRCH) {
                return Err(error);
            }
        }
    }
    Ok(())
}

fn inherited_file(arg: &str) -> Result<File, JobError> {
    let fd = arg
        .parse()
        .map_err(|_| JobError::Invalid("invalid private pipe fd".into()))?;
    set_cloexec(fd, true)?;
    Ok(unsafe { File::from_raw_fd(fd) })
}

pub(crate) fn wait_report(report: &mut File) -> std::io::Result<ExitStatus> {
    let mut status = [0; 4];
    report.read_exact(&mut status)?;
    Ok(ExitStatus::from_raw(i32::from_ne_bytes(status)))
}

pub(crate) fn runner_main(args: &[String]) -> Result<(), JobError> {
    if args.len() < 6 || args[4] != "--" {
        return Err(JobError::Invalid(
            "invalid private runner invocation".into(),
        ));
    }
    let mut gate = inherited_file(&args[0])?;
    let mut byte = [0u8; 1];
    if gate.read_exact(&mut byte).is_err() || byte[0] != 1 {
        return Err(JobError::Invalid(
            "launch gate closed before containment".into(),
        ));
    }
    let err = Command::new(&args[1])
        .arg("sandbox")
        .arg("--sandbox-state-json")
        .arg(&args[2])
        .arg("--")
        .arg("/bin/sh")
        .arg("-c")
        .arg("cd -- \"$1\" && shift && exec \"$@\"")
        .arg("cutex-job")
        .arg(&args[3])
        .args(&args[5..])
        .current_dir(&args[3])
        .stdin(Stdio::null())
        .exec();
    Err(JobError::Io(err))
}

pub(crate) fn exit_code(status: ExitStatus) -> Option<i32> {
    status
        .code()
        .or_else(|| status.signal().map(|signal| -signal))
}

pub(crate) fn process_start_ticks(pid: u32) -> Result<u64, JobError> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"))?;
    let close = stat
        .rfind(')')
        .ok_or_else(|| JobError::Invalid("malformed proc stat".into()))?;
    stat[close + 2..]
        .split_whitespace()
        .nth(19)
        .ok_or_else(|| JobError::Invalid("proc start time missing".into()))?
        .parse()
        .map_err(|_| JobError::Invalid("invalid proc start time".into()))
}

/// Read birth and scheduling state from one proc record so PID reuse cannot
/// attribute a different process's pause to this job.
pub(crate) fn observed_process_state(pid: u32, expected_start: u64) -> Option<crate::model::ProcessObservation> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let state = parse_process_state(&stat, expected_start)?;
    Some(crate::model::ProcessObservation {
        state: state.into(),
        observed_at_epoch_millis: epoch_millis(SystemTime::now())?,
    })
}

fn parse_process_state(stat: &str, expected_start: u64) -> Option<&'static str> {
    let close = stat.rfind(')')?;
    let fields: Vec<_> = stat.get(close + 2..)?.split_whitespace().collect();
    if fields.get(19)?.parse::<u64>().ok()? != expected_start { return None; }
    match *fields.first()? {
        "T" | "t" => Some("stopped"),
        "R" => Some("running"),
        "S" | "D" | "I" => Some("sleeping"),
        "Z" | "X" | "x" => Some("exited"),
        _ => None,
    }
}

fn signal_group(pgid: u32, signal: i32) -> std::io::Result<()> {
    let result = unsafe { libc::kill(-(pgid as i32), signal) };
    if result != 0 {
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::ESRCH) {
            return Err(error);
        }
    }
    Ok(())
}

fn pipe() -> Result<(OwnedFd, OwnedFd), JobError> {
    let mut fds = [0; 2];
    if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) } != 0 {
        return Err(JobError::Io(std::io::Error::last_os_error()));
    }
    Ok(unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) })
}

fn set_cloexec(fd: i32, enabled: bool) -> std::io::Result<()> {
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
    if flags < 0 {
        return Err(std::io::Error::last_os_error());
    }
    let flags = if enabled {
        flags | libc::FD_CLOEXEC
    } else {
        flags & !libc::FD_CLOEXEC
    };
    if unsafe { libc::fcntl(fd, libc::F_SETFD, flags) } < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

use std::os::unix::fs::OpenOptionsExt;

#[cfg(test)]
mod tests {
    #[test]
    fn observation_checks_process_birth_and_preserves_stopped_as_nonterminal() {
        let record = |state: &str, birth: u64| format!("123 (name with ) parentheses) {state} {} {birth} 0", vec!["0"; 18].join(" "));
        assert_eq!(super::parse_process_state(&record("T", 42), 42), Some("stopped"));
        assert_eq!(super::parse_process_state(&record("t", 42), 42), Some("stopped"));
        assert_eq!(super::parse_process_state(&record("S", 42), 42), Some("sleeping"));
        assert_eq!(super::parse_process_state(&record("R", 42), 43), None);
        assert_eq!(super::parse_process_state("broken", 42), None);
        assert!(!crate::model::JobState::Running.terminal());
    }
    use super::*;

    #[test]
    fn clock_failure_and_reversal_never_invent_wall_time_or_duration() {
        assert_eq!(epoch_millis(UNIX_EPOCH - Duration::from_millis(1)), None);
        let mut observation = ExecutionObservation {
            basis: EXECUTION_OBSERVATION_BASIS.into(),
            start_observed_at_epoch_millis: Some(2_000),
            exit_observed_at_epoch_millis: None,
            observed_run_duration_millis: None,
        };
        complete_observation(
            &mut observation,
            UNIX_EPOCH + Duration::from_millis(1_000),
            Duration::from_millis(345),
        );
        assert_eq!(observation.exit_observed_at_epoch_millis, None);
        assert_eq!(observation.observed_run_duration_millis, Some(345));
    }
}

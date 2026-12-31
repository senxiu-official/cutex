//! Stop the proven native occurrence, independently of next-launch settings.
use cutex::platform::lock_accounting::checked_operation;
use anyhow::{Context, ensure};
use cutex::platform::process::ProcessTerminateOutcome;
use cutex::session::model::CutexSessionRecord;

#[cfg(test)]
mod intent_tests {
    use super::*;

    #[test]
    fn automatic_stop_cleanup_does_not_record_requested_success() {
        let _home = crate::cli_app::test_home::IsolatedTestHome::new("stop-intent").unwrap();
        let id = format!("cutex.stop-auto-{}", uuid::Uuid::new_v4());
        let mut record = CutexSessionRecord::new(id.clone(), None,
            cutex::platform::host::current_host_name(), ".".into(), None).unwrap();
        record.runtime_generation = 7;
        assert!(stop_processes(&record, false).unwrap().stopped);
        assert_eq!(cutex::session::runtime_stop::state(&id, 7), None);
        record.runtime_pid = Some(1); // Unproven claim: refusal must not create intent either.
        assert!(stop_processes(&record, false).is_err());
        assert_eq!(cutex::session::runtime_stop::state(&id, 7), None);
        record.runtime_pid = None;
        cutex::session::runtime_stop::RequestedStop::run(&id, 7,
            || stop_processes(&record, false), |outcome| outcome.stopped).unwrap();
        assert_eq!(cutex::session::runtime_stop::state(&id, 7),
            Some(cutex::session::runtime_stop::StopState::Offline));
    }
}

pub(super) fn stop_and_commit(
    record: &CutexSessionRecord,
    force: bool,
) -> anyhow::Result<ProcessTerminateOutcome> {
    stop_and_commit_with_scope_policy(record, force, force)
}

pub(super) fn stop_and_commit_with_scope_policy(
    record: &CutexSessionRecord,
    force: bool,
    force_scope: bool,
) -> anyhow::Result<ProcessTerminateOutcome> {
    let lane = cutex::management::v2::user_input::session_input_lock(&record.cutex_session_id)?;
    // r273 (051 §2): a lifecycle entry that registered the host fence does
    // not wait for this lane under it (the "host lock, then session lock"
    // order); the stop re-reads and compares the occurrence under the lane.
    if cutex::agent_management::host_fence_registered() && !lane.held_by_current_thread() {
        return cutex::agent_management::outside_host_fence("native stop", || {
            stop_and_commit_under_lane(&lane, record, force, force_scope)
        })?;
    }
    stop_and_commit_under_lane(&lane, record, force, force_scope)
}

fn stop_and_commit_under_lane(
    lane: &cutex::management::v2::session_coordination::OperationLane,
    record: &CutexSessionRecord,
    force: bool,
    force_scope: bool,
) -> anyhow::Result<ProcessTerminateOutcome> {
    let _operation = lane.reserve()?;
    let current = cutex::session::store::load_cutex_session_store()?;
    let current = current.sessions.get(&record.cutex_session_id)
        .context("native stop session disappeared")?;
    ensure!(current.runtime_generation == record.runtime_generation
        && current.app_server_runtime == record.app_server_runtime,
        "native owner changed before stop; owner unchanged");
    let outcome = stop_processes_inner(record, force, force_scope)?;
    if outcome.stopped {
        let _ = super::app_server_runtime::disconnect_runtime(&record.cutex_session_id);
        cutex::agent_management::commit_stock_runtime_stop(
            &cutex::session::store::cutex_sessions_path()?,
            record,
        )?;
        cutex::management::v2::stock_temp::wake_after_stop(record);
    }
    Ok(outcome)
}

/// No SessionStore writes or manager joins: also usable inside an archive transaction.
pub(super) fn stop_processes(
    record: &CutexSessionRecord,
    force: bool,
) -> anyhow::Result<ProcessTerminateOutcome> {
    // This primitive also serves crash recovery and failed-launch cleanup.
    // Only the explicit lifecycle entry may record requested-stop evidence.
    stop_processes_inner(record, force, force)
}

fn stop_processes_inner(
    record: &CutexSessionRecord,
    force: bool,
    force_scope: bool,
) -> anyhow::Result<ProcessTerminateOutcome> {
    #[cfg(not(target_os = "linux"))]
    let _ = force_scope;
    ensure!(
        cutex::runtime::lifecycle::cutex_session_host_is_local(
            &record.host_id,
            &cutex::platform::host::current_host_name()
        ),
        "native owner belongs to another host"
    );
    let Some(binding) = &record.app_server_runtime else {
        ensure!(
            !cutex::session::archive::record_has_runtime_claim(record),
            "native launch unresolved; recover its original action"
        );
        return Ok(ProcessTerminateOutcome {
            stopped: true,
            forced: false,
            detail: "already_offline".into(),
        });
    };
    cutex::platform::lock_accounting::check_slow_operation(
        cutex::platform::lock_accounting::SlowOperation::RuntimeStop,
    );
    // An occurrence recorded before this boot cannot be running. Its PIDs and
    // a captured stop scope (pid + birth ticks restart at boot) may now match
    // unrelated processes: never signal anything for it.
    if cutex::session::boot_fence::with_host_probe(|host| {
        cutex::session::boot_fence::binding_process(binding, host)
            == cutex::session::boot_fence::BindingProcess::PreviousBoot
    }) {
        return Ok(ProcessTerminateOutcome {
            stopped: true,
            forced: false,
            detail: "native_owner_previous_boot".into(),
        });
    }
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        stop_linux(record, binding, force, force_scope)
    }
    #[cfg(windows)]
    {
        // Reconciliation of an already-dead owner must not depend on its retired
        // historical package.  A live or reused PID still takes the strict
        // receipt/bundle/start-time/image path below.
        if !cutex::platform::process::process_is_running(binding.pid) {
            return Ok(ProcessTerminateOutcome {
                stopped: true,
                forced: false,
                detail: "owned_runtime_process_absent".into(),
            });
        }
        let sessions = cutex::session::store::load_cutex_session_store()?;
        let receipt = sessions.explicit_launch_receipts.values().find_map(|receipt| {
            if let cutex::agent_management::ExplicitLaunchActionReceipt::Runtime(receipt) = receipt {
                (receipt.review.subject.cutex_session_id.as_str() == record.cutex_session_id
                    && receipt.binding.as_ref() == Some(binding)).then_some(receipt)
            } else { None }
        }).context("runtime publication receipt missing")?;
        let bundle = cutex::launch::stock::StockBundle::load_running(&receipt.review.contract)?;
        let process = super::stock_publication::verified_process(binding.pid, &binding.started_at,
            &bundle.executable.path)?;
        super::stock_publication::stop_published_job(
            receipt.publication.as_ref().context("runtime publication evidence missing")?, process.as_ref())?;
        Ok(ProcessTerminateOutcome { stopped: true, forced: force, detail: "owned_runtime_job_stopped".into() })
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
    {
        let _ = (binding, force);
        anyhow::bail!("native process stop requires supported process identity")
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct Member {
    pid: u32,
    parent: u32,
    group: u32,
    session: u32,
    ticks: u64,
    state: String,
}
#[cfg(target_os = "linux")]
fn member(pid: u32) -> anyhow::Result<Option<Member>> {
    let raw = match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        Ok(v) => v,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let parts = raw[raw.rfind(')').context("invalid proc stat")? + 1..]
        .split_whitespace()
        .collect::<Vec<_>>();
    ensure!(parts.len() > 19, "short proc stat");
    Ok(Some(Member {
        pid,
        parent: parts[1].parse()?,
        group: parts[2].parse()?,
        session: parts[3].parse()?,
        ticks: parts[19].parse()?,
        state: parts[0].into(),
    }))
}
/// macOS: libproc identity (docs/macos/PROBE.md). `ticks` is the start time
/// in microseconds: fixed for a process's life, different after PID reuse.
#[cfg(target_os = "macos")]
fn member_of(stat: cutex::platform::macos_proc::ProcStat) -> Member {
    Member {
        pid: stat.pid,
        parent: stat.ppid,
        group: stat.pgid,
        session: stat.sid,
        ticks: stat.start_ticks,
        state: if stat.zombie { "Z" } else { "S" }.into(),
    }
}
#[cfg(target_os = "macos")]
fn member(pid: u32) -> anyhow::Result<Option<Member>> {
    Ok(cutex::platform::macos_proc::stat(pid)?.map(member_of))
}
#[cfg(target_os = "macos")]
fn process_snapshot() -> anyhow::Result<Vec<Member>> {
    Ok(cutex::platform::macos_proc::snapshot()?.into_iter().map(member_of).collect())
}
#[cfg(target_os = "linux")]
fn process_snapshot() -> anyhow::Result<Vec<Member>> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir("/proc")? {
        let entry = entry?;
        let Ok(pid) = entry.file_name().to_string_lossy().parse::<u32>() else {
            continue;
        };
        if let Some(m) = member(pid)? {
            found.push(m);
        }
    }
    Ok(found)
}
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn members(group: u32) -> anyhow::Result<Vec<Member>> {
    Ok(process_snapshot()?
        .into_iter()
        .filter(|m| {
            (m.group == group || m.session == group) && !matches!(m.state.as_str(), "Z" | "X")
        })
        .collect())
}
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[derive(serde::Serialize, serde::Deserialize)]
struct StopScope {
    version: u32,
    session_id: String,
    native_id: Option<String>,
    generation: u64,
    binding: cutex::session::model::CutexAppServerRuntimeBinding,
    members: Vec<Member>,
}
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn scope_path(binding: &cutex::session::model::CutexAppServerRuntimeBinding) -> std::path::PathBuf {
    std::path::Path::new(&binding.runtime_dir).join("stop-scope.json")
}
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn load_scope(
    record: &CutexSessionRecord,
    binding: &cutex::session::model::CutexAppServerRuntimeBinding,
) -> anyhow::Result<Option<StopScope>> {
    let data = match std::fs::read(scope_path(binding)) {
        Ok(data) => data,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let scope: StopScope = serde_json::from_slice(&data)?;
    ensure!(
        scope.version == 1
            && scope.session_id == record.cutex_session_id
            && scope.native_id == record.codex_session_id
            && scope.generation == record.runtime_generation
            && scope.binding == *binding,
        "native stop scope occurrence mismatch"
    );
    Ok(Some(scope))
}
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn live_scope(scope: &mut StopScope, snapshot: &[Member]) -> Vec<Member> {
    expand_family(&mut scope.members, snapshot, || {})
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn expand_family(captured: &mut Vec<Member>, snapshot: &[Member], mut visited: impl FnMut()) -> Vec<Member> {
    use std::collections::{HashMap, HashSet};

    #[derive(Hash, PartialEq, Eq)]
    enum Link { Parent(u32), Group(u32), Session(u32) }
    use Link::*;

    let known: HashSet<_> = captured.iter().map(|m| (m.pid, m.ticks)).collect();
    let mut edges: HashMap<Link, Vec<usize>> = HashMap::new();
    let mut seen = HashSet::new();
    let mut queue = Vec::new();
    for (i, m) in snapshot.iter().enumerate() {
        // A numeric PID alone cannot establish ownership after reuse.
        if known.contains(&(m.pid, m.ticks)) {
            queue.push(i);
            seen.insert(m.pid);
        } else {
            for link in [Parent(m.parent), Group(m.group), Session(m.session)] {
                edges.entry(link).or_default().push(i);
            }
        }
    }
    // Keep the original breadth-first signal order, including snapshot
    // order within a generation. Consume each adjacency list at most once.
    let seeds = queue.len();
    let mut first = 0;
    while first < queue.len() {
        let end = queue.len();
        for pos in first..end {
            let m = &snapshot[queue[pos]];
            for link in [Parent(m.pid), Group(m.group), Session(m.session)] {
                if let Some(indices) = edges.remove(&link) {
                    for index in indices {
                        visited();
                        if seen.insert(snapshot[index].pid) {
                            queue.push(index);
                        }
                    }
                }
            }
        }
        queue[end..].sort_unstable();
        first = end;
    }
    // A zombie may still anchor a live child but is never signaled itself.
    captured.extend(queue[seeds..].iter().map(|&i| snapshot[i].clone()));
    queue.into_iter().map(|i| &snapshot[i])
        .filter(|m| !matches!(m.state.as_str(), "Z" | "X"))
        .cloned().collect()
}
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[derive(Debug)]
pub(super) struct NativeStopScopeBusy;

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl std::fmt::Display for NativeStopScopeBusy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("[native_stop_scope_busy] Another operation holds the native stop lock. Please retry stop shortly.")
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn scope_lock_error(error: std::io::Error) -> anyhow::Error {
    if error.kind() == std::io::ErrorKind::WouldBlock {
        anyhow::Error::new(error).context(NativeStopScopeBusy)
    } else {
        error.into()
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn scope_lock(
    binding: &cutex::session::model::CutexAppServerRuntimeBinding,
) -> anyhow::Result<std::fs::File> {
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
    let dir = std::path::Path::new(&binding.runtime_dir);
    let meta = std::fs::symlink_metadata(dir)?;
    ensure!(
        dir.is_absolute()
            && meta.is_dir()
            && meta.uid() == unsafe { libc::geteuid() }
            && meta.mode() & 0o077 == 0,
        "native stop scope directory must be private and owned"
    );
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .custom_flags(libc::O_NOFOLLOW)
        .mode(0o600)
        .open(dir.join("stop-scope.lock"))?;
    // Recovery and explicit stops both retain the binding on contention.
    fs2::FileExt::try_lock_exclusive(&lock).map_err(scope_lock_error)?;
    Ok(lock)
}
/// macOS has no pidfd: re-read the identity, then signal the PID. The window
/// between the check and kill(2) is the PID-reuse race pidfd closes on Linux;
/// macOS assigns PIDs sequentially up to 99999, so reuse inside that window
/// needs the whole PID space to wrap in microseconds.
#[cfg(target_os = "macos")]
fn signal_exact(m: &Member, signal: i32) -> anyhow::Result<()> {
    let Some(now) = member(m.pid)? else {
        return Ok(());
    };
    if now.ticks != m.ticks || now.group != m.group || now.session != m.session {
        return Ok(());
    }
    if unsafe { libc::kill(m.pid as libc::pid_t, signal) } != 0 {
        let e = std::io::Error::last_os_error();
        if e.raw_os_error() != Some(libc::ESRCH) {
            return Err(e.into());
        }
    }
    Ok(())
}
#[cfg(target_os = "linux")]
fn signal_exact(m: &Member, signal: i32) -> anyhow::Result<()> {
    use std::os::fd::{AsRawFd, FromRawFd};
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, m.pid, 0) as i32 };
    if fd < 0 {
        let e = std::io::Error::last_os_error();
        if e.raw_os_error() == Some(libc::ESRCH) {
            return Ok(());
        }
        return Err(e.into());
    }
    let fd = unsafe { std::os::fd::OwnedFd::from_raw_fd(fd) };
    let Some(now) = member(m.pid)? else {
        return Ok(());
    };
    if now.ticks != m.ticks || now.group != m.group || now.session != m.session {
        return Ok(());
    }
    let result = unsafe {
        libc::syscall(
            libc::SYS_pidfd_send_signal,
            fd.as_raw_fd(),
            signal,
            std::ptr::null::<libc::siginfo_t>(),
            0,
        )
    };
    if result < 0 {
        let e = std::io::Error::last_os_error();
        if e.raw_os_error() != Some(libc::ESRCH) {
            return Err(e.into());
        }
    }
    Ok(())
}
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn stop_linux(
    record: &CutexSessionRecord,
    binding: &cutex::session::model::CutexAppServerRuntimeBinding,
    force: bool,
    force_scope: bool,
) -> anyhow::Result<ProcessTerminateOutcome> {
    #[cfg(not(target_os = "linux"))]
    let _ = force_scope;
    let pid = binding.pid;
    ensure!(
        pid > 1 && pid <= i32::MAX as u32,
        "invalid native owner PID"
    );
    let mut _lock = if std::path::Path::new(&binding.runtime_dir).exists() {
        Some(scope_lock(binding)?)
    } else {
        None
    };
    #[cfg(target_os = "linux")]
    if let Some(scope) = super::stock_lifecycle::stock_runtime_scope(record, binding) {
        return stop_systemd_publication(binding, &scope, force, force_scope);
    }
    let mut scope = load_scope(record, binding)?;
    let expected = chrono::DateTime::parse_from_rfc3339(&binding.started_at)?;
    if scope.is_none() {
        if let Some(observed) = member(pid)? {
            let actual = cutex::platform::process::process_started_at(pid)?;
            if actual.timestamp_millis() != expected.timestamp_millis() {
                return Ok(ProcessTerminateOutcome {
                    stopped: true,
                    forced: false,
                    detail: "stale_native_pid_reused_preserved".into(),
                });
            }
            if !matches!(observed.state.as_str(), "Z" | "X") {
                super::stock_lifecycle::verify_stock_process(record, binding)?;
            }
            let owner = member(pid)?.context("native owner exited during verification")?;
            ensure!(
                owner.ticks == observed.ticks && owner.group == pid && owner.session == pid,
                "native owner birth or dedicated process session changed"
            );
            scope = Some(StopScope {
                version: 1,
                session_id: record.cutex_session_id.clone(),
                native_id: record.codex_session_id.clone(),
                generation: record.runtime_generation,
                binding: binding.clone(),
                members: vec![owner],
            });
        } else {
            // A missing leader and an old numeric SID cannot prove that a
            // remaining session belongs to this occurrence after PID reuse.
            ensure!(
                members(pid)?.is_empty(),
                "native leader absent without captured stop scope; remaining session ownership unproven"
            );
            return Ok(ProcessTerminateOutcome {
                stopped: true,
                forced: false,
                detail: "native_owner_absent".into(),
            });
        }
    }
    if _lock.is_none() {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&binding.runtime_dir)?;
        _lock = Some(scope_lock(binding)?);
    }
    stop_captured_scope(scope.as_mut().unwrap(), force)
}
#[cfg(target_os = "linux")]
fn stop_systemd_publication(
    binding: &cutex::session::model::CutexAppServerRuntimeBinding,
    scope: &cutex::runtime::process_scope::LinuxRuntimeScope,
    force: bool,
    force_scope: bool,
) -> anyhow::Result<ProcessTerminateOutcome> {
    // The receipt is durable before the gate opens. If the creator died in
    // that interval, the exact child can still be outside the recorded scope.
    // Check the manager first and stop that child by pidfd, then drain the
    // scope (which could have appeared while the child was being signaled).
    let _ = scope.is_empty()?;
    let expected = chrono::DateTime::parse_from_rfc3339(&binding.started_at)?;
    let mut forced = false;
    if let Some(root) = member(binding.pid)?.filter(|m| !matches!(m.state.as_str(), "Z" | "X")) {
        let actual = cutex::platform::process::process_started_at(binding.pid)?;
        if actual.timestamp_millis() == expected.timestamp_millis()
            && !scope.contains_pid(root.pid).or_else(|error| {
                if member(root.pid)?.is_none() { Ok(false) } else { Err(error) }
            })?
        {
            ensure!(root.group == root.pid && root.session == root.pid,
                "stock publication child outside its scope has an unexpected process session");
            signal_exact(&root, libc::SIGTERM)?;
            if force {
                forced = true;
                signal_exact(&root, libc::SIGKILL)?;
            }
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            while member(root.pid)?.is_some_and(|m| m.ticks == root.ticks && !matches!(m.state.as_str(), "Z" | "X")) {
                if std::time::Instant::now() >= deadline {
                    return Ok(ProcessTerminateOutcome { stopped: false, forced, detail: "stock_scope_gate_stop_timeout".into() });
                }
                checked_operation!(RetrySleep, std::thread::sleep(std::time::Duration::from_millis(50)));
            }
        }
    }
    let outcome = scope.terminate(force_scope)?;
    Ok(ProcessTerminateOutcome { stopped: outcome.stopped, forced: forced || outcome.forced, detail: outcome.detail })
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn refresh_and_persist_scope(
    scope: &mut StopScope,
    persisted: &mut Option<usize>,
) -> anyhow::Result<Vec<Member>> {
    let live = live_scope(scope, &process_snapshot()?);
    if *persisted != Some(scope.members.len()) {
        cutex::config::atomic::write_private_pretty_json_atomic(
            &scope_path(&scope.binding),
            scope,
            "native stop scope",
        )?;
        *persisted = Some(scope.members.len());
    }
    Ok(live)
}
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn next_scope_pause(unchanged: u32, remaining: std::time::Duration) -> std::time::Duration {
    std::time::Duration::from_millis((20u64 << unchanged.min(3)).min(100)).min(remaining)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn stop_captured_scope(
    scope: &mut StopScope,
    force: bool,
) -> anyhow::Result<ProcessTerminateOutcome> {
    let mut forced = false;
    let mut persisted = None;
    for signal in [libc::SIGTERM, libc::SIGKILL] {
        if signal == libc::SIGKILL {
            if !force {
                break;
            }
            forced = true;
        }
        let until = std::time::Instant::now() + std::time::Duration::from_secs(2);
        let mut unchanged = 0;
        let mut previous = None;
        while std::time::Instant::now() < until {
            // Persist the captured family before signaling; retries retain
            // detached descendants after their parent exits.
            let live = refresh_and_persist_scope(scope, &mut persisted)?;
            if live.is_empty() {
                return Ok(ProcessTerminateOutcome {
                    stopped: true,
                    forced,
                    detail: "native_captured_processes_stopped".into(),
                });
            }
            for m in &live {
                signal_exact(m, signal)?;
            }
            let current = (scope.members.len(), live.len());
            unchanged = if previous == Some(current) { unchanged + 1 } else { 0 };
            previous = Some(current);
            let pause = next_scope_pause(unchanged, until.saturating_duration_since(std::time::Instant::now()));
            if !pause.is_zero() {
                checked_operation!(RetrySleep, std::thread::sleep(pause));
            }
        }
    }
    Ok(ProcessTerminateOutcome {
        stopped: refresh_and_persist_scope(scope, &mut persisted)?.is_empty(),
        forced,
        detail: "native_captured_processes_still_running".into(),
    })
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests {
    use super::*;
    use std::os::unix::process::CommandExt;
    use std::process::{Command, Stdio};
    struct Child(std::process::Child);
    impl Drop for Child {
        fn drop(&mut self) {
            unsafe {
                libc::kill(-(self.0.id() as i32), libc::SIGKILL);
            }
            let _ = self.0.wait();
        }
    }
    fn child(code: &str) -> Child {
        let mut cmd = Command::new("python3");
        cmd.args(["-c", code])
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        unsafe {
            cmd.pre_exec(|| {
                if libc::setsid() < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut child = Child(cmd.spawn().unwrap());
        use std::io::BufRead;
        let mut ready = String::new();
        std::io::BufReader::new(child.0.stdout.take().unwrap())
            .read_line(&mut ready)
            .unwrap();
        assert_eq!(ready.trim(), "ready");
        child
    }
    fn scope(c: &Child, dir: &std::path::Path) -> (CutexSessionRecord, StopScope) {
        let mut record = CutexSessionRecord::new(
            "cutex.test".into(),
            Some(uuid::Uuid::new_v4().to_string()),
            cutex::platform::host::current_host_name(),
            "/tmp".into(),
            None,
        )
        .unwrap();
        let binding = serde_json::from_value(serde_json::json!({"transport":"unix_socket","endpoint":"unix:///missing","pid":c.0.id(),"runtime_dir":dir,"diagnostic_journal_path":"/missing/log","schema_version":"test","schema_sha256":"0".repeat(64),"started_at":cutex::platform::process::process_started_at(c.0.id()).unwrap().to_rfc3339()})).unwrap();
        record.app_server_runtime = Some(binding);
        let scope = StopScope {
            version: 1,
            session_id: record.cutex_session_id.clone(),
            native_id: record.codex_session_id.clone(),
            generation: record.runtime_generation,
            binding: record.app_server_runtime.clone().unwrap(),
            members: vec![member(c.0.id()).unwrap().unwrap()],
        };
        (record, scope)
    }
    struct Family(Vec<Member>);
    impl Drop for Family {
        fn drop(&mut self) {
            for m in &self.0 {
                let _ = signal_exact(m, libc::SIGKILL);
            }
        }
    }
    fn synthetic(pid: u32, parent: u32) -> Member {
        Member { pid, parent, session: pid, group: pid, ticks: pid as u64, state: "S".into() }
    }

    #[test]
    fn indexed_scope_handles_deep_chains_and_reuse_with_bounded_visits() {
        for count in [100, 10_000] {
            let mut snapshot: Vec<_> = (2..=count + 1).rev().map(|pid| synthetic(pid, pid - 1)).collect();
            let mut captured = vec![synthetic(2, 1)];
            let mut visits = 0;
            let live = expand_family(&mut captured, &snapshot, || visits += 1);
            assert_eq!(captured, live);
            assert!(live.iter().eq(snapshot.iter().rev()));
            assert!(visits <= 3 * snapshot.len());
            // A detached descendant is still proven by its own birth ticks.
            let mut detached = synthetic(count + 1, 1);
            assert_eq!(expand_family(&mut captured, &[detached.clone()], || {}), [detached.clone()]);
            detached.ticks += 1;
            snapshot.clear();
            snapshot.extend([detached, synthetic(count + 2, count + 1)]);
            assert!(expand_family(&mut captured, &snapshot, || {}).is_empty());
        }
    }

    #[test]
    fn indexed_scope_preserves_original_closure_and_zombie_anchors() {
        let mut root = synthetic(20, 1);
        root.state = "Z".into();
        let mut snapshot = vec![root.clone()];
        for i in 21..120 {
            let mut m = synthetic(i, if i % 7 == 0 { i - 1 } else { 1 });
            if i % 3 == 0 { m.group = i - 1; }
            if i % 5 == 0 { m.session = i - 1; }
            snapshot.push(m);
        }
        snapshot.reverse();
        let mut expected = vec![root.clone()];
        loop {
            let added: Vec<_> = snapshot.iter().filter(|m| {
                !expected.iter().any(|v| v.pid == m.pid) && expected.iter().any(|v|
                    m.parent == v.pid || m.session == v.session || m.group == v.group)
            }).cloned().collect();
            if added.is_empty() { break; }
            expected.extend(added);
        }
        let mut captured = vec![root];
        let live = expand_family(&mut captured, &snapshot, || {});
        assert_eq!(captured, expected);
        assert_eq!(live, &expected[1..]);
        assert!(!live.is_empty());
    }

    #[test]
    fn indexed_scope_backoff_respects_the_signal_deadline() {
        use std::time::Duration;
        let mut left = Duration::from_secs(2);
        let mut scans = 0;
        while !left.is_zero() {
            left -= next_scope_pause(scans, left);
            scans += 1;
        }
        assert_eq!(scans, 22);
        assert_eq!(next_scope_pause(0, Duration::from_secs(1)), Duration::from_millis(20));
    }

    #[test]
    fn indexed_scope_busy_lock_defers_without_disturbing_the_owner() {
        let home = crate::cli_app::test_home::IsolatedTestHome::new("scope-lock").unwrap();
        let binding = serde_json::from_value(serde_json::json!({
            "transport":"unix_socket","endpoint":"unix:///missing","pid":42,
            "runtime_dir": home.root(), "diagnostic_journal_path":"/missing/log",
            "schema_version":"test","schema_sha256":"0".repeat(64),"started_at":"2000-01-01T00:00:00Z"
        })).unwrap();
        let guard = scope_lock(&binding).unwrap();
        let busy = scope_lock(&binding).unwrap_err();
        assert!(busy.is::<NativeStopScopeBusy>());
        assert!(busy.to_string().contains("native_stop_scope_busy"));
        assert_eq!(busy.downcast_ref::<std::io::Error>().unwrap().kind(), std::io::ErrorKind::WouldBlock);
        drop(guard);
        assert!(scope_lock(&binding).is_ok());

        let io = scope_lock_error(std::io::Error::from_raw_os_error(libc::ENOLCK));
        assert!(!io.is::<NativeStopScopeBusy>());
        assert_eq!(io.downcast_ref::<std::io::Error>().unwrap().raw_os_error(), Some(libc::ENOLCK));
        assert!(!io.to_string().contains("retry stop"));
    }

    #[test]
    fn rv_rp07_lock_held_by_another_process_is_not_waited_on() {
        let home = crate::cli_app::test_home::IsolatedTestHome::new("rv-rp07-xproc").unwrap();
        let c = child("import time\nprint('ready',flush=True)\ntime.sleep(60)");
        let (record, mut captured) = scope(&c, home.root());
        #[cfg(target_os = "linux")]
        assert!(!captured.binding.linux_scope);
        let owner = &captured.members[0];
        assert_eq!((owner.group, owner.session), (c.0.id(), c.0.id()));
        {
            let _lock = scope_lock(&captured.binding).unwrap();
            refresh_and_persist_scope(&mut captured, &mut None).unwrap();
        }
        assert_eq!(captured.members.len(), 1);
        let lock_path = home.root().join("stop-scope.lock");
        let code = format!(
            "import fcntl,time\nf=open({},'r+')\nfcntl.flock(f,fcntl.LOCK_EX)\nprint('ready',flush=True)\ntime.sleep(60)",
            serde_json::to_string(&lock_path).unwrap()
        );
        let holder = child(&code);
        let started = std::time::Instant::now();
        let error = stop_linux(&record, &captured.binding, true, true).unwrap_err();
        assert!(started.elapsed() < std::time::Duration::from_millis(500));
        assert!(error.is::<NativeStopScopeBusy>(), "{error:#}");
        assert!(cutex::platform::process::process_is_running(c.0.id()));
        let target = member(c.0.id()).unwrap().unwrap();
        assert!(!matches!(target.state.as_str(), "Z" | "X"));
        assert_eq!(target.ticks, captured.members[0].ticks);
        drop(holder);
        assert!(stop_linux(&record, &captured.binding, true, true).unwrap().stopped);
    }

    #[test]
    fn native_stop_captures_detached_children_and_retries_after_parent_exits() {
        let home = crate::cli_app::test_home::IsolatedTestHome::new("stop-family").unwrap();
        let c = child(
            "import os,time,signal\nr,w=os.pipe()\npid=os.fork()\nif pid==0:\n os.setsid()\n signal.signal(signal.SIGTERM,signal.SIG_IGN)\n kid=os.fork()\n if kid==0:\n  os.setsid()\n  os.write(w,b'1')\n while True: time.sleep(1)\nelse:\n os.read(r,1)\n print('ready',flush=True)\n while True: time.sleep(1)",
        );
        let (record, mut captured) = scope(&c, home.root());
        let guard = Family(live_scope(&mut captured, &process_snapshot().unwrap()));
        assert_eq!(guard.0.len(), 3);
        let first = stop_captured_scope(&mut captured, false).unwrap();
        assert!(!first.stopped);
        assert!(verify_stopped(&record).is_err());
        let mut restored = load_scope(&record, &captured.binding).unwrap().unwrap();
        assert_eq!(restored.members.len(), 3);
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(scope_path(&captured.binding))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        let final_result = stop_linux(&record, &captured.binding, true, true).unwrap();
        assert!(final_result.stopped && final_result.forced);
        verify_stopped(&record).unwrap();
        assert!(live_scope(&mut restored, &process_snapshot().unwrap()).is_empty());
    }
    #[test]
    fn missing_legacy_leader_does_not_authorize_numeric_session_signals() {
        let home = crate::cli_app::test_home::IsolatedTestHome::new("stop-no-proof").unwrap();
        let mut c = child(
            "import os,time,signal\nr,w=os.pipe()\npid=os.fork()\nif pid==0:\n signal.signal(signal.SIGTERM,signal.SIG_IGN)\n os.write(w,b'1')\n while True: time.sleep(1)\nelse:\n os.read(r,1)\n print('ready',flush=True)\n while True: time.sleep(1)",
        );
        let (record, mut captured) = scope(&c, home.root());
        let guard = Family(live_scope(&mut captured, &process_snapshot().unwrap()));
        assert_eq!(guard.0.len(), 2);
        c.0.kill().unwrap();
        c.0.wait().unwrap();
        assert!(stop_linux(&record, &captured.binding, true, true).is_err());
        assert_eq!(members(c.0.id()).unwrap().len(), 1);
    }
    #[test]
    fn missing_legacy_leader_without_remaining_scope_can_clear() {
        let home = crate::cli_app::test_home::IsolatedTestHome::new("stop-empty-old").unwrap();
        let mut c = child("import time\nprint('ready',flush=True)\ntime.sleep(60)");
        let (record, captured) = scope(&c, home.root());
        c.0.kill().unwrap();
        c.0.wait().unwrap();
        assert!(
            stop_linux(&record, &captured.binding, false, false)
                .unwrap()
                .stopped
        );
        verify_stopped(&record).unwrap();
        assert!(!scope_path(&captured.binding).exists());
    }
    #[test]
    fn captured_reused_pid_is_not_signaled_or_used_to_expand_scope() {
        let home = crate::cli_app::test_home::IsolatedTestHome::new("stop-reused").unwrap();
        let mut c = child("import time\nprint('ready',flush=True)\ntime.sleep(60)");
        let (record, mut captured) = scope(&c, home.root());
        captured.members[0].ticks -= 1;
        assert!(stop_captured_scope(&mut captured, true).unwrap().stopped);
        assert!(c.0.try_wait().unwrap().is_none());
        verify_stopped(&record).unwrap();
        let mut wrong = record.clone();
        wrong.runtime_generation += 1;
        assert!(load_scope(&wrong, &captured.binding).is_err());
    }
    #[test]
    fn stale_native_binding_does_not_signal_reused_pid() {
        let c = child("import time\nprint('ready',flush=True)\ntime.sleep(60)");
        let mut record = CutexSessionRecord::new(
            "cutex.test".into(),
            Some(uuid::Uuid::new_v4().to_string()),
            cutex::platform::host::current_host_name(),
            "/tmp".into(),
            None,
        )
        .unwrap();
        let binding:cutex::session::model::CutexAppServerRuntimeBinding=serde_json::from_value(serde_json::json!({"transport":"unix_socket","endpoint":"unix:///missing","pid":c.0.id(),"runtime_dir":"/missing","diagnostic_journal_path":"/missing/log","schema_version":"test","schema_sha256":"0".repeat(64),"started_at":"2000-01-01T00:00:00Z"})).unwrap();
        record.app_server_runtime = Some(binding.clone());
        let result = stop_linux(&record, &binding, true, true).unwrap();
        assert!(result.stopped);
        assert_eq!(result.detail, "stale_native_pid_reused_preserved");
        assert!(cutex::platform::process::process_is_running(c.0.id()));
    }
    /// After a reboot, PIDs and birth ticks restart: a stop scope captured in
    /// the previous boot can match unrelated live processes. An occurrence
    /// recorded before this boot is never signaled.
    #[test]
    fn previous_boot_binding_never_signals_a_matching_scope() {
        let home = crate::cli_app::test_home::IsolatedTestHome::new("stop-old-boot").unwrap();
        let c = child("import time\nprint('ready',flush=True)\ntime.sleep(60)");
        let (mut record, mut captured) = scope(&c, home.root());
        let boot = cutex::platform::process::system_boot_time().unwrap();
        let mut binding = record.app_server_runtime.clone().unwrap();
        binding.started_at = (boot - chrono::Duration::hours(1)).to_rfc3339();
        record.app_server_runtime = Some(binding.clone());
        captured.binding = binding;
        let mut persisted = None;
        let _lock = scope_lock(&captured.binding).unwrap();
        assert_eq!(refresh_and_persist_scope(&mut captured, &mut persisted).unwrap().len(), 1);
        drop(_lock);
        let result = stop_processes(&record, true).unwrap();
        assert!(result.stopped && !result.forced);
        assert_eq!(result.detail, "native_owner_previous_boot");
        assert!(cutex::platform::process::process_is_running(c.0.id()));
    }
}

/// Kernel observation after stop; never emits a signal.
#[cfg_attr(not(test), allow(dead_code))]
pub(super) fn verify_stopped(record: &CutexSessionRecord) -> anyhow::Result<()> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    cutex::platform::lock_accounting::check_slow_operation(
        cutex::platform::lock_accounting::SlowOperation::RuntimeVerify,
    );
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    if let Some(binding) = &record.app_server_runtime {
        #[cfg(target_os = "linux")]
        if let Some(scope) = super::stock_lifecycle::stock_runtime_scope(record, binding) {
            ensure!(scope.is_empty()?, "native runtime systemd scope is still populated");
        }
        let _lock = if scope_path(binding).exists() {
            Some(scope_lock(binding)?)
        } else {
            None
        };
        if let Some(mut scope) = load_scope(record, binding)? {
            ensure!(
                live_scope(&mut scope, &process_snapshot()?).is_empty(),
                "captured native descendants still running"
            );
            return Ok(());
        }
        if let Some(m) = member(binding.pid)? {
            let expected = chrono::DateTime::parse_from_rfc3339(&binding.started_at)?;
            let actual = cutex::platform::process::process_started_at(binding.pid)?;
            if actual.timestamp_millis() != expected.timestamp_millis() {
                return Ok(());
            }
            ensure!(
                matches!(m.state.as_str(), "Z" | "X"),
                "native owner still running"
            );
        }
        ensure!(
            members(binding.pid)?.is_empty(),
            "native process session still running"
        );
    }
    Ok(())
}

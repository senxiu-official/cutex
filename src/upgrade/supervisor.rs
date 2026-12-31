//! `cutex service run`: a small per-user supervisor that keeps the Agent Bus
//! and the Management API running (Windows colleague installs; RFC §4.4
//! without runtime-host). Portable Rust, so the logic is tested on Linux.
//!
//! - Started at logon by the Task Scheduler task `cutex service install`
//!   registers (or by the desktop when Management does not answer); one
//!   instance per install (`run/supervisor.lock`).
//! - Starts `cutex agent serve`, waits for the bus to answer, then
//!   `cutex management serve`, both from the layout's service executable
//!   (`bin\cutex.exe`, swapped by rename during an upgrade), with
//!   `CUTEX_SERVICE_MANAGER=cutex-supervisor` and `CUTEX_INSTALL_BASE`.
//! - Restarts a child that exits, with backoff 1 s, 2 s, 4 s … 60 s (reset
//!   after 10 minutes up).
//! - Stops by terminating exactly the child process (never by image name,
//!   never the process tree): native app-servers started by Management live
//!   on, which is what an upgrade in reload mode relies on.
//! - Status: `run/supervisor.json` (heartbeat every 2 s). Control:
//!   `run/supervisor-control.json` `{seq, desired: running|stopped|exit}`;
//!   the status echoes `ackSeq` once the desired state is reached.
//! - If the supervisor itself dies, its children keep running; the next
//!   supervisor adopts them by the PIDs (and creation times) it recorded.

use crate::platform::lock_accounting::checked_operation;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{bail, ensure, Context};
use serde::{Deserialize, Serialize};

use super::layout::Layout;

pub mod task;

pub const STATUS_SCHEMA: &str = "cutex/supervisor-status/v1";
const TICK: Duration = Duration::from_millis(250);
const HEARTBEAT: Duration = Duration::from_secs(2);
pub const STALE_AFTER: Duration = Duration::from_secs(15);
const BUS_READY_WAIT: Duration = Duration::from_secs(30);
const BACKOFF_MAX: Duration = Duration::from_secs(60);
const BACKOFF_RESET: Duration = Duration::from_secs(600);
const STOP_GRACE: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Desired {
    Running,
    Stopped,
    Exit,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Control {
    pub seq: u64,
    pub desired: Desired,
    #[serde(default)]
    pub requested_at: Option<String>,
    #[serde(default)]
    pub by: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChildStatus {
    /// `running` | `starting` | `stopped` | `backoff` | `exited`.
    pub state: String,
    #[serde(default)]
    pub pid: Option<u32>,
    /// Process creation time (RFC 3339) for PID-reuse checks on adoption.
    #[serde(default)]
    pub process_started_at: Option<String>,
    #[serde(default)]
    pub started_at: Option<String>,
    #[serde(default)]
    pub restarts: u32,
    #[serde(default)]
    pub last_exit: Option<String>,
    #[serde(default)]
    pub adopted: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Status {
    pub schema: String,
    pub pid: u32,
    pub version: String,
    pub started_at: String,
    pub heartbeat_at: String,
    pub desired: Desired,
    pub ack_seq: u64,
    pub bus: ChildStatus,
    pub management: ChildStatus,
}

fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

pub fn status_path(layout: &Layout) -> PathBuf {
    layout.supervisor_dir().join("supervisor.json")
}
pub fn control_path(layout: &Layout) -> PathBuf {
    layout.supervisor_dir().join("supervisor-control.json")
}
pub fn lock_path(layout: &Layout) -> PathBuf {
    layout.supervisor_dir().join("supervisor.lock")
}

fn read_record<T: serde::de::DeserializeOwned>(path: PathBuf) -> anyhow::Result<Option<T>> {
    match std::fs::symlink_metadata(&path) {
        Ok(meta) => ensure!(meta.is_file(), "invalid supervisor file {}", path.display()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    }
    Ok(Some(serde_json::from_slice(&std::fs::read(&path)?)
        .with_context(|| format!("invalid supervisor file {}", path.display()))?))
}

fn checked_status(layout: &Layout) -> anyhow::Result<Option<Status>> {
    let status = read_record::<Status>(status_path(layout))?;
    if let Some(ref record) = status {
        ensure!(record.schema == STATUS_SCHEMA && record.pid != 0, "invalid supervisor identity");
    }
    Ok(status)
}

pub fn read_status(layout: &Layout) -> Option<Status> {
    checked_status(layout).ok().flatten()
}

pub fn read_control(layout: &Layout) -> Option<Control> {
    read_record(control_path(layout)).ok().flatten()
}

/// An inaccessible lock is never evidence of either state.
pub fn running_checked(layout: &Layout) -> anyhow::Result<bool> {
    let file = match std::fs::OpenOptions::new().read(true).write(true).open(lock_path(layout)) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        other => other?,
    };
    match fs2::FileExt::try_lock_exclusive(&file) {
        Ok(()) => {
            fs2::FileExt::unlock(&file)?;
            Ok(false)
        }
        Err(error) if error.raw_os_error() == fs2::lock_contended_error().raw_os_error() => Ok(true),
        Err(error) => Err(error.into()),
    }
}

pub fn running(layout: &Layout) -> bool {
    running_checked(layout).unwrap_or(false)
}

/// Ask the supervisor for a desired state; returns the request's seq.
pub fn request(layout: &Layout, desired: Desired, by: &str) -> anyhow::Result<u64> {
    std::fs::create_dir_all(layout.supervisor_dir())?;
    let lock = std::fs::OpenOptions::new().read(true).write(true).create(true).truncate(false)
        .open(layout.supervisor_dir().join("supervisor-request.lock"))?;
    fs2::FileExt::try_lock_exclusive(&lock).context("another supervisor request is being written")?;
    let seq = read_record::<Control>(control_path(layout))?.map_or(0, |c| c.seq)
        .max(checked_status(layout)?.map_or(0, |s| s.ack_seq)).checked_add(1).context("supervisor sequence exhausted")?;
    let control = Control { seq, desired, requested_at: Some(now()), by: Some(by.into()) };
    crate::config::atomic::write_private_pretty_json_atomic(&control_path(layout), &control, "supervisor control")?;
    Ok(seq)
}

/// Wait until the supervisor acknowledged `seq` (desired state reached).
pub fn wait_ack(layout: &Layout, seq: u64, timeout: Duration) -> anyhow::Result<Status> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = checked_status(layout)? {
            ensure!(status.ack_seq <= seq, "supervisor request superseded");
            if status.ack_seq == seq {
                return Ok(status);
            }
        }
        if Instant::now() > deadline {
            bail!("the cutex supervisor did not confirm the request within {}s", timeout.as_secs());
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

// ---------------------------------------------------------------- children

pub trait Child: Send {
    fn id(&self) -> u32;
    /// `Some(description)` once exited.
    fn poll_exit(&mut self) -> Option<String>;
    /// Stop this exact process (graceful first where the OS allows it).
    fn stop(&mut self, grace: Duration);
}

/// A different creation time proves that the original child is gone. If the
/// process cannot be queried, a prior boot can still rule out that identity.
/// Never infer death from an unreadable timestamp or a failed adoption alone.
fn original_gone(
    recorded: Option<&str>,
    live: Option<bool>,
    creation: impl FnOnce() -> Option<chrono::DateTime<chrono::Utc>>,
    boot: impl FnOnce() -> Option<chrono::DateTime<chrono::Utc>>,
) -> bool {
    if live == Some(false) { return true; }
    let Some(recorded) = recorded.and_then(|time| chrono::DateTime::parse_from_rfc3339(time).ok()) else {
        return false;
    };
    if let Some(actual) = creation() {
        return actual != recorded;
    }
    boot().is_some_and(|started| recorded < started)
}

fn child_gone(pid: u32, recorded: Option<&str>) -> bool {
    use crate::platform::process;
    original_gone(
        recorded,
        process::process_liveness(pid),
        || process::process_started_at(pid).ok(),
        || process::system_boot_time().ok(),
    )
}

pub trait Spawner {
    /// Recheck the launch authority while holding the supervisor lock.
    fn authorize(&self, _layout: &Layout) -> anyhow::Result<()> { Ok(()) }
    fn gone(&self, pid: u32, recorded: Option<&str>) -> bool { child_gone(pid, recorded) }
    fn spawn(&self, service: Service) -> anyhow::Result<Box<dyn Child>>;
    /// The service answers (bus health; management health).
    fn healthy(&self, service: Service) -> bool;
    /// Adopt a running process recorded by an earlier supervisor.
    fn adopt(&self, service: Service, pid: u32, process_started_at: Option<&str>) -> Option<Box<dyn Child>>;
    fn process_started_at(&self, pid: u32) -> Option<String>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Service {
    Bus,
    Management,
}

impl Service {
    pub fn args(self) -> &'static [&'static str] {
        match self {
            Self::Bus => &["agent", "serve"],
            Self::Management => &["management", "serve"],
        }
    }
    fn log_name(self) -> &'static str {
        match self {
            Self::Bus => "agent-bus.log",
            Self::Management => "management.log",
        }
    }
}

struct Slot {
    service: Service,
    child: Option<Box<dyn Child>>,
    status: ChildStatus,
    since: Option<Instant>,
    backoff_until: Option<Instant>,
    failures: u32,
}

impl Slot {
    fn new(service: Service) -> Self {
        Self {
            service,
            child: None,
            status: ChildStatus { state: "stopped".into(), ..Default::default() },
            since: None,
            backoff_until: None,
            failures: 0,
        }
    }

    fn reap(&mut self, now: Instant) {
        let Some(child) = self.child.as_mut() else { return };
        let Some(exit) = child.poll_exit() else { return };
        let ran = self.since.map_or(Duration::ZERO, |since| now - since);
        if ran >= BACKOFF_RESET {
            self.failures = 0;
        }
        self.failures += 1;
        let backoff = Duration::from_secs(1u64 << self.failures.min(6).saturating_sub(1)).min(BACKOFF_MAX);
        self.backoff_until = Some(now + backoff);
        self.child = None;
        self.since = None;
        self.status.state = "backoff".into();
        self.status.pid = None;
        self.status.process_started_at = None;
        self.status.adopted = false;
        self.status.last_exit = Some(format!("{exit} at {}", super::supervisor::now()));
    }

    fn start(&mut self, spawner: &dyn Spawner, now: Instant) {
        if self.child.is_some() || self.backoff_until.is_some_and(|until| now < until) {
            return;
        }
        match spawner.spawn(self.service) {
            Ok(child) => {
                let pid = child.id();
                if self.status.started_at.is_some() {
                    self.status.restarts += 1;
                }
                self.status = ChildStatus {
                    state: "running".into(),
                    pid: Some(pid),
                    process_started_at: spawner.process_started_at(pid),
                    started_at: Some(super::supervisor::now()),
                    restarts: self.status.restarts,
                    last_exit: self.status.last_exit.clone(),
                    adopted: false,
                };
                self.child = Some(child);
                self.since = Some(now);
                self.backoff_until = None;
            }
            Err(error) => {
                self.failures += 1;
                self.backoff_until = Some(now + Duration::from_secs(1u64 << self.failures.min(6).saturating_sub(1)).min(BACKOFF_MAX));
                self.status.state = "backoff".into();
                self.status.last_exit = Some(format!("spawn failed: {error:#}"));
            }
        }
    }

    fn stop(&mut self, grace: Duration) -> bool {
        if let Some(child) = self.child.as_mut() {
            child.stop(grace);
            if child.poll_exit().is_none() {
                self.status.state = "stopping".into();
                return false;
            }
            self.child = None;
        }
        self.status.state = "stopped".into();
        self.status.pid = None;
        self.status.process_started_at = None;
        self.status.adopted = false;
        self.since = None;
        self.backoff_until = None;
        self.failures = 0;
        true
    }

    fn running(&self) -> bool {
        self.child.is_some()
    }
}

/// The supervisor loop. Returns when asked to exit (`Desired::Exit`).
pub fn run_loop(layout: &Layout, spawner: &dyn Spawner, max_ticks: Option<u64>) -> anyhow::Result<()> {
    std::fs::create_dir_all(layout.supervisor_dir())?;
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(lock_path(layout))?;
    if fs2::FileExt::try_lock_exclusive(&lock).is_err() {
        bail!("a cutex supervisor already runs for {}", layout.base.display());
    }
    spawner.authorize(layout)?;
    let started_at = now();
    let mut bus = Slot::new(Service::Bus);
    let mut management = Slot::new(Service::Management);
    // Adopt children an earlier supervisor left running.
    let previous = checked_status(layout)?;
    if let Some(ref previous) = previous {
        ensure!(previous.bus.pid.is_none() || previous.bus.pid != previous.management.pid, "duplicate child PID");
        for (slot, recorded) in [(&mut bus, &previous.bus), (&mut management, &previous.management)] {
            if let Some(pid) = recorded.pid {
                if spawner.gone(pid, recorded.process_started_at.as_deref()) {
                    continue;
                }
                if let Some(child) = spawner.adopt(slot.service, pid, recorded.process_started_at.as_deref()) {
                    slot.child = Some(child);
                    slot.since = Some(Instant::now());
                    slot.status = ChildStatus { state: "running".into(), adopted: true, ..recorded.clone() };
                } else {
                    ensure!(spawner.gone(pid, recorded.process_started_at.as_deref()), "cannot confirm ownership of surviving {:?} process {pid}", slot.service);
                }
            }
        }
    }
    let mut desired = match previous.as_ref().map(|s| s.desired) {
        Some(Desired::Stopped) => Desired::Stopped,
        _ => Desired::Running,
    };
    let mut ack_seq = previous.map_or(0, |s| s.ack_seq);
    let mut pending_seq: Option<u64> = None;
    let mut bus_started: Option<Instant> = None;
    let mut last_written: Option<(Instant, Status)> = None;
    let mut ticks: u64 = 0;
    loop {
        let now_instant = Instant::now();
        if let Some(control) = read_record::<Control>(control_path(layout))? {
            if control.seq > ack_seq && pending_seq != Some(control.seq) {
                desired = control.desired;
                pending_seq = Some(control.seq);
            }
        }
        bus.reap(now_instant);
        management.reap(now_instant);
        match desired {
            Desired::Running => {
                if !bus.running() {
                    bus.start(spawner, now_instant);
                    if bus.running() {
                        bus_started = Some(now_instant);
                    }
                }
                let bus_ready = bus.running()
                    && (spawner.healthy(Service::Bus) || bus_started.is_none_or(|t| now_instant - t >= BUS_READY_WAIT));
                if bus_ready && !management.running() {
                    management.start(spawner, now_instant);
                }
                if bus.running() && management.running() {
                    if let Some(seq) = pending_seq.take() {
                        ack_seq = seq;
                    }
                }
            }
            Desired::Stopped | Desired::Exit => {
                if management.stop(STOP_GRACE) && bus.stop(STOP_GRACE) {
                    if let Some(seq) = pending_seq.take() {
                        ack_seq = seq;
                    }
                }
            }
        }
        let status = Status {
            schema: STATUS_SCHEMA.into(),
            pid: std::process::id(),
            version: crate::build_info::version_line().to_string(),
            started_at: started_at.clone(),
            heartbeat_at: now(),
            desired,
            ack_seq,
            bus: bus.status.clone(),
            management: management.status.clone(),
        };
        let changed = last_written.as_ref().is_none_or(|(at, last)| {
            now_instant - *at >= HEARTBEAT
                || last.ack_seq != status.ack_seq
                || last.bus != status.bus
                || last.management != status.management
                || last.desired != status.desired
        });
        if changed {
            if let Err(error) =
                crate::config::atomic::write_private_pretty_json_atomic(&status_path(layout), &status, "supervisor status")
            {
                eprintln!("cutex supervisor: cannot write status: {error:#}");
            }
            last_written = Some((now_instant, status));
        }
        if desired == Desired::Exit && pending_seq.is_none() {
            break;
        }
        ticks += 1;
        if max_ticks.is_some_and(|max| ticks >= max) {
            break;
        }
        std::thread::sleep(TICK);
    }
    let _ = fs2::FileExt::unlock(&lock);
    Ok(())
}

// ------------------------------------------------------------ real spawner

/// Spawns the layout's service executable.
pub struct ProcessSpawner {
    pub exe: PathBuf,
    pub base: PathBuf,
    pub log_dir: PathBuf,
    pub bus_port: u16,
    pub management_port: u16,
}

impl ProcessSpawner {
    pub fn for_layout(layout: &Layout) -> anyhow::Result<Self> {
        let config = crate::config::store::load_codez_config_checked()?;
        Ok(Self {
            exe: layout.service_executable(),
            base: layout.base.clone(),
            log_dir: crate::config::paths::runtime_dir()?.join("services"),
            bus_port: crate::agent_bus::service::agent_bus_port(&config),
            management_port: crate::management::service::management_port(&config),
        })
    }

    fn port(&self, service: Service) -> u16 {
        match service {
            Service::Bus => self.bus_port,
            Service::Management => self.management_port,
        }
    }

    fn command(&self, service: Service) -> std::process::Command {
        let mut command = std::process::Command::new(&self.exe);
        command.args(service.args());
        crate::config::env::set_child_env(&mut command, super::service_manager::SERVICE_MANAGER_ENV, super::service_manager::SUPERVISOR);
        crate::config::env::set_child_env(&mut command, super::layout::INSTALL_BASE_ENV, &self.base);
        for key in crate::config::env::names("CUTEX_HOME") {
            command.env(key, "");
        }
        command
    }

    fn log(&self, service: Service) -> anyhow::Result<std::fs::File> {
        std::fs::create_dir_all(&self.log_dir)?;
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.log_dir.join(service.log_name()))
            .context("open service log")
    }
}

#[cfg(unix)]
struct UnixChild(std::process::Child);

#[cfg(unix)]
impl Child for UnixChild {
    fn id(&self) -> u32 {
        self.0.id()
    }
    fn poll_exit(&mut self) -> Option<String> {
        match self.0.try_wait() {
            Ok(Some(status)) => Some(format!("exited ({status})")),
            Ok(None) => None,
            Err(error) => Some(format!("lost ({error})")),
        }
    }
    fn stop(&mut self, grace: Duration) {
        unsafe {
            libc::kill(self.0.id() as libc::pid_t, libc::SIGTERM);
        }
        let deadline = Instant::now() + grace;
        while Instant::now() < deadline {
            if let Ok(Some(_)) = self.0.try_wait() {
                return;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[cfg(windows)]
struct WindowsChild(crate::platform::windows_spawn::DetachedChild);

#[cfg(windows)]
impl Child for WindowsChild {
    fn id(&self) -> u32 {
        self.0.id()
    }
    fn poll_exit(&mut self) -> Option<String> {
        match self.0.try_wait() {
            Ok(Some(status)) => Some(format!("exited ({status})")),
            Ok(None) => None,
            Err(_) => None, // An uncertain wait never authorizes a replacement.
        }
    }
    fn stop(&mut self, grace: Duration) {
        // No console to signal (CREATE_NO_WINDOW children): terminate this
        // exact process; the Management API persists its state on every write.
        let _ = self.0.terminate();
        let deadline = Instant::now() + grace;
        while Instant::now() < deadline {
            if let Ok(Some(_)) = self.0.try_wait() {
                return;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

/// A process recorded by an earlier supervisor: watched by PID.
struct AdoptedChild {
    pid: u32,
    created: String,
}

impl Child for AdoptedChild {
    fn id(&self) -> u32 {
        self.pid
    }
    fn poll_exit(&mut self) -> Option<String> {
        let gone = crate::platform::process::process_liveness(self.pid) == Some(false)
            || crate::platform::process::process_started_at(self.pid).is_ok_and(|at| at.to_rfc3339() != self.created);
        gone.then(|| "exited (adopted)".to_string())
    }
    fn stop(&mut self, grace: Duration) {
        terminate_pid(self.pid, &self.created);
        let deadline = Instant::now() + grace;
        while Instant::now() < deadline && self.poll_exit().is_none() {
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

/// Terminate exactly `pid` (no tree). Only used on PIDs this supervisor
/// recorded together with their creation time.
fn terminate_pid(pid: u32, created: &str) {
    let same = || crate::platform::process::process_started_at(pid).is_ok_and(|at| at.to_rfc3339() == created);
    #[cfg(unix)]
    unsafe {
        if same() { libc::kill(pid as libc::pid_t, libc::SIGTERM); }
    }
    #[cfg(windows)]
    unsafe {
        use windows_sys::Win32::Foundation::CloseHandle;
        use windows_sys::Win32::System::Threading::{OpenProcess, TerminateProcess, PROCESS_TERMINATE};
        let handle = OpenProcess(PROCESS_TERMINATE, 0, pid);
        if !handle.is_null() {
            // Hold the exact process handle during the second creation-time check.
            if same() { TerminateProcess(handle, 1); }
            CloseHandle(handle);
        }
    }
}

impl Spawner for ProcessSpawner {
    #[cfg(windows)]
    fn authorize(&self, layout: &Layout) -> anyhow::Result<()> {
        let name = super::service::ServiceNames::checked(&layout.read_install()?)?.task_name;
        let task = task::verify(layout, &name, &super::service::RealExec)?;
        ensure!(task.enabled, "supervisor task disabled for maintenance");
        ensure!(task::same_object(std::env::current_exe()?, &self.exe)?, "unexpected supervisor executable");
        Ok(())
    }

    fn spawn(&self, service: Service) -> anyhow::Result<Box<dyn Child>> {
        #[cfg(windows)]
        {
            let port = self.port(service);
            crate::config::instance::ensure_port_allowed(port)?;
            ensure!(listener_owner(port)?.is_none(), "service endpoint already in use");
        }
        let log = self.log(service)?;
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            let mut command = self.command(service);
            command.stdin(std::process::Stdio::null()).stdout(log.try_clone()?).stderr(log);
            unsafe {
                command.pre_exec(|| {
                    libc::setsid();
                    Ok(())
                });
            }
            Ok(Box::new(UnixChild(checked_operation!(ProcessStart, command.spawn()).with_context(|| format!("start {}", self.exe.display()))?)))
        }
        #[cfg(windows)]
        {
            let child = crate::platform::windows_spawn::spawn_detached(&self.command(service), &log)?;
            Ok(Box::new(WindowsChild(child)))
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = log;
            bail!("unsupported platform")
        }
    }

    fn healthy(&self, service: Service) -> bool {
        let port = self.port(service);
        crate::config::instance::ensure_port_allowed(port).is_ok()
            && checked_operation!(Http, std::net::TcpStream::connect_timeout(&std::net::SocketAddr::from(([127, 0, 0, 1], port)), Duration::from_millis(500))).is_ok()
    }

    fn adopt(&self, service: Service, pid: u32, process_started_at: Option<&str>) -> Option<Box<dyn Child>> {
        if !crate::platform::process::process_is_running(pid) || !self.healthy(service) {
            return None;
        }
        #[cfg(windows)]
        if listener_owner(self.port(service)).ok()? != Some(pid) {
            return None;
        }
        // PID reuse: the creation time must match what was recorded.
        let recorded = process_started_at?;
        let image = crate::platform::process::process_executable(pid).ok()?;
        if !task::same_object(image, &self.exe).ok()? || self.process_started_at(pid).as_deref() != Some(recorded) {
            return None;
        }
        Some(Box::new(AdoptedChild { pid, created: recorded.into() }))
    }

    fn process_started_at(&self, pid: u32) -> Option<String> {
        crate::platform::process::process_started_at(pid).ok().map(|at| at.to_rfc3339())
    }
}

/// Only consider listeners that can answer this service's IPv4 loopback
/// endpoint. A listening port alone cannot identify a surviving child.
#[cfg(any(windows, test))]
fn endpoint_owner(port: u16, rows: impl Iterator<Item = (u32, u16, u32)>) -> anyhow::Result<Option<u32>> {
    let mut owner = None;
    for (addr, local, pid) in rows {
        if local == port && (addr == 0 || addr.to_ne_bytes() == [127, 0, 0, 1]) {
            ensure!(pid != 0 && owner.is_none_or(|other| other == pid), "ambiguous service listener");
            owner = Some(pid);
        }
    }
    Ok(owner)
}

#[cfg(windows)]
fn listener_owner(port: u16) -> anyhow::Result<Option<u32>> {
    use windows_sys::Win32::Foundation::{ERROR_INSUFFICIENT_BUFFER, NO_ERROR};
    use windows_sys::Win32::NetworkManagement::IpHelper::{
        GetExtendedTcpTable, MIB_TCPROW_OWNER_PID, TCP_TABLE_OWNER_PID_LISTENER,
    };
    use windows_sys::Win32::Networking::WinSock::AF_INET;

    // One DWORD count followed by DWORD-aligned MIB_TCPROW_OWNER_PIDs.
    let mut words = vec![0u32; 1];
    for _ in 0..8 {
        let mut size = u32::try_from(std::mem::size_of_val(words.as_slice()))?;
        let result = unsafe {
            GetExtendedTcpTable(words.as_mut_ptr().cast(), &mut size, 0, u32::from(AF_INET), TCP_TABLE_OWNER_PID_LISTENER, 0)
        };
        if result == ERROR_INSUFFICIENT_BUFFER {
            words.resize((size as usize).div_ceil(4), 0);
            continue;
        }
        ensure!(result == NO_ERROR && size >= 4, "cannot confirm service listener ownership");
        let count = words[0] as usize;
        let available = (size as usize).min(words.len() * 4) - 4;
        ensure!(count <= available / std::mem::size_of::<MIB_TCPROW_OWNER_PID>(), "truncated service listener table");
        let rows = unsafe { std::slice::from_raw_parts(words[1..].as_ptr().cast::<MIB_TCPROW_OWNER_PID>(), count) };
        return endpoint_owner(port, rows.iter().map(|row| (row.dwLocalAddr, u16::from_be(row.dwLocalPort as u16), row.dwOwningPid)));
    }
    bail!("service listener table changed repeatedly")
}

/// Windows: detach from the console the task gave us (no visible window).
pub fn detach_console() {
    #[cfg(windows)]
    unsafe {
        windows_sys::Win32::System::Console::FreeConsole();
    }
}

/// `cutex service run` entry point.
pub fn run(layout: &Layout) -> anyhow::Result<()> {
    // A managed Unix installation already has a service manager. Starting
    // the Windows task controller there would create a second authority.
    ensure!(cfg!(windows), "service run requires a Windows supervisor installation");
    if !layout.is_managed() {
        bail!("{} is not a managed install (run `cutex service install` first)", layout.base.display());
    }
    detach_console();
    #[cfg(windows)]
    {
        crate::config::instance::refuse_in_instance("Supervisor")?;
        let name = super::service::ServiceNames::checked(&layout.read_install()?)?.task_name;
        ensure!(task::verify(layout, &name, &super::service::RealExec)?.enabled, "supervisor task disabled");
    }
    let spawner = ProcessSpawner::for_layout(layout)?;
    run_loop(layout, &spawner, None)
}

pub fn log_dir_hint() -> Option<PathBuf> {
    crate::config::paths::runtime_dir().ok().map(|dir| dir.join("services"))
}

#[doc(hidden)]
pub fn _path_hint(path: &Path) -> String {
    path.display().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    struct World {
        next_pid: AtomicU32,
        alive: Mutex<std::collections::BTreeMap<u32, (Service, bool)>>,
        bus_healthy: AtomicBool,
        spawns: Mutex<Vec<Service>>,
        stops: Mutex<Vec<u32>>,
        fail_management_spawn: AtomicBool,
        deny_launch: AtomicBool,
        refuse_stop: AtomicBool,
    }

    struct FakeChild {
        pid: u32,
        world: Arc<World>,
    }

    impl Child for FakeChild {
        fn id(&self) -> u32 {
            self.pid
        }
        fn poll_exit(&mut self) -> Option<String> {
            let alive = self.world.alive.lock().unwrap();
            (!alive.get(&self.pid).is_some_and(|(_, a)| *a)).then(|| "exited (1)".to_string())
        }
        fn stop(&mut self, _grace: Duration) {
            self.world.stops.lock().unwrap().push(self.pid);
            if self.world.refuse_stop.load(Ordering::SeqCst) { return; }
            if let Some(entry) = self.world.alive.lock().unwrap().get_mut(&self.pid) {
                entry.1 = false;
            }
        }
    }

    const FAKE_START: &str = "2026-12-28T09:00:00Z";
    struct FakeSpawner(Arc<World>);

    impl Spawner for FakeSpawner {
        fn authorize(&self, _layout: &Layout) -> anyhow::Result<()> {
            ensure!(!self.0.deny_launch.load(Ordering::SeqCst), "disabled task");
            Ok(())
        }
        fn gone(&self, pid: u32, recorded: Option<&str>) -> bool {
            let live = self.0.alive.lock().unwrap().get(&pid).is_some_and(|(_, live)| *live);
            original_gone(recorded, Some(live), || FAKE_START.parse().ok(), || None)
        }
        fn spawn(&self, service: Service) -> anyhow::Result<Box<dyn Child>> {
            if service == Service::Management && self.0.fail_management_spawn.load(Ordering::SeqCst) {
                bail!("boom");
            }
            let pid = self.0.next_pid.fetch_add(1, Ordering::SeqCst) + 100;
            self.0.alive.lock().unwrap().insert(pid, (service, true));
            self.0.spawns.lock().unwrap().push(service);
            Ok(Box::new(FakeChild { pid, world: self.0.clone() }))
        }
        fn healthy(&self, service: Service) -> bool {
            service == Service::Management || self.0.bus_healthy.load(Ordering::SeqCst)
        }
        fn adopt(&self, _service: Service, pid: u32, started: Option<&str>) -> Option<Box<dyn Child>> {
            let alive = self.0.alive.lock().unwrap().get(&pid).is_some_and(|(_, a)| *a);
            (alive && started == Some(FAKE_START)).then(|| Box::new(FakeChild { pid, world: self.0.clone() }) as Box<dyn Child>)
        }
        fn process_started_at(&self, _pid: u32) -> Option<String> {
            Some(FAKE_START.into())
        }
    }

    fn layout() -> Layout {
        let dir = std::env::temp_dir().join(format!("cutex-supervisor-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        Layout::at(dir)
    }

    fn spawn_loop(layout: &Layout, world: &Arc<World>) -> std::thread::JoinHandle<anyhow::Result<()>> {
        let (layout, world) = (layout.clone(), world.clone());
        std::thread::spawn(move || run_loop(&layout, &FakeSpawner(world), Some(400)))
    }

    fn wait(cond: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while !cond() {
            assert!(Instant::now() < deadline, "timed out");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    #[test]
    fn starts_bus_before_management_restarts_and_stops_on_request() {
        let layout = layout();
        let world = Arc::new(World::default());
        let handle = spawn_loop(&layout, &world);
        wait(|| world.spawns.lock().unwrap().len() == 1);
        std::thread::sleep(Duration::from_millis(600));
        assert_eq!(*world.spawns.lock().unwrap(), vec![Service::Bus], "management waits for the bus");
        world.bus_healthy.store(true, Ordering::SeqCst);
        wait(|| world.spawns.lock().unwrap().len() == 2);
        wait(|| read_status(&layout).is_some_and(|s| s.management.state == "running"));
        assert!(running(&layout));
        // Management exits: restarted after a backoff.
        let pid = read_status(&layout).unwrap().management.pid.unwrap();
        world.alive.lock().unwrap().get_mut(&pid).unwrap().1 = false;
        wait(|| read_status(&layout).is_some_and(|s| s.management.restarts == 1 && s.management.state == "running"));
        assert!(read_status(&layout).unwrap().management.last_exit.unwrap().contains("exited"));
        // Stop: management first, then the bus; acknowledged.
        let seq = request(&layout, Desired::Stopped, "test").unwrap();
        let status = wait_ack(&layout, seq, Duration::from_secs(20)).unwrap();
        assert_eq!((status.bus.state.as_str(), status.management.state.as_str()), ("stopped", "stopped"));
        let stops = world.stops.lock().unwrap().clone();
        let services: Vec<Service> = stops.iter().map(|pid| world.alive.lock().unwrap()[pid].0).collect();
        assert_eq!(services, vec![Service::Management, Service::Bus]);
        // Running again.
        let seq = request(&layout, Desired::Running, "test").unwrap();
        let status = wait_ack(&layout, seq, Duration::from_secs(20)).unwrap();
        assert_eq!(status.management.state, "running");
        let seq = request(&layout, Desired::Exit, "test").unwrap();
        handle.join().unwrap().unwrap();
        assert!(read_status(&layout).unwrap().ack_seq >= seq);
        assert!(!running(&layout));
        std::fs::remove_dir_all(&layout.base).unwrap();
    }

    #[test]
    fn single_instance_and_adoption() {
        let layout = layout();
        let world = Arc::new(World::default());
        world.bus_healthy.store(true, Ordering::SeqCst);
        let handle = spawn_loop(&layout, &world);
        wait(|| read_status(&layout).is_some_and(|s| s.management.state == "running"));
        let error = run_loop(&layout, &FakeSpawner(world.clone()), Some(1)).unwrap_err();
        assert!(error.to_string().contains("already runs"));
        // Simulate a supervisor crash: children live on, the next one adopts them.
        request(&layout, Desired::Exit, "test").unwrap();
        handle.join().unwrap().unwrap();
        // (Exit stopped them; bring two "survivors" back as if it had crashed.)
        let mut status = read_status(&layout).unwrap();
        for (slot, service) in [(&mut status.bus, Service::Bus), (&mut status.management, Service::Management)] {
            let pid = world.next_pid.fetch_add(1, Ordering::SeqCst) + 100;
            world.alive.lock().unwrap().insert(pid, (service, true));
            *slot = ChildStatus { state: "running".into(), pid: Some(pid), process_started_at: Some(FAKE_START.into()), ..Default::default() };
        }
        let control = read_control(&layout).unwrap();
        status.ack_seq = control.seq;
        crate::config::atomic::write_private_pretty_json_atomic(&status_path(&layout), &status, "test").unwrap();
        let spawned_before = world.spawns.lock().unwrap().len();
        let handle = spawn_loop(&layout, &world);
        wait(|| read_status(&layout).is_some_and(|s| s.management.adopted && s.bus.adopted));
        std::thread::sleep(Duration::from_millis(500));
        assert_eq!(world.spawns.lock().unwrap().len(), spawned_before, "adopted, not respawned");
        request(&layout, Desired::Exit, "test").unwrap();
        handle.join().unwrap().unwrap();
        std::fs::remove_dir_all(&layout.base).unwrap();
    }

    #[cfg(not(windows))]
    #[test]
    fn manual_service_run_refuses_non_windows_before_initialization() {
        let layout = layout();
        let err = run(&layout).unwrap_err();
        assert!(err.to_string().contains("Windows supervisor"));
        assert_eq!(std::fs::read_dir(&layout.base).unwrap().count(), 0);
        std::fs::remove_dir(&layout.base).unwrap();
    }

    #[test]
    fn only_the_bound_endpoint_identifies_a_surviving_child() {
        let loopback = u32::from_ne_bytes([127, 0, 0, 1]);
        let other = u32::from_ne_bytes([192, 0, 2, 1]);
        assert_eq!(endpoint_owner(8080, [(loopback, 8181, 8), (other, 8080, 8)].into_iter()).unwrap(), None);
        assert_eq!(endpoint_owner(8080, [(loopback, 8080, 7)].into_iter()).unwrap(), Some(7));
        assert!(endpoint_owner(8080, [(loopback, 8080, 7), (0, 8080, 8)].into_iter()).is_err());
    }

    #[test]
    fn disabled_task_blocks_login_but_reused_pid_only_replaces_the_missing_child() {
        let layout = layout();
        let world = Arc::new(World::default());
        world.bus_healthy.store(true, Ordering::SeqCst);
        let spawner = FakeSpawner(world.clone());
        world.deny_launch.store(true, Ordering::SeqCst);
        assert!(run_loop(&layout, &spawner, Some(1)).is_err());
        assert!(world.spawns.lock().unwrap().is_empty());
        world.deny_launch.store(false, Ordering::SeqCst);
        run_loop(&layout, &spawner, Some(1)).unwrap();
        let mut status = read_status(&layout).unwrap();
        let foreign = status.bus.pid.unwrap();
        let management = status.management.pid;
        status.bus.process_started_at = None;
        std::fs::write(status_path(&layout), serde_json::to_vec(&status).unwrap()).unwrap();
        assert!(run_loop(&layout, &spawner, Some(1)).unwrap_err().to_string().contains("ownership"));
        status.bus.process_started_at = Some("2026-12-27T08:00:00Z".into());
        std::fs::write(status_path(&layout), serde_json::to_vec(&status).unwrap()).unwrap();
        run_loop(&layout, &spawner, Some(1)).unwrap();
        let resumed = read_status(&layout).unwrap();
        assert_ne!(resumed.bus.pid, Some(foreign));
        assert_eq!(resumed.management.pid, management);
        assert!(resumed.management.adopted);
        assert_eq!(*world.spawns.lock().unwrap(), [Service::Bus, Service::Management, Service::Bus]);
        assert!(world.stops.lock().unwrap().is_empty());
        assert!(world.alive.lock().unwrap()[&foreign].1);
        std::fs::remove_dir_all(layout.base).unwrap();
    }

    #[test]
    fn child_identity_requires_positive_evidence_of_exit_or_reuse() {
        let old = Some("2026-12-27T08:00:00Z");
        let boot = || FAKE_START.parse().ok();
        assert!(original_gone(old, None, || None, boot));
        assert!(original_gone(old, Some(true), || None, boot));
        assert!(original_gone(old, Some(true), boot, || None));
        assert!(original_gone(None, Some(false), || None, || None));
        assert!(!original_gone(old, None, || None, || None));
        assert!(!original_gone(Some("invalid"), Some(true), boot, boot));
        assert!(!original_gone(Some(FAKE_START), Some(true), || None, boot));
        assert!(!original_gone(Some("2026-12-28T10:00:00+01:00"), Some(true), boot, || None));
        assert!(!original_gone(old, Some(true), || old.unwrap().parse().ok(), boot));
    }

    #[test]
    fn maintenance_stop_survives_relogin_and_waits_for_child_exit() {
        let layout = layout();
        let world = Arc::new(World::default());
        world.bus_healthy.store(true, Ordering::SeqCst);
        let spawner = FakeSpawner(world.clone());
        run_loop(&layout, &spawner, Some(1)).unwrap();
        let seq = request(&layout, Desired::Stopped, "upgrade").unwrap();
        world.refuse_stop.store(true, Ordering::SeqCst);
        run_loop(&layout, &spawner, Some(1)).unwrap();
        assert!(wait_ack(&layout, seq, Duration::ZERO).is_err());
        assert_eq!(read_status(&layout).unwrap().management.state, "stopping");
        world.refuse_stop.store(false, Ordering::SeqCst);
        run_loop(&layout, &spawner, Some(1)).unwrap();
        wait_ack(&layout, seq, Duration::ZERO).unwrap();
        run_loop(&layout, &spawner, Some(1)).unwrap();
        assert_eq!(read_status(&layout).unwrap().desired, Desired::Stopped);
        assert_eq!(world.spawns.lock().unwrap().len(), 2);
        let next = request(&layout, Desired::Running, "upgrade").unwrap();
        run_loop(&layout, &spawner, Some(1)).unwrap();
        wait_ack(&layout, next, Duration::ZERO).unwrap();
        assert!(wait_ack(&layout, seq, Duration::ZERO).is_err());
        assert_eq!(world.spawns.lock().unwrap().len(), 4);
        std::fs::remove_dir_all(layout.base).unwrap();
    }

    #[test]
    fn corrupt_status_or_control_never_restarts_or_resets_the_sequence() {
        let layout = layout();
        let world = Arc::new(World::default());
        let spawner = FakeSpawner(world.clone());
        std::fs::create_dir_all(layout.supervisor_dir()).unwrap();
        for path in [status_path(&layout), control_path(&layout)] {
            std::fs::write(&path, b"{").unwrap();
            assert!(run_loop(&layout, &spawner, Some(1)).is_err());
            assert!(request(&layout, Desired::Running, "test").is_err());
            assert_eq!(std::fs::read(&path).unwrap(), b"{");
            std::fs::remove_file(&path).unwrap();
        }
        assert!(world.spawns.lock().unwrap().is_empty());
        std::fs::remove_dir_all(layout.base).unwrap();
    }

    #[test]
    fn spawned_services_use_the_bound_install_and_default_instance() {
        let layout = layout();
        let spawner = ProcessSpawner {
            exe: layout.bin_dir().join("cutex.exe"), base: layout.base.clone(),
            log_dir: layout.supervisor_dir(), bus_port: 1, management_port: 2,
        };
        for service in [Service::Bus, Service::Management] {
            let command = spawner.command(service);
            let env = command.get_envs().collect::<std::collections::HashMap<_, _>>();
            for home in ["CUTEX_HOME", "TETHYS_UNE_HOME"] {
                assert_eq!(env[std::ffi::OsStr::new(home)], Some(std::ffi::OsStr::new("")));
            }
            assert_eq!(env[std::ffi::OsStr::new("CUTEX_INSTALL_BASE")], Some(layout.base.as_os_str()));
            assert_eq!(env[std::ffi::OsStr::new("TETHYS_UNE_INSTALL_BASE")], None);
            assert_eq!(env[std::ffi::OsStr::new("TETHYS_UNE_SERVICE_MANAGER")], None);
        }
        std::fs::remove_dir_all(layout.base).unwrap();
    }

    #[test]
    fn spawn_failures_back_off() {
        let layout = layout();
        let world = Arc::new(World::default());
        world.bus_healthy.store(true, Ordering::SeqCst);
        world.fail_management_spawn.store(true, Ordering::SeqCst);
        let handle = spawn_loop(&layout, &world);
        wait(|| read_status(&layout).is_some_and(|s| s.management.state == "backoff"));
        assert!(read_status(&layout).unwrap().management.last_exit.unwrap().contains("spawn failed"));
        world.fail_management_spawn.store(false, Ordering::SeqCst);
        wait(|| read_status(&layout).is_some_and(|s| s.management.state == "running"));
        request(&layout, Desired::Exit, "test").unwrap();
        handle.join().unwrap().unwrap();
        std::fs::remove_dir_all(&layout.base).unwrap();
    }
}

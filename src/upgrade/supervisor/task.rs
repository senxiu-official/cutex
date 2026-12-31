//! The public Windows logon task. The original registration survives upgrades.
//! Query both production names in the current user's scheduler. A failed query
//! never authorizes creation. A private controller is a separate authority.
use super::{Desired, Layout};
use crate::upgrade::{
    layout::{CUTEX_EXE, FACADE_EXE},
    service::{self, Exec, ServiceNames, NEW_TASK_NAME, TASK_NAME},
};
use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct Observation {
    pub name: String,
    pub base: PathBuf,
    pub enabled: bool,
    pub running: bool,
    pub sid: String,
    trigger: String,
    description: String,
    command: PathBuf,
    arguments: String,
    fingerprint: String,
    definition: String,
}

#[derive(Serialize, Deserialize)]
struct Inventory {
    private: bool,
    sid: String,
    tasks: Vec<Observation>,
}

fn candidates() -> Result<Vec<String>> {
    let fresh = ServiceNames::for_install()?.task_name;
    if fresh == NEW_TASK_NAME {
        Ok(vec![TASK_NAME.into(), fresh])
    } else {
        // The isolated debug drill must never address production tasks.
        Ok(vec![fresh])
    }
}

fn scheduler(exec: &dyn Exec, mut request: Value) -> Result<String> {
    request["names"] = json!(candidates()?);
    let encoded = STANDARD.encode(serde_json::to_vec(&request)?);
    let script = format!("$payload='{encoded}'\n{}", include_str!("scheduler.ps1"));
    let system = std::env::var_os("SystemRoot").map(PathBuf::from);
    #[cfg(windows)]
    ensure!(
        system.as_ref().is_some_and(|p| p.is_absolute()),
        "missing Windows system directory"
    );
    let exe = system
        .unwrap_or_default()
        .join(r"System32\WindowsPowerShell\v1.0\powershell.exe");
    let args = [
        "-NoLogo",
        "-NoProfile",
        "-NonInteractive",
        "-WindowStyle",
        "Hidden",
        "-Command",
        &script,
    ];
    exec.run(
        exe.to_str().context("invalid Windows system path")?,
        &args.map(String::from),
    )
    .map_err(|_| anyhow::anyhow!("cannot confirm Windows task operation {}", request["action"]))
}

fn inventory(exec: &dyn Exec) -> Result<Inventory> {
    let raw = scheduler(exec, json!({"action":"inspect"}))?;
    let inventory: Inventory = serde_json::from_str(raw.trim_start_matches('\u{feff}'))?;
    ensure!(
        inventory.sid.starts_with("S-1-") && inventory.sid[4..].split('-').all(|part| part.parse::<u64>().is_ok()),
        "cannot establish current user SID"
    );
    let names = candidates()?;
    for task in &inventory.tasks {
        ensure!(
            names.contains(&task.name)
                && task.sid == inventory.sid
                && task.trigger == inventory.sid
                && task.description
                    == format!(
                        "cutex supervisor: keeps the cutex Agent Bus and Management API running ({})",
                        service::UNIT_MARKER
                    )
                && task.base.is_absolute()
                && task.command == task.base.join("bin").join(CUTEX_EXE)
                && task.arguments == "service run"
                && !task.fingerprint.is_empty()
                && !task.definition.is_empty(),
            "unrecognized Windows task {}",
            task.name
        );
    }
    Ok(inventory)
}

/// Do not let a published, offline or unreadable private host turn into a fresh
/// public installation. The host may be configured outside LOCALAPPDATA.
pub fn private_host_present() -> Result<bool> {
    let local = std::env::var_os("LOCALAPPDATA")
        .map(PathBuf::from)
        .context("missing LOCALAPPDATA")?;
    ensure!(local.is_absolute(), "invalid LOCALAPPDATA");
    let custom = std::env::var_os("RUNTIME_HOST_STATE_DIR").map(PathBuf::from);
    private_state(&local.join("runtime-host"), custom.as_deref())
}

fn private_state(default: &Path, custom: Option<&Path>) -> Result<bool> {
    if let Some(custom) = custom {
        ensure!(custom.is_absolute(), "invalid private runtime-host state directory");
        return Ok(true);
    }
    match fs::symlink_metadata(default) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

pub fn require_no_public_task(exec: &dyn Exec) -> Result<()> {
    ensure!(
        inventory(exec)?.tasks.is_empty(),
        "public supervisor registration conflicts with private controller"
    );
    Ok(())
}

fn public(exec: &dyn Exec) -> Result<Inventory> {
    let inventory = inventory(exec)?;
    ensure!(!inventory.private, "private runtime-host controls this host");
    Ok(inventory)
}

pub fn inspect(exec: &dyn Exec) -> Result<Vec<Observation>> {
    Ok(public(exec)?.tasks)
}

fn regular(path: &Path, directory: bool) -> Result<()> {
    let meta = fs::symlink_metadata(path)?;
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        ensure!(
            meta.file_attributes() & 0x400 == 0,
            "unexpected reparse point at {}",
            path.display()
        );
    }
    ensure!(
        if directory { meta.is_dir() } else { meta.is_file() },
        "unexpected object at {}",
        path.display()
    );
    Ok(())
}

pub(super) fn same_object(a: impl AsRef<Path>, b: impl AsRef<Path>) -> Result<bool> {
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT};
        let open = |path: &Path| {
            fs::OpenOptions::new()
                .read(true)
                .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
                .open(path)
        };
        let (a, b) = (open(a.as_ref())?, open(b.as_ref())?);
        use crate::platform::private_fs::identity;
        Ok(identity(&a)? == identity(&b)?)
    }
    #[cfg(not(windows))]
    Ok(same_file::is_same_file(a, b)?)
}

fn digest(path: &Path) -> Result<[u8; 32]> {
    regular(path, false)?;
    let mut file = fs::File::open(path)?;
    let mut hash = Sha256::new();
    ensure!(std::io::copy(&mut file, &mut hash)? > 0, "empty executable");
    Ok(hash.finalize().into())
}

fn verify_install(layout: &Layout, name: &str) -> Result<()> {
    ensure!(layout.base.is_absolute(), "absolute install base required");
    regular(&layout.base, true)?;
    regular(&layout.install_record_path(), false)?;
    let record = layout.read_install()?;
    ensure!(
        record.os == "windows"
            && record.service_manager == crate::upgrade::service_manager::SUPERVISOR
            && ServiceNames::checked(&record)?.task_name == name,
        "supervisor install record mismatch"
    );
    let release = &record.active_release;
    crate::upgrade::layout::ensure_label(release, "active release")?;
    for dir in [layout.bin_dir(), layout.releases_dir(), layout.release_dir(release)] {
        regular(&dir, true)?;
    }
    // The registration continues to target the original command after
    // 0.3.2. Its compatibility entry must be the same file as the active main.
    let pair = crate::upgrade::program_pair::ProgramPair::for_release(release)?;
    pair.verify(&layout.release_dir(release))?;
    let source_main = layout.release_dir(release).join(pair.main_name());
    let installed_main = layout.bin_dir().join(pair.main_name());
    regular(&installed_main, false)?;
    ensure!(
        same_object(&installed_main, layout.bin_dir().join(CUTEX_EXE))?,
        "supervisor command is not the active executable"
    );
    for (exe, source) in [
        (CUTEX_EXE, source_main),
        (FACADE_EXE, layout.release_dir(release).join(FACADE_EXE)),
    ] {
        ensure!(
            digest(&layout.bin_dir().join(exe))? == digest(&source)?,
            "incomplete Windows program pair"
        );
    }
    Ok(())
}

// Compare only the drive or UNC server and share before touching either
// directory. Prefix spelling never establishes ownership of a task.
#[cfg(windows)]
fn same_task_prefix(registered: &Path, expected: &Path) -> Result<bool> {
    use crate::config::paths::windows::spelling;
    use std::path::Component;

    let registered = spelling(registered)?;
    let expected = spelling(expected)?;
    Ok(matches!(
        (registered.components().next(), expected.components().next()),
        (Some(Component::Prefix(a)), Some(Component::Prefix(b))) if a.as_os_str().eq_ignore_ascii_case(b.as_os_str())
    ))
}

fn owned(layout: &Layout, name: &str, mut tasks: Vec<Observation>) -> Result<Observation> {
    ensure!(
        tasks.len() == 1,
        "expected one Windows supervisor registration, found {}",
        tasks.len()
    );
    let task = tasks.pop().unwrap();
    #[cfg(windows)]
    {
        use crate::upgrade::layout::checked_directory;
        ensure!(
            same_task_prefix(&task.base, &layout.base)?,
            "Windows task is on a different drive or UNC share"
        );
        ensure!(
            checked_directory(&task.base)? && checked_directory(&layout.base)?,
            "unexpected Windows task directory"
        );
    }
    ensure!(
        task.name == name && same_object(&task.base, &layout.base)?,
        "task {} belongs to a different installation",
        task.name
    );
    verify_install(layout, name)?;
    Ok(task)
}

pub fn verify(layout: &Layout, name: &str, exec: &dyn Exec) -> Result<Observation> {
    owned(layout, name, inspect(exec)?)
}

/// The task can acquire its lock before the first status is durable. A stale
/// predecessor receipt cannot grant write authority during this interval.
pub fn verify_live(layout: &Layout) -> Result<()> {
    let deadline = Instant::now() + super::STALE_AFTER;
    loop {
        ensure!(super::running_checked(layout)?, "supervisor lock not held");
        match live_receipt(layout) {
            Ok(()) => return Ok(()),
            Err(error) if Instant::now() >= deadline => return Err(error),
            Err(_) => std::thread::sleep(Duration::from_millis(200)),
        }
    }
}

fn live_receipt(layout: &Layout) -> Result<()> {
    let status = super::checked_status(layout)?.context("missing supervisor status")?;
    let since = chrono::DateTime::parse_from_rfc3339(&status.started_at)?;
    let heartbeat = chrono::DateTime::parse_from_rfc3339(&status.heartbeat_at)?;
    let now = chrono::Utc::now();
    let age = now.signed_duration_since(heartbeat);
    let created = crate::platform::process::process_started_at(status.pid)?;
    ensure!(
        created.timestamp_millis() <= since.timestamp_millis()
            && since <= heartbeat
            && age.num_seconds() >= 0
            && age.num_seconds() <= super::STALE_AFTER.as_secs() as i64
            && same_object(
                crate::platform::process::process_executable(status.pid)?,
                layout.bin_dir().join(CUTEX_EXE)
            )?,
        "stale or foreign supervisor status"
    );
    for child in [&status.bus, &status.management] {
        if let Some(pid) = child.pid {
            if super::child_gone(pid, child.process_started_at.as_deref()) {
                continue;
            }
            let created = crate::platform::process::process_started_at(pid)?.to_rfc3339();
            ensure!(
                child.process_started_at.as_ref() == Some(&created)
                    && same_object(
                        crate::platform::process::process_executable(pid)?,
                        layout.bin_dir().join(CUTEX_EXE)
                    )?,
                "stale or foreign supervisor child"
            );
        }
    }
    Ok(())
}

#[cfg(any(windows, test))]
mod reuse;

pub fn require_children_stopped(layout: &Layout) -> Result<()> {
    if let Some(status) = super::checked_status(layout)? {
        for child in [&status.bus, &status.management] {
            if let Some(pid) = child.pid {
                #[cfg(windows)]
                if child.process_started_at.is_none() {
                    reuse::require_gone(layout, &status, child, pid)
                        .with_context(|| format!("unconfirmed supervisor child {pid}"))?;
                    continue;
                }
                ensure!(
                    super::child_gone(pid, child.process_started_at.as_deref()),
                    "unconfirmed supervisor child {pid}"
                );
            }
        }
    }
    Ok(())
}

pub fn preflight(layout: &Layout, name: &str, exec: &dyn Exec) -> Result<()> {
    ensure!(
        ServiceNames::for_layout(layout)?.task_name == name,
        "unexpected Windows task name"
    );
    let tasks = inspect(exec)?;
    require_children_stopped(layout)?;
    if !tasks.is_empty() {
        let task = owned(layout, name, tasks)?;
        ensure!(
            !task.running && !super::running_checked(layout)?,
            "stop the supervisor before replacing the program pair"
        );
    } else {
        ensure!(!super::running_checked(layout)?, "unregistered supervisor");
    }
    Ok(())
}

fn change(exec: &dyn Exec, task: &Observation, action: &str) -> Result<()> {
    let output = scheduler(
        exec,
        json!({"action":action,"name":task.name,"sid":task.sid,"fingerprint":task.fingerprint}),
    )?;
    if action == "disable" {
        ensure!(
            output.trim_start_matches('\u{feff}').trim().is_empty(),
            "unexpected Windows task disable response"
        );
    }
    Ok(())
}

pub fn install(layout: &Layout, name: &str, no_start: bool, exec: &dyn Exec) -> Result<()> {
    verify_install(layout, name)?;
    let snapshot = public(exec)?;
    if !snapshot.tasks.is_empty() {
        let task = owned(layout, name, snapshot.tasks)?;
        // Preserve the exact registration and its existing authorization.
        if no_start || !task.enabled {
            return Ok(());
        }
    } else {
        ensure!(candidates()?.iter().any(|n| n == name), "unexpected task name");
        ensure!(!super::running_checked(layout)?, "supervisor already running");
        let xml = service::task_xml(&layout.base, &snapshot.sid).replace(
            "<AllowStartOnDemand>true</AllowStartOnDemand>\n    <Enabled>true</Enabled>",
            "<AllowStartOnDemand>true</AllowStartOnDemand>\n    <Enabled>false</Enabled>",
        );
        ensure!(xml.contains("<Enabled>false</Enabled>"), "expected a disabled task");
        scheduler(
            exec,
            json!({"action":"create","name":name,"sid":snapshot.sid,"xml":xml,"base":layout.base}),
        )?;
        let task = verify(layout, name, exec)?;
        ensure!(
            !task.enabled && !task.running,
            "new supervisor task was not staged disabled"
        );
    }
    if !no_start {
        start(layout, name, exec)?;
    }
    Ok(())
}

// Only fresh installation and an explicit human Start authorize a disabled
// task without a saved upgrade state.
pub fn start(layout: &Layout, name: &str, exec: &dyn Exec) -> Result<()> {
    let task = verify(layout, name, exec)?;
    enable_and_start(layout, task, exec, true)
}

fn enable_and_start(layout: &Layout, mut task: Observation, exec: &dyn Exec, launch: bool) -> Result<()> {
    if !task.enabled {
        change(exec, &task, "enable")?;
        task = reobserve(layout, &task, exec)?;
        ensure!(task.enabled, "supervisor task still disabled");
    }
    if launch && !task.running && !super::running_checked(layout)? {
        change(exec, &task, "run")?;
    }
    Ok(())
}

// A new full fingerprint is expected after enabling or disabling. Everything
// other than Settings/Enabled and the volatile running state must still match.
fn reobserve(layout: &Layout, before: &Observation, exec: &dyn Exec) -> Result<Observation> {
    let after = verify(layout, &before.name, exec)?;
    ensure!(
        before.sid == after.sid && before.definition == after.definition,
        "supervisor task definition changed"
    );
    Ok(after)
}

mod startup;
pub use startup::{restore_after_failed_stop, start_for_upgrade, stop_for_upgrade};
#[cfg(any(windows, test))]
pub(in crate::upgrade) use startup::{stop_with_receipt, LoginRestore};
#[cfg(windows)]
pub(in crate::upgrade) use startup::{verify_resume, verify_withdrawal};

fn verify_before_disable(layout: &Layout) -> Result<()> {
    if super::running_checked(layout)? {
        verify_live(layout)
    } else {
        require_children_stopped(layout)
    }
}

fn disable_and_await_shutdown(layout: &Layout, task: &Observation, exec: &dyn Exec, timeout: Duration) -> Result<()> {
    if task.enabled {
        change(exec, task, "disable")?;
    }
    let disabled = reobserve(layout, task, exec)?;
    ensure!(!disabled.enabled, "supervisor task still enabled");
    let deadline = Instant::now() + timeout;
    if super::running_checked(layout)? {
        verify_live(layout)?;
        let seq = super::request(layout, Desired::Exit, "supervisor shutdown")?;
        let status = super::wait_ack(layout, seq, timeout)?;
        ensure!(
            status.desired == Desired::Exit && status.bus.pid.is_none() && status.management.pid.is_none(),
            "supervisor shutdown not confirmed"
        );
    }
    loop {
        let current = reobserve(layout, &disabled, exec)?;
        ensure!(
            !current.enabled && current.fingerprint == disabled.fingerprint,
            "task changed during shutdown"
        );
        if !current.running && !super::running_checked(layout)? {
            require_children_stopped(layout)?;
            break;
        }
        ensure!(Instant::now() < deadline, "supervisor still running");
        std::thread::sleep(Duration::from_millis(200));
    }
    Ok(())
}

pub fn uninstall(layout: &Layout, name: &str, dry_run: bool, exec: &dyn Exec) -> Result<()> {
    let original = verify(layout, name, exec)?;
    if dry_run {
        return Ok(());
    }
    verify_before_disable(layout)?;
    disable_and_await_shutdown(layout, &original, exec, Duration::from_secs(60))?;
    let task = reobserve(layout, &original, exec)?;
    ensure!(
        !task.enabled && !task.running && !super::running_checked(layout)?,
        "task restarted"
    );
    change(exec, &task, "delete")?;
    require_no_public_task(exec)
}

#[cfg(test)]
pub(crate) mod fixtures;

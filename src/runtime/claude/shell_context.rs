//! Resolve a local CLI child to a live, managed Claude adapter occurrence.
use crate::agent_bus::model::AgentBusAgent;
use crate::platform::process::process_started_at;
use anyhow::Context;
use chrono::{DateTime, Utc};

// Keep the OS ancestry and its observed creation times together to reject PID
// reuse and to compare the adapter against its durable launch receipt.
pub fn shell_ancestors() -> anyhow::Result<Vec<(u32, DateTime<Utc>)>> {
    #[cfg(windows)]
    let parents = windows_parents()?;
    #[cfg(windows)]
    let parent = |pid| {
        parents
            .get(&pid)
            .copied()
            .context("process parent is unavailable")
    };
    #[cfg(unix)]
    let parent = unix_parent;
    #[cfg(not(any(unix, windows)))]
    let parent = |_pid: u32| anyhow::bail!("process ancestry is unavailable");

    observed_ancestors(std::process::id(), parent, process_started_at)
}

fn observed_ancestors(
    mut pid: u32,
    parent: impl Fn(u32) -> anyhow::Result<u32>,
    started_at: impl Fn(u32) -> anyhow::Result<DateTime<Utc>>,
) -> anyhow::Result<Vec<(u32, DateTime<Utc>)>> {
    let mut born = started_at(pid)?;
    let mut result = Vec::new();
    for _ in 0..64 {
        let Ok(ppid) = parent(pid) else { break };
        if ppid <= 1 || ppid == pid {
            break;
        }
        let Ok(parent_born) = started_at(ppid) else {
            break;
        };
        // Stop at the first unproven edge. An exited process farther up (for
        // example a login shell) cannot invalidate the already proven prefix.
        if parent_born > born
            || started_at(pid).ok() != Some(born)
            || parent(pid).ok() != Some(ppid)
        {
            break;
        }
        result.push((ppid, parent_born));
        pid = ppid;
        born = parent_born;
    }
    Ok(result)
}

pub fn matches_shell_agent(agent: &AgentBusAgent, birth: DateTime<Utc>) -> bool {
    let Some(connection) = agent.id.strip_prefix("claude.") else {
        return false;
    };
    let Some(session_id) = agent.cutex_session_id.as_deref() else {
        return false;
    };
    let Ok(record) = super::record(session_id) else {
        return false;
    };
    let Some(session) = record.claude_session.as_ref() else {
        return false;
    };
    if crate::agent_management::agent_execution_blocked(&record)
        || record.runtime_pid != Some(agent.pid)
        || record.current_runtime_agent_id.as_deref() != Some(agent.id.as_str())
        || Some(connection) != session.connection_id.as_deref()
    {
        return false;
    }
    #[cfg(windows)]
    if !inside_managed_job(session_id).unwrap_or(false) {
        return false;
    }
    // A recycled PID or an unreceipted process cannot prove the registered occurrence.
    let Ok(identity) = super::process_receipt::ProcessIdentity::read(agent.pid) else {
        return false;
    };
    identity.started_at == birth
        && super::process_receipt::references(&session.state_dir, &identity).is_ok()
}

#[cfg(target_os = "linux")]
fn unix_parent(pid: u32) -> anyhow::Result<u32> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"))?;
    stat.rsplit_once(')')
        .context("process stat omitted its command terminator")?
        .1
        .split_whitespace()
        .nth(1)
        .context("process stat omitted its parent")?
        .parse()
        .context("process stat parent is invalid")
}

#[cfg(target_os = "macos")]
fn unix_parent(pid: u32) -> anyhow::Result<u32> {
    Ok(crate::platform::macos_proc::stat(pid)?
        .context("process info is unavailable")?
        .ppid)
}

#[cfg(all(unix, not(any(target_os = "linux", target_os = "macos"))))]
fn unix_parent(_pid: u32) -> anyhow::Result<u32> {
    anyhow::bail!("process ancestry is unavailable")
}

#[cfg(windows)]
fn windows_parents() -> anyhow::Result<std::collections::HashMap<u32, u32>> {
    use std::{
        io,
        os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
    };
    use windows_sys::Win32::{
        Foundation::{ERROR_NO_MORE_FILES, INVALID_HANDLE_VALUE},
        System::Diagnostics::ToolHelp::{
            CreateToolhelp32Snapshot, Process32FirstW, Process32NextW, PROCESSENTRY32W,
            TH32CS_SNAPPROCESS,
        },
    };
    let snapshot = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0) };
    if snapshot == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error()).context("create process ancestry snapshot");
    }
    let snapshot = unsafe { OwnedHandle::from_raw_handle(snapshot) };
    let raw = snapshot.as_raw_handle();
    let mut entry = PROCESSENTRY32W {
        dwSize: size_of::<PROCESSENTRY32W>() as u32,
        ..Default::default()
    };
    if unsafe { Process32FirstW(raw, &mut entry) } == 0 {
        return Err(io::Error::last_os_error()).context("read process ancestry snapshot");
    }
    let mut parents = std::collections::HashMap::new();
    loop {
        parents.insert(entry.th32ProcessID, entry.th32ParentProcessID);
        if unsafe { Process32NextW(raw, &mut entry) } == 0 {
            let error = io::Error::last_os_error();
            if error.raw_os_error() == Some(ERROR_NO_MORE_FILES as i32) {
                return Ok(parents);
            }
            return Err(error).context("advance process ancestry snapshot");
        }
    }
}

#[cfg(windows)]
fn inside_managed_job(session: &str) -> anyhow::Result<bool> {
    use std::os::windows::{
        ffi::OsStrExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
    };
    use windows_sys::Win32::System::{
        JobObjects::{IsProcessInJob, OpenJobObjectW},
        SystemServices::JOB_OBJECT_QUERY,
        Threading::GetCurrentProcess,
    };
    let name = crate::runtime::process_scope::managed_agent_job_name(session);
    let name: Vec<u16> = std::ffi::OsStr::new(&name)
        .encode_wide()
        .chain([0])
        .collect();
    let job = unsafe { OpenJobObjectW(JOB_OBJECT_QUERY, 0, name.as_ptr()) };
    if job.is_null() {
        return Err(std::io::Error::last_os_error().into());
    }
    let job = unsafe { OwnedHandle::from_raw_handle(job) };
    let mut inside = 0;
    if unsafe { IsProcessInJob(GetCurrentProcess(), job.as_raw_handle(), &mut inside) } == 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(inside != 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verified_prefix_survives_an_unavailable_parent_but_stops_at_pid_reuse() {
        let parent = |pid| match pid {
            130 => Ok(120),
            120 => Ok(110),
            _ => anyhow::bail!("ancestor is unavailable"),
        };
        let time = |pid| Ok(DateTime::from_timestamp(i64::from(pid), 0).unwrap());
        let seen = observed_ancestors(130, parent, time).unwrap();
        assert_eq!(
            seen.iter().map(|(pid, _)| *pid).collect::<Vec<_>>(),
            [120, 110]
        );
        let reused = |pid| time(if pid == 110 { 140 } else { pid });
        let seen = observed_ancestors(130, parent, reused).unwrap();
        assert_eq!(seen.iter().map(|(pid, _)| *pid).collect::<Vec<_>>(), [120]);
    }
}

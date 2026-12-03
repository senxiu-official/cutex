//! A local Windows process snapshot. Raw command lines are only used during inspection.
use anyhow::{ensure, Context};
use serde_json::{json, Value};
use std::{
    ffi::c_void,
    io,
    mem::{align_of, size_of},
    os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
    path::Path,
};
use windows_sys::Win32::{
    Foundation::{
        ERROR_INVALID_PARAMETER, ERROR_NO_MORE_FILES, FILETIME, HANDLE, INVALID_HANDLE_VALUE,
        UNICODE_STRING,
    },
    System::{
        Diagnostics::ToolHelp::{
            CreateToolhelp32Snapshot, Process32FirstW, Process32NextW, PROCESSENTRY32W,
            TH32CS_SNAPPROCESS,
        },
        Threading::{
            GetProcessTimes, OpenProcess, QueryFullProcessImageNameW,
            PROCESS_QUERY_LIMITED_INFORMATION,
        },
    },
};

use super::super::runtime_prune_inventory::budget;

const PROCESS_COMMAND_LINE_INFORMATION: i32 = 60;
const MAX_COMMAND_BYTES: usize = 128 * 1024;

#[link(name = "ntdll")]
unsafe extern "system" {
    fn NtQueryInformationProcess(
        process: HANDLE,
        class: i32,
        output: *mut c_void,
        capacity: u32,
        returned: *mut u32,
    ) -> i32;
}

fn processes() -> anyhow::Result<Vec<(u32, String)>> {
    let snapshot = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0) };
    if snapshot == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error()).context("create Windows process snapshot");
    }
    // A successful Toolhelp call transfers ownership of the snapshot handle.
    let snapshot = unsafe { OwnedHandle::from_raw_handle(snapshot) };
    let mut entry = PROCESSENTRY32W {
        dwSize: size_of::<PROCESSENTRY32W>() as u32,
        ..Default::default()
    };
    let raw = snapshot.as_raw_handle();
    if unsafe { Process32FirstW(raw, &mut entry) } == 0 {
        return Err(io::Error::last_os_error()).context("read Windows process snapshot");
    }
    let mut rows = Vec::new();
    loop {
        budget::check()?;
        let len = entry
            .szExeFile
            .iter()
            .position(|&c| c == 0)
            .unwrap_or(entry.szExeFile.len());
        rows.push((
            entry.th32ProcessID,
            String::from_utf16_lossy(&entry.szExeFile[..len]),
        ));
        if unsafe { Process32NextW(raw, &mut entry) } == 0 {
            let error = io::Error::last_os_error();
            if error.raw_os_error() == Some(ERROR_NO_MORE_FILES as i32) {
                return Ok(rows);
            }
            return Err(error).context("advance Windows process snapshot");
        }
    }
}

fn command_line(process: HANDLE) -> Option<String> {
    // The kernel returns a UNICODE_STRING whose text lies in this caller-owned buffer.
    let word = size_of::<usize>();
    let mut words = vec![0usize; 4096 / word];
    let mut needed = 0u32;
    for _ in 0..2 {
        let capacity = words.len() * word;
        let status = unsafe {
            NtQueryInformationProcess(
                process,
                PROCESS_COMMAND_LINE_INFORMATION,
                words.as_mut_ptr().cast(),
                capacity as u32,
                &mut needed,
            )
        };
        let needed = needed as usize;
        if status < 0 {
            if needed <= capacity || needed > MAX_COMMAND_BYTES {
                return None;
            }
            words.resize(needed.div_ceil(word), 0);
            continue;
        }
        if needed > capacity || needed < size_of::<UNICODE_STRING>() {
            return None;
        }
        // The usize allocation is aligned for UNICODE_STRING. Its pointer is used
        // only after checking that the entire returned UTF-16 slice lies inside it.
        let descriptor = unsafe { &*words.as_ptr().cast::<UNICODE_STRING>() };
        let length = usize::from(descriptor.Length);
        if length == 0 {
            return Some(String::new());
        }
        let address = descriptor.Buffer as usize;
        let base = words.as_ptr() as usize;
        if !length.is_multiple_of(size_of::<u16>())
            || !address.is_multiple_of(align_of::<u16>())
            || address < base + size_of::<UNICODE_STRING>()
            || address.checked_add(length)? > base + needed
        {
            return None;
        }
        let text = unsafe {
            words
                .as_ptr()
                .cast::<u8>()
                .add(address - base)
                .cast::<u16>()
        };
        let units = unsafe { std::slice::from_raw_parts(text, length / size_of::<u16>()) };
        return String::from_utf16(units).ok();
    }
    None
}

fn filetime(value: FILETIME) -> u64 {
    (u64::from(value.dwHighDateTime) << 32) | u64::from(value.dwLowDateTime)
}

fn started_and_exited(process: HANDLE) -> (Option<chrono::DateTime<chrono::Utc>>, bool) {
    let (mut creation, mut exit, mut kernel, mut user) = (
        FILETIME::default(),
        FILETIME::default(),
        FILETIME::default(),
        FILETIME::default(),
    );
    if unsafe { GetProcessTimes(process, &mut creation, &mut exit, &mut kernel, &mut user) } == 0 {
        return (None, false);
    }
    let started = filetime(creation)
        .checked_sub(116_444_736_000_000_000)
        .and_then(|ticks| {
            chrono::DateTime::from_timestamp(
                (ticks / 10_000_000) as i64,
                ((ticks % 10_000_000) * 100) as u32,
            )
        });
    (started, filetime(exit) != 0)
}

pub(super) fn snapshot() -> anyhow::Result<Vec<Value>> {
    let entries = processes()?;
    let mut rows = Vec::with_capacity(entries.len());
    let mut missing = Vec::new();
    let mut path = vec![0u16; 32768];
    for (pid, name) in entries {
        budget::check()?;
        if pid == 0 {
            continue;
        }
        let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
        if handle.is_null() {
            let error = io::Error::last_os_error();
            if error.raw_os_error() == Some(ERROR_INVALID_PARAMETER as i32) {
                missing.push((pid, name));
            } else {
                rows.push(json!({"Name":name,"ProcessId":pid}));
            }
            continue;
        }
        // Read all evidence from the same occurrence handle, even if the PID is reused.
        let handle = unsafe { OwnedHandle::from_raw_handle(handle) };
        let raw = handle.as_raw_handle();
        let mut length = path.len() as u32;
        let executable =
            if unsafe { QueryFullProcessImageNameW(raw, 0, path.as_mut_ptr(), &mut length) } != 0 {
                path.get(..length as usize)
                    .and_then(|units| String::from_utf16(units).ok())
            } else {
                None
            };
        let args = command_line(raw);
        let (started, exited) = started_and_exited(raw);
        if exited {
            continue;
        }
        let actual_name = executable
            .as_deref()
            .and_then(|path| Path::new(path).file_name()?.to_str());
        rows.push(json!({"Name": actual_name.unwrap_or(&name), "ProcessId":pid, "ExecutablePath":executable,
            "CommandLine":args, "StartedAt":started.map(|time| time.to_rfc3339())}));
    }
    if !missing.is_empty() {
        // ERROR_INVALID_PARAMETER alone does not prove an occurrence went away.
        let current: std::collections::HashSet<_> =
            processes()?.into_iter().map(|(pid, _)| pid).collect();
        for (pid, name) in missing {
            if current.contains(&pid) {
                rows.push(json!({"Name":name,"ProcessId":pid}));
            }
        }
    }
    ensure!(!rows.is_empty(), "empty Windows process evidence");
    Ok(rows)
}

#[cfg(test)]
mod tests {
    #[test]
    fn current_occurrence_has_matching_path_command_line_and_start() {
        use super::*;
        let pid = std::process::id();
        let rows = snapshot().unwrap();
        let row = rows
            .iter()
            .find(|row| row["ProcessId"].as_u64() == Some(u64::from(pid)))
            .unwrap();
        let path = Path::new(row["ExecutablePath"].as_str().unwrap())
            .canonicalize()
            .unwrap();
        assert_eq!(
            path,
            std::env::current_exe().unwrap().canonicalize().unwrap()
        );
        assert!(row["CommandLine"]
            .as_str()
            .is_some_and(|args| !args.is_empty()));
        let started = row["StartedAt"]
            .as_str()
            .unwrap()
            .parse::<chrono::DateTime<chrono::Utc>>()
            .unwrap();
        assert_eq!(
            started,
            crate::platform::process::process_started_at(pid).unwrap()
        );
    }
}

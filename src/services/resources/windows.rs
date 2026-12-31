use super::{CpuTotal, MAX_HOST_PROCESSES, MAX_TREE, Observation, Reading, combine};
use crate::services::process::ProcessTree;
use std::collections::{BTreeMap, VecDeque};
use std::mem::size_of;
use std::os::windows::io::{AsHandle, AsRawHandle, BorrowedHandle, FromRawHandle, OwnedHandle};
use windows_sys::Win32::{
    Foundation::{ERROR_NO_MORE_FILES, FILETIME, GetLastError, INVALID_HANDLE_VALUE, WAIT_TIMEOUT},
    System::{
        Diagnostics::ToolHelp::{
            CreateToolhelp32Snapshot, PROCESSENTRY32W, Process32FirstW, Process32NextW,
            TH32CS_SNAPPROCESS,
        },
        JobObjects::{
            IsProcessInJob, JOBOBJECT_BASIC_ACCOUNTING_INFORMATION,
            JobObjectBasicAccountingInformation, JobObjectBasicProcessIdList,
            QueryInformationJobObject,
        },
        ProcessStatus::{K32GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS},
        Threading::{GetProcessTimes, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION, PROCESS_SYNCHRONIZE, WaitForSingleObject},
    },
};

const MAX_MEMBER_READS: usize = 2048;

pub(super) fn sweep(trees: &[&ProcessTree]) -> Vec<Reading> {
    let children = if trees.iter().any(|tree| tree.job_handle().is_none()) {
        parent_snapshot()
    } else {
        None
    };
    let mut remaining = MAX_MEMBER_READS;
    trees.iter().map(|tree| {
        let pid = tree.pid();
        let job = tree.job_handle();
        if !take_budget(&mut remaining, 1) {
            return Reading::default();
        }
        let Some(root) = observe(pid, job).filter(|root| tree.matches_birth(root.birth)) else {
            return Reading::default();
        };
        if let Some(job) = job {
            sample_job(pid, root, job, &mut remaining)
        } else {
            let Some(children) = &children else { return Reading::default(); };
            sample_descendants(pid, root, children, &mut remaining, |pid| observe(pid, None))
        }
    }).collect()
}

fn sample_descendants(
    root_pid: u32,
    root: Observation,
    children: &BTreeMap<u32, Vec<u32>>,
    remaining: &mut usize,
    mut observe: impl FnMut(u32) -> Option<Observation>,
) -> Reading {
    let mut observations = BTreeMap::from([(root_pid, root)]);
    let mut parents = VecDeque::from([(root_pid, root.birth)]);
    while let Some((pid, parent_birth)) = parents.pop_front() {
        for &child_pid in children.get(&pid).into_iter().flatten() {
            if observations.contains_key(&child_pid) {
                continue;
            }
            if !take_budget(remaining, 1) {
                return Reading::default();
            }
            let Some(child) = observe(child_pid) else { return Reading::default(); };
            // ToolHelp stores the parent's PID even after that PID is reused.
            // Skip the stale edge and only traverse children of confirmed parents.
            if child.birth < parent_birth {
                continue;
            }
            if observations.len() == MAX_TREE {
                return Reading::default();
            }
            observations.insert(child_pid, child);
            parents.push_back((child_pid, child.birth));
        }
    }
    combine(observations.keys().copied(), |pid| observations.get(&pid).copied())
}

fn parent_snapshot() -> Option<BTreeMap<u32, Vec<u32>>> {
    let snapshot = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0) };
    if snapshot == INVALID_HANDLE_VALUE {
        return None;
    }
    // SAFETY: ToolHelp returned an owned snapshot handle.
    let snapshot = unsafe { OwnedHandle::from_raw_handle(snapshot) };
    let mut entry = PROCESSENTRY32W {
        dwSize: size_of::<PROCESSENTRY32W>() as u32,
        ..Default::default()
    };
    let mut children: BTreeMap<u32, Vec<u32>> = BTreeMap::new();
    let mut available = unsafe { Process32FirstW(snapshot.as_raw_handle(), &mut entry) } != 0;
    let mut count = 0;
    while available {
        count += 1;
        if count > MAX_HOST_PROCESSES {
            return None;
        }
        if entry.th32ProcessID != 0 && entry.th32ParentProcessID != 0 {
            children.entry(entry.th32ParentProcessID).or_default().push(entry.th32ProcessID);
        }
        available = unsafe { Process32NextW(snapshot.as_raw_handle(), &mut entry) } != 0;
    }
    (count > 0 && unsafe { GetLastError() } == ERROR_NO_MORE_FILES).then_some(children)
}

fn take_budget(remaining: &mut usize, count: usize) -> bool {
    let Some(left) = remaining.checked_sub(count) else { return false; };
    *remaining = left;
    true
}

fn sample_job(root_pid: u32, root: Observation, job: BorrowedHandle<'_>, remaining: &mut usize) -> Reading {
    let mut accounting = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
    let cpu = (unsafe {
        QueryInformationJobObject(
            job.as_raw_handle(), JobObjectBasicAccountingInformation,
            (&mut accounting as *mut JOBOBJECT_BASIC_ACCOUNTING_INFORMATION).cast(),
            size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>() as u32, std::ptr::null_mut(),
        )
    } != 0).then_some(accounting).and_then(|accounting| {
        let total = accounting.TotalKernelTime.checked_add(accounting.TotalUserTime)?;
        Some(CpuTotal::Job(u64::try_from(total).ok()?.checked_mul(100)?))
    });
    let rss = job_members(root_pid, job).and_then(|pids| {
        if !take_budget(remaining, pids.len() - 1) { return None; }
        pids.into_iter().filter(|pid| *pid != root_pid).try_fold(root.rss?, |total, pid| {
            total.checked_add(observe(pid, Some(job))?.rss?)
        })
    });
    Reading { rss, cpu }
}

fn job_members(root: u32, job: BorrowedHandle<'_>) -> Option<Vec<u32>> {
    // The native struct ends in a variable-size, pointer-aligned PID array.
    #[repr(C)]
    struct JobPids {
        assigned: u32,
        listed: u32,
        pids: [usize; MAX_TREE],
    }

    let mut list = JobPids { assigned: 0, listed: 0, pids: [0; MAX_TREE] };
    let ok = unsafe {
        QueryInformationJobObject(
            job.as_raw_handle(), JobObjectBasicProcessIdList,
            (&mut list as *mut JobPids).cast(), size_of::<JobPids>() as u32, std::ptr::null_mut(),
        )
    } != 0;
    if !ok || list.assigned != list.listed || !list.pids.get(..list.listed as usize)?.contains(&(root as usize)) {
        return None;
    }
    list.pids[..list.listed as usize].iter().map(|pid| u32::try_from(*pid).ok()).collect()
}

fn ticks(time: FILETIME) -> u64 {
    (u64::from(time.dwHighDateTime) << 32) | u64::from(time.dwLowDateTime)
}

fn times(process: BorrowedHandle<'_>) -> Option<(u64, Option<u64>)> {
    let (mut birth, mut exit, mut kernel, mut user) = (FILETIME::default(), FILETIME::default(), FILETIME::default(), FILETIME::default());
    if unsafe { GetProcessTimes(process.as_raw_handle(), &mut birth, &mut exit, &mut kernel, &mut user) } == 0 {
        return None;
    }
    let cpu = ticks(kernel).checked_add(ticks(user)).and_then(|ticks| ticks.checked_mul(100));
    Some((ticks(birth), cpu))
}

pub(super) fn birth(process: BorrowedHandle<'_>) -> Option<u64> {
    times(process).map(|(birth, _)| birth)
}

fn observe(pid: u32, job: Option<BorrowedHandle<'_>>) -> Option<Observation> {
    let raw_handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_SYNCHRONIZE, 0, pid) };
    if raw_handle.is_null() {
        return None;
    }
    // SAFETY: OpenProcess returned a fresh handle owned by this function.
    let process = unsafe { OwnedHandle::from_raw_handle(raw_handle) };
    let handle = process.as_raw_handle();
    if let Some(job) = job {
        let mut in_job = 0;
        if unsafe { IsProcessInJob(handle, job.as_raw_handle(), &mut in_job) } == 0 || in_job == 0 {
            return None;
        }
    }
    let (birth, cpu) = times(process.as_handle())?;
    let mut memory = PROCESS_MEMORY_COUNTERS {
        cb: size_of::<PROCESS_MEMORY_COUNTERS>() as u32,
        ..Default::default()
    };
    let rss = (unsafe { K32GetProcessMemoryInfo(handle, &mut memory, size_of::<PROCESS_MEMORY_COUNTERS>() as u32) } != 0)
        .then_some(memory.WorkingSetSize as u64);
    // GetProcessTimes leaves exit time undefined until the process exits.
    if unsafe { WaitForSingleObject(handle, 0) } != WAIT_TIMEOUT {
        return None;
    }
    Some(Observation { birth, rss, cpu })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fallback_skips_children_older_than_their_immediate_parent() {
        let children = BTreeMap::from([(1, vec![2]), (2, vec![3, 4]), (3, vec![5])]);
        let observation = |birth| Observation { birth, rss: Some(birth), cpu: Some(0) };
        let mut remaining = 3;
        let reading = sample_descendants(1, observation(100), &children, &mut remaining, |pid| {
            Some(observation(match pid {
                2 => 300,
                3 => 200,
                4 => 400,
                _ => panic!("the stale branch must not be traversed"),
            }))
        });
        assert_eq!(reading.rss, Some(800));
        assert_eq!(remaining, 0);
    }
}

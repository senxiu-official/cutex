use super::Observation;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use super::{MAX_HOST_PROCESSES, Reading, combine, members};
#[cfg(any(target_os = "linux", target_os = "macos"))]
use crate::services::process::ProcessTree;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::collections::BTreeMap;

struct Process {
    pid: u32,
    parent: u32,
    group: u32,
    values: Observation,
}

#[cfg(target_os = "linux")]
pub(super) fn birth(pid: u32) -> Option<u64> {
    let bytes = std::fs::read(format!("/proc/{pid}/stat")).ok()?;
    Some(linux_stat(pid, &bytes, None, None)?.values.birth)
}

#[cfg(target_os = "macos")]
pub(super) fn birth(pid: u32) -> Option<u64> {
    let stat = crate::platform::macos_proc::stat(pid).ok()??;
    (stat.pid == pid && !stat.zombie).then_some(stat.start_ticks)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(super) fn sweep(trees: &[&ProcessTree]) -> Vec<Reading> {
    let Some(processes) = snapshot() else {
        return trees.iter().map(|_| Reading::default()).collect();
    };
    let mut children: BTreeMap<u32, Vec<u32>> = BTreeMap::new();
    let mut groups: BTreeMap<u32, Vec<u32>> = BTreeMap::new();
    let mut by_pid = BTreeMap::new();
    for process in processes {
        children.entry(process.parent).or_default().push(process.pid);
        groups.entry(process.group).or_default().push(process.pid);
        by_pid.insert(process.pid, process.values);
    }
    trees.iter().map(|tree| {
        let pid = tree.pid();
        let Some(root) = by_pid.get(&pid) else { return Reading::default(); };
        if !tree.matches_birth(root.birth) {
            return Reading::default();
        }
        // The spawned root starts a process group named after its PID.
        let group = groups.get(&pid).map_or(&[][..], Vec::as_slice);
        let Some(pids) = members(pid, &children, group) else { return Reading::default(); };
        combine(pids, |pid| by_pid.get(&pid).copied().filter(|child| child.birth >= root.birth))
    }).collect()
}

fn scaled(value: u64, numerator: u64, denominator: u64) -> Option<u64> {
    u64::try_from(u128::from(value).checked_mul(u128::from(numerator))?.checked_div(u128::from(denominator))?).ok()
}

#[cfg(target_os = "linux")]
fn snapshot() -> Option<Vec<Process>> {
    let page_bytes = u64::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).ok();
    let hz = u64::try_from(unsafe { libc::sysconf(libc::_SC_CLK_TCK) }).ok();
    let mut result = Vec::new();
    let mut count = 0;
    for entry in std::fs::read_dir("/proc").ok()? {
        let Ok(entry) = entry else { continue; };
        let name = entry.file_name();
        let Some(pid) = name.to_str().and_then(|name| name.parse::<u32>().ok()) else { continue; };
        count += 1;
        if count > MAX_HOST_PROCESSES {
            return None;
        }
        if let Ok(bytes) = std::fs::read(entry.path().join("stat")) {
            if let Some(process) = linux_stat(pid, &bytes, page_bytes, hz) {
                result.push(process);
            }
        }
    }
    Some(result)
}

#[cfg(any(target_os = "linux", test))]
fn linux_stat(pid: u32, bytes: &[u8], page_bytes: Option<u64>, hz: Option<u64>) -> Option<Process> {
    // comm may include spaces, parentheses and non-UTF-8. The fields after
    // its closing ')' start with state, field 3 in proc_pid_stat(5).
    let close = bytes.iter().rposition(|byte| *byte == b')')?;
    let tail = std::str::from_utf8(bytes.get(close + 1..)?).ok()?;
    let fields: Vec<_> = tail.split_ascii_whitespace().take(22).collect();
    if fields.len() < 22 || fields[0] == "Z" {
        return None;
    }
    let ticks = fields[11].parse::<u64>().ok().and_then(|user| user.checked_add(fields[12].parse().ok()?));
    Some(Process {
        pid,
        parent: fields[1].parse().ok()?,
        group: fields[2].parse().ok()?,
        values: Observation {
            birth: fields[19].parse().ok()?,
            rss: page_bytes.and_then(|page| fields[21].parse::<u64>().ok()?.checked_mul(page)),
            cpu: ticks.and_then(|ticks| scaled(ticks, 1_000_000_000, hz?)),
        },
    })
}

#[cfg(target_os = "macos")]
fn snapshot() -> Option<Vec<Process>> {
    let mut timebase = libc::mach_timebase_info { numer: 0, denom: 0 };
    #[allow(deprecated)]
    let timebase_available = unsafe { libc::mach_timebase_info(&mut timebase) } == 0;
    let mut pids = vec![0 as libc::pid_t; MAX_HOST_PROCESSES + 1];
    let bytes = std::mem::size_of_val(pids.as_slice()) as libc::c_int;
    let count = unsafe { libc::proc_listallpids(pids.as_mut_ptr().cast(), bytes) };
    if count <= 0 || count as usize > MAX_HOST_PROCESSES {
        return None;
    }
    pids.truncate(count as usize);
    Some(pids.into_iter().filter(|pid| *pid > 0).filter_map(|pid| {
        let mut info: libc::proc_taskallinfo = unsafe { std::mem::zeroed() };
        let size = std::mem::size_of_val(&info) as libc::c_int;
        let read = unsafe { libc::proc_pidinfo(pid, libc::PROC_PIDTASKALLINFO, 0, (&mut info as *mut libc::proc_taskallinfo).cast(), size) };
        if read != size || info.pbsd.pbi_pid != pid as u32 || info.pbsd.pbi_status == 5 {
            return None;
        }
        let bsd = info.pbsd;
        let task = info.ptinfo;
        let cpu = timebase_available.then(|| {
            scaled(task.pti_total_user.checked_add(task.pti_total_system)?, u64::from(timebase.numer), u64::from(timebase.denom))
        }).flatten();
        Some(Process {
            pid: bsd.pbi_pid,
            parent: bsd.pbi_ppid,
            group: bsd.pbi_pgid,
            values: Observation {
                birth: bsd.pbi_start_tvsec.checked_mul(1_000_000)?.checked_add(bsd.pbi_start_tvusec)?,
                rss: Some(task.pti_resident_size),
                cpu,
            },
        })
    }).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn linux_stat_converts_resident_pages_and_cpu_ticks() {
        let mut stat = b"42 (weird) (".to_vec();
        stat.extend_from_slice(&[0xff]);
        stat.extend_from_slice(b") R 10 17 17 0 0 0 0 0 0 0 75 25 0 0 0 0 0 0 1234 0 4");
        let process = linux_stat(42, &stat, Some(4096), Some(100)).unwrap();
        assert_eq!((process.pid, process.parent, process.group), (42, 10, 17));
        assert_eq!(process.values.birth, 1234);
        assert_eq!(process.values.rss, Some(16_384));
        assert_eq!(process.values.cpu, Some(1_000_000_000));
    }
}

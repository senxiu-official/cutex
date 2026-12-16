//! Background accounting for a supervised process and its descendants.
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
#[cfg(any(target_os = "linux", target_os = "macos", test))]
use std::collections::{BTreeSet, VecDeque};
use std::time::{Duration, Instant};

use super::{health::RuntimeSnapshot, process::ProcessTree};

#[cfg(windows)]
mod windows;
#[cfg(any(target_os = "linux", target_os = "macos", test))]
mod unix;

pub(super) const INTERVAL: Duration = Duration::from_secs(12);
const MAX_TREE: usize = 128;
const MAX_HOST_PROCESSES: usize = 8192;
const MAX_SAMPLE_AGE: i64 = 36;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProcessResources {
    pub rss_bytes: Option<u64>,
    pub cpu_hundredths: Option<u64>,
    pub sampled_at: String,
}

impl ProcessResources {
    pub(super) fn current(&self) -> bool {
        super::lifecycle::parse_time(&self.sampled_at).is_some_and(|at| {
            chrono::Utc::now() - at <= chrono::Duration::seconds(MAX_SAMPLE_AGE)
        })
    }
}

/// Bind the cross-process cache to the same service registration and launch.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct CachedSample {
    record_created_at: String,
    pid: u32,
    started_at: String,
    #[serde(flatten)]
    sample: ProcessResources,
}

impl CachedSample {
    pub(super) fn from_snapshot(state: &RuntimeSnapshot) -> Option<Self> {
        Some(Self {
            record_created_at: state.record_created_at.clone()?,
            pid: state.pid?,
            started_at: state.started_at.clone()?,
            sample: state.resources.clone()?,
        })
    }

    pub(super) fn attach(self, state: &mut RuntimeSnapshot) {
        if state.record_created_at.as_ref() == Some(&self.record_created_at)
            && state.pid == Some(self.pid)
            && state.started_at.as_ref() == Some(&self.started_at)
            && self.sample.current()
        {
            state.resources = Some(self.sample);
        }
    }
}

pub(super) fn birth_at_spawn(child: &std::process::Child) -> Option<u64> {
    #[cfg(windows)]
    {
        use std::os::windows::io::AsHandle;
        return windows::birth(child.as_handle());
    }
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    return unix::birth(child.id());
    #[cfg(not(any(windows, target_os = "linux", target_os = "macos")))]
    {
        let _ = child;
        None
    }
}

#[derive(Default)]
pub(super) struct Reading {
    rss: Option<u64>,
    cpu: Option<CpuTotal>,
}

enum CpuTotal {
    #[cfg(any(windows, test))]
    Job(u64),
    Processes(BTreeMap<(u32, u64), u64>),
}

impl CpuTotal {
    fn delta(&self, previous: &Self) -> Option<u64> {
        match (self, previous) {
            #[cfg(any(windows, test))]
            (Self::Job(total), Self::Job(previous)) => total.checked_sub(*previous),
            (Self::Processes(totals), Self::Processes(previous)) if totals.len() == previous.len() => {
                totals.iter().try_fold(0u64, |sum, (identity, total)| {
                    sum.checked_add(total.checked_sub(*previous.get(identity)?)?)
                })
            }
            _ => None,
        }
    }
}

pub(super) struct CpuBaseline {
    at: Instant,
    total: CpuTotal,
}

impl Reading {
    pub(super) fn finish(
        self, previous: &mut Option<CpuBaseline>, at: Instant, sampled_at: &str,
    ) -> Option<ProcessResources> {
        let cpu_hundredths = self.cpu.as_ref().and_then(|total| {
            let previous = previous.as_ref()?;
            let elapsed = at.checked_duration_since(previous.at)?.as_secs_f64();
            let used = total.delta(&previous.total)? as f64 / 1_000_000_000.0;
            (elapsed > 0.0).then(|| (used / elapsed * 10_000.0).round() as u64)
        });
        *previous = self.cpu.map(|total| CpuBaseline { at, total });
        (self.rss.is_some() || cpu_hundredths.is_some()).then(|| ProcessResources {
            rss_bytes: self.rss,
            cpu_hundredths,
            sampled_at: sampled_at.to_owned(),
        })
    }
}

#[derive(Clone, Copy)]
struct Observation {
    birth: u64,
    rss: Option<u64>,
    cpu: Option<u64>,
}

fn combine(
    members: impl IntoIterator<Item = u32>, mut observe: impl FnMut(u32) -> Option<Observation>,
) -> Reading {
    let mut rss = Some(0u64);
    let mut totals = Some(BTreeMap::new());
    for pid in members {
        let Some(observation) = observe(pid) else { return Reading::default(); };
        rss = rss.and_then(|sum| sum.checked_add(observation.rss?));
        totals = totals.and_then(|mut totals| {
            totals.insert((pid, observation.birth), observation.cpu?);
            Some(totals)
        });
    }
    Reading { rss, cpu: totals.map(CpuTotal::Processes) }
}

/// Follow parent links once, including known same-group members that have
/// been reparented. Never publish totals for a truncated tree.
#[cfg(any(target_os = "linux", target_os = "macos", test))]
fn members(root: u32, children: &BTreeMap<u32, Vec<u32>>, group: &[u32]) -> Option<Vec<u32>> {
    let mut seen = BTreeSet::new();
    let mut queue: VecDeque<_> = std::iter::once(root).chain(group.iter().copied()).collect();
    while let Some(pid) = queue.pop_front() {
        if !seen.insert(pid) {
            continue;
        }
        if seen.len() > MAX_TREE {
            return None;
        }
        if let Some(children) = children.get(&pid) {
            // Each edge is visited at most once, within the bounded host list.
            queue.extend(children.iter().copied());
        }
    }
    Some(seen.into_iter().collect())
}

pub(super) fn sweep(trees: &[&ProcessTree]) -> Vec<Reading> {
    #[cfg(windows)]
    return windows::sweep(trees);
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    return unix::sweep(trees);
    #[cfg(not(any(windows, target_os = "linux", target_os = "macos")))]
    trees.iter().map(|_| Reading::default()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cpu_is_per_core_and_omitted_until_comparable() {
        let now = Instant::now();
        let mut previous = None;
        let reading = |cpu| Reading { rss: Some(2048), cpu: Some(CpuTotal::Job(cpu)) };
        let first = reading(1_000_000_000).finish(&mut previous, now, "first").unwrap();
        assert_eq!(first.rss_bytes, Some(2048));
        assert_eq!(first.cpu_hundredths, None);
        let next = now + Duration::from_secs(2);
        let second = reading(4_000_000_000).finish(&mut previous, next, "second").unwrap();
        assert_eq!(second.cpu_hundredths, Some(15_000));
        assert_eq!(second.sampled_at, "second");
        let third = reading(4_000_000_000).finish(&mut previous, next + Duration::from_secs(2), "third").unwrap();
        assert_eq!(third.cpu_hundredths, Some(0));
        assert!(Reading::default().finish(&mut previous, next, "unknown").is_none());
    }

    #[test]
    fn tree_aggregates_children_and_refuses_partial_totals() {
        let chain = BTreeMap::from([(1, vec![3, 2]), (2, vec![4])]);
        let pids = members(1, &chain, &[3, 5]).unwrap();
        assert_eq!(pids, [1, 2, 3, 4, 5]);
        let reading = combine(pids, |pid| Some(Observation { birth: 0, rss: Some(u64::from(pid)), cpu: Some(1) }));
        assert_eq!(reading.rss, Some(15));
        let missing = combine([1, 2], |pid| (pid == 1).then_some(Observation { birth: 0, rss: Some(7), cpu: Some(1) }));
        assert!(missing.rss.is_none() && missing.cpu.is_none());
        let oversized = BTreeMap::from([(1, (2..=MAX_TREE as u32 + 1).collect())]);
        assert!(members(1, &oversized, &[]).is_none());
    }

    #[test]
    fn changed_pid_identity_does_not_produce_a_cpu_delta() {
        let before = CpuTotal::Processes(BTreeMap::from([((12, 1), 500)]));
        let after = CpuTotal::Processes(BTreeMap::from([((12, 2), 600)]));
        assert_eq!(after.delta(&before), None);
    }

    #[test]
    fn persisted_cache_rejects_old_registration_or_launch_with_the_same_pid() {
        let mut state: RuntimeSnapshot = serde_json::from_value(serde_json::json!({
            "health": "reachable",
            "recordCreatedAt": "2026-12-05T00:00:00Z",
            "pid": 42,
            "startedAt": "2026-12-06T00:00:00Z",
        })).unwrap();
        state.resources = Some(ProcessResources {
            rss_bytes: Some(1024),
            cpu_hundredths: None,
            sampled_at: super::super::store::now_rfc3339(),
        });
        let sample = serde_json::to_vec(&CachedSample::from_snapshot(&state).unwrap()).unwrap();
        let mut from_disk: RuntimeSnapshot =
            serde_json::from_value(serde_json::to_value(&state).unwrap()).unwrap();
        assert!(from_disk.resources.is_none());
        let attach = |state: &mut RuntimeSnapshot| {
            serde_json::from_slice::<CachedSample>(&sample).unwrap().attach(state);
        };
        attach(&mut from_disk);
        assert_eq!(from_disk.resources.take(), state.resources);
        from_disk.started_at = Some("2026-12-06T00:00:01Z".into());
        attach(&mut from_disk);
        assert!(from_disk.resources.is_none());
        from_disk.started_at = state.started_at;
        from_disk.record_created_at = Some("2026-12-06T00:00:00Z".into());
        attach(&mut from_disk);
        assert!(from_disk.resources.is_none());
    }
}

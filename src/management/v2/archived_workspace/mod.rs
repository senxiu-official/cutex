//! Read-only snapshots for archived project roots. One background lane per
//! daemon. The committed archive generation is the durable scheduling intent.
mod fs;
mod git;
mod scan;
#[cfg(test)]
mod tests;

use crate::{
    agent_management::{AgentManagementStore, ProjectId, ProjectLifecycle},
    http::server::{write_json_response, SimpleHttpRequest},
    platform::lock_accounting::checked_operation,
    role_revision::Rfc3339,
};
use scan::{Budget, Progress, Snapshot};
pub(super) fn path_within(path: &Path, root: &Path) -> bool {
    scan::within(path, root)
}
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::TcpStream,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, OnceLock,
    },
    time::{Duration, Instant},
};
use uuid::Uuid;

const PATH: &str = "/v2/storage/archived-workspaces";
const POLL: Duration = Duration::from_secs(1);
static SERVICE: OnceLock<Mutex<Option<Arc<Service>>>> = OnceLock::new();

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Generation {
    project_id: ProjectId,
    archived_at: Rfc3339,
    archive_revision: u64,
    workspace_root: PathBuf,
}

struct Target {
    key: Generation,
    name: String,
}

#[derive(Clone)]
struct Job {
    id: Uuid,
    cancelled: Arc<AtomicBool>,
    progress: Progress,
    last_progress_at: chrono::DateTime<chrono::Utc>,
}
impl Job {
    fn queued() -> Self {
        Self {
            id: Uuid::new_v4(),
            cancelled: Arc::default(),
            last_progress_at: chrono::Utc::now(),
            progress: Progress {
                phase: "queued",
                entries: 0,
                bytes: 0,
                repositories_checked: 0,
            },
        }
    }
    fn view(&self) -> Value {
        let cancelled = self.cancelled.load(Ordering::Relaxed);
        let status = match self.progress.phase {
            "queued" if !cancelled => "queued",
            "publishing" => "publishing",
            _ if cancelled => "cancelling",
            _ => "running",
        };
        json!({"id": self.id, "progress": self.progress, "status": status,
               "lastProgressAt": self.last_progress_at, "cancelRequested": cancelled,
               "blocksWorkspaceDeletion": cfg!(windows) && !matches!(self.progress.phase, "queued" | "publishing")})
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Saved {
    format: u32,
    key: Generation,
    snapshot: Snapshot,
    #[serde(default)]
    last_scan_outcome: Option<String>,
}

struct Entry {
    key: Generation,
    job: Option<Job>,
    summary: Option<Value>,
    publication_error: bool,
    last_scan_outcome: Option<String>,
}

impl Entry {
    fn new(key: Generation, saved: Option<&Saved>, auto_queue: bool) -> Self {
        let summary = saved.map(|saved| summary(&saved.snapshot));
        let job = if auto_queue && summary.is_none() {
            Some(Job::queued())
        } else {
            None
        };
        Self {
            key,
            job,
            summary,
            publication_error: false,
            last_scan_outcome: saved.and_then(|value| value.last_scan_outcome.clone()),
        }
    }
}

struct Service {
    store: AgentManagementStore,
    home: PathBuf,
    cache: PathBuf,
    entries: Mutex<BTreeMap<ProjectId, Entry>>,
    wake: crossbeam_channel::Sender<()>,
    cache_dirty: AtomicBool,
}

fn targets(store: &AgentManagementStore) -> anyhow::Result<Vec<Target>> {
    let state = store.directory_snapshot_shared()?;
    Ok(state
        .project_states
        .values()
        .filter_map(|project| {
            if project.lifecycle != ProjectLifecycle::Archived {
                return None;
            }
            let archived_at = project.archived_at.clone()?;
            let root = project.workspace_root.as_ref()?;
            let name = state
                .project_presentations
                .get(&project.project_id)
                .map(|p| p.display_name.as_str())
                .unwrap_or(project.project_id.as_str())
                .to_owned();
            Some(Target {
                key: Generation {
                    project_id: project.project_id.clone(),
                    archived_at,
                    archive_revision: project.revision,
                    workspace_root: PathBuf::from(root),
                },
                name,
            })
        })
        .collect())
}

fn summary(snapshot: &Snapshot) -> Value {
    json!({"finishedAt":snapshot.finished_at, "outcome":snapshot.outcome, "total":snapshot.total,
           "lastModifiedAt":snapshot.last_modified_at, "linkCount":snapshot.link_count,
           "repositoryCount":snapshot.repositories.len(), "warnings":snapshot.warnings,
           "reason":snapshot.reason})
}

impl Service {
    fn cache_filename(project: &ProjectId) -> String {
        let id = Sha256::digest(project.as_str().as_bytes());
        format!("{id:x}.json")
    }

    fn cache_path(&self, key: &Generation) -> PathBuf {
        self.cache.join(Self::cache_filename(&key.project_id))
    }

    /// The worker owns all writes to this private cache. Retry transient sharing
    /// failures on the next poll. Never inspect or remove a workspace path.
    fn prune_cache(&self, current: &[Target]) -> bool {
        let keep = current
            .iter()
            .map(|target| Self::cache_filename(&target.key.project_id))
            .collect::<BTreeSet<_>>();
        let Ok(files) = std::fs::read_dir(&self.cache) else {
            return false;
        };
        let mut complete = true;
        for file in files {
            let Ok(file) = file else {
                complete = false;
                continue;
            };
            let name = file.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            let snapshot = name.strip_suffix(".json").is_some_and(|base| {
                base.len() == 64
                    && base
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            });
            if snapshot && !keep.contains(name) {
                if let Err(error) = std::fs::remove_file(file.path()) {
                    complete &= error.kind() == std::io::ErrorKind::NotFound;
                }
            }
        }
        complete
    }

    fn load(&self, key: &Generation) -> Option<Saved> {
        let bytes = std::fs::read(self.cache_path(key)).ok()?;
        let saved: Saved = serde_json::from_slice(&bytes).ok()?;
        (saved.format == 1 && saved.key == *key).then_some(saved)
    }

    fn reconcile(&self, current: &[Target], bootstrap: bool) {
        let active = current
            .iter()
            .map(|row| (&row.key.project_id, &row.key))
            .collect::<BTreeMap<_, _>>();
        let mut removed = false;
        let missing = {
            let mut entries = self.entries.lock().expect("snapshot jobs lock");
            entries.retain(|id, entry| {
                let keep = active.get(id).is_some_and(|key| **key == entry.key);
                if !keep {
                    removed |= !active.contains_key(id);
                    if let Some(job) = &entry.job {
                        job.cancelled.store(true, Ordering::Relaxed);
                    }
                }
                keep
            });
            current
                .iter()
                .filter(|target| !entries.contains_key(&target.key.project_id))
                .map(|target| target.key.clone())
                .collect::<Vec<_>>()
        };
        for key in missing {
            let saved = self.load(&key);
            let mut entries = self.entries.lock().expect("snapshot jobs lock");
            entries
                .entry(key.project_id.clone())
                .or_insert_with(|| Entry::new(key, saved.as_ref(), !bootstrap));
        }
        if removed {
            self.cache_dirty.store(true, Ordering::Relaxed);
        }
        if self.cache_dirty.load(Ordering::Relaxed) && self.prune_cache(current) {
            self.cache_dirty.store(false, Ordering::Relaxed);
        }
    }

    fn next(&self) -> Option<(Generation, Job)> {
        let mut entries = self.entries.lock().expect("snapshot jobs lock");
        for entry in entries.values_mut() {
            if let Some(job) = entry
                .job
                .as_mut()
                .filter(|job| job.progress.phase == "queued")
            {
                job.progress.phase = "walking";
                job.last_progress_at = chrono::Utc::now();
                return Some((entry.key.clone(), job.clone()));
            }
        }
        None
    }

    fn run(&self, key: Generation, job: Job) {
        self.run_with(key, job, |_| {});
    }

    fn run_with(&self, key: Generation, job: Job, mut observe: impl FnMut(Progress)) {
        let budget = Budget::new(job.cancelled.clone());
        let mut last_roster = Instant::now();
        let snapshot = checked_operation!(
            DirectoryScan,
            scan::scan(&key.workspace_root, &budget, |progress| {
                observe(progress);
                if last_roster.elapsed() >= POLL {
                    if let Ok(current) = targets(&self.store) {
                        self.reconcile(&current, false);
                    }
                    last_roster = Instant::now();
                }
                if let Some(job_state) = self
                    .entries
                    .lock()
                    .expect("snapshot jobs lock")
                    .get_mut(&key.project_id)
                    .filter(|entry| entry.key == key)
                    .and_then(|entry| entry.job.as_mut())
                    .filter(|state| state.id == job.id)
                {
                    job_state.progress = progress;
                    job_state.last_progress_at = chrono::Utc::now();
                }
            })
        );
        // Failed roster reads suppress publication; retry via the regular poll.
        let current = match targets(&self.store) {
            Ok(current) => current,
            Err(_) => {
                let mut entries = self.entries.lock().expect("snapshot jobs lock");
                if let Some(state) = entries
                    .get_mut(&key.project_id)
                    .filter(|entry| entry.key == key)
                    .and_then(|entry| entry.job.as_mut())
                    .filter(|state| state.id == job.id)
                {
                    state.progress.phase = "queued";
                }
                return;
            }
        };
        self.reconcile(&current, false);
        let cancelled = {
            let mut entries = self.entries.lock().expect("snapshot jobs lock");
            let Some(state) = entries
                .get_mut(&key.project_id)
                .filter(|entry| entry.key == key)
                .and_then(|entry| entry.job.as_mut())
                .filter(|state| state.id == job.id)
            else {
                return;
            };
            state.progress.phase = "publishing";
            state.last_progress_at = chrono::Utc::now();
            state.cancelled.load(Ordering::Relaxed)
        };
        let mut snapshot = snapshot;
        if cancelled {
            snapshot.outcome = "cancelled".into();
            snapshot.reason = None;
        }
        let path = self.cache_path(&key);
        let last_scan_outcome = Some(snapshot.outcome.clone());
        let snapshot = if cancelled {
            self.load(&key)
                .map(|saved| saved.snapshot)
                .unwrap_or(snapshot)
        } else {
            snapshot
        };
        let projected = summary(&snapshot);
        let saved = Saved {
            format: 1,
            key: key.clone(),
            snapshot,
            last_scan_outcome: last_scan_outcome.clone(),
        };
        let persisted = crate::config::atomic::write_private_pretty_json_atomic(
            &path,
            &saved,
            "archived workspace snapshot",
        )
        .is_ok();
        let mut entries = self.entries.lock().expect("snapshot jobs lock");
        if let Some(entry) = entries.get_mut(&key.project_id).filter(|entry| {
            entry.key == key && entry.job.as_ref().is_some_and(|state| state.id == job.id)
        }) {
            if persisted {
                entry.summary = Some(projected);
            }
            entry.publication_error = !persisted;
            entry.last_scan_outcome = last_scan_outcome;
            entry.job = None;
        }
    }

    fn view(&self, target: &Target) -> Value {
        let entries = self.entries.lock().expect("snapshot jobs lock");
        let entry = entries
            .get(&target.key.project_id)
            .filter(|entry| entry.key == target.key);
        let state = if entry.is_none() {
            "pending"
        } else if entry.is_some_and(|entry| entry.job.is_some()) {
            "scanning"
        } else if entry.is_some_and(|entry| entry.publication_error) {
            "storageError"
        } else if entry.is_some_and(|entry| entry.summary.is_none()) {
            "notScanned"
        } else {
            "ready"
        };
        json!({"projectId":target.key.project_id, "name":target.name, "workspaceRoot":target.key.workspace_root,
               "archivedAt":target.key.archived_at, "state":state,
               "insideCutexHome": scan::within(&target.key.workspace_root, &self.home),
               "overlappingStorageBuckets":super::storage::overlapping_workspace_buckets(&self.home,&target.key.workspace_root),
               "summary":entry.and_then(|entry| entry.summary.as_ref()),
               "lastScanOutcome":entry.and_then(|entry| entry.last_scan_outcome.as_deref()),
               "scan":entry.and_then(|entry| entry.job.as_ref()).map(Job::view)})
    }

    fn queue(&self, target: &Target) -> Value {
        let result = {
            let mut entries = self.entries.lock().expect("snapshot jobs lock");
            let entry = entries
                .entry(target.key.project_id.clone())
                .or_insert_with(|| Entry::new(target.key.clone(), None, true));
            if entry.key != target.key {
                if let Some(old) = &entry.job {
                    old.cancelled.store(true, Ordering::Relaxed);
                }
                *entry = Entry::new(target.key.clone(), None, true);
            }
            entry.job.get_or_insert_with(Job::queued).view()
        };
        let _ = self.wake.try_send(());
        result
    }

    fn cancel(&self, target: &Target, job_id: Uuid) -> Option<Value> {
        let entries = self.entries.lock().expect("snapshot jobs lock");
        let job = entries
            .get(&target.key.project_id)
            .filter(|entry| entry.key == target.key)?
            .job
            .as_ref()
            .filter(|job| job.id == job_id && job.progress.phase != "publishing")?;
        job.cancelled.store(true, Ordering::Relaxed);
        Some(job.view())
    }
}

fn service() -> anyhow::Result<Arc<Service>> {
    let mut slot = SERVICE
        .get_or_init(Mutex::default)
        .lock()
        .expect("snapshot service lock");
    if let Some(service) = slot.as_ref() {
        return Ok(service.clone());
    }
    let store = AgentManagementStore::open_default()?;
    let home = crate::config::paths::config_dir()?;
    let cache = home.join("runtime/archived-workspaces");
    crate::management::client_tokens::ensure_private_dir(&cache)?;
    let (wake, receiver) = crossbeam_channel::bounded(1);
    let service = Arc::new(Service {
        store,
        home,
        cache,
        entries: Mutex::default(),
        wake,
        cache_dirty: AtomicBool::new(true),
    });
    let worker = service.clone();
    let mut bootstrap = true;
    checked_operation!(
        ProcessStart,
        std::thread::Builder::new()
            .name("archived-workspaces".into())
            .spawn(move || {
                loop {
                    if let Ok(current) = targets(&worker.store) {
                        worker.reconcile(&current, bootstrap);
                        bootstrap = false;
                        if let Some((key, job)) = worker.next() {
                            worker.run(key, job);
                            continue;
                        }
                    }
                    let _ = receiver.recv_timeout(POLL);
                }
            })
    )?;
    *slot = Some(service.clone());
    Ok(service)
}

pub fn start() -> anyhow::Result<()> {
    service().map(|_| ())
}

pub(super) fn is_path(path: &str) -> bool {
    path == PATH
        || path
            .strip_prefix(PATH)
            .is_some_and(|tail| tail.starts_with('/'))
}

pub(super) fn handle(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    path: &str,
) -> anyhow::Result<()> {
    let service = service()?;
    handle_for_service(stream, request, path, &service)
}

fn handle_for_service(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    path: &str,
    service: &Service,
) -> anyhow::Result<()> {
    let error = |stream: &mut TcpStream, status, reason, code, message| {
        super::server::write_v2_error(stream, status, reason, code, message, false, json!({}))
    };
    let current = targets(&service.store)?;
    if request.method == "GET" && path == PATH {
        let query = super::workspace::query_params(request);
        let limit = match query.get("limit").map(|value| value.parse::<usize>()) {
            Some(Ok(value @ 1..=200)) => value,
            None => 50,
            _ => {
                return error(
                    stream,
                    400,
                    "Bad Request",
                    "invalid_limit",
                    "limit must be 1 through 200",
                )
            }
        };
        let after = query.get("after").map_or("", String::as_str);
        let mut page = current
            .iter()
            .filter(|row| row.key.project_id.as_str() > after);
        let rows = page
            .by_ref()
            .take(limit)
            .map(|target| service.view(target))
            .collect::<Vec<_>>();
        let next = page
            .next()
            .and_then(|_| rows.last())
            .and_then(|row| row.get("projectId"));
        return write_json_response(
            stream,
            200,
            "OK",
            &json!({"projects":rows,"nextAfter":next}),
        );
    }
    let tail = path
        .strip_prefix(PATH)
        .and_then(|tail| tail.strip_prefix('/'))
        .unwrap_or("");
    let mut parts = tail.split('/');
    let encoded = parts.next().unwrap_or("");
    // Project IDs are ASCII, with colon accepted in both literal and escaped form.
    let id = encoded.replace("%3A", ":").replace("%3a", ":");
    let Some(target) = current.iter().find(|row| row.key.project_id.as_str() == id) else {
        return error(
            stream,
            404,
            "Not Found",
            "archived_workspace_not_found",
            "no archived project with this workspace",
        );
    };
    match (
        request.method.as_str(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) {
        ("GET", None, None, None) => {
            let saved = service.load(&target.key);
            write_json_response(
                stream,
                200,
                "OK",
                &json!({"project":service.view(target),
                "snapshot":saved.map(|saved| saved.snapshot)}),
            )
        }
        ("POST", Some("scan"), None, None) => {
            if !request.body.is_empty()
                && serde_json::from_slice::<Value>(&request.body).ok() != Some(json!({}))
            {
                return error(
                    stream,
                    400,
                    "Bad Request",
                    "invalid_scan",
                    "scan accepts only an empty body or object",
                );
            }
            write_json_response(
                stream,
                202,
                "Accepted",
                &json!({"scan":service.queue(target)}),
            )
        }
        ("DELETE", Some("scan"), Some(id), None) => {
            let Some(scan) = Uuid::parse_str(id)
                .ok()
                .and_then(|id| service.cancel(target, id))
            else {
                return error(
                    stream,
                    409,
                    "Conflict",
                    "scan_not_cancellable",
                    "no cancellable scan with this ID",
                );
            };
            write_json_response(stream, 202, "Accepted", &json!({"scan":scan}))
        }
        _ => error(
            stream,
            404,
            "Not Found",
            "not_found",
            "archived workspace route not available",
        ),
    }
}

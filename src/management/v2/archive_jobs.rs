use crate::platform::lock_accounting::checked_operation;
use std::{
    fs, io,
    net::TcpStream,
    path::{Path, PathBuf},
    sync::{Mutex, OnceLock},
    time::{Duration, Instant},
};

use anyhow::{ensure, Context};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::{
    http::server::{write_json_response, SimpleHttpRequest},
    session::{model::CutexSessionRecord, store::load_session_row},
};

use super::{
    archive_inventory::{self as inventory, PreviewRequest},
    archive_records::{self as records, Location, Record, Side, STATE},
    archive_transfer as transfer, storage_cleanup_fs as files,
};
use crate::runtime::reference_guard::{self, RuntimeReferenceBusy};

const RUN: &str = "/v2/storage/archive-migrations";
const JOB_BUDGET: usize = 100;
const PREVIEW_LIFETIME_SECONDS: i64 = 600;
const FINISHED_HISTORY: usize = 100;
const DEFERRED_RETRY: std::time::Duration = std::time::Duration::from_secs(5);
const SCHEDULE_TICK: Duration = Duration::from_secs(60);
const MAX_IDLE_BACKOFF: Duration = Duration::from_secs(300);
const SCHEDULE_INTERVAL: i64 = 3 * 24 * 60 * 60;
const SCHEDULE_FILE: &str = "runtime/archive-migration/schedule-v1.json";
pub(super) const LOCATION_FULL: &str = "archive_location_full";
type RuntimeStatus = crate::management::server::ManagementRuntimeStatusLoader;
static IDLE_LOADER: OnceLock<RuntimeStatus> = OnceLock::new();
static HOST_IDLE_BACKOFF: Mutex<IdleBackoff> = Mutex::new(IdleBackoff {
    retry_at: None,
    delay: SCHEDULE_TICK,
});

struct IdleBackoff {
    retry_at: Option<Instant>,
    delay: Duration,
}

impl IdleBackoff {
    fn probe(&mut self, now: Instant, read: impl FnOnce() -> anyhow::Result<bool>) -> bool {
        if self.retry_at.is_some_and(|next| now < next) {
            return false;
        }
        match read() {
            Ok(true) => {
                self.retry_at = None;
                self.delay = SCHEDULE_TICK;
                true
            }
            Ok(false) => {
                self.retry_at = now.checked_add(SCHEDULE_TICK);
                self.delay = SCHEDULE_TICK;
                false
            }
            Err(error) => {
                eprintln!(
                    "archive idle state unavailable, next attempt in {:?}: {error:#}",
                    self.delay
                );
                self.retry_at = now.checked_add(self.delay);
                self.delay = (self.delay * 2).min(MAX_IDLE_BACKOFF);
                false
            }
        }
    }
}

fn idle_with_backoff(home: &Path) -> bool {
    HOST_IDLE_BACKOFF
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .probe(Instant::now(), || host_idle(home))
}

#[derive(Clone, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Schedule {
    selection: Option<chrono::DateTime<chrono::Utc>>,
    last_batch_at: Option<i64>,
    next_at: i64,
    state: String,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
enum State {
    Preview,
    Queued,
    Finished,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Item {
    session_id: String,
    revision: u64,
    relative_path: PathBuf,
    bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reason_code: Option<String>,
}

#[derive(Debug)]
pub(super) struct ArchiveLocationFull;

impl std::fmt::Display for ArchiveLocationFull {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("archive location is full")
    }
}
impl std::error::Error for ArchiveLocationFull {}

fn check_space(available: u64, required: u64) -> anyhow::Result<()> {
    if available < required.saturating_add(64 * 1024 * 1024) {
        return Err(ArchiveLocationFull.into());
    }
    Ok(())
}

pub(super) fn archive_write_error(error: anyhow::Error) -> anyhow::Error {
    if error.chain().any(|cause| {
        cause.downcast_ref::<io::Error>().is_some_and(|error| {
            matches!(
                error.kind(),
                io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
            )
        })
    }) {
        return error.context(ArchiveLocationFull);
    }
    error
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Job {
    #[serde(with = "records::uuid_text")]
    id: Uuid,
    state: State,
    location: Location,
    created_at: i64,
    #[serde(default)]
    finished_at: Option<i64>,
    items: Vec<Item>,
    #[serde(default)]
    active: Option<usize>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    scheduled: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct StartRequest {
    #[serde(with = "records::uuid_text")]
    preview_id: Uuid,
    confirmed: bool,
}

fn job_path(home: &Path, id: Uuid) -> PathBuf {
    home.join(STATE).join("jobs").join(format!("{id}.json"))
}

fn queue_path(home: &Path, id: Uuid) -> PathBuf {
    home.join(STATE).join("queue").join(format!("{id}.json"))
}

fn load_job(home: &Path, id: Uuid) -> anyhow::Result<Job> {
    let job: Job = records::read(&job_path(home, id))?.context("archive migration not found")?;
    ensure!(
        job.id == id && job.items.len() <= JOB_BUDGET,
        "invalid archive job"
    );
    Ok(job)
}

fn save_job(home: &Path, job: &Job) -> anyhow::Result<()> {
    records::write(&job_path(home, job.id), job)
}

pub(super) fn request_lock(home: &Path) -> anyhow::Result<fs::File> {
    records::lock_wait(&home.join(STATE).join("request.lock"))
}

fn job_lock_path(home: &Path, id: Uuid) -> PathBuf {
    // Locks outlive their jobs. Use stable shards to bound their files.
    let shard = id.as_bytes()[0] % 64;
    home.join(STATE)
        .join("worker-locks")
        .join(format!("{shard}.lock"))
}

fn auto_id(session_id: &str, revision: u64) -> Uuid {
    let hash = crate::role_revision::sha256_bytes(
        format!("archive-auto:{session_id}:{revision}").as_bytes(),
    );
    Uuid::parse_str(&hash.as_str()[..32]).expect("SHA-256 prefix is a UUID")
}

fn automatic_item(job: &Job) -> Option<&Item> {
    match job.items.as_slice() {
        [item] if job.id == auto_id(&item.session_id, item.revision) => Some(item),
        _ => None,
    }
}

fn visit_jobs(home: &Path, mut visit: impl FnMut(Job) -> anyhow::Result<()>) -> anyhow::Result<()> {
    let entries =
        match checked_operation!(DirectoryScan, fs::read_dir(home.join(STATE).join("jobs"))) {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
    for entry in entries {
        let name = entry?.file_name();
        let Some(id) = name
            .to_str()
            .and_then(|name| name.strip_suffix(".json"))
            .and_then(|name| Uuid::parse_str(name).ok())
            .filter(|id| name.to_str() == Some(&format!("{id}.json")))
        else {
            continue;
        };
        match load_job(home, id) {
            Ok(job) => visit(job)?,
            Err(error) => eprintln!("archive migration job {id}: {error:#}"),
        }
    }
    Ok(())
}

fn remove_job_files(home: &Path, id: Uuid) -> anyhow::Result<()> {
    // The queue key can survive a failed transition or a crash at finish.
    match fs::remove_file(queue_path(home, id)) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    fs::remove_file(job_path(home, id))?;
    Ok(())
}

fn prune_jobs(home: &Path) -> anyhow::Result<()> {
    let _requests = request_lock(home)?;
    let now = chrono::Utc::now().timestamp();
    let mut retained = std::collections::BTreeSet::new();
    visit_jobs(home, |job| {
        if job.state == State::Preview
            && now.saturating_sub(job.created_at) > PREVIEW_LIFETIME_SECONDS
        {
            remove_job_files(home, job.id)?;
        } else if job.state == State::Finished {
            retained.insert((job.finished_at.unwrap_or(job.created_at), job.id));
            if retained.len() > FINISHED_HISTORY {
                let (_, id) = retained.pop_first().expect("history exceeded cap");
                let expired = load_job(home, id)?;
                if let Some(item) = automatic_item(&expired).filter(|item| item.error.is_none()) {
                    // A crashed retirement hook is replayed on startup.
                    // Remember the revision before dropping its job receipt.
                    records::remember_auto_revision(home, &item.session_id, item.revision)?;
                }
                remove_job_files(home, id)?;
            }
        }
        Ok(())
    })
}

fn prune_best_effort(home: &Path) {
    if let Err(error) = prune_jobs(home) {
        eprintln!("archive migration history cleanup: {error:#}");
    }
}

fn list(home: &Path) -> anyhow::Result<Value> {
    prune_best_effort(home);
    let _requests = request_lock(home)?;
    let mut jobs = std::collections::BTreeMap::new();
    visit_jobs(home, |job| {
        if job.state != State::Preview {
            let rank = (
                job.state != State::Finished,
                job.finished_at.unwrap_or(job.created_at),
                job.id,
            );
            jobs.insert(
                rank,
                json!({
                    "id": job.id.to_string(), "state": job.state, "location": job.location.path,
                    "automatic": automatic_item(&job).is_some(), "createdAt": job.created_at,
                    "finishedAt": job.finished_at, "totalItems": job.items.len(),
                    "failedItems": job.items.iter().filter(|item| item.error.is_some()).count()
                }),
            );
        }
        Ok(())
    })?;
    Ok(json!({"jobs": jobs.into_values().rev().collect::<Vec<_>>() }))
}

fn configured_location(home: &Path) -> anyhow::Result<Option<Location>> {
    let persisted = super::archive_location::read(home)?;
    match (persisted.path, persisted.binding) {
        (None, _) => Ok(None),
        (Some(path), Some(identity)) => Ok(Some(Location { path, identity })),
        (Some(path), None) => Location::bind(home, &path).map(Some),
    }
}
fn load_agent(home: &Path, id: &str) -> anyhow::Result<CutexSessionRecord> {
    let (_, record) = load_session_row(&home.join("cutex-sessions.json"), id)?
        .with_context(|| format!("archive session not found: {id}"))?;
    ensure!(
        record.cutex_session_id == id,
        "archive session identity changed"
    );
    Ok(record)
}

fn prepare_items(home: &Path, preview: &Value) -> anyhow::Result<Vec<Item>> {
    let mut items = Vec::new();
    for candidate in preview["items"]
        .as_array()
        .context("archive preview has no items")?
    {
        if candidate["status"] != "candidate" {
            continue;
        }
        let session_id = candidate["sessionId"]
            .as_str()
            .context("preview session missing")?;
        let row = load_agent(home, session_id)?;
        let entry = &candidate["files"][0];
        items.push(Item {
            session_id: session_id.into(),
            revision: row.durable_revision(),
            relative_path: serde_json::from_value(entry["relativePath"].clone())?,
            bytes: entry["bytes"].as_u64().context("preview size missing")?,
            result: None,
            error: None,
            reason_code: None,
        });
    }
    Ok(items)
}

pub(super) fn preview(home: &Path, request: PreviewRequest) -> anyhow::Result<Value> {
    prune_best_effort(home);
    let mut view = inventory::inspect(home, request)?;
    if let Some(location) = configured_location(home)? {
        location.verify()?;
        let items = prepare_items(home, &view)?;
        if !items.is_empty() {
            check_space(
                fs2::available_space(&location.path)?,
                items
                    .iter()
                    .fold(0u64, |bytes, item| bytes.saturating_add(item.bytes)),
            )?;
            let job = Job {
                id: Uuid::new_v4(),
                state: State::Preview,
                location,
                created_at: chrono::Utc::now().timestamp(),
                finished_at: None,
                items,
                active: None,
                scheduled: false,
            };
            save_job(home, &job)?;
            view["previewId"] = json!(job.id.to_string());
            view["expiresAt"] = json!(job.created_at + PREVIEW_LIFETIME_SECONDS);
            view["location"] = json!(job.location.path);
        }
    }
    Ok(view)
}

fn queue(home: &Path, job: &mut Job) -> anyhow::Result<()> {
    job.state = State::Queued;
    job.finished_at = None;
    // Write the ready key first. A worker that sees the previous preview
    // cannot act until the durable job itself has transitioned to queued.
    records::write(&queue_path(home, job.id), &job.id.to_string())?;
    save_job(home, job)?;
    spawn(home.to_owned())
}

fn start(home: &Path, request: StartRequest) -> anyhow::Result<Job> {
    ensure!(request.confirmed, "archive migration confirmation required");
    let _requests = request_lock(home)?;
    let mut job = load_job(home, request.preview_id)?;
    match job.state {
        State::Preview => {
            ensure!(
                chrono::Utc::now()
                    .timestamp()
                    .saturating_sub(job.created_at)
                    <= PREVIEW_LIFETIME_SECONDS,
                "archive preview expired"
            );
            ensure!(
                configured_location(home)?.as_ref() == Some(&job.location),
                "archive location changed since preview"
            );
            job.location.verify()?;
            check_space(
                fs2::available_space(&job.location.path)?,
                job.items
                    .iter()
                    .fold(0u64, |bytes, item| bytes.saturating_add(item.bytes)),
            )?;
            queue(home, &mut job)?;
        }
        State::Queued => spawn(home.to_owned())?,
        State::Finished if job.items.iter().any(|item| item.error.is_some()) => {
            let _job = records::lock(&job_lock_path(home, job.id))?;
            job = load_job(home, job.id)?;
            ensure!(
                configured_location(home)?.as_ref() == Some(&job.location),
                "archive location changed since this job ran"
            );
            job.location.verify()?;
            for item in &mut job.items {
                if item.error.take().is_some() {
                    item.result = None;
                    item.reason_code = None;
                }
            }
            queue(home, &mut job)?;
        }
        State::Finished => {}
    }
    Ok(job)
}

pub(super) fn handles(path: &str) -> bool {
    path == RUN || path.starts_with("/v2/storage/archive-migrations/")
}

pub(super) fn handle(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    home: &Path,
    path: &str,
) -> anyhow::Result<()> {
    let result = match (request.method.as_str(), path) {
        ("POST", RUN) => serde_json::from_slice(&request.body)
            .map_err(anyhow::Error::from)
            .and_then(|body| start(home, body))
            .map(|job| (202, "Accepted", progress(&job))),
        ("GET", RUN) => list(home).map(|value| (200, "OK", value)),
        ("GET", path) => path
            .strip_prefix("/v2/storage/archive-migrations/")
            .context("archive migration not found")
            .and_then(|id| Ok(Uuid::parse_str(id)?))
            .and_then(|id| {
                let job = load_job(home, id)?;
                ensure!(
                    job.state != State::Preview
                        || chrono::Utc::now()
                            .timestamp()
                            .saturating_sub(job.created_at)
                            <= PREVIEW_LIFETIME_SECONDS,
                    "archive migration not found"
                );
                Ok(job)
            })
            .map(|job| (200, "OK", progress(&job))),
        _ => anyhow::bail!("archive migration route not found"),
    };
    match result {
        Ok((status, reason, value)) => write_json_response(stream, status, reason, &value),
        Err(error) => {
            let missing = error.to_string().contains("not found");
            let full = error.is::<ArchiveLocationFull>();
            super::server::write_v2_error(
                stream,
                if full {
                    507
                } else if missing {
                    404
                } else {
                    409
                },
                if full {
                    "Insufficient Storage"
                } else if missing {
                    "Not Found"
                } else {
                    "Conflict"
                },
                if full {
                    LOCATION_FULL
                } else if missing {
                    "archive_migration_not_found"
                } else {
                    "archive_migration_conflict"
                },
                &format!("{error:#}"),
                !missing,
                json!({}),
            )
        }
    }
}

fn progress(job: &Job) -> Value {
    json!({
        "id": job.id.to_string(), "state": job.state, "location": job.location.path,
        "totalBytes": job.items.iter().map(|item| item.bytes).sum::<u64>(),
        "completedBytes": job.items.iter().filter(|item| item.result.as_deref() == Some("moved"))
            .map(|item| item.bytes).sum::<u64>(),
        "items": job.items.iter().enumerate().map(|(index, item)| json!({
            "sessionId": item.session_id, "relativePath": item.relative_path, "bytes": item.bytes,
            "status": item.result.as_deref().unwrap_or(if job.active == Some(index) {"running"}else{"pending"}),
            "error": item.error, "reasonCode":item.reason_code,
        })).collect::<Vec<_>>()
    })
}
/// Coalesce triggers from overlapping HTTP requests and retirements. A worker
/// scans fresh queue keys after every request that came in during its pass.
static WORKER: Mutex<Option<bool>> = Mutex::new(None);

fn spawn(home: PathBuf) -> anyhow::Result<()> {
    let mut state = WORKER
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(requested) = state.as_mut() {
        *requested = true;
        return Ok(());
    }
    let worker = std::thread::Builder::new()
        .name("archive-migration".into())
        .spawn(move || loop {
            let deferred = drain(&home).unwrap_or_else(|error| {
                eprintln!("archive migration worker: {error:#}");
                false
            });
            let mut state = WORKER
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if *state == Some(true) {
                *state = Some(false);
            } else if !deferred {
                *state = None;
                break;
            }
            drop(state);
            if deferred {
                // Poll admission without reopening and hashing every retained
                // rollout while the same runtime operation still owns a claim.
                loop {
                    checked_operation!(RetrySleep, std::thread::sleep(DEFERRED_RETRY));
                    if !matches!(reference_guard::try_exclusive(), Ok(None)) {
                        break;
                    }
                }
            }
        });
    worker?;
    *state = Some(false);
    Ok(())
}
pub(crate) fn resume_default(load_runtime_status: RuntimeStatus) -> anyhow::Result<()> {
    let home = crate::config::paths::config_dir()?;
    if IDLE_LOADER.set(load_runtime_status).is_err() {
        return Ok(());
    }
    prune_best_effort(&home);
    if home.join(STATE).join("queue").is_dir() {
        spawn(home.clone())?;
    }
    std::thread::Builder::new()
        .name("archive-schedule".into())
        .spawn(move || {
            if let Err(error) = super::archive_keeper::refresh(&home) {
                eprintln!("keeper archive import deferred: {error:#}");
            }
            loop {
                if let Err(error) = schedule_tick(&home, chrono::Utc::now().timestamp(), || {
                    Ok(idle_with_backoff(&home))
                }) {
                    eprintln!("archive schedule deferred: {error:#}");
                }
                std::thread::sleep(SCHEDULE_TICK);
                // Queued scheduled jobs can be waiting for idle even when the
                // next three-day batch is far in the future.
                if super::archive_location::read(&home).is_ok_and(|config| config.automatic())
                    && home.join(STATE).join("queue").is_dir()
                {
                    if let Err(error) = spawn(home.clone()) {
                        eprintln!("archive worker wake deferred: {error:#}");
                    }
                }
            }
        })?;
    Ok(())
}

pub(super) fn storage_view(home: &Path) -> anyhow::Result<Value> {
    let config = super::archive_location::read(home)?;
    let target = config.path.as_ref();
    let available = target.as_ref().is_some_and(|path| {
        fs::symlink_metadata(path)
            .is_ok_and(|metadata| metadata.is_dir() && !super::archive_location::linked(&metadata))
    });
    let schedule: Schedule = records::read(&home.join(SCHEDULE_FILE))?.unwrap_or_default();
    let (keeper_receipts, keeper_bytes) = super::archive_keeper::stats(home)?;
    Ok(json!({
        "location": target,
        "targetAvailable": available,
        "automatic": config.automatic(),
        "intervalDays": 3,
        "state": if !config.automatic() { "disabled" } else if schedule.state.is_empty() { "scheduled" } else { &schedule.state },
        "nextAt": if config.automatic() && schedule.next_at != 0 { Some(schedule.next_at) } else { None },
        "lastBatchAt": schedule.last_batch_at,
        "keeperReceipts": keeper_receipts,
        "archivedBytes": records::archived_bytes(home)?.saturating_add(keeper_bytes),
    }))
}

fn schedule_tick(
    home: &Path,
    now: i64,
    idle: impl FnOnce() -> anyhow::Result<bool>,
) -> anyhow::Result<()> {
    let config = super::archive_location::read(home)?;
    if !config.automatic() {
        return Ok(());
    }
    let _schedule = records::lock(&home.join(STATE).join("schedule.lock"))?;
    let path = home.join(SCHEDULE_FILE);
    let mut schedule: Schedule = records::read(&path)?.unwrap_or_default();
    let previous = schedule.clone();
    if schedule.next_at == 0 || schedule.selection != config.selected_at {
        schedule.selection = config.selected_at;
        schedule.next_at = config
            .selected_at
            .map_or(now, |at| at.timestamp())
            .saturating_add(SCHEDULE_INTERVAL);
    }
    schedule.state = "scheduled".into();
    if now >= schedule.next_at {
        match configured_location(home).and_then(|location| {
            let location = location.context("archive location missing")?;
            location.verify()?;
            Ok(location)
        }) {
            Err(_) => schedule.state = "locationUnavailable".into(),
            Ok(location) if idle().unwrap_or(false) => {
                if let Err(error) = super::archive_keeper::refresh(home) {
                    eprintln!("keeper archive import deferred: {error:#}");
                }
                reconcile(home, &location)?;
                schedule.last_batch_at = Some(now);
                schedule.next_at = now.saturating_add(SCHEDULE_INTERVAL);
            }
            Ok(_) => schedule.state = "waitingForIdle".into(),
        }
    }
    if schedule != previous {
        records::write(&path, &schedule)?;
    }
    Ok(())
}

fn host_idle(home: &Path) -> anyhow::Result<bool> {
    #[cfg(windows)]
    {
        use windows_sys::Win32::System::SystemInformation::GetTickCount;
        use windows_sys::Win32::UI::Input::KeyboardAndMouse::{GetLastInputInfo, LASTINPUTINFO};
        let mut info = LASTINPUTINFO {
            cbSize: std::mem::size_of::<LASTINPUTINFO>() as u32,
            dwTime: 0,
        };
        ensure!(
            unsafe { GetLastInputInfo(&mut info) } != 0,
            "interactive idle state unavailable"
        );
        if unsafe { GetTickCount() }.wrapping_sub(info.dwTime) < 10 * 60 * 1000 {
            return Ok(false);
        }
    }
    let load = IDLE_LOADER
        .get()
        .context("runtime idle state unavailable")?;
    let path = home.join("cutex-sessions.json");
    let host = crate::platform::host::current_host_name();
    let mut after = None;
    loop {
        let Some(page) = crate::session::store::session_page_at(
            &path,
            false,
            after.as_deref(),
            crate::store::keyed::PageBudget {
                max_rows: 64,
                max_bytes: 1024 * 1024,
            },
        )?
        else {
            return Ok(true);
        };
        ensure!(
            !page.oversize_first,
            "archive idle inspection exceeded page budget"
        );
        for row in page.rows {
            if !crate::runtime::lifecycle::cutex_session_host_is_local(&row.host_id, &host) {
                continue;
            }
            if row.app_server_launch_claim_id.is_some()
                || match load(&row.cutex_session_id)? {
                    Some(status) => status.active_turn_id.is_some(),
                    None => crate::session::archive::record_has_runtime_claim(&row),
                }
            {
                return Ok(false);
            }
        }
        after = page.next;
        if after.is_none() {
            return Ok(true);
        }
    }
}

fn reconcile(home: &Path, location: &Location) -> anyhow::Result<()> {
    let path = home.join("cutex-sessions.json");
    let mut after = None;
    loop {
        let Some(page) = crate::session::store::session_page_at(
            &path,
            true,
            after.as_deref(),
            crate::store::keyed::PageBudget {
                max_rows: 64,
                max_bytes: 1024 * 1024,
            },
        )?
        else {
            break;
        };
        for (index, row) in page.rows.into_iter().enumerate() {
            if index == 0 && page.oversize_first {
                eprintln!(
                    "archive scheduling skipped oversized session {}",
                    row.cutex_session_id
                );
            } else if let Err(error) = enqueue_automatic(home, location, &row) {
                eprintln!(
                    "archive scheduling deferred for {}: {error:#}",
                    row.cutex_session_id
                );
            }
        }
        after = page.next;
        if after.is_none() {
            break;
        }
    }
    Ok(())
}
fn enqueue_automatic(
    home: &Path,
    location: &Location,
    session: &CutexSessionRecord,
) -> anyhow::Result<()> {
    let session_id = &session.cutex_session_id;
    let revision = session.durable_revision();
    if !session.is_retired()
        || !crate::runtime::lifecycle::cutex_session_host_is_local(
            &session.host_id,
            &crate::platform::host::current_host_name(),
        )
        || session
            .explicit_launch
            .as_ref()
            .is_none_or(|contract| contract.version != 4)
        || records::record(home, session_id)?.is_some_and(|record| record.side != Side::Native)
    {
        return Ok(());
    }
    // A deterministic request key makes retries of the same retirement inert.
    let id = auto_id(session_id, revision);
    let _requests = request_lock(home)?;
    if job_path(home, id).exists() {
        let _job = records::lock(&job_lock_path(home, id))?;
        let mut job = load_job(home, id)?;
        if job.state == State::Finished
            && job.scheduled
            && job.location == *location
            && job.items.iter().any(|item| item.error.is_some())
        {
            for item in &mut job.items {
                if item.error.take().is_some() {
                    item.result = None;
                    item.reason_code = None;
                    item.relative_path.clear();
                }
            }
            queue(home, &mut job)?;
        }
        return Ok(());
    }
    if records::auto_revision(home, session_id)?.is_some_and(|saved| saved >= revision) {
        return Ok(());
    }
    let item = Item {
        session_id: session_id.clone(),
        revision,
        relative_path: PathBuf::new(),
        bytes: 0,
        result: None,
        error: None,
        reason_code: None,
    };
    let mut job = Job {
        id,
        state: State::Queued,
        location: location.clone(),
        created_at: chrono::Utc::now().timestamp(),
        finished_at: None,
        items: vec![item],
        active: None,
        scheduled: true,
    };
    queue(home, &mut job)
}

fn drain(home: &Path) -> anyhow::Result<bool> {
    drain_with_idle(home, || idle_with_backoff(home))
}

fn drain_with_idle(home: &Path, read_idle: impl FnOnce() -> bool) -> anyhow::Result<bool> {
    // Serialize each job with retries and other worker processes. Wait for
    // the shard so contention on an unrelated job cannot strand this key.
    let directory = home.join(STATE).join("queue");
    let entries = match checked_operation!(DirectoryScan, fs::read_dir(directory)) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error.into()),
    };
    let mut deferred = false;
    let mut read_idle = Some(read_idle);
    let mut idle = false;
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let Some(id) = name
            .to_str()
            .and_then(|name| name.strip_suffix(".json"))
            .and_then(|name| Uuid::parse_str(name).ok())
        else {
            continue;
        };
        let _guard = records::lock_wait(&job_lock_path(home, id))?;
        let Ok(mut job) = load_job(home, id) else {
            continue;
        };
        if job.state == State::Queued {
            for index in 0..job.items.len() {
                if job.items[index].result.is_some() {
                    continue;
                }
                if job.scheduled {
                    if !super::archive_location::read(home)?.automatic() {
                        break;
                    }
                    if let Some(read) = read_idle.take() {
                        idle = read();
                    }
                    if !idle {
                        break;
                    }
                }
                job.active = Some(index);
                save_job(home, &job)?;
                let item = &mut job.items[index];
                let result = process_item(home, job.id, &job.location, item);
                let busy = result
                    .as_ref()
                    .is_err_and(|error| error.is::<RuntimeReferenceBusy>());
                match result {
                    Ok(()) if item.result.is_none() => item.result = Some("moved".into()),
                    Ok(()) => {}
                    Err(_) if busy => deferred = true,
                    Err(error) => {
                        item.result = Some("failed".into());
                        item.reason_code = error
                            .is::<ArchiveLocationFull>()
                            .then(|| LOCATION_FULL.into());
                        item.error = Some(format!("{error:#}"));
                    }
                }
                job.active = None;
                save_job(home, &job)?;
                if busy {
                    break;
                }
            }
            if job.items.iter().all(|item| item.result.is_some()) {
                job.state = State::Finished;
                job.finished_at = Some(chrono::Utc::now().timestamp());
                save_job(home, &job)?;
            }
        }
        if job.state == State::Finished {
            match fs::remove_file(entry.path()) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
    }
    prune_best_effort(home);
    Ok(deferred)
}

fn process_item(
    home: &Path,
    job: Uuid,
    location: &Location,
    item: &mut Item,
) -> anyhow::Result<()> {
    if item.relative_path.as_os_str().is_empty() {
        let Some(existing) = records::record(home, &item.session_id)?
            .filter(|record| record.side == Side::Archive && record.job == job)
        else {
            let view = inventory::inspect(
                home,
                serde_json::from_value(json!({"sessionIds":[item.session_id]}))?,
            )?;
            let Some(candidate) = prepare_items(home, &view)?.pop() else {
                item.result = Some("skipped".into());
                return Ok(());
            };
            ensure!(
                candidate.revision == item.revision,
                "automatic archive session changed"
            );
            *item = candidate;
            migrate(home, job, location, item)?;
            return Ok(());
        };
        item.relative_path = existing.manifest.relative_path;
        item.bytes = existing.manifest.bytes;
    }
    migrate(home, job, location, item)
}
fn migrate(home: &Path, job: Uuid, location: &Location, item: &Item) -> anyhow::Result<()> {
    let _session = records::session_lock(home, &item.session_id)?;
    let record = load_agent(home, &item.session_id)?;
    ensure!(
        record.is_retired() && record.durable_revision() == item.revision,
        "archive session changed since preview"
    );
    if let Some(existing) = records::record(home, &item.session_id)? {
        match existing.side {
            Side::Archive => {
                ensure!(
                    existing.job == job,
                    "session already uses its recorded archive location"
                );
                return clean_source(home, &record, &existing);
            }
            Side::NativePendingCleanup => {
                anyhow::bail!("previous archive restore cleanup is pending");
            }
            Side::Native => {}
        }
    }
    let _location = location.pin()?;
    let source_home = record
        .explicit_launch
        .as_ref()
        .context("native home missing")?
        .native_home
        .clone();
    let (manifest, source_entry) = transfer::digest(&source_home, &item.relative_path)?
        .context("native rollout is missing")?;
    ensure!(
        manifest.bytes == item.bytes,
        "native rollout size changed since preview"
    );
    let temporary = records::archive_path(job, &item.session_id, ".staging");
    let destination = records::archive_path(job, &item.session_id, "rollout.jsonl");
    let archive_entry =
        match transfer::verify_bytes(&location.path, &destination, &manifest.relative_path)? {
            Some((hash, entry)) => {
                ensure!(hash == manifest, "existing destination has different bytes");
                if let Some((hash, staged)) =
                    transfer::verify_bytes(&location.path, &temporary, &manifest.relative_path)?
                {
                    ensure!(hash == manifest, "archive staging has different bytes");
                    transfer::remove_verified(&location.path, &temporary, &manifest, &staged)?;
                }
                entry
            }
            None => {
                check_space(fs2::available_space(&location.path)?, manifest.bytes)?;
                let staged = transfer::stage(
                    &source_home,
                    &item.relative_path,
                    &location.path,
                    &temporary,
                    &manifest,
                )
                .map_err(archive_write_error)?;
                #[cfg(test)]
                tests::checkpoint("stage");
                location.verify()?;
                transfer::publish(&location.path, &temporary, &destination, &manifest, &staged)
                    .map_err(archive_write_error)?
            }
        };
    #[cfg(test)]
    tests::checkpoint("published");

    let value = Record {
        job,
        session_id: item.session_id.clone(),
        revision: item.revision,
        source_home,
        location: location.clone(),
        manifest_hash: manifest.hash()?,
        manifest,
        source_entry,
        archive_entry,
        side: Side::Archive,
    };
    if let Err(error) = cutover(home, &record, &value, true) {
        if error.is::<RuntimeReferenceBusy>() {
            // The next pass verifies and reuses this copy before switching authority.
            return Err(error);
        }
        if let Err(cleanup) = remove_unreferenced_copy(home, &value) {
            eprintln!(
                "archive migration orphan cleanup for {}: {cleanup:#}",
                value.session_id
            );
        }
        return Err(error);
    }
    Ok(())
}

fn remove_unreferenced_copy(home: &Path, value: &Record) -> anyhow::Result<()> {
    // The caller still holds the session lock. A failed save can leave the
    // new record visible, so reread the authority before removing anything.
    if records::record(home, &value.session_id)?.is_some_and(|current| {
        current.side != Side::Native
            && current.job == value.job
            && current.location.path == value.location.path
    }) {
        return Ok(());
    }
    value.location.verify()?;
    transfer::remove_verified(
        &value.location.path,
        &value.destination(),
        &value.manifest,
        &value.archive_entry,
    )
}

fn cutover(
    home: &Path,
    record: &CutexSessionRecord,
    value: &Record,
    publish_record: bool,
) -> anyhow::Result<()> {
    // Open the reference lock before capturing directory metadata. Its first
    // creation would otherwise invalidate the runtime directory observation.
    reference_guard::ensure_lock_file()?;
    let (evidence, rollout) = super::storage_cleanup_homes::prepare_archive_cutover(home, record)?;
    ensure!(
        rollout.relative_path == value.manifest.relative_path
            && rollout.bytes == value.manifest.bytes,
        "native rollout inventory changed during copy"
    );
    // Close warm history before acquiring the host reference fence. The reader
    // opener must use a try lock, so it cannot deadlock with this session lock.
    let _reader = super::history::fence_offline_reader(&value.session_id);
    let _references = reference_guard::try_exclusive()?.ok_or(RuntimeReferenceBusy)?;
    let _lifecycle = crate::session::lifecycle_gate::try_lock_for_cleanup()?;
    evidence.verify(home)?;
    verify_cutover(home, record, value)?;
    if publish_record {
        records::save(home, value)?;
        #[cfg(test)]
        tests::checkpoint("record");
    }
    delete_source(value)
}

fn clean_source(home: &Path, record: &CutexSessionRecord, value: &Record) -> anyhow::Result<()> {
    value.verify(record)?;
    let _location = value.location.pin()?;
    let archived_path = value.destination();
    let (hash, archived) = transfer::verify_bytes(
        &value.location.path,
        &archived_path,
        &value.manifest.relative_path,
    )?
    .context("archive rollout unavailable")?;
    ensure!(
        hash == value.manifest && archived == value.archive_entry,
        "archive rollout changed since verification"
    );
    let source = &value.manifest.relative_path;
    let Some((hash, entry)) = transfer::digest(&value.source_home, source)? else {
        return Ok(());
    };
    ensure!(
        hash == value.manifest && entry == value.source_entry,
        "original rollout changed"
    );
    cutover(home, record, value, false)
}

fn verify_cutover(
    home: &Path,
    expected: &CutexSessionRecord,
    value: &Record,
) -> anyhow::Result<()> {
    value.verify(expected)?;
    let record = load_agent(home, &value.session_id)?;
    ensure!(
        record == *expected && record.durable_revision() == value.revision,
        "archive session changed during copy"
    );
    ensure!(
        files::archive_entry(&value.source_home, &value.manifest.relative_path)?.as_ref()
            == Some(&value.source_entry),
        "original rollout changed during copy"
    );
    ensure!(
        files::archive_entry(&value.location.path, &value.destination())?.as_ref()
            == Some(&value.archive_entry),
        "archive rollout changed during copy"
    );
    let original = value.source_home.join(&value.manifest.relative_path);
    ensure!(
        !crate::launch::local_deployment::has_history_writer(&original)?,
        "native rollout still has a writer"
    );
    Ok(())
}

fn delete_source(value: &Record) -> anyhow::Result<()> {
    files::unlink_archive_file(
        &value.source_home,
        &value.manifest.relative_path,
        &value.source_entry,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{cell::Cell, process::Command};

    const SESSION: &str = "cutex.archive-fixture";
    const NATIVE: &str = "11111111-1111-4111-8111-111111111111";
    const ENV: &str = "CUTEX_ARCHIVE_CRASH_CHILD_ROOT";

    thread_local! {
        static CHECKPOINT: Cell<Option<&'static str>> = const { Cell::new(None) };
    }

    pub(super) fn checkpoint(stage: &str) {
        if CHECKPOINT.with(|slot| slot.get() == Some(stage)) {
            // Crash evidence: the child leaves its file locks and durable
            // state at exactly this instruction, without unwinding.
            std::process::exit(86);
        }
    }

    struct Fixture(PathBuf);

    impl Fixture {
        fn new() -> Self {
            let root = std::env::temp_dir().join(format!("cutex-arc-{}", Uuid::new_v4()));
            fs::create_dir(&root).unwrap();
            Self(root.canonicalize().unwrap())
        }

        fn prepare(&self) -> (Job, PathBuf) {
            let home = self.0.join("home");
            let native = home.join("runtime/light/agents").join(NATIVE);
            let history =
                Path::new("sessions").join(format!("rollout-2026-11-25T11-22-33-{NATIVE}.jsonl"));
            let bytes = serde_json::to_vec(&json!({"type":"session_meta","payload":{"id":NATIVE}}))
                .unwrap();
            fs::create_dir_all(native.join("sessions")).unwrap();
            let original = native.join(&history);
            fs::write(
                &original,
                bytes.into_iter().chain([b'\n']).collect::<Vec<_>>(),
            )
            .unwrap();
            let mut session = CutexSessionRecord::new(
                SESSION.into(),
                Some(NATIVE.into()),
                crate::platform::host::current_host_name(),
                self.0.to_string_lossy().into(),
                None,
            )
            .unwrap();
            session.explicit_launch = Some(crate::agent_management::ExplicitLaunchContract {
                version: 4,
                migration_action_id: None,
                native_id: NATIVE.into(),
                native_home: native.canonicalize().unwrap(),
                bundle_manifest: self.0.join("unused.json"),
                bundle_sha256: crate::role_revision::sha256_bytes(b"synthetic"),
            });
            session.archive_state = crate::session::model::CutexSessionArchiveState::Retired;
            session.retired_at = Some("2026-12-01T00:00:00Z".into());
            let session_db = home.join("cutex-sessions.json");
            crate::session::store::with_locked_session_rows(&session_db, |rows| {
                rows.insert_session(SESSION, session);
                rows.commit()?;
                Ok(())
            })
            .unwrap();
            let location =
                super::super::archive_location::validate(&home, &self.0.join("archive"), true)
                    .unwrap();
            let location = Location::bind(&home, &location).unwrap();
            let row = load_agent(&home, SESSION).unwrap();
            let job = Job {
                id: Uuid::new_v4(),
                state: State::Queued,
                location,
                created_at: chrono::Utc::now().timestamp(),
                finished_at: None,
                active: None,
                scheduled: false,
                items: vec![Item {
                    session_id: SESSION.into(),
                    revision: row.durable_revision(),
                    relative_path: history,
                    bytes: original.metadata().unwrap().len(),
                    result: None,
                    error: None,
                    reason_code: None,
                }],
            };
            records::write(&queue_path(&home, job.id), &job.id.to_string()).unwrap();
            save_job(&home, &job).unwrap();
            fs::write(self.0.join(".archive-fixture"), job.id.to_string()).unwrap();
            (job, original)
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            crate::session::store::close_session_store(&self.0.join("home/cutex-sessions.json"));
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn archive_schedule_waits_three_days_for_idle_and_a_reconnected_target() {
        let fixture = Fixture::new();
        let home = fixture.0.join("home");
        fs::create_dir(&home).unwrap();
        let archive =
            super::super::archive_location::validate(&home, &fixture.0.join("archive"), true)
                .unwrap();
        let selected = chrono::DateTime::from_timestamp(100, 0).unwrap();
        records::write(
            &home.join("archive-location-v1.json"),
            &json!({
                "path":archive,"binding":files::archive_directory_identity(&archive).unwrap(),
                "selected_at":selected,"automatic":true,
            }),
        )
        .unwrap();
        let due = 100 + SCHEDULE_INTERVAL;
        schedule_tick(&home, due - 1, || panic!("too early for an idle probe")).unwrap();
        assert_eq!(storage_view(&home).unwrap()["nextAt"], due);
        schedule_tick(&home, due, || Ok(false)).unwrap();
        assert_eq!(storage_view(&home).unwrap()["state"], "waitingForIdle");
        let disconnected = fixture.0.join("disconnected");
        fs::rename(&archive, &disconnected).unwrap();
        schedule_tick(&home, due + 1, || panic!("target is missing")).unwrap();
        assert_eq!(storage_view(&home).unwrap()["state"], "locationUnavailable");
        assert_eq!(storage_view(&home).unwrap()["nextAt"], due);
        fs::rename(&disconnected, &archive).unwrap();
        schedule_tick(&home, due + 2, || Ok(true)).unwrap();
        assert_eq!(storage_view(&home).unwrap()["lastBatchAt"], due + 2);
        assert_eq!(
            storage_view(&home).unwrap()["nextAt"],
            due + 2 + SCHEDULE_INTERVAL
        );
    }

    #[test]
    fn archive_worker_defers_idle_checks_until_the_tick_and_backs_off_failures() {
        let now = Instant::now();
        let mut gate = IdleBackoff {
            retry_at: None,
            delay: SCHEDULE_TICK,
        };
        assert!(!gate.probe(now, || Ok(false)));
        assert!(!gate.probe(now + DEFERRED_RETRY, || panic!(
            "busy host was polled early"
        )));
        assert!(!gate.probe(now + SCHEDULE_TICK, || anyhow::bail!(
            "interactive desktop unavailable"
        )));
        assert!(!gate.probe(now + SCHEDULE_TICK * 2, || anyhow::bail!(
            "interactive desktop still unavailable"
        )));
        assert!(!gate.probe(now + SCHEDULE_TICK * 3, || panic!(
            "failure backoff was ignored"
        )));
        assert!(gate.probe(now + SCHEDULE_TICK * 4, || Ok(true)));

        let fixture = Fixture::new();
        let (mut job, original) = fixture.prepare();
        let home = fixture.0.join("home");
        records::write(
            &home.join("archive-location-v1.json"),
            &json!({
                "path":job.location.path,"binding":job.location.identity,"automatic":true,
            }),
        )
        .unwrap();
        job.scheduled = true;
        save_job(&home, &job).unwrap();
        job.id = Uuid::new_v4();
        save_job(&home, &job).unwrap();
        records::write(&queue_path(&home, job.id), &job.id.to_string()).unwrap();
        let mut probes = 0;
        assert!(!drain_with_idle(&home, || {
            probes += 1;
            false
        })
        .unwrap());
        assert_eq!(probes, 1);
        assert!(original.exists());
        assert_eq!(load_job(&home, job.id).unwrap().state, State::Queued);
    }

    #[test]
    fn archive_first_explicit_batch_includes_earlier_retirements() {
        let fixture = Fixture::new();
        let (manual, _) = fixture.prepare();
        let home = fixture.0.join("home");
        fs::remove_file(queue_path(&home, manual.id)).unwrap();
        let selected = "2026-12-07T00:00:00Z"
            .parse::<chrono::DateTime<chrono::Utc>>()
            .unwrap();
        let due = selected.timestamp() + SCHEDULE_INTERVAL;
        let automatic_job = auto_id(SESSION, manual.items[0].revision);
        let config = |enabled| {
            json!({
                "path":manual.location.path,"binding":manual.location.identity,"selected_at":selected,"automatic":enabled,
            })
        };
        records::write(
            &home.join("archive-location-v1.json"),
            &config(None::<bool>),
        )
        .unwrap();
        schedule_tick(&home, due, || {
            panic!("legacy selection must not probe idle")
        })
        .unwrap();
        assert!(!job_path(&home, automatic_job).exists());
        records::write(&home.join("archive-location-v1.json"), &config(Some(true))).unwrap();
        schedule_tick(&home, due, || Ok(true)).unwrap();
        let job = load_job(&home, automatic_job).unwrap();
        assert!(job.scheduled);
        assert_eq!(job.items[0].session_id, SESSION);
    }

    #[test]
    fn archive_full_reason_is_stable_for_preflight_and_late_writes() {
        let preflight = check_space(64 * 1024 * 1024, 1).unwrap_err();
        assert!(preflight.is::<ArchiveLocationFull>());
        let late = anyhow::Error::new(io::Error::from(io::ErrorKind::StorageFull))
            .context("archive write failed");
        assert!(!late.is::<ArchiveLocationFull>());
        let late = archive_write_error(late);
        assert!(late.is::<ArchiveLocationFull>());
        assert!(
            !archive_write_error(anyhow::anyhow!("another archive write failed"))
                .is::<ArchiveLocationFull>()
        );
        let fixture = Fixture::new();
        let (mut job, _) = fixture.prepare();
        let item = &mut job.items[0];
        item.reason_code = Some(LOCATION_FULL.into());
        item.result = Some("failed".into());
        item.error = Some(late.to_string());
        assert_eq!(
            progress(&job)["items"][0]["reasonCode"],
            "archive_location_full"
        );
    }

    #[test]
    fn failed_cutover_removes_published_copy_without_touching_source() {
        let fixture = Fixture::new();
        let (job, original) = fixture.prepare();
        let home = fixture.0.join("home");
        let unexpected = original.with_file_name("other-rollout.jsonl");
        fs::write(&unexpected, b"unexpected history").unwrap();
        let error = migrate(&home, job.id, &job.location, &job.items[0]).unwrap_err();
        assert!(error.to_string().contains("unexpected file"), "{error:#}");
        assert!(original.exists());
        assert!(unexpected.exists());
        assert!(records::record(&home, SESSION).unwrap().is_none());
        assert!(!job
            .location
            .path
            .join(records::archive_path(job.id, SESSION, "rollout.jsonl"))
            .exists());
    }

    #[test]
    fn archive_drain_defers_while_acp_starts_and_reuses_the_copy_after_release() {
        let _test_home = crate::config::paths::test_home_env_lock();
        let fixture = Fixture::new();
        let (job, original) = fixture.prepare();
        let home = fixture.0.join("home");
        let claim = reference_guard::reserve_test_acp_reference().unwrap();
        let deferred = std::thread::scope(|scope| scope.spawn(|| drain(&home)).join().unwrap());
        assert!(deferred.unwrap());

        let pending = load_job(&home, job.id).unwrap();
        assert_eq!(pending.state, State::Queued);
        assert!(pending.active.is_none() && pending.finished_at.is_none());
        assert!(pending.items[0].result.is_none() && pending.items[0].error.is_none());
        assert!(queue_path(&home, job.id).is_file());
        assert!(records::record(&home, SESSION).unwrap().is_none());
        let destination =
            job.location
                .path
                .join(records::archive_path(job.id, SESSION, "rollout.jsonl"));
        let copied = fs::read(&destination).unwrap();
        assert_eq!(copied, fs::read(&original).unwrap());

        drop(claim);
        assert!(!drain(&home).unwrap());
        let finished = load_job(&home, job.id).unwrap();
        assert_eq!(finished.state, State::Finished);
        assert_eq!(finished.items[0].result.as_deref(), Some("moved"));
        assert_eq!(
            storage_view(&home).unwrap()["archivedBytes"],
            finished.items[0].bytes
        );
        assert!(!queue_path(&home, job.id).exists() && !original.exists());
        assert_eq!(fs::read(destination).unwrap(), copied);
    }

    #[test]
    fn archive_reference_evidence_rejects_new_native_history_and_new_session_row() {
        let fixture = Fixture::new();
        let (_, original) = fixture.prepare();
        let home = fixture.0.join("home");
        let row = load_agent(&home, SESSION).unwrap();
        let prepare = || {
            super::super::storage_cleanup_homes::prepare_archive_cutover(&home, &row)
                .unwrap()
                .0
        };
        let ticket = prepare();
        ticket.verify(&home).unwrap();
        let nested = original.parent().unwrap().join("new-history");
        fs::create_dir(&nested).unwrap();
        assert!(ticket.verify(&home).is_err());
        fs::remove_dir(nested).unwrap();

        let ticket = prepare();
        crate::session::store::with_locked_session_rows(
            &home.join("cutex-sessions.json"),
            |rows| {
                let new = CutexSessionRecord::new(
                    "cutex.reference-fixture".into(),
                    Some("22222222-2222-4222-8222-222222222222".into()),
                    crate::platform::host::current_host_name(),
                    fixture.0.to_string_lossy().into(),
                    None,
                )?;
                rows.insert_session("cutex.reference-fixture", new);
                rows.commit()?;
                Ok(())
            },
        )
        .unwrap();
        assert!(ticket.verify(&home).is_err());
    }

    #[test]
    fn lists_failed_automatic_job_and_rejects_retry_after_location_is_cleared() {
        let fixture = Fixture::new();
        let (mut job, _) = fixture.prepare();
        let home = fixture.0.join("home");
        job.id = auto_id(SESSION, job.items[0].revision);
        job.state = State::Finished;
        job.items[0].result = Some("failed".into());
        job.items[0].error = Some("fixture error".into());
        save_job(&home, &job).unwrap();
        let view = list(&home).unwrap();
        assert_eq!(view["jobs"].as_array().unwrap().len(), 2);
        let failed = view["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["automatic"] == true)
            .unwrap();
        assert_eq!(failed["id"], job.id.to_string());
        assert_eq!(failed["failedItems"], 1);
        let error = start(
            &home,
            StartRequest {
                preview_id: job.id,
                confirmed: true,
            },
        )
        .unwrap_err();
        assert!(error.to_string().contains("archive location changed"));
        assert_eq!(
            load_job(&home, job.id).unwrap().items[0].error.as_deref(),
            Some("fixture error")
        );
    }

    #[test]
    fn prunes_expired_previews_and_old_finishes_without_replaying_automatic_job() {
        let fixture = Fixture::new();
        let (queued, _) = fixture.prepare();
        let home = fixture.0.join("home");
        let mut example = queued.clone();
        example.id = Uuid::new_v4();
        example.state = State::Preview;
        example.created_at -= PREVIEW_LIFETIME_SECONDS + 1;
        save_job(&home, &example).unwrap();
        records::write(&queue_path(&home, example.id), &example.id.to_string()).unwrap();
        let expired = example.id;
        example.state = State::Finished;
        example.id = auto_id(SESSION, example.items[0].revision);
        save_job(&home, &example).unwrap();
        let old_auto = example.id;
        for offset in 0..FINISHED_HISTORY {
            example.id = Uuid::new_v4();
            example.finished_at = Some(queued.created_at + offset as i64);
            save_job(&home, &example).unwrap();
        }
        prune_jobs(&home).unwrap();
        assert!(!job_path(&home, expired).exists());
        assert!(!queue_path(&home, expired).exists());
        assert!(!job_path(&home, old_auto).exists());
        assert_eq!(
            records::auto_revision(&home, SESSION).unwrap(),
            Some(queued.items[0].revision)
        );
        assert_eq!(load_job(&home, queued.id).unwrap().state, State::Queued);
        assert_eq!(
            list(&home).unwrap()["jobs"].as_array().unwrap().len(),
            FINISHED_HISTORY + 1
        );
    }

    #[test]
    fn archive_crash_child() {
        let Some(root) = std::env::var_os(ENV).map(PathBuf::from) else {
            return;
        };
        let root = root.canonicalize().unwrap();
        let temp = std::env::temp_dir().canonicalize().unwrap();
        assert!(root.starts_with(&temp) && root != temp);
        assert!(root
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("cutex-arc-"));
        assert!(root.join(".archive-fixture").is_file());
        let stage = match std::env::var("CUTEX_ARCHIVE_CRASH_STAGE").unwrap().as_str() {
            "stage" => "stage",
            "published" => "published",
            "record" => "record",
            _ => panic!("invalid checkpoint"),
        };
        CHECKPOINT.with(|slot| slot.set(Some(stage)));
        drain(&root.join("home")).unwrap();
        panic!("worker did not reach checkpoint: {stage}");
    }

    #[test]
    fn archive_crash_can_resume_before_or_after_record_switch() {
        for stage in ["stage", "published", "record"] {
            let fixture = Fixture::new();
            let (job, original) = fixture.prepare();
            let home = fixture.0.join("home");
            let initial = fs::read(&original).unwrap();
            let child = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "management::v2::archive_jobs::tests::archive_crash_child",
                    "--nocapture",
                ])
                .env(ENV, &fixture.0)
                .env("CUTEX_ARCHIVE_CRASH_STAGE", stage)
                .output()
                .unwrap();
            assert_eq!(
                child.status.code(),
                Some(86),
                "{}",
                String::from_utf8_lossy(&child.stdout)
            );
            assert_eq!(fs::read(&original).unwrap(), initial);
            assert_eq!(
                records::record(&home, SESSION).unwrap().is_some(),
                stage == "record"
            );
            drain(&home).unwrap();
            let after = load_job(&home, job.id).unwrap();
            assert_eq!(
                after.items[0].result.as_deref(),
                Some("moved"),
                "{:?}",
                after.items[0].error
            );
            assert!(!original.exists());
            assert!(!job
                .location
                .path
                .join(records::archive_path(job.id, SESSION, ".staging"))
                .exists());
            assert!(!queue_path(&home, job.id).exists());

            let row = load_agent(&home, SESSION).unwrap();
            let reader = fixture.0.join("reader");
            assert!(records::stage_reader_at(&home, &row, &reader).unwrap());
            assert_eq!(
                fs::read(reader.join(&job.items[0].relative_path)).unwrap(),
                initial
            );
            let stored = records::record(&home, SESSION).unwrap().unwrap();
            let archive = stored.location.path.join(stored.destination());
            let recovery_dir = fixture.0.join("delete-recovery");
            fs::create_dir(&recovery_dir).unwrap();
            let recovery = records::prepare_delete_recovery_at(&home, &row, &recovery_dir).unwrap();
            assert!(recovery.saved());
            assert_eq!(
                fs::read(
                    recovery_dir
                        .join("archive-history")
                        .join(&job.items[0].relative_path)
                )
                .unwrap(),
                initial
            );
            let saved: Record = records::read(&recovery_dir.join("archive-history/location.json"))
                .unwrap()
                .unwrap();
            assert_eq!(saved.manifest_hash, stored.manifest_hash);
            assert_eq!(saved.location, stored.location);
            drop(recovery);

            let missing = fixture.0.join("unmounted-fixture");
            fs::rename(&job.location.path, &missing).unwrap();
            assert!(records::restore_at(&home, &row)
                .unwrap_err()
                .to_string()
                .contains("archive location unavailable"));
            assert!(!original.exists());
            fs::rename(&missing, &job.location.path).unwrap();
            records::restore_at(&home, &row).unwrap();
            assert_eq!(fs::read(&original).unwrap(), initial);
            assert!(!archive.exists());
            records::restore_at(&home, &row).unwrap();
        }
    }
}

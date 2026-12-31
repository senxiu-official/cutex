//! Explicit, preview-bound owner cleanup. A worker resumes only durable,
//! already-consented runs; it never invents periodic cleanup or statistics work.
use super::{storage_cleanup_fs as files, storage_cleanup_state as state};
use super::storage_cleanup_homes::categories;
use anyhow::Context;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::HashSet,
    fs::OpenOptions,
    path::{Path, PathBuf},
    time::{Duration, Instant, SystemTime},
};

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PreviewRequest {
    action: String,
    items: Option<Vec<String>>,
    older_than_days: Option<u32>,
    cursor: Option<String>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ExecuteRequest {
    request_id: String,
    preview_id: String,
    items: Option<Vec<String>>,
    confirmed: bool,
    confirm_text: Option<String>,
}

pub(super) struct Candidate {
    pub stock_owner: Option<(String, u64)>,
    pub relative: PathBuf,
    pub eligible: bool,
    pub code: String,
    pub reason: String,
}

pub(super) fn is_path(path: &str) -> bool {
    path == "/v2/storage/cleanups" || path.starts_with("/v2/storage/cleanups/")
}

pub(super) fn handle(
    stream: &mut std::net::TcpStream,
    request: &crate::http::server::SimpleHttpRequest,
) -> anyhow::Result<()> {
    use crate::http::server::write_json_response;
    let path = request.path.split('?').next().unwrap_or(&request.path);
    if request.method != "GET" && !super::storage_cleanup_access::cleanup_allowed() {
        return super::server::write_v2_error(
            stream,
            403,
            "Forbidden",
            "storage_cleanup_desktop_only",
            "storage cleanup requires the owner's local or SSH desktop credential",
            false,
            json!({}),
        );
    }
    let home = crate::config::paths::config_dir()?;
    let _storage_guard = files::pin_storage(&home)?;
    let result = (|| -> anyhow::Result<(u16, Value)> {
        match (request.method.as_str(), path) {
            ("GET", "/v2/storage/cleanups") => Ok((
                200,
                json!({"items":state::history(&home,false)?.into_iter().map(public_run).collect::<Vec<_>>()}),
            )),
            ("GET", path) if path.starts_with("/v2/storage/cleanups/") => {
                let id = path.trim_start_matches("/v2/storage/cleanups/");
                uuid(id)?;
                Ok((
                    200,
                    public_run(state::run(&home, id)?.context("cleanup run not found")?),
                ))
            }
            ("POST", "/v2/storage/cleanups/preview") => Ok((
                200,
                preview(
                    &home,
                    serde_json::from_slice(&request.body)?,
                    serde_json::to_value(
                        super::storage_cleanup_access::cleanup_actor()
                            .context("desktop credential required")?,
                    )?,
                )?,
            )),
            ("POST", "/v2/storage/cleanups") => Ok((
                202,
                execute(
                    &home,
                    serde_json::from_slice(&request.body)?,
                    serde_json::to_value(
                        super::storage_cleanup_access::cleanup_actor()
                            .context("desktop credential required")?,
                    )?,
                )?,
            )),
            _ => anyhow::bail!("cleanup route not found"),
        }
    })();
    match result {
        Ok((status, value)) => write_json_response(
            stream,
            status,
            if status == 202 { "Accepted" } else { "OK" },
            &value,
        ),
        Err(error) => {
            let message = error.to_string();
            let (status, code, reason) = if message.contains("not found") {
                (404, "not_found", "Not Found")
            } else if message.contains("expired")
                || message.contains("already used")
                || message.contains("different desktop")
                || message.contains("preview missing")
            {
                (409, "cleanup_preview_changed", "Conflict")
            } else if error.downcast_ref::<rusqlite::Error>().is_some()
                || error.downcast_ref::<std::io::Error>().is_some()
            {
                (503, "storage_cleanup_unavailable", "Service Unavailable")
            } else {
                (400, "invalid_request", "Bad Request")
            };
            super::server::write_v2_error(stream, status, reason, code, &message, false, json!({}))
        }
    }
}

fn uuid(value: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        uuid::Uuid::parse_str(value)?.to_string() == value,
        "canonical UUID required"
    );
    Ok(())
}
fn days(request: &PreviewRequest) -> anyhow::Result<u32> {
    let value = request
        .older_than_days
        .unwrap_or(match request.action.as_str() {
            "orphan-homes" => 7,
            "old-backups" => 14,
            _ => 30,
        });
    anyhow::ensure!(
        match request.action.as_str() {
            "orphan-homes" => value == 7,
            "old-backups" => value == 14,
            "history-reverts" => matches!(value, 14 | 30 | 90),
            "native-cache" => request.older_than_days.is_none(),
            "old-logs" => [7, 30, 90].contains(&value),
            "retired-homes" | "vacuum" | "stock-tmp" => request.older_than_days.is_none(),
            _ => false,
        },
        "invalid action or retention window"
    );
    Ok(value)
}

fn candidates(
    home: &Path,
    request: &PreviewRequest,
    now: SystemTime,
    deadline: Option<Instant>,
) -> anyhow::Result<(Vec<Candidate>, Option<&'static str>)> {
    let days = days(request)?;
    match request.action.as_str() {
        "orphan-homes" | "retired-homes" => Ok((
            super::storage_cleanup_homes::candidates(home, &request.action, now)?,
            None,
        )),
        "old-backups" | "old-logs" => {
            let store = crate::session::store::load_cutex_session_store_from_path(
                &home.join("cutex-sessions.json"),
            )?;
            let mut protected = Vec::new();
            for record in store.sessions.values() {
                if let Some(binding) = &record.app_server_runtime {
                    protected.push(PathBuf::from(&binding.diagnostic_journal_path));
                }
            }
            if store.sessions.values().any(|record| {
                crate::session::archive::record_has_runtime_claim(record)
                    || record.pending_launch_id.is_some()
            }) {
                protected.push(home.join("runtime/diagnostics"));
            }
            let discovered = super::storage_cleanup_catalog::candidates_with_deadline(
                home,
                &request.action,
                days,
                now,
                crate::build_info::RELEASE,
                &protected,
                deadline,
            )?;
            Ok((
                discovered
                    .items
                    .into_iter()
                    .map(|c| Candidate {
                        stock_owner: None,
                        relative: c.relative,
                        eligible: c.eligible,
                        code: c.code,
                        reason: c.reason,
                    })
                    .collect(),
                discovered.partial_reason,
            ))
        }
        "vacuum" => {
            let store = crate::session::store::load_cutex_session_store_from_path(
                &home.join("cutex-sessions.json"),
            )?;
            let idle = store.sessions.values().all(|record| {
                !crate::session::archive::record_has_runtime_claim(record)
                    && record.pending_launch_id.is_none()
            });
            Ok((
                super::storage_cleanup_vacuum::DATABASES
                    .iter()
                    .filter(|(_, path)| home.join(path).is_file())
                    .map(|(_, path)| Candidate {
                        stock_owner: None,
                        relative: PathBuf::from(path),
                        eligible: idle,
                        code: if idle { "compactable" } else { "database_busy" }.into(),
                        reason: if idle {
                            "Manual SQLite compaction; database must be idle"
                        } else {
                            "Managed runtime or launch is present; stop runtimes before compacting"
                        }
                        .into(),
                    })
                    .collect(),
                None,
            ))
        }
        _ => anyhow::bail!("unknown cleanup action"),
    }
}

fn sqlite_snapshot(home: &Path, relative: &Path) -> anyhow::Result<Value> {
    let mut snapshot = serde_json::Map::new();
    for suffix in ["", "-wal", "-shm", "-journal"] {
        let path = PathBuf::from(format!("{}{suffix}", relative.display()));
        match files::fingerprint(home, &path) {
            Ok(value) => {
                anyhow::ensure!(value.is_regular_file(), "SQLite file or sidecar is linked");
                snapshot.insert(suffix.into(), serde_json::to_value(value)?);
            }
            Err(error)
                if !suffix.is_empty()
                    && error
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) =>
            {
                snapshot.insert(suffix.into(), Value::Null);
            }
            Err(error) => return Err(error),
        }
    }
    Ok(Value::Object(snapshot))
}

pub(super) fn preview(home: &Path, body: Value, actor: Value) -> anyhow::Result<Value> {
    preview_with_limits(home, body, actor, Duration::from_secs(5), 10_000)
}
/// Items of temporary data per response. Later items are reached by cursor.
const STOCK_TEMP_PAGE: usize = 800;
/// The first removable directory of a response gets this long from when it is
/// reached. It is always listed, so a continued preview moves past it.
const SINGLE_ITEM_BUDGET: Duration = Duration::from_secs(20);

pub(super) fn preview_with_limits(
    home: &Path,
    body: Value,
    actor: Value,
    budget: Duration,
    item_limit: usize,
) -> anyhow::Result<Value> {
    let started = Instant::now();
    let canonical = home.canonicalize()?;
    let home = canonical.as_path();
    let _storage_guard = files::pin_storage(home)?;
    let mut body = body;
    let request: PreviewRequest = serde_json::from_value(body.clone())?;
    // The saved request is only used to run the selected items. Earlier
    // releases reject fields they do not know.
    if let Some(fields) = body.as_object_mut() {
        fields.remove("cursor");
    }
    let stock_temp = request.action == "stock-tmp";
    let category = categories::categorized(&request.action);
    let paged = category || stock_temp;
    anyhow::ensure!(request.cursor.as_ref().is_none_or(|s| !s.is_empty() && s.len() <= 1024 && !s.chars().any(char::is_control)), "invalid cleanup cursor");
    anyhow::ensure!(
        request.cursor.is_none() || (paged && request.items.is_none()),
        "cleanup cursor requires a paged category without selected paths"
    );
    anyhow::ensure!(
        request
            .items
            .as_ref()
            .is_none_or(|items| !items.is_empty() && items.len() <= 10_000),
        "preview selection must contain 1 to 10000 paths"
    );
    days(&request)?;
    let requested_paths = request
        .items
        .as_ref()
        .map(|paths| paths.iter().map(String::as_str).collect::<HashSet<_>>());
    anyhow::ensure!(
        requested_paths
            .as_ref()
            .is_none_or(|paths| Some(paths.len()) == request.items.as_ref().map(Vec::len)),
        "duplicate paths"
    );
    let mut deadline = (paged || request.action == "old-logs").then_some(started + budget);
    let now = chrono::Utc::now();
    let mut items = Vec::new();
    let mut freeable_bytes = 0u64;
    let mut next_cursor = None;
    let mut positions = Vec::new();
    let mut details = Vec::new();
    let (discovered, mut partial_reason) = if category {
        let listing = categories::listing(home,&request.action,days(&request)?,request.cursor.as_deref())?;
        // The shared reference inventory may already have used the budget
        // on a host with many homes. Give each page time to measure data.
        deadline = Some(Instant::now() + budget);
        let (items, info): (Vec<_>, Vec<_>) = listing.into_iter().unzip();
        details=info;
        positions=items.iter().map(|c|c.relative.to_string_lossy().replace('\\',"/")).collect();
        (items,None)
    } else if stock_temp {
        // Leave half of the time for measuring what was found.
        let listing = super::stock_temp::candidates(
            home,
            request.cursor.as_deref(),
            started + budget / 2,
            // Selected paths have no next page, so look through all of them.
            if request.items.is_some() { usize::MAX } else { item_limit.min(STOCK_TEMP_PAGE) },
        )?;
        let (items, found): (Vec<_>, Vec<_>) = listing.items.into_iter().unzip();
        positions = found;
        let (reason, cursor) = listing.partial.unzip();
        next_cursor = cursor;
        (items, reason)
    } else {
        candidates(home, &request, now.into(), deadline)?
    };
    let mut inspector = if deadline.is_some() {
        Some(files::PreviewInspector::new(home)?)
    } else {
        None
    };
    let mut selected = HashSet::new();
    for (index, candidate) in discovered.into_iter().enumerate() {
        let path = candidate.relative.to_string_lossy().replace('\\', "/");
        if requested_paths
            .as_ref()
            .is_some_and(|paths| !paths.contains(path.as_str()))
        {
            continue;
        }
        // Data that cannot be removed is listed without its size once the
        // time is used up. Removable data needs a complete fingerprint.
        let first = items.is_empty();
        let deadline = deadline.map(|end| {
            if paged && candidate.eligible && first { end.max(Instant::now() + SINGLE_ITEM_BUDGET) } else { end }
        });
        let unmeasured = paged && !candidate.eligible;
        if category && items.len() >= item_limit.clamp(1, STOCK_TEMP_PAGE) {
            partial_reason = Some("item_limit");
            next_cursor = index.checked_sub(1).map(|last| positions[last].clone());
            break;
        }
        if !unmeasured && deadline.is_some_and(|end| Instant::now() >= end) {
            partial_reason = Some("time_budget");
            if paged {
                next_cursor = index.checked_sub(1).map(|last| positions[last].clone());
            }
            break;
        }
        if !paged && deadline.is_some() && items.len() >= item_limit {
            partial_reason = Some("item_limit");
            break;
        }
        selected.insert(path.clone());
        let external = if request.action == "stock-tmp" {
            super::stock_temp::external_shell(home,&candidate.relative)
        } else { Ok(None) };
        let snapshot = match &external {
            Ok(Some(shell)) => files::PreviewInspector::new(&shell.root.path)
                .and_then(|mut inspector|inspector.fingerprint(&shell.relative,deadline.expect("stock temp deadline"))),
            Ok(None) => if let (Some(inspector), Some(end)) = (&mut inspector, deadline) {
                inspector.fingerprint(&candidate.relative, end)
            } else {
                files::fingerprint(home, &candidate.relative)
            },
            Err(error) => Err(anyhow::anyhow!(error.to_string())),
        };
        let late = snapshot
            .as_ref()
            .err()
            .is_some_and(|e| e.is::<files::PreviewDeadline>());
        if late && !unmeasured && !(paged && first) {
            partial_reason = Some("time_budget");
            if paged {
                next_cursor = index.checked_sub(1).map(|last| positions[last].clone());
            }
            break;
        }
        let (mut snapshot, mut eligible, mut reason, mut code) = match snapshot {
            Ok(snapshot) => (
                Some(snapshot),
                candidate.eligible,
                candidate.reason,
                candidate.code,
            ),
            Err(_) if !candidate.eligible && external.is_err() => (None,false,candidate.reason,candidate.code),
            Err(_) if late && unmeasured => (
                None,
                false,
                format!("{}; size not measured", candidate.reason),
                candidate.code,
            ),
            Err(error) => (
                None,
                false,
                format!("Cannot safely inspect this path: {error}"),
                "unreadable".into(),
            ),
        };
        if let Some(snapshot) = &snapshot {
            if eligible && paged && !categories::allowed_payload(&request.action, &candidate.relative, snapshot) {
                eligible=false;
                code="protected_content".into();
                reason="Protected content or unexpected backup layout; the item is retained".into();
            }
            if code != "manual_required"
                && matches!(
                    request.action.as_str(),
                    "orphan-homes" | "old-backups" | "old-logs" | "history-reverts"
                )
            {
                let now_ns = SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)?
                    .as_nanos();
                let age_days = if request.action == "old-logs"
                    && super::storage_cleanup_catalog::is_release_log(&candidate.relative)
                {
                    1
                } else {
                    days(&request)?
                };
                let required = u128::from(age_days) * 86_400 * 1_000_000_000;
                if now_ns.saturating_sub(snapshot.mtime_ns) <= required {
                    eligible = false;
                    code = "recent".into();
                    reason =
                        "A file or directory in this item was modified inside the retention window"
                            .into();
                }
            }
        }
        let bytes = snapshot.as_ref().map_or(0, |s| s.bytes);
        let reclaimable = if eligible && request.action == "vacuum" {
            match super::storage_cleanup_vacuum::reclaimable(home, &candidate.relative) {
                Ok(bytes) => bytes,
                Err(error) => {
                    eligible = false;
                    code = "database_busy".into();
                    reason = format!("Cannot inspect idle database: {error}");
                    0
                }
            }
        } else if eligible {
            bytes
        } else {
            0
        };
        // The short SQLite availability probe can update SHM bookkeeping;
        // capture all preview preconditions after it, not across it.
        if request.action == "vacuum" {
            match files::fingerprint(home, &candidate.relative) {
                Ok(value) => snapshot = Some(value),
                Err(error) => {
                    eligible = false;
                    code = "database_busy".into();
                    reason = format!("Database changed during probe: {error}");
                    snapshot = None;
                }
            }
        }
        let bytes = snapshot.as_ref().map_or(0, |s| s.bytes);
        let count = snapshot.as_ref().map_or(0, |s| s.files);
        let mtime = snapshot
            .as_ref()
            .and_then(|s| i64::try_from(s.mtime_ns / 1_000_000).ok())
            .and_then(chrono::DateTime::from_timestamp_millis)
            .map(|time| time.to_rfc3339());
        let sidecars = if request.action == "vacuum" {
            match sqlite_snapshot(home, &candidate.relative) {
                Ok(value) => value,
                Err(error) => {
                    eligible = false;
                    code = "database_busy".into();
                    reason = format!("Cannot inspect SQLite files: {error}");
                    Value::Null
                }
            }
        } else {
            Value::Null
        };
        if eligible {
            freeable_bytes = freeable_bytes.saturating_add(reclaimable);
        }
        let mut item = json!({"id":uuid::Uuid::new_v4().to_string(),"path":path,"bytes":bytes,"files":count,"mtime":mtime,"eligible":eligible,"reason":reason,"code":code,"fingerprint":snapshot,"sidecars":sidecars});
        if request.action == "stock-tmp" {
            if let Some(id) = super::stock_temp::external_label_root(&candidate.relative) {
                item["rootId"] = json!(id);
            }
            if let Ok(Some(shell)) = &external {
                item["externalRootIdentity"] = json!(shell.root.identity);
                item["absolutePath"] = json!(super::storage_directories::strip(&shell.root.path.join(&shell.relative)));
            }
            if let Some((session, generation)) = candidate.stock_owner {
                item["sessionId"] = json!(session);
                item["generation"] = json!(generation);
            }
            if !eligible {
                item["blockingReason"] = item["code"].clone();
            }
        }
        if category {
            if let Some(fields)=details[index].as_object(){
                item.as_object_mut().unwrap().extend(fields.clone());
            }
            item["categoryEvidence"]=details[index].clone();
        }
        items.push(item);
    }
    if let Some(requested) = &request.items {
        anyhow::ensure!(
            partial_reason.is_some() || requested.iter().all(|path| selected.contains(path)),
            "unknown cleanup path"
        );
    }
    let mut value = json!({"previewId":uuid::Uuid::new_v4().to_string(),"expiresAt":(now+chrono::Duration::minutes(10)).to_rfc3339(),"action":request.action,"risk":if matches!(request.action.as_str(),"orphan-homes"|"retired-homes"|"old-backups"|"stock-tmp"|"native-cache"|"history-reverts"){"high"}else{"medium"},"freeableBytes":freeable_bytes,"inspectedItems":items.len(),"elapsedMs":started.elapsed().as_millis() as u64,"complete":partial_reason.is_none()&&request.cursor.is_none(),"items":items,"actor":actor,"request":body});
    if let Some(reason) = partial_reason {
        value["partialReason"] = json!(reason);
    }
    if let Some(cursor) = next_cursor.filter(|_| request.items.is_none()) {
        value["moreEligible"] = json!(category || super::stock_temp::more_eligible(&cursor));
        value["nextCursor"] = json!(cursor);
    }
    if request.action == "native-cache" {
        value["configIssueCounts"] = categories::config_issue_counts(&items);
    }
    state::save_preview(
        home,
        &value,
        (now + chrono::Duration::minutes(10)).timestamp(),
    )?;
    if let Some(counts) = value.get("configIssueCounts") {
        eprintln!("native-cache preview config issue counts: {counts}");
    }
    Ok(public_preview(value))
}

fn public_preview(mut value: Value) -> Value {
    if let Some(object) = value.as_object_mut() {
        object.remove("actor");
        object.remove("request");
    }
    if let Some(items) = value["items"].as_array_mut() {
        for item in items {
            item.as_object_mut().unwrap().remove("categoryEvidence");
            item.as_object_mut().unwrap().remove("fingerprint");
            item.as_object_mut().unwrap().remove("sidecars");
            item.as_object_mut().unwrap().remove("externalRootIdentity");
        }
    }
    value
}
pub(super) fn public_run(mut value: Value) -> Value {
    for key in ["request", "previewRequest", "attempt"] {
        value.as_object_mut().unwrap().remove(key);
    }
    if let Some(items) = value["items"].as_array_mut() {
        for item in items {
            for key in [
                "fingerprint",
                "sidecars",
                "eligible",
                "bytes",
                "files",
                "mtime",
                "retryPhase",
                "externalRootIdentity",
                "stockOccurrenceIdentity",
                "categoryEvidence",
                "cleanupSession",
            ] {
                item.as_object_mut().unwrap().remove(key);
            }
        }
    }
    value
}

pub(super) fn execute(home: &Path, body: Value, actor: Value) -> anyhow::Result<Value> {
    let canonical = home.canonicalize()?;
    let home = canonical.as_path();
    let _storage_guard = files::pin_storage(home)?;
    let request: ExecuteRequest = serde_json::from_value(body.clone())?;
    uuid(&request.request_id)?;
    uuid(&request.preview_id)?;
    anyhow::ensure!(request.confirmed, "confirmation required");
    // Serialize consent consumption across processes independently of the worker.
    let lock = operation_lock(home, "consent.lock")?;
    fs2::FileExt::lock_exclusive(&lock)?;
    if let Some(previous) = state::by_request(home, &request.request_id)? {
        anyhow::ensure!(
            previous["request"] == body && previous["actor"] == actor,
            "requestId already used for a different cleanup"
        );
        if previous["state"] == "running"
            || previous["items"]
                .as_array()
                .is_some_and(|items| items.iter().any(retryable_item))
        {
            spawn_resume(home)?;
        }
        return Ok(public_run(previous));
    }
    anyhow::ensure!(
        state::by_preview(home, &request.preview_id)?.is_none(),
        "preview already used for a cleanup"
    );
    let preview = state::preview(home, &request.preview_id)?.context("cleanup preview missing")?;
    anyhow::ensure!(
        preview["actor"] == actor,
        "preview belongs to a different desktop credential"
    );
    let expires = chrono::DateTime::parse_from_rfc3339(
        preview["expiresAt"].as_str().context("preview expiry")?,
    )?;
    anyhow::ensure!(chrono::Utc::now() < expires, "cleanup preview expired");
    anyhow::ensure!(
        preview["risk"] != "high" || request.confirm_text.as_deref() == Some("删除"),
        "type 删除 to confirm this cleanup"
    );
    let mut items = preview["items"]
        .as_array()
        .context("preview items")?
        .clone();
    let category = preview["action"].as_str().is_some_and(categories::categorized);
    let manual = category || preview["action"] == "stock-tmp";
    anyhow::ensure!(!manual || request.items.is_some(), "select cleanup items explicitly");
    if let Some(selected) = &request.items {
        anyhow::ensure!(
            !selected.is_empty() && selected.iter().collect::<HashSet<_>>().len() == selected.len(),
            "empty or duplicate item selection"
        );
        anyhow::ensure!(
            selected
                .iter()
                .all(|id| items.iter().any(|item| item["id"] == *id)),
            "unknown preview item"
        );
        items.retain(|item| selected.iter().any(|id| item["id"] == *id));
    } else {
        items.retain(|item| !item["path"].as_str().is_some_and(|path| {
            super::storage_cleanup_catalog::session_delete_recovery(Path::new(path))
        }));
    }
    anyhow::ensure!(!items.is_empty(), "cleanup preview has no items");
    for item in &mut items {
        if manual {
            anyhow::ensure!(item["eligible"]==true && item["sessionId"].as_str().is_some_and(|s|!s.is_empty()),"selected item is not eligible");
            item["cleanupSession"]=item["sessionId"].clone();
        }
        let fields = item.as_object_mut().context("cleanup preview item")?;
        for key in ["sessionId", "generation", "blockingReason","agentName","revertId","beforeTurnId","removedTurns","revertedAt"] {
            fields.remove(key);
        }
        item["state"] = json!(if item["eligible"] == true {
            "queued"
        } else {
            "skipped"
        });
        item["outcome"] = if item["eligible"] == true {
            Value::Null
        } else {
            json!("skipped")
        };
        item["freedBytes"] = json!(0);
        item["operation"] = preview["action"].clone();
    }
    let run = json!({"runId":uuid::Uuid::new_v4().to_string(),"requestId":request.request_id,"previewId":request.preview_id,"action":preview["action"],"state":"running","createdAt":chrono::Utc::now().to_rfc3339(),"finishedAt":null,"freedBytes":0,"actor":actor,"items":items,"request":body,"previewRequest":preview["request"]});
    state::begin(home, &run)?;
    publish(&run);
    spawn_resume(home)?;
    Ok(public_run(run))
}

/// Enqueue only the home bound to the just-completed session deletion.
/// A single bounded worker keeps fingerprinting off the session mutation lane.
/// Any failure leaves the ordinary manual cleanup path available.
pub fn queue_deleted_home(directory: &Path, session: &str, native: &str) {
    use std::sync::{mpsc, OnceLock};
    static QUEUE: OnceLock<mpsc::SyncSender<(PathBuf, String)>> = OnceLock::new();
    if !uuid::Uuid::parse_str(native).is_ok_and(|id| id.to_string() == native)
        || session != format!("cutex.{native}")
    {
        return;
    }
    let queue = QUEUE.get_or_init(|| {
        let (send, receive) = mpsc::sync_channel::<(PathBuf, String)>(256);
        let _ = std::thread::Builder::new().name("cutex-deleted-home".into()).spawn(move || {
            for (directory, id) in receive {
                let result = std::panic::catch_unwind(|| schedule_deleted_home(&directory, &id));
                if !matches!(result, Ok(Ok(()))) {
                    eprintln!("native home cleanup deferred for {id}: {result:?}");
                }
            }
        });
        send
    });
    if queue.try_send((directory.to_owned(), native.to_owned())).is_err() {
        eprintln!("native home cleanup deferred for {native}: worker busy");
    }
}

fn schedule_deleted_home(directory: &Path, id: &str) -> anyhow::Result<()> {
    let home = directory.ancestors().nth(3).context("missing home")?.canonicalize()?;
    let deletion = Path::new("runtime/session-deletes").join(directory.file_name().context("receipt name")?);
    anyhow::ensure!(super::storage_cleanup_catalog::session_delete_recovery(&deletion)
        && directory.canonicalize()? == home.join(&deletion)
        && deletion.to_string_lossy().ends_with(&format!("Z-cutex.{id}")), "unexpected deletion directory");
    let path = format!("runtime/light/agents/{id}");
    let relative = Path::new(&path);
    if !home.join(relative).try_exists()? {
        return Ok(());
    }
    let fingerprint = files::fingerprint(&home, relative)?;
    if fingerprint.has_unbacked_content() {
        return Ok(());
    }
    // The internal operation is never accepted by public preview. process_item
    // verifies receipt, adoption, ownership and runtime evidence before rename.
    let uuid = || uuid::Uuid::new_v4().to_string();
    let run = json!({
        "runId":uuid(), "requestId":uuid(), "previewId":uuid(), "action":"orphan-homes",
        "state":"running", "createdAt":chrono::Utc::now().to_rfc3339(), "freedBytes":0,
        "actor":{"principal":"system","clientName":"session-delete","deviceId":null},
        "previewRequest":{"action":"deleted-home"},
        "items":[{"id":uuid(),"path":path,"operation":"orphan-homes","eligible":true,
            "bytes":fingerprint.bytes,"files":fingerprint.files,"fingerprint":fingerprint,
            "state":"queued","outcome":null,"freedBytes":0,"reason":null}]
    });
    state::begin(&home, &run)?;
    // Already on the serialized background queue. Drain here instead of
    // spawning a thread per deleted session during batch removal.
    resume_or_record_pause(&home);
    Ok(())
}

fn operation_lock(home: &Path, name: &str) -> anyhow::Result<std::fs::File> {
    std::fs::create_dir_all(home.join("runtime/storage"))?;
    Ok(OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(home.join("runtime/storage").join(name))?)
}

/// Called once at server startup and after each accepted run. Waiting workers
/// drain durable running receipts, so neither restart nor a wakeup race loses work.
pub fn spawn_resume(home: &Path) -> anyhow::Result<()> {
    let home = home.canonicalize()?;
    std::thread::Builder::new()
        .name("cutex-storage-cleanup".into())
        .spawn(move || resume_or_record_pause(&home))?;
    Ok(())
}

fn resume_or_record_pause(home: &Path) {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| resume(home)))
        .unwrap_or_else(|_| {
            Err(anyhow::anyhow!(
                "cleanup worker panicked; durable receipts retained"
            ))
        });
    if let Err(error) = result {
        eprintln!("storage cleanup paused; durable receipts retained: {error:#}");
        if let Ok(runs) = state::record_pause(home, &format!("{error:#}")) {
            for run in runs {
                publish(&run);
            }
        }
    }
}


pub fn resume_default() -> anyhow::Result<()> {
    let home = crate::config::paths::config_dir()?;
    if home.join("runtime/storage/storage.sqlite3").is_file() {
        spawn_resume(&home)?;
    }
    Ok(())
}

fn resume(home: &Path) -> anyhow::Result<()> {
    let canonical = home.canonicalize()?;
    let home = canonical.as_path();
    let _storage_guard = files::pin_storage(home)?;
    let lock = operation_lock(home, "worker.lock")?;
    fs2::FileExt::lock_exclusive(&lock)?;
    state::flush_audit(home)?;
    if let Err(error) = super::stock_temp::drain(home) {
        eprintln!("stock temp recovery paused; durable evidence retained: {error}");
    }
    for mut run in state::history(home, true)? {
        run.as_object_mut()
            .context("cleanup receipt is not an object")?
            .remove("error");
        if run["state"] == "failed" {
            let next = run["attempt"]
                .as_u64()
                .unwrap_or(1)
                .checked_add(1)
                .context("cleanup attempt overflow")?;
            run["attempt"] = json!(next);
            run["state"] = json!("running");
            run["finishedAt"] = Value::Null;
            if let Some(items) = run["items"].as_array_mut() {
                for item in items {
                    if retryable_item(item) {
                        item["state"] = json!("deleting");
                        item["outcome"] = Value::Null;
                        item["reason"] = Value::Null;
                    }
                }
            }
            state::start_attempt(home, &run)?;
            publish(&run);
        }
        for index in 0..run["items"].as_array().context("run items")?.len() {
            if retryable_item(&run["items"][index]) {
                run["items"][index]["state"] = json!("deleting");
                run["items"][index]["outcome"] = Value::Null;
            }
            if matches!(
                run["items"][index]["state"].as_str(),
                Some("deleted" | "vacuumed" | "skipped" | "failed")
            ) {
                continue;
            }
            let outcome = process_item(home, &mut run, index);
            if let Err(error) = outcome {
                run["items"][index]["state"] = json!("failed");
                run["items"][index]["outcome"] = json!("failed");
                run["items"][index]["reason"] = json!(format!("{error:#}"));
                state::save_run(home, &run, false)?;
            }
            publish(&run);
        }
        run["freedBytes"] = json!(run["items"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|item| item["freedBytes"].as_u64())
            .sum::<u64>());
        run["state"] = json!(if run["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|i| i["state"] == "failed")
        {
            "failed"
        } else {
            "completed"
        });
        run["finishedAt"] = json!(chrono::Utc::now().to_rfc3339());
        state::save_run(home, &run, true)?;
        publish(&run);
        refresh_affected(home, &run)?;
    }
    Ok(())
}

fn changed(run: &mut Value, index: usize, reason: &str) {
    run["items"][index]["state"] = json!("skipped");
    run["items"][index]["outcome"] = json!("skipped");
    run["items"][index]["code"] = json!("changed");
    run["items"][index]["reason"] = json!(format!("changed: {reason}"));
    run["items"][index]["freedBytes"] = json!(0);
    remove_internal(&mut run["items"][index], "retryPhase");
}
fn cleanup_deferred(run: &mut Value, index: usize, error: &anyhow::Error) {
    move_changed(run, index, &format!("lifecycle state busy or changed: {error}"), None);
    if let Some(fence) = error.downcast_ref::<crate::session::lifecycle_gate::AdapterFence>() {
        run["items"][index]["code"] = json!(fence.code());
    }
}
fn retryable_item(item: &Value) -> bool {
    item["state"] == "failed" && item["retryPhase"] == "deleting"
}

#[cfg(test)]
thread_local! {static DELETION_RACE:std::cell::RefCell<Option<Box<dyn FnOnce(&Path)>>> = std::cell::RefCell::new(None);}
#[cfg(test)]
thread_local! {static BEFORE_DELETE:std::cell::RefCell<Option<Box<dyn FnMut(&Path,&Path)->anyhow::Result<()>>>> = std::cell::RefCell::new(None);}
#[cfg(test)]
fn before_delete_hook(home: &Path, trash: &Path) -> anyhow::Result<()> {
    BEFORE_DELETE.with(|hook| {
        if let Some(callback) = hook.borrow_mut().as_mut() {
            callback(home, trash)
        } else {
            Ok(())
        }
    })
}

const LOCK_CHECK_BUDGET: std::time::Duration = std::time::Duration::from_millis(50);

struct SessionEvidence {
    stamps: Vec<(PathBuf, Option<crate::platform::file_stamp::FileStamp>)>,
    idle: bool,
    protected: Vec<PathBuf>,
}
impl SessionEvidence {
    fn stamps(
        home: &Path,
    ) -> anyhow::Result<Vec<(PathBuf, Option<crate::platform::file_stamp::FileStamp>)>> {
        let mut result = Vec::new();
        for name in [
            "cutex-sessions.lock",
            "cutex-sessions.json",
            "cutex-sessions.sqlite3",
            "cutex-sessions.sqlite3-wal",
            "cutex-sessions.sqlite3-shm",
            "cutex-sessions.sqlite3-journal",
        ] {
            let path = home.join(name);
            match std::fs::symlink_metadata(&path) {
                Ok(meta) => {
                    anyhow::ensure!(
                        meta.is_file() && !meta.file_type().is_symlink(),
                        "invalid session evidence path"
                    );
                    #[cfg(windows)]
                    {
                        use std::os::windows::fs::MetadataExt;
                        anyhow::ensure!(
                            meta.file_attributes() & 0x400 == 0,
                            "linked session evidence"
                        );
                    }
                    let stamp = crate::platform::file_stamp::FileStamp::of(&path)
                        .context("session evidence changed")?;
                    result.push((path, Some(stamp)));
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    result.push((path, None))
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(result)
    }
    fn prepare(home: &Path) -> anyhow::Result<Self> {
        let before = Self::stamps(home)?;
        let store = crate::session::store::load_cutex_session_store_from_path(
            &home.join("cutex-sessions.json"),
        )?;
        let after = Self::stamps(home)?;
        if before != after {
            return Err(EvidenceChanged.into());
        }
        let idle = store.sessions.values().all(|record| {
            !crate::session::archive::record_has_runtime_claim(record)
                && record.pending_launch_id.is_none()
        });
        let mut protected = Vec::new();
        for record in store.sessions.values() {
            if let Some(binding) = &record.app_server_runtime {
                protected.push(PathBuf::from(&binding.diagnostic_journal_path));
            }
        }
        if !idle {
            protected.push(home.join("runtime/diagnostics"));
        }
        Ok(Self {
            stamps: after,
            idle,
            protected,
        })
    }
    fn unchanged(&self, home: &Path, deadline: std::time::Instant) -> anyhow::Result<bool> {
        if std::time::Instant::now() >= deadline {
            return Ok(false);
        }
        let current = Self::stamps(home)?;
        Ok(std::time::Instant::now() < deadline && current == self.stamps)
    }
}
enum PreparedEligibility {
    Home(super::storage_cleanup_homes::PreparedHomeRecheck),
    Catalog(super::storage_cleanup_catalog::PreparedCatalogRecheck),
    StockTemp(super::stock_temp::ShellTicket),
}
impl PreparedEligibility {
    fn prepare(
        home: &Path,
        request: &PreviewRequest,
        relative: &Path,
        protected: &[PathBuf],
        info: &Value,
    ) -> anyhow::Result<Self> {
        match request.action.as_str() {
            "native-cache" | "history-reverts" => Ok(Self::Home(categories::prepare(
                home, &request.action, relative, days(request)?, info,
            )?)),
            "orphan-homes" | "retired-homes" | "deleted-home" => {
                Ok(Self::Home(super::storage_cleanup_homes::prepare_recheck(
                    home,
                    &request.action,
                    relative,
                    SystemTime::now(),
                )?))
            }
            "stock-tmp" => Ok(Self::StockTemp(super::stock_temp::prepare(home, relative)?)),
            "old-backups" | "old-logs" => Ok(Self::Catalog(
                super::storage_cleanup_catalog::prepare_recheck(
                    home,
                    &request.action,
                    relative,
                    days(request)?,
                    SystemTime::now(),
                    crate::build_info::RELEASE,
                    protected,
                )?,
            )),
            _ => anyhow::bail!("invalid rename action"),
        }
    }
    fn eligible(&self) -> bool {
        match self {
            Self::Home(ticket) => ticket.candidate.eligible,
            Self::Catalog(ticket) => ticket.candidate.eligible,
            Self::StockTemp(_) => true,
        }
    }
    fn unchanged(
        &self,
        home: &Path,
        request: &PreviewRequest,
        relative: &Path,
        deadline: std::time::Instant,
    ) -> anyhow::Result<bool> {
        match self {
            Self::Home(ticket) => super::storage_cleanup_homes::recheck(
                home,
                &request.action,
                relative,
                ticket,
                deadline,
            ),
            Self::Catalog(ticket) => {
                super::storage_cleanup_catalog::recheck_prepared(home, ticket, deadline)
            }
            Self::StockTemp(ticket) => ticket.unchanged(home, relative),
        }
    }
}
fn remove_internal(item: &mut Value, key: &str) {
    if let Some(object) = item.as_object_mut() {
        object.remove(key);
    }
}
fn move_changed(run: &mut Value, index: usize, reason: &str, retained: Option<PathBuf>) {
    changed(run, index, reason);
    if let Some(path) = retained {
        run["items"][index]["retainedPath"] = json!(path.to_string_lossy().replace('\\', "/"));
    } else {
        remove_internal(&mut run["items"][index], "retainedPath");
    }
}

fn with_cleanup_gate<T>(operation: impl FnOnce() -> anyhow::Result<T>) -> anyhow::Result<T> {
    with_cleanup_reservation(false, operation)
}
fn with_cleanup_reservation<T>(try_only: bool, operation: impl FnOnce() -> anyhow::Result<T>) -> anyhow::Result<T> {
    let _gate = if try_only {
        crate::session::lifecycle_gate::try_lock_for_cleanup()?
    } else {
        crate::session::lifecycle_gate::lock()?
    };
    // Catch before the guard is dropped so a cleanup bug cannot poison the
    // shared lifecycle gate used by launches, retirement and restoration.
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(operation))
        .map_err(|_| anyhow::anyhow!("cleanup metadata recheck panicked"))?
}
/// Launches and archive changes share this ordering. Runtime-bound checks
/// and scratch enumeration have already finished; the gate only compares
/// durable session metadata and renames the pinned directory.
pub(super) fn move_stock_scratch(
    home: &Path,
    prepared: files::PreparedRename,
    valid: impl FnOnce() -> anyhow::Result<bool>,
) -> anyhow::Result<bool> {
    let store_lock = crate::session::store::cleanup_lock_file(&home.join("cutex-sessions.json"))?;
    let stamps = SessionEvidence::stamps(home)?;
    if !valid()? {
        return Ok(false);
    }
    with_cleanup_gate(|| {
        fs2::FileExt::try_lock_exclusive(&store_lock)?;
        let deadline = Instant::now() + LOCK_CHECK_BUDGET;
        if SessionEvidence::stamps(home)? != stamps || Instant::now() >= deadline {
            return Ok(false);
        }
        Ok(matches!(files::rename_prepared(prepared, deadline)?, files::MoveOutcome::Moved { .. }))
    })
}

#[derive(Debug)]
struct EvidenceChanged;
impl std::fmt::Display for EvidenceChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("session evidence changed during preparation")
    }
}
impl std::error::Error for EvidenceChanged {}

fn process_item(home: &Path, run: &mut Value, index: usize) -> anyhow::Result<()> {
    if run["previewRequest"]["action"] != "deleted-home" {
        return process_item_once(home, run, index, false);
    }
    // A concurrent deletion can invalidate the session database and receipt
    // directory stamps. Never wait with the lifecycle gate or store lock held.
    for wait in [50, 200, 800] {
        match process_item_once(home, run, index, true) {
            Err(error) if error.is::<EvidenceChanged>() => {
                std::thread::sleep(Duration::from_millis(wait));
            }
            result => return result,
        }
    }
    process_item_once(home, run, index, false)
}

fn process_item_once(home: &Path, run: &mut Value, index: usize, retry: bool) -> anyhow::Result<()> {
    let logical = PathBuf::from(
        run["items"][index]["path"]
            .as_str()
            .context("cleanup path")?,
    );
    let expected: files::Fingerprint =
        serde_json::from_value(run["items"][index]["fingerprint"].clone())?;
    let request: PreviewRequest = serde_json::from_value(run["previewRequest"].clone())?;
    if request.action == "deleted-home" && expected.has_unbacked_content() {
        changed(run, index, "preserved generated images or remaining session history");
        return state::save_run(home, run, false);
    }
    let external = if request.action == "stock-tmp" {
        super::stock_temp::external_shell(home,&logical)?
    } else { None };
    let (root, relative) = if let Some(shell) = &external {
        anyhow::ensure!(
            run["items"][index]["externalRootIdentity"] == json!(shell.root.identity),
            "the external temporary root changed since preview"
        );
        (shell.root.path.as_path(), &shell.relative)
    } else { (home, &logical) };
    let item_state = run["items"][index]["state"]
        .as_str()
        .context("item state")?
        .to_owned();
    let run_id = run["runId"].as_str().context("run ID")?.to_owned();
    let item_id = run["items"][index]["id"]
        .as_str()
        .context("item ID")?
        .to_owned();
    let trash = files::trash_relative(&run_id, &item_id)?;
    let display_path = |relative: PathBuf| if external.is_some() { root.join(relative) } else { relative };

    if request.action == "vacuum" {
        let store_lock =
            crate::session::store::cleanup_lock_file(&home.join("cutex-sessions.json"))?;
        let evidence = SessionEvidence::prepare(home)?;
        if !evidence.idle
            || files::fingerprint(home, &relative).ok().as_ref() != Some(&expected)
            || sqlite_snapshot(home, &relative).ok().as_ref()
                != Some(&run["items"][index]["sidecars"])
        {
            changed(
                run,
                index,
                "database metadata or runtime activity changed since preview",
            );
            return state::save_run(home, run, false);
        }
        let idle = with_cleanup_gate(|| -> anyhow::Result<bool> {
            fs2::FileExt::try_lock_exclusive(&store_lock)?;
            evidence.unchanged(home, std::time::Instant::now() + LOCK_CHECK_BUDGET)
        });
        drop(store_lock);
        if let Err(error) = &idle {
            if error.is::<crate::session::lifecycle_gate::AdapterFence>() {
                cleanup_deferred(run, index, error);
                return state::save_run(home, run, false);
            }
        }
        if !idle.unwrap_or(false) {
            changed(
                run,
                index,
                "session state busy or changed; compaction deferred",
            );
            return state::save_run(home, run, false);
        }
        // The database owns its exclusive maintenance lock; unrelated lifecycle
        // work is free to proceed. Only bounded ephemeral stores are allowed.
        run["items"][index]["state"] = json!("moving");
        state::save_run(home, run, false)?;
        let bytes = super::storage_cleanup_vacuum::compact(home, &relative)?;
        run["items"][index]["state"] = json!("vacuumed");
        run["items"][index]["outcome"] = json!("vacuumed");
        run["items"][index]["freedBytes"] = json!(bytes);
        run["items"][index]["reason"] = Value::Null;
        return state::save_run(home, run, false);
    }

    struct PruneTrashRun<'a>(&'a Path, &'a str);
    impl Drop for PruneTrashRun<'_> {
        fn drop(&mut self) {
            files::prune_empty_trash_run(self.0, self.1);
        }
    }
    let _prune_trash = PruneTrashRun(root, &run_id);

    let prune_occurrence = |item: &Value| {
        if let (Some(parent), Ok(identity)) = (
            relative.parent(),
            serde_json::from_value::<(u64, u64)>(item["stockOccurrenceIdentity"].clone()),
        ) {
            let _ = files::remove_empty_directory(root, parent, identity);
        }
    };
    let trash_exists = match std::fs::symlink_metadata(root.join(&trash)) {
        Ok(_) => true,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => return Err(error.into()),
    };
    if item_state == "deleting" && !trash_exists {
        if request.action == "stock-tmp" {
            prune_occurrence(&run["items"][index]);
        }
        move_changed(
            run,
            index,
            "trash missing; deletion cannot be confirmed and source is preserved",
            None,
        );
        return state::save_run(home, run, false);
    }
    if item_state != "deleting" {
        let outcome = if trash_exists {
            if item_state != "moving" {
                move_changed(run, index, "unexpected existing trash path", Some(display_path(trash)));
                return state::save_run(home, run, false);
            }
            files::verify_renamed(root, relative, &trash, &expected)?
        } else {
            // All discovery, database reads, fingerprints and durable receipt
            // writes happen before the lifecycle/session lock acquisition.
            let store_lock =
                crate::session::store::cleanup_lock_file(&home.join("cutex-sessions.json"))?;
            let evidence = SessionEvidence::prepare(home)?;
            if request.action == "stock-tmp" && run["items"][index]["cleanupSession"].as_str().is_none() {
                move_changed(run, index, "This cleanup predates session binding. Preview the temporary directories again.", None);
                return state::save_run(home, run, false);
            }
            let eligibility =
                PreparedEligibility::prepare(home, &request, &logical, &evidence.protected,
                    &run["items"][index]["categoryEvidence"])?;
            if categories::categorized(&request.action) || request.action == "stock-tmp" {
                let item = &run["items"][index];
                anyhow::ensure!(item["cleanupSession"].as_str().is_some_and(|id| !id.is_empty())
                    && (request.action == "stock-tmp" || item["cleanupSession"] == item["categoryEvidence"]["sessionId"]),
                    "missing cleanup session");
                anyhow::ensure!(categories::allowed_payload(&request.action, &logical, &expected),
                    "protected cleanup payload");
            }
            if !eligibility.eligible() {
                if retry && matches!(&eligibility, PreparedEligibility::Home(ticket)
                    if ticket.candidate.code == "reference_evidence_changed")
                {
                    return Err(EvidenceChanged.into());
                }
                let reason = match &eligibility {
                    PreparedEligibility::Home(ticket) if ticket.candidate.code == "changed" =>
                        ticket.candidate.reason.as_str(),
                    _ => "eligibility or references changed",
                };
                move_changed(run, index, reason, None);
                return state::save_run(home, run, false);
            }
            let Some(prepared) =
                files::prepare_rename(root, relative, &run_id, &item_id, &expected)?
            else {
                move_changed(run, index, "contents metadata or identity changed", None);
                return state::save_run(home, run, false);
            };
            if request.action == "stock-tmp" {
                let parent = relative.parent().context("stock occurrence directory")?;
                run["items"][index]["stockOccurrenceIdentity"] =
                    json!(files::stock_directory_identity(root, parent)?);
            }
            run["items"][index]["state"] = json!("moving");
            run["items"][index]["retainedPath"] = json!(display_path(trash.clone()).to_string_lossy().replace('\\', "/"));
            state::save_run(home, run, false)?;
            #[cfg(test)]
            if retry {
                DELETION_RACE.with(|hook| {
                    if let Some(callback) = hook.borrow_mut().take() {
                        callback(home);
                    }
                });
            }
            let mut rename_started = false;
            // Acquire the session lane only for the bounded final reference
            // check and rename. Never hold it over inventory or deletion.
            let session = run["items"][index]["cleanupSession"].as_str();
            let lane = session.map(super::session_coordination::session_lane).transpose()?;
            let session_guard = match lane.as_ref().map(|lane| lane.try_lock()).transpose() {
                Ok(guard) => guard,
                Err(_) => {
                    drop(prepared);
                    drop(store_lock);
                    move_changed(run, index, "session is busy; cleanup deferred", None);
                    return state::save_run(home, run, false);
                }
            };
            let renamed = with_cleanup_reservation(session_guard.is_some(), || -> anyhow::Result<Option<files::MoveOutcome>> {
                fs2::FileExt::try_lock_exclusive(&store_lock)?;
                let deadline = std::time::Instant::now() + LOCK_CHECK_BUDGET;
                if !evidence.unchanged(home, deadline)?
                    || !eligibility.unchanged(root, &request, relative, deadline)?
                {
                    return Ok(None);
                }
                rename_started = true;
                Ok(Some(files::rename_prepared(prepared, deadline)?))
            });
            // In particular, no source-directory pin or lifecycle/store lock
            // survives into post-rename tree validation or recursive unlink.
            drop(store_lock);
            drop(session_guard);
            match renamed {
                Ok(None) if retry => return Err(EvidenceChanged.into()),
                Err(error) if retry && !rename_started && error.chain().any(|cause| {
                    cause.downcast_ref::<std::io::Error>().is_some_and(|io|
                        matches!(io.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut)
                        || (cfg!(windows) && io.raw_os_error() == Some(33)))
                }) => return Err(EvidenceChanged.into()),
                Ok(Some(files::MoveOutcome::Moved { .. })) => {
                    files::verify_renamed(root, relative, &trash, &expected)?
                }
                Ok(Some(changed)) => changed,
                Ok(None) => {
                    move_changed(
                        run,
                        index,
                        "reference evidence changed or lock-check budget exceeded",
                        None,
                    );
                    return state::save_run(home, run, false);
                }
                Err(error) => {
                    cleanup_deferred(run, index, &error);
                    return state::save_run(home, run, false);
                }
            }
        };
        if let files::MoveOutcome::Changed { retained } = outcome {
            move_changed(run, index, "path changed during trash move", retained.map(display_path));
            return state::save_run(home, run, false);
        }
        run["items"][index]["retainedPath"] = json!(display_path(trash.clone()).to_string_lossy().replace('\\', "/"));
        run["items"][index]["state"] = json!("deleting");
        run["items"][index]["retryPhase"] = json!("deleting");
        state::save_run(home, run, false)?;
    }
    run["items"][index]["retryPhase"] = json!("deleting");
    #[cfg(test)]
    before_delete_hook(home, &trash)?;
    let deletion = files::delete_trash(root, &trash, &expected);
    if matches!(deletion, Ok(false)) {
        changed(
            run,
            index,
            "trash disappeared before deletion; no bytes claimed",
        );
        return state::save_run(home, run, false);
    }
    if let Err(error) = deletion {
        if error.downcast_ref::<files::ChangedTrash>().is_some() {
            changed(
                run,
                index,
                "trash contents changed; retained for inspection",
            );
            return state::save_run(home, run, false);
        }
        return Err(error);
    }
    if request.action == "stock-tmp" {
        prune_occurrence(&run["items"][index]);
    }
    remove_internal(&mut run["items"][index], "retainedPath");
    remove_internal(&mut run["items"][index], "retryPhase");
    run["items"][index]["state"] = json!("deleted");
    run["items"][index]["outcome"] = json!("deleted");
    run["items"][index]["reason"] = Value::Null;
    run["items"][index]["freedBytes"] = json!(expected.bytes);
    state::save_run(home, run, false)
}
fn publish(run: &Value) {
    let result = (|| -> anyhow::Result<()> {
        let repository = super::repository::management_v2_repository()?;
        super::server::append_cutex_event(
            repository,
            super::services::HOST_EVENT_SESSION_ID,
            Default::default(),
            "cutex/storage/cleanupChanged",
            json!({"runId":run["runId"],"state":run["state"],"freedBytes":run["freedBytes"]}),
        )?;
        Ok(())
    })();
    if let Err(error) = result {
        eprintln!("storage cleanup event unavailable: {error:#}");
    }
}
fn refresh_affected(home: &Path, run: &Value) -> anyhow::Result<()> {
    if !run["items"]
        .as_array()
        .unwrap()
        .iter()
        .any(|item| matches!(item["outcome"].as_str(), Some("deleted" | "vacuumed")))
    {
        return Ok(());
    }
    let ids: &[&str] = match run["action"].as_str() {
        Some("orphan-homes" | "retired-homes" | "native-cache") => &["light-homes"],
        Some("history-reverts") => &["history-reverts"],
        Some("old-backups") => &["codex-home-backups", "migration-leftovers"],
        Some("stock-tmp") => &["stock-tmp"],
        Some("old-logs") => &[
            "daemon-logs",
            "release-logs",
            "diagnostics",
            "app-server-journal",
            "events-orphaned",
        ],
        Some("vacuum") => &[],
        _ => &[],
    };
    if !ids.is_empty() {
        super::storage::refresh_selected(
            home,
            Some(ids.iter().map(|id| (*id).to_owned()).collect()),
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    #[ignore = "synthetic 6870-file preview timing; run explicitly in a private HOME"]
    fn synthetic_old_logs_preview_timing() {
        let home = home();
        let old = SystemTime::now() - std::time::Duration::from_secs(90 * 86400);
        for i in 0..6870 {
            let path = home.join(format!(
                "runtime/app-server-journal/group-{}/capture-{i}.jsonl",
                i / 687
            ));
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            let file = std::fs::File::create(path).unwrap();
            file.set_len(1_500_000_000 / 6870).unwrap();
            file.set_times(std::fs::FileTimes::new().set_modified(old))
                .unwrap();
        }
        let started = std::time::Instant::now();
        let plan = preview(&home, json!({"action":"old-logs"}), actor()).unwrap();
        eprintln!(
            "synthetic_old_logs preview_ms={} items={} freeable_bytes={}",
            started.elapsed().as_millis(),
            plan["items"].as_array().unwrap().len(),
            plan["freeableBytes"]
        );
        assert_eq!(plan["items"].as_array().unwrap().len(), 6870);
        assert_eq!(plan["freeableBytes"], (1_500_000_000u64 / 6870) * 6870);
        std::fs::remove_dir_all(home).unwrap();
    }
    #[test]
    fn log_preview_reports_expired_budget_without_authorizing_uninspected_files() {
        let home = home();
        old_file(&home, "runtime/app-server-journal/old.jsonl");
        let plan = preview_with_limits(
            &home,
            json!({"action":"old-logs"}),
            actor(),
            Duration::ZERO,
            10_000,
        )
        .unwrap();
        assert_eq!(plan["complete"], false);
        assert_eq!(plan["partialReason"], "time_budget");
        assert_eq!(plan["inspectedItems"], 0);
        assert_eq!(plan["freeableBytes"], 0);
        assert!(plan["items"].as_array().unwrap().is_empty());
        assert!(execute(&home, request(&plan), actor()).is_err());
        assert!(home.join("runtime/app-server-journal/old.jsonl").exists());
        std::fs::remove_dir_all(home).unwrap();
    }
    #[test]
    fn log_preview_item_limit_keeps_only_complete_fingerprints_and_exact_totals() {
        let home = home();
        for name in ["a", "b", "c"] {
            old_file(&home, &format!("runtime/app-server-journal/{name}.jsonl"));
        }
        let plan = preview_with_limits(
            &home,
            json!({"action":"old-logs"}),
            actor(),
            Duration::from_secs(30),
            2,
        )
        .unwrap();
        assert_eq!(plan["complete"], false);
        assert_eq!(plan["partialReason"], "item_limit");
        assert_eq!(plan["inspectedItems"], 2);
        assert_eq!(plan["items"].as_array().unwrap().len(), 2);
        assert_eq!(plan["freeableBytes"], 2 * b"synthetic old log".len());
        let stored = state::preview(&home, plan["previewId"].as_str().unwrap())
            .unwrap()
            .unwrap();
        for item in stored["items"].as_array().unwrap() {
            assert!(item["fingerprint"].is_object());
        }
        let accepted = execute(&home, request(&plan), actor()).unwrap();
        resume(&home).unwrap();
        let receipt = state::run(&home, accepted["runId"].as_str().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(receipt["items"].as_array().unwrap().len(), 2);
        assert!(home.join("runtime/app-server-journal/c.jsonl").exists());
    }
    #[test]
    fn complete_log_preview_marks_exact_totals_and_rejects_unknown_or_duplicate_selection() {
        let home = home();
        let path = "runtime/app-server-journal/old.jsonl";
        old_file(&home, path);
        let plan = preview(&home, json!({"action":"old-logs"}), actor()).unwrap();
        assert_eq!(plan["complete"], true);
        assert!(plan.get("partialReason").is_none());
        assert_eq!(plan["inspectedItems"], 1);
        assert!(preview(
            &home,
            json!({"action":"old-logs","items":["unknown"]}),
            actor()
        )
        .is_err());
        assert!(preview(
            &home,
            json!({"action":"old-logs","items":[path,path]}),
            actor()
        )
        .is_err());
        std::fs::remove_dir_all(home).unwrap();
    }
    #[test]
    fn automatic_cleanup_preserves_content_not_covered_by_the_deletion_copy() {
        for item in ["generated_images/img.png", "generated-images/img.png",
                     "generated-image-history/thread/img.png", "sessions/day/other.jsonl",
                     "archived_sessions/history.jsonl", "history.jsonl"] {
            let home = home();
            let id = uuid::Uuid::new_v4().to_string();
            let native = home.join("runtime/light/agents").join(&id);
            let source = native.join(item);
            std::fs::create_dir_all(source.parent().unwrap()).unwrap();
            std::fs::write(&source, b"owner content").unwrap();
            let receipt = super::super::storage_cleanup_homes::deletion_fixture(&home, &id);
            schedule_deleted_home(receipt.parent().unwrap(), &id).unwrap();
            assert_eq!(std::fs::read(source).unwrap(), b"owner content");
            assert!(receipt.is_file());
            let candidates = super::super::storage_cleanup_homes::candidates(
                &home, "orphan-homes", SystemTime::now() + Duration::from_secs(8 * 86400),
            ).unwrap();
            assert!(candidates[0].eligible, "{}", candidates[0].reason);
        }
    }

    #[test]
    fn next_queued_deletion_invalidates_evidence_and_retries_from_scratch() {
        let home = home();
        let first = uuid::Uuid::new_v4().to_string();
        let second = uuid::Uuid::new_v4().to_string();
        let base = home.join("runtime/light/agents");
        for id in [&first, &second] {
            std::fs::create_dir_all(base.join(id)).unwrap();
        }
        let first_receipt = super::super::storage_cleanup_homes::deletion_fixture(&home, &first);
        let next = second.clone();
        DELETION_RACE.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move |root| {
                super::super::storage_cleanup_homes::deletion_fixture(root, &next);
            }));
        });
        schedule_deleted_home(first_receipt.parent().unwrap(), &first).unwrap();
        let second_dir = home.join(format!("runtime/session-deletes/20261201T113000.000Z-cutex.{second}"));
        assert!(second_dir.join("receipt.json").is_file());
        schedule_deleted_home(&second_dir, &second).unwrap();
        assert!(!base.join(first).exists());
        assert!(!base.join(second).exists());
        assert!(state::history(&home, false).unwrap().is_empty());
    }

    #[test]
    fn completed_deletion_reclaims_fresh_home_but_preserves_adopted_source() {
        for referenced in [true, false] {
            let home = home();
            let id = uuid::Uuid::new_v4().to_string();
            let native = home.join("runtime/light/agents").join(&id);
            std::fs::create_dir_all(&native).unwrap();
            std::fs::write(native.join("cache"), b"native bytes").unwrap();
            let receipt = super::super::storage_cleanup_homes::deletion_fixture(&home, &id);
            if referenced {
                let child = uuid::Uuid::new_v4().to_string();
                let other = home.join("runtime/light/agents").join(&child);
                std::fs::create_dir_all(&other).unwrap();
                std::fs::write(other.join("adoption.json"), json!({
                    "native_id":child, "history_home":native
                }).to_string()).unwrap();
            }
            let _ = super::super::storage_cleanup_homes::candidates(&home, "orphan-homes", SystemTime::now()).unwrap();
            schedule_deleted_home(receipt.parent().unwrap(), &id).unwrap();
            assert!(receipt.is_file());
            assert_eq!(native.exists(), referenced, "{:?}", state::history(&home, false));
        }
    }

    fn actor() -> Value {
        json!({"principal":"owner","clientName":"desktop","deviceId":null})
    }
    fn home() -> PathBuf {
        let home = std::env::temp_dir().join(format!("cleanup-engine-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&home).unwrap();
        home.canonicalize().unwrap()
    }
    fn old_file(home: &Path, relative: &str) {
        let path = home.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, b"synthetic old log").unwrap();
        std::fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_times(
                std::fs::FileTimes::new()
                    .set_modified(SystemTime::now() - std::time::Duration::from_secs(90 * 86400)),
            )
            .unwrap();
    }
    fn request(preview: &Value) -> Value {
        json!({"requestId":uuid::Uuid::new_v4().to_string(),"previewId":preview["previewId"],"confirmed":true})
    }
    #[test]
    fn paired_owner_phone_is_refused_before_json_or_storage_access() {
        use std::io::Read;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let worker = std::thread::spawn(move || {
            let mut token = crate::management::client_tokens::VerifiedClientToken::test_token(
                "synthetic-phone",
            );
            token.issued_via = crate::management::client_tokens::IssuedVia::Pairing;
            crate::management::listeners::set_current_client_token(Some(token));
            let (mut stream, _) = listener.accept().unwrap();
            handle(
                &mut stream,
                &crate::http::server::SimpleHttpRequest {
                    method: "POST".into(),
                    path: "/v2/storage/cleanups".into(),
                    headers: Default::default(),
                    body: b"invalid JSON".to_vec(),
                },
            )
            .unwrap();
        });
        let mut client = std::net::TcpStream::connect(address).unwrap();
        let mut response = String::new();
        client.read_to_string(&mut response).unwrap();
        worker.join().unwrap();
        assert!(response.starts_with("HTTP/1.1 403"), "{response}");
        assert!(response.contains("storage_cleanup_desktop_only"));
    }
    #[test]
    fn old_backup_cleanup_is_high_risk() {
        let home = home();
        let plan = preview(&home, json!({"action":"old-backups"}), actor()).unwrap();
        assert_eq!(plan["risk"], "high");
    }
    #[test]
    fn fresh_fork_copy_receipt_keeps_manual_required_reason_and_zero_freeable_bytes() {
        let home = home();
        let path = "runtime/claude/fork-copy-leftovers/550e8400-e29b-41d4-a716-446655440000.json";
        std::fs::create_dir_all(home.join(path).parent().unwrap()).unwrap();
        std::fs::write(home.join(path), b"synthetic inspection receipt").unwrap();
        let plan = preview(
            &home,
            json!({"action":"old-backups","items":[path]}),
            actor(),
        )
        .unwrap();
        assert_eq!(plan["items"][0]["code"], "manual_required");
        assert_eq!(plan["items"][0]["eligible"], false);
        assert_eq!(plan["freeableBytes"], 0);
        assert!(plan["items"][0]["reason"]
            .as_str()
            .unwrap()
            .contains("outside the cleanup root"));
    }
    fn vacuum_fixture() -> (PathBuf, &'static str) {
        let home = home();
        let path = "runtime/documents/documents-v1.sqlite3";
        std::fs::create_dir_all(home.join("runtime/documents")).unwrap();
        let db = rusqlite::Connection::open(home.join(path)).unwrap();
        db.execute_batch("CREATE TABLE records(value BLOB); INSERT INTO records VALUES(zeroblob(1000000)); INSERT INTO records VALUES('preserved'); DELETE FROM records WHERE rowid=1;").unwrap();
        drop(db);
        (home, path)
    }
    #[test]
    fn manual_vacuum_reclaims_only_free_pages_and_preserves_records() {
        let (home, path) = vacuum_fixture();
        let plan = preview(&home, json!({"action":"vacuum","items":[path]}), actor()).unwrap();
        assert_eq!(plan["risk"], "medium");
        assert_eq!(plan["items"][0]["eligible"], true);
        assert!(plan["freeableBytes"].as_u64().unwrap() > 0);
        let accepted = execute(&home, request(&plan), actor()).unwrap();
        resume(&home).unwrap();
        let receipt = state::run(&home, accepted["runId"].as_str().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(receipt["items"][0]["outcome"], "vacuumed", "{receipt}");
        assert!(receipt["freedBytes"].as_u64().unwrap() > 0);
        let db = rusqlite::Connection::open(home.join(path)).unwrap();
        assert_eq!(
            db.query_row("SELECT value FROM records", [], |row| row
                .get::<_, String>(0))
                .unwrap(),
            "preserved"
        );
    }
    #[test]
    fn vacuum_rechecks_wal_existence_without_opening_changed_database() {
        let (home, path) = vacuum_fixture();
        let plan = preview(&home, json!({"action":"vacuum","items":[path]}), actor()).unwrap();
        let original = std::fs::read(home.join(path)).unwrap();
        let wal = home.join(format!("{path}-wal"));
        std::fs::write(&wal, b"new opaque WAL bytes after preview").unwrap();
        let accepted = execute(&home, request(&plan), actor()).unwrap();
        resume(&home).unwrap();
        let receipt = state::run(&home, accepted["runId"].as_str().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(receipt["items"][0]["code"], "changed");
        assert_eq!(receipt["items"][0]["outcome"], "skipped");
        assert_eq!(std::fs::read(home.join(path)).unwrap(), original);
        assert_eq!(
            std::fs::read(wal).unwrap(),
            b"new opaque WAL bytes after preview"
        );
    }
    #[test]
    fn cleanup_restart_child() {
        let Some(root) = crate::config::env::var_os("CUTEX_STORAGE_CRASH_ROOT") else {
            return;
        };
        let root = PathBuf::from(root);
        let run_id = crate::config::env::var("CUTEX_STORAGE_CRASH_RUN").unwrap();
        let mode = crate::config::env::var("CUTEX_STORAGE_CRASH_PHASE").unwrap();
        if mode == "resume" {
            resume(&root).unwrap();
            return;
        }
        let mut run = state::run(&root, &run_id).unwrap().unwrap();
        let item = &run["items"][0];
        let relative = PathBuf::from(item["path"].as_str().unwrap());
        let expected: files::Fingerprint =
            serde_json::from_value(item["fingerprint"].clone()).unwrap();
        let trash = files::trash_relative(&run_id, item["id"].as_str().unwrap()).unwrap();
        assert!(matches!(
            files::move_to_trash(
                &root,
                &relative,
                &run_id,
                item["id"].as_str().unwrap(),
                &expected
            )
            .unwrap(),
            files::MoveOutcome::Moved { .. }
        ));
        run["items"][0]["state"] = json!("deleting");
        run["items"][0]["retainedPath"] = json!(trash);
        state::save_run(&root, &run, false).unwrap();
        if mode == "partial" {
            std::fs::remove_file(root.join(&trash).join("a")).unwrap();
        }
        // Deliberately bypass Rust destructors: the next process must rely on
        // the committed manifest and filesystem state, never surviving handles.
        std::process::exit(23);
    }
    #[test]
    fn actual_process_restart_finishes_rename_and_partial_delete_receipts() {
        fn child(root: &Path, id: &str, mode: &str) -> std::process::Output {
            let mut command = std::process::Command::new(std::env::current_exe().unwrap());
            command
                .args([
                    "--exact",
                    "management::v2::storage_cleanup::tests::cleanup_restart_child",
                    "--nocapture",
                ])
                .env_remove("TETHYS_UNE_STORAGE_CRASH_ROOT")
                .env("CUTEX_STORAGE_CRASH_ROOT", root)
                .env_remove("TETHYS_UNE_STORAGE_CRASH_RUN")
                .env("CUTEX_STORAGE_CRASH_RUN", id)
                .env_remove("TETHYS_UNE_STORAGE_CRASH_PHASE")
                .env("CUTEX_STORAGE_CRASH_PHASE", mode);
            #[cfg(windows)]
            {
                use std::os::windows::process::CommandExt;
                command.creation_flags(0x08000000);
            }
            command.output().unwrap()
        }
        for mode in ["renamed", "partial"] {
            let home = home();
            let path = format!("runtime/light/agents/{}", uuid::Uuid::new_v4());
            old_file(&home, &format!("{path}/a"));
            old_file(&home, &format!("{path}/b"));
            super::super::storage_cleanup_homes::deletion_fixture(&home, path.rsplit('/').next().unwrap());
            std::fs::File::options().write(true).open(home.join(&path).join("adoption.json")).unwrap()
                .set_times(std::fs::FileTimes::new().set_modified(
                    SystemTime::now() - std::time::Duration::from_secs(90 * 86400))).unwrap();
            std::fs::File::open(home.join(&path))
                .and_then(|file| {
                    file.set_times(std::fs::FileTimes::new().set_modified(
                        SystemTime::now() - std::time::Duration::from_secs(90 * 86400),
                    ))
                })
                .or_else(|_| {
                    #[cfg(windows)]
                    {
                        use std::os::windows::fs::OpenOptionsExt;
                        std::fs::File::options()
                            .write(true)
                            .custom_flags(0x02000000)
                            .open(home.join(&path))?
                            .set_times(std::fs::FileTimes::new().set_modified(
                                SystemTime::now() - std::time::Duration::from_secs(90 * 86400),
                            ))
                    }
                    #[cfg(not(windows))]
                    {
                        Err(std::io::Error::other("set directory fixture time"))
                    }
                })
                .unwrap();
            let plan = preview(
                &home,
                json!({"action":"orphan-homes","items":[path]}),
                actor(),
            )
            .unwrap();
            assert_eq!(plan["items"][0]["eligible"], true, "{plan}");
            let internal = state::preview(&home, plan["previewId"].as_str().unwrap())
                .unwrap()
                .unwrap();
            let mut item = internal["items"][0].clone();
            item["state"] = json!("moving");
            item["outcome"] = Value::Null;
            item["freedBytes"] = json!(0);
            let id = uuid::Uuid::new_v4().to_string();
            let run = json!({"runId":id,"requestId":uuid::Uuid::new_v4().to_string(),"previewId":plan["previewId"],"action":"orphan-homes","state":"running","createdAt":chrono::Utc::now().to_rfc3339(),"freedBytes":0,"actor":actor(),"items":[item],"previewRequest":internal["request"]});
            state::begin(&home, &run).unwrap();
            let crashed = child(&home, &id, mode);
            assert_eq!(
                crashed.status.code(),
                Some(23),
                "{}",
                String::from_utf8_lossy(&crashed.stderr)
            );
            assert!(!home.join(&path).exists());
            let resumed = child(&home, &id, "resume");
            assert!(
                resumed.status.success(),
                "{}",
                String::from_utf8_lossy(&resumed.stderr)
            );
            let receipt = state::run(&home, &id).unwrap().unwrap();
            assert_eq!(receipt["state"], "completed", "{receipt}");
            assert_eq!(receipt["items"][0]["outcome"], "deleted");
            assert_eq!(receipt["freedBytes"], plan["freeableBytes"]);
            let audit =
                std::fs::read_to_string(home.join("runtime/storage/cleanups.jsonl")).unwrap();
            assert_eq!(audit.lines().filter(|line| !line.is_empty()).count(), 2);
        }
    }
    #[test]
    fn preview_bound_cleanup_is_idempotent_and_changed_files_survive() {
        let home = home();
        let relative = "runtime/diagnostics/old.jsonl";
        old_file(&home, relative);
        let plan = preview(&home, json!({"action":"old-logs"}), actor()).unwrap();
        super::super::schema_export::assert_valid("storage-cleanup", "preview", &plan);
        assert_eq!(plan["items"][0]["eligible"], true);
        assert!(plan["items"][0].get("fingerprint").is_none());
        std::fs::write(home.join(relative), b"new contents after preview").unwrap();
        let body = request(&plan);
        let accepted = execute(&home, body.clone(), actor()).unwrap();
        resume(&home).unwrap();
        let receipt = state::run(&home, accepted["runId"].as_str().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(receipt["items"][0]["outcome"], "skipped");
        assert_eq!(receipt["items"][0]["code"], "changed");
        assert_eq!(
            std::fs::read(home.join(relative)).unwrap(),
            b"new contents after preview"
        );
        assert_eq!(
            execute(&home, body.clone(), actor()).unwrap()["runId"],
            accepted["runId"]
        );
        let mut other = body;
        other["items"] = json!([]);
        assert!(execute(&home, other, actor()).is_err());
        let public = public_run(receipt);
        super::super::schema_export::assert_valid("storage-cleanup", "run", &public);
    }
    #[test]
    fn deletion_has_durable_start_end_audit_and_survives_another_resume() {
        let home = home();
        let relative = "runtime/diagnostics/old.jsonl";
        old_file(&home, relative);
        let plan = preview(&home, json!({"action":"old-logs"}), actor()).unwrap();
        let accepted = execute(&home, request(&plan), actor()).unwrap();
        resume(&home).unwrap();
        resume(&home).unwrap();
        assert!(!home.join(relative).exists());
        let receipt = state::run(&home, accepted["runId"].as_str().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(receipt["items"][0]["outcome"], "deleted");
        assert_eq!(receipt["freedBytes"], 17);
        let lines = std::fs::read_to_string(home.join("runtime/storage/cleanups.jsonl")).unwrap();
        let audit: Vec<Value> = lines
            .lines()
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(audit.len(), 2);
        assert_eq!(audit[0]["phase"], "start");
        assert_eq!(audit[1]["phase"], "end");
        super::super::schema_export::assert_valid("storage-cleanup", "run", &public_run(receipt));
    }
    #[test]
    fn expired_cross_credential_and_high_risk_without_typed_text_cannot_execute() {
        let home = home();
        old_file(&home, "runtime/diagnostics/old.jsonl");
        let plan = preview(&home, json!({"action":"old-logs"}), actor()).unwrap();
        let body = request(&plan);
        assert!(execute(
            &home,
            body.clone(),
            json!({"principal":"owner","clientName":"hostCli","deviceId":"other"})
        )
        .is_err());
        let mut persisted = state::preview(&home, plan["previewId"].as_str().unwrap())
            .unwrap()
            .unwrap();
        persisted["risk"] = json!("high");
        state::database(&home)
            .unwrap()
            .execute(
                "UPDATE cleanup_previews SET value=?2 WHERE id=?1",
                rusqlite::params![persisted["previewId"].as_str(), persisted.to_string()],
            )
            .unwrap();
        assert!(execute(&home, body.clone(), actor()).is_err());
        let mut confirmed = body.clone();
        confirmed["confirmText"] = json!("删除");
        persisted["expiresAt"] = json!("2020-01-01T00:00:00Z");
        state::database(&home)
            .unwrap()
            .execute(
                "UPDATE cleanup_previews SET value=?2 WHERE id=?1",
                rusqlite::params![persisted["previewId"].as_str(), persisted.to_string()],
            )
            .unwrap();
        assert!(execute(&home, confirmed, actor()).is_err());
        assert!(state::history(&home, false).unwrap().is_empty());
    }
    #[test]
    fn restart_from_moving_before_rename_rechecks_new_protection() {
        let home = home();
        let relative = "runtime/diagnostics/old.jsonl";
        old_file(&home, relative);
        let public = preview(&home, json!({"action":"old-logs"}), actor()).unwrap();
        let plan = state::preview(&home, public["previewId"].as_str().unwrap())
            .unwrap()
            .unwrap();
        let mut item = plan["items"][0].clone();
        item["state"] = json!("moving");
        item["outcome"] = Value::Null;
        item["freedBytes"] = json!(0);
        let run = json!({"runId":uuid::Uuid::new_v4().to_string(),"requestId":uuid::Uuid::new_v4().to_string(),"previewId":plan["previewId"],"state":"running","action":"old-logs","createdAt":chrono::Utc::now().to_rfc3339(),"items":[item],"freedBytes":0,"actor":actor(),"previewRequest":plan["request"]});
        state::begin(&home, &run).unwrap();
        std::fs::write(home.join(relative), b"changed while daemon stopped").unwrap();
        resume(&home).unwrap();
        let receipt = state::run(&home, run["runId"].as_str().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(receipt["items"][0]["code"], "changed");
        assert!(home.join(relative).exists());
    }
    #[test]
    fn request_replay_wakes_a_committed_run_without_an_original_worker() {
        let home = home();
        old_file(&home, "runtime/diagnostics/old.jsonl");
        let plan = preview(&home, json!({"action":"old-logs"}), actor()).unwrap();
        let internal = state::preview(&home, plan["previewId"].as_str().unwrap())
            .unwrap()
            .unwrap();
        let body = request(&plan);
        let mut item = internal["items"][0].clone();
        item["state"] = json!("queued");
        item["outcome"] = Value::Null;
        item["freedBytes"] = json!(0);
        let id = uuid::Uuid::new_v4().to_string();
        let run = json!({"runId":id,"requestId":body["requestId"],"previewId":plan["previewId"],"request":body,"action":"old-logs","actor":actor(),"state":"running","createdAt":chrono::Utc::now().to_rfc3339(),"freedBytes":0,"items":[item],"previewRequest":internal["request"]});
        state::begin(&home, &run).unwrap();
        assert_eq!(execute(&home, body.clone(), actor()).unwrap()["runId"], id);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let receipt = state::run(&home, &id).unwrap().unwrap();
            if receipt["state"] != "running" {
                assert_eq!(receipt["state"], "completed", "{receipt}");
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "replayed committed run did not start"
            );
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        let reused = execute(&home, request(&plan), actor()).unwrap_err();
        assert!(
            reused.to_string().contains("preview already used"),
            "{reused:#}"
        );
    }
    struct DeleteHookGuard;
    impl Drop for DeleteHookGuard {
        fn drop(&mut self) {
            BEFORE_DELETE.with(|hook| *hook.borrow_mut() = None);
        }
    }
    fn seeded_trash(home: &Path) -> Value {
        let path = format!("runtime/light/agents/{}", uuid::Uuid::new_v4());
        old_file(home, &format!("{path}/a"));
        old_file(home, &format!("{path}/b"));
        let fp = files::fingerprint(home, Path::new(&path)).unwrap();
        let id = uuid::Uuid::new_v4().to_string();
        let item = uuid::Uuid::new_v4().to_string();
        let mut run = json!({"runId":id,"requestId":uuid::Uuid::new_v4().to_string(),"previewId":uuid::Uuid::new_v4().to_string(),"action":"orphan-homes","state":"running","createdAt":chrono::Utc::now().to_rfc3339(),"freedBytes":0,"actor":actor(),"previewRequest":{"action":"orphan-homes"},"items":[{"id":item,"path":path,"fingerprint":fp,"state":"moving","outcome":null,"freedBytes":0,"reason":null}]});
        state::begin(home, &run).unwrap();
        assert!(matches!(
            files::move_to_trash(home, Path::new(&path), &id, &item, &fp).unwrap(),
            files::MoveOutcome::Moved { .. }
        ));
        run["items"][0]["state"] = json!("deleting");
        run["items"][0]["retryPhase"] = json!("deleting");
        run["items"][0]["retainedPath"] = json!(files::trash_relative(&id, &item).unwrap());
        state::save_run(home, &run, false).unwrap();
        run
    }
    #[test]
    fn rv186_cleanup_preserves_fence_codes_without_marking_bytes_freed() {
        use crate::session::lifecycle_gate::AdapterFence;
        for fence in [AdapterFence::Busy, AdapterFence::RestartRequired] {
            let code = fence.code();
            let mut run = json!({"items":[{"state":"moving"}]});
            let error = anyhow::anyhow!("inner").context(fence);
            cleanup_deferred(&mut run, 0, &error);
            assert_eq!(run["items"][0]["code"], code);
            assert_eq!(run["items"][0]["state"], "skipped");
            assert_eq!(run["items"][0]["freedBytes"], 0);
        }
    }

    #[test]
    fn preview_does_not_wait_for_global_or_session_writer_locks() {
        let home = home();
        old_file(&home, "runtime/diagnostics/old.jsonl");
        crate::session::store::with_locked_session_rows(&home.join("cutex-sessions.json"), |_| {
            Ok(())
        })
        .unwrap();
        let gate = crate::session::lifecycle_gate::lock().unwrap();
        let file =
            crate::session::store::cleanup_lock_file(&home.join("cutex-sessions.json")).unwrap();
        fs2::FileExt::lock_exclusive(&file).unwrap();
        let (sender, receiver) = std::sync::mpsc::channel();
        let copied = home.clone();
        let worker = std::thread::spawn(move || {
            sender
                .send(preview(&copied, json!({"action":"old-logs"}), actor()))
                .unwrap();
        });
        let result = receiver.recv_timeout(std::time::Duration::from_secs(2));
        drop(file);
        drop(gate);
        worker.join().unwrap();
        assert_eq!(
            result
                .expect("preview blocked behind lifecycle writers")
                .unwrap()["items"][0]["eligible"],
            true
        );
    }
    #[test]
    fn lifecycle_and_store_locks_are_released_before_recursive_trash_delete() {
        let home = home();
        let run = seeded_trash(&home);
        let _hook = DeleteHookGuard;
        BEFORE_DELETE.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(|root, _| {
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                let gate = loop {
                    match crate::session::lifecycle_gate::try_lock_for_cleanup() {
                        Ok(gate) => break gate,
                        Err(_) => {
                            assert!(
                                std::time::Instant::now() < deadline,
                                "trash GC holds lifecycle gate"
                            );
                            std::thread::sleep(std::time::Duration::from_millis(1));
                        }
                    }
                };
                let file =
                    crate::session::store::cleanup_lock_file(&root.join("cutex-sessions.json"))?;
                fs2::FileExt::try_lock_exclusive(&file)
                    .expect("trash GC holds session writer lock");
                drop(file);
                drop(gate);
                Ok(())
            }))
        });
        resume(&home).unwrap();
        assert_eq!(
            state::run(&home, run["runId"].as_str().unwrap())
                .unwrap()
                .unwrap()["state"],
            "completed"
        );
    }
    #[test]
    fn cleanup_recheck_panic_does_not_poison_the_lifecycle_gate() {
        assert!(with_cleanup_gate::<()>(|| panic!("simulated recheck panic")).is_err());
        assert!(crate::session::lifecycle_gate::lock().is_ok());
    }
    #[test]
    fn deleting_failure_retries_only_manifest_trash_and_preserves_new_source() {
        let home = home();
        let run = seeded_trash(&home);
        let _hook = DeleteHookGuard;
        BEFORE_DELETE.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(|root, trash| {
                std::fs::remove_file(root.join(trash).join("a"))?;
                Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "simulated transient sharing violation",
                )
                .into())
            }))
        });
        resume(&home).unwrap();
        let failed = state::run(&home, run["runId"].as_str().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(failed["state"], "failed");
        assert_eq!(failed["items"][0]["retryPhase"], "deleting");
        BEFORE_DELETE.with(|slot| *slot.borrow_mut() = None);
        let new_source = format!("{}/new", run["items"][0]["path"].as_str().unwrap());
        old_file(&home, &new_source);
        // A separate process performs the retry; no source path is re-approved
        // or moved, even though a new source now exists at the old location.
        let mut child = std::process::Command::new(std::env::current_exe().unwrap());
        child
            .args([
                "--exact",
                "management::v2::storage_cleanup::tests::cleanup_restart_child",
                "--nocapture",
            ])
            .env_remove("TETHYS_UNE_STORAGE_CRASH_ROOT")
            .env("CUTEX_STORAGE_CRASH_ROOT", &home)
            .env_remove("TETHYS_UNE_STORAGE_CRASH_RUN")
            .env("CUTEX_STORAGE_CRASH_RUN", run["runId"].as_str().unwrap())
            .env_remove("TETHYS_UNE_STORAGE_CRASH_PHASE")
            .env("CUTEX_STORAGE_CRASH_PHASE", "resume");
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            child.creation_flags(0x08000000);
        }
        let result = child.output().unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let done = state::run(&home, run["runId"].as_str().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(done["state"], "completed", "{done}");
        assert_eq!(done["freedBytes"], 34);
        assert!(home.join(new_source).is_file());
        assert_eq!(done["attempt"], 2);
        let audit = std::fs::read_to_string(home.join("runtime/storage/cleanups.jsonl")).unwrap();
        assert_eq!(audit.lines().filter(|line| !line.is_empty()).count(), 4);
        super::super::schema_export::assert_valid("storage-cleanup", "run", &public_run(done));
    }
    #[test]
    fn trash_disappearing_after_execution_check_claims_no_bytes() {
        let home = home();
        let mut run = seeded_trash(&home);
        let expected: files::Fingerprint =
            serde_json::from_value(run["items"][0]["fingerprint"].clone()).unwrap();
        let source = run["items"][0]["path"].as_str().unwrap().to_owned();
        let _hook = DeleteHookGuard;
        BEFORE_DELETE.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move |root, trash| {
                assert!(files::delete_trash(root, trash, &expected)?);
                old_file(root, &format!("{source}/new"));
                Ok(())
            }))
        });
        process_item(&home, &mut run, 0).unwrap();
        assert_eq!(run["items"][0]["outcome"], "skipped");
        assert_eq!(run["items"][0]["freedBytes"], 0);
        assert!(home
            .join(run["items"][0]["path"].as_str().unwrap())
            .join("new")
            .is_file());
    }
    #[test]
    fn missing_trash_never_claims_deleted_bytes_for_a_changed_source() {
        let home = home();
        let mut run = seeded_trash(&home);
        let trash = files::trash_relative(
            run["runId"].as_str().unwrap(),
            run["items"][0]["id"].as_str().unwrap(),
        )
        .unwrap();
        let fp: files::Fingerprint =
            serde_json::from_value(run["items"][0]["fingerprint"].clone()).unwrap();
        files::delete_trash(&home, &trash, &fp).unwrap();
        old_file(
            &home,
            &format!("{}/new", run["items"][0]["path"].as_str().unwrap()),
        );
        process_item(&home, &mut run, 0).unwrap();
        assert_eq!(run["items"][0]["outcome"], "skipped");
        assert_eq!(run["items"][0]["freedBytes"], 0);
        assert!(home
            .join(format!("{}/new", run["items"][0]["path"].as_str().unwrap()))
            .is_file());
    }
    #[test]
    #[ignore = "Produces an isolated cleaned home for the real older-binary rollback harness"]
    fn emit_cleaned_home_for_older_binary_rollback() {
        let base = PathBuf::from(
            crate::config::env::var_os("CUTEX_TEST_PRIVATE_HOME").expect("private test home required"),
        );
        assert!(base.join(".cutex-test-private-home").is_file());
        let root = base.join(format!("rollback-fixture-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let root = root.canonicalize().unwrap();
        let native_id = "11111111-1111-4111-8111-111111111111";
        let relative = Path::new("runtime/light/agents").join(native_id);
        let native = root.join(&relative);
        std::fs::create_dir_all(&native).unwrap();
        let mut retained = Vec::new();
        let mut write = |name: &str, data: &[u8]| {
            let path = native.join(name);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, data).unwrap();
            retained.push(json!({"relative":relative.join(name).to_string_lossy().replace('\\',"/"),"sha256":crate::asks::sha256_hex(data)}));
        };
        write("config.toml", b"model = 'synthetic-model'\n");
        let bundle=serde_json::to_vec(&json!({"version":4,"native_patch_commit":"f2469b10fa073f3041251014d52dceb0ce10465c","synthetic":true})).unwrap();
        write("bundle.json", &bundle);
        let rollout = format!("sessions/2026/10/24/rollout-2026-10-24T00-00-00-{native_id}.jsonl");
        write(&rollout,format!("{}\n{}\n",json!({"type":"session_meta","payload":{"id":native_id,"cwd":root}}),json!({"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"synthetic preserved conversation"}]}})).as_bytes());
        write("adoption.json",serde_json::to_vec(&json!({"native_id":native_id,"source_history":native.join(&rollout),"sha256":"0".repeat(64),"dependencies":[]})).unwrap().as_slice());
        write("auth.json", br#"{"synthetic":true}"#);
        write("checkpoints/keep.json", br#"{"synthetic":true}"#);
        write("unknown-cache/user-file.bin", b"unknown user data retained");
        drop(write);
        for (name, table) in [
            (
                "state_5.sqlite",
                "CREATE TABLE threads(id TEXT PRIMARY KEY, rollout_path TEXT);",
            ),
            (
                "thread_history_1.sqlite",
                "CREATE TABLE thread_history(id TEXT, value TEXT);",
            ),
            ("logs_2.sqlite", "CREATE TABLE logs(value TEXT);"),
        ] {
            let db = rusqlite::Connection::open(native.join(name)).unwrap();
            db.execute_batch(table).unwrap();
            drop(db);
            retained.push(json!({"relative":relative.join(name).to_string_lossy().replace('\\',"/"),"sha256":crate::asks::sha256_hex(&std::fs::read(native.join(name)).unwrap())}));
        }
        let generated = [
            "models_cache.json".to_owned(),
            format!("shell_snapshots/{native_id}.12345.sh"),
            "log/codex-tui.log".into(),
        ];
        for name in &generated {
            let path = native.join(name);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, b"synthetic regenerable bytes").unwrap();
        }
        let id = format!("cutex.{}", uuid::Uuid::new_v4());
        let mut record = crate::session::model::CutexSessionRecord::new(
            id.clone(),
            Some(native_id.into()),
            crate::platform::host::current_host_name(),
            root.to_string_lossy().into(),
            None,
        )
        .unwrap();
        record.agent_enabled = true;
        record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
        record.formal_agent_name = Some("Synthetic rollback agent".into());
        record.archive_state = crate::session::model::CutexSessionArchiveState::Retired;
        record.retired_at = Some(chrono::Utc::now().to_rfc3339());
        record.explicit_launch = Some(crate::agent_management::ExplicitLaunchContract {
            version: 4,
            migration_action_id: None,
            native_id: native_id.into(),
            native_home: native.clone(),
            bundle_manifest: native.join("bundle.json"),
            bundle_sha256: crate::role_revision::sha256_bytes(&bundle),
        });
        crate::session::store::with_locked_session_rows(
            &root.join("cutex-sessions.json"),
            |rows| {
                rows.insert_session(id.clone(), record);
                rows.commit()?;
                Ok(())
            },
        )
        .unwrap();
        let plan = preview(&root, json!({"action":"retired-homes"}), actor()).unwrap();
        assert_eq!(
            plan["items"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|i| i["eligible"] == true)
                .count(),
            3,
            "{plan}"
        );
        let mut body = request(&plan);
        body["confirmText"] = json!("删除");
        let run = execute(&root, body, actor()).unwrap();
        resume(&root).unwrap();
        let receipt = state::run(&root, run["runId"].as_str().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(receipt["state"], "completed");
        for entry in &retained {
            assert_eq!(
                crate::asks::sha256_hex(
                    &std::fs::read(root.join(entry["relative"].as_str().unwrap())).unwrap()
                ),
                entry["sha256"].as_str().unwrap()
            );
        }
        let deleted: Vec<String> = generated
            .iter()
            .map(|name| relative.join(name).to_string_lossy().replace('\\', "/"))
            .collect();
        for path in &deleted {
            assert!(!root.join(path).exists());
        }
        let manifest = json!({"synthetic":true,"cleanedByNewEngine":true,"cutexHome":root,"cutexSessionId":id,"retainedFiles":retained,"deletedPaths":deleted,"receipt":public_run(receipt)});
        let path = root.join("fixture.json");
        std::fs::write(&path, serde_json::to_vec_pretty(&manifest).unwrap()).unwrap();
        eprintln!("CLEANED_ROLLBACK_FIXTURE {}", path.display());
    }
}

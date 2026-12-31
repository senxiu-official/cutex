//! Owner-only, explicit, per-version runtime deletion. GET is advisory; POST rechecks under fences.
use crate::platform::lock_accounting::checked_operation;
use super::runtime_prune_inventory::{self as inventory, Version};
#[path = "runtime_prune_plan.rs"]
mod plan;
use crate::http::server::{write_json_response, SimpleHttpRequest};
use anyhow::{ensure, Context};
use serde::Deserialize;
use serde_json::{json, Value};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::time::Duration;

pub const PATH: &str = "/v2/runtimes/prune";
pub const CAPABILITY: &str = "runtime-prune-v1";
const RECHECK_TIMEOUT: &str = "runtime_prune_recheck_timeout";
const RECHECK_UNAVAILABLE: &str = "runtime_prune_recheck_unavailable";

#[derive(Debug)]
struct RecheckUnavailable;
impl std::fmt::Display for RecheckUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("runtime cleanup could not verify current references")
    }
}
impl std::error::Error for RecheckUnavailable {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    ids: Vec<String>,
    /// Give up the upgrade undo records that alone keep the selected versions (`undo_only`).
    #[serde(default, rename = "discardUndo")]
    discard_undo: bool,
}

fn layout() -> Option<crate::upgrade::layout::Layout> {
    crate::components::kit_layout::candidate()
}

fn remove(path: &Path) -> anyhow::Result<()> {
    if std::fs::symlink_metadata(path)?.is_dir() {
        checked_operation!(BulkDelete, std::fs::remove_dir_all(path))?;
    } else {
        std::fs::remove_file(path)?;
    }
    Ok(())
}

struct Staged {
    id: String,
    kind: String,
    moved: Vec<(PathBuf, PathBuf)>,
}

fn restore(staged: Staged, reason: &str) -> Value {
    let mut restored = true;
    for (original, quarantine) in staged.moved.iter().rev() {
        restored &= !original.exists() && std::fs::rename(quarantine, original).is_ok();
    }
    json!({"id":staged.id,"status":if restored {"refused"} else {"failed"},"freedBytes":0,
        "reason":if restored {reason} else {"io_error"}})
}

/// The caller holds the component operation and runtime reference fences.
/// Same-directory renames prevent new launches at old paths before the final process inventory.
fn prepare(version: &Version) -> Result<Staged, Value> {
    let mut moved = Vec::<(PathBuf, PathBuf)>::new();
    let result = (|| -> anyhow::Result<()> {
        ensure!(
            version.targets.len() == version.target_identities.len(),
            "runtime target identity missing"
        );
        for (target, identity) in version.targets.iter().zip(&version.target_identities) {
            inventory::budget::check()?;
            ensure!(
                inventory::inspect_target(target)?.1 == *identity,
                "runtime target changed"
            );
            let parent = target.parent().context("runtime target parent missing")?;
            let quarantine = parent.join(format!(".runtime-prune-{}", uuid::Uuid::new_v4()));
            std::fs::rename(target, &quarantine)?;
            moved.push((target.clone(), quarantine.clone()));
            ensure!(
                inventory::inspect_target(&quarantine)?.1 == *identity,
                "staged runtime target changed"
            );
        }
        Ok(())
    })();
    let staged = Staged {
        id: version.id.clone(),
        kind: version.kind.clone(),
        moved,
    };
    if let Err(error) = result {
        if error.is::<inventory::budget::DeadlineExceeded>() {
            return Err(restore(staged, RECHECK_TIMEOUT));
        }
        let mut value = restore(staged, "io_error");
        value["status"] = json!("failed");
        return Err(value);
    }
    Ok(staged)
}

fn finish(staged: Staged) -> Value {
    let mut freed = 0u64;
    let mut failed = false;
    for (original, quarantine) in &staged.moved {
        // Report bytes actually removed, including partial IO failures, rather than the GET estimate.
        let before = inventory::tree_bytes(quarantine).unwrap_or(0);
        if remove(quarantine).is_ok() {
            freed = freed.saturating_add(before);
        } else {
            let remaining = inventory::tree_bytes(quarantine).unwrap_or(before);
            freed = freed.saturating_add(before.saturating_sub(remaining));
            // Keep any remainder reachable at the original version path for an explicit retry.
            if !original.exists() {
                let _ = std::fs::rename(quarantine, original);
            }
            failed = true;
        }
    }
    let mut value =
        json!({"id":staged.id,"status":if failed {"failed"} else {"deleted"},"freedBytes":freed});
    if failed {
        value["reason"] = json!("io_error");
    }
    value
}

fn process_recheck(
    slots: Vec<Result<Staged, Value>>,
    context: &[PathBuf],
) -> Vec<Result<Staged, Value>> {
    let mut targets = slots
        .iter()
        .filter_map(|s| s.as_ref().ok())
        .flat_map(|s| s.moved.iter())
        .flat_map(|(original, quarantine)| [original.clone(), quarantine.clone()])
        .collect::<Vec<_>>();
    if targets.is_empty() {
        return slots;
    }
    targets.extend_from_slice(context);
    let running = inventory::budget::check()
        .and_then(|()| super::runtime_prune_processes::running_paths(&targets));
    let expired = inventory::budget::check().is_err();
    slots
        .into_iter()
        .map(|slot| match slot {
            Ok(staged) if expired => Err(restore(staged, RECHECK_TIMEOUT)),
            Ok(staged) => match &running {
                Err(_) => Err(restore(staged, "inspection_failed")),
                Ok(paths)
                    if staged.kind == "claude"
                        && paths.iter().any(|p| {
                            p == Path::new(super::runtime_prune_processes::UNKNOWN_CLAUDE)
                        }) =>
                {
                    Err(restore(staged, "inspection_failed"))
                }
                Ok(paths)
                    if staged.moved.iter().any(|(original, quarantine)| {
                        paths.iter().any(|path| {
                            inventory::overlaps(original, path)
                                || inventory::overlaps(quarantine, path)
                        })
                    }) =>
                {
                    Err(restore(staged, "running"))
                }
                Ok(_) => Ok(staged),
            },
            Err(value) => Err(value),
        })
        .collect()
}

#[cfg(test)]
fn delete(version: &Version) -> Value {
    process_recheck(vec![prepare(version)], &version.targets)
        .pop()
        .unwrap()
        .map(finish)
        .unwrap_or_else(|value| value)
}

fn before_deadline<T>(
    mut try_operation: impl FnMut() -> anyhow::Result<Option<T>>,
) -> anyhow::Result<T> {
    loop {
        inventory::budget::check()?;
        if let Some(result) = try_operation()? {
            inventory::budget::check()?;
            return Ok(result);
        }
        checked_operation!(RetrySleep, std::thread::sleep(Duration::from_millis(20)));
    }
}

fn inspect_snapshot<T>(
    path: &Path,
    inspect: impl FnOnce(&crate::session::store::RuntimeReferenceSnapshot) -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    let current = || {
        crate::session::store::try_with_session_store_lock(path, || {
            crate::session::store::runtime_references_locked_at(path)
        })
    };
    let snapshot = before_deadline(current)?;
    let result = inspect(&snapshot)?;
    ensure!(
        before_deadline(current)? == snapshot,
        "session references changed during inspection"
    );
    Ok(result)
}

/// What giving up undo records did, per requested version id.
#[derive(Default)]
struct Discarded {
    /// At least one of its undo records is gone (the owner's confirmation took effect, even if the
    /// rest of the request fails): its result carries `undoDiscarded: true`.
    touched: std::collections::BTreeSet<String>,
    /// A record could not be removed: refused with `io_error`, not deleted.
    failed: std::collections::BTreeSet<String>,
}

/// Remove the undo records that alone keep the requested `undo_only` versions. Called with the
/// component operation and runtime reference fences held. A failing record stops that version
/// only; the others go on.
fn discard_undo(ids: &[String], current: &inventory::Inventory) -> Discarded {
    let mut out = Discarded::default();
    for version in current.versions.iter().filter(|v| ids.contains(&v.id)) {
        if !version.blocked_reasons.iter().any(|reason| reason == "undo_only") {
            continue;
        }
        for undo in &version.undo {
            let removed = match undo {
                inventory::UndoRecord::AcpPrevious { session_id, file } => super::acp_runtime_repin::discard_previous(file, session_id),
                inventory::UndoRecord::ClaudePrevious { file } => match std::fs::remove_file(file) {
                    Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error.into()),
                    _ => Ok(()),
                },
                inventory::UndoRecord::PackageRun { run_id, session_id } => super::runtime_packages::discard_undo(run_id, session_id),
            };
            if let Err(error) = removed {
                eprintln!("cutex runtime prune: could not discard an undo record of {}: {error:#}", version.id);
                out.failed.insert(version.id.clone());
                break;
            }
            out.touched.insert(version.id.clone());
        }
        if !out.failed.contains(&version.id) {
            out.touched.insert(version.id.clone());
        }
    }
    out
}

/// Every requested id refused with `reason`; ids whose undo records went say so.
fn refused_all(ids: &[String], discarded: &Discarded, reason: &str) -> Value {
    let results = ids
        .iter()
        .map(|id| {
            let mut value = json!({"id":id,"status":"refused","freedBytes":0,"reason":reason});
            if discarded.touched.contains(id) {
                value["undoDiscarded"] = json!(true);
            }
            value
        })
        .collect::<Vec<_>>();
    json!({"freedBytes":0,"results":results})
}

pub fn execute(ids: &[String]) -> anyhow::Result<Value> {
    execute_with(ids, false)
}

/// Runtime-setup uninstall of one selected component version (`dir`) that nothing else keeps.
/// Without `deselect` it only checks. With it the caller holds the component operation lock:
/// under the runtime reference fence it rechecks, unselects, rechecks again and deletes.
pub(crate) fn uninstall_component(
    kind: &str,
    dir: &Path,
    deselect: Option<&mut dyn FnMut() -> anyhow::Result<()>>,
) -> anyhow::Result<Value> {
    use crate::upgrade::stage::UpgradeError;
    let _budget = inventory::budget::Scope::enter(plan::DEADLINE, Default::default());
    let home = crate::config::paths::runtime_dir().context(RecheckUnavailable)?;
    let layout = layout();
    let _references = before_deadline(crate::runtime::reference_guard::try_exclusive)
        .context(RecheckUnavailable)?;
    let path = crate::session::store::cutex_sessions_path().context(RecheckUnavailable)?;
    let inspect = || {
        inspect_snapshot(&path, |snapshot| {
            inventory::inspect_reference_snapshot(&home, layout.as_ref(), snapshot, None, false)
        })
        .context(RecheckUnavailable)
    };
    let wanted = inventory::normalized(dir);
    let find = |current: inventory::Inventory| {
        current.versions.into_iter().find(|version| {
            version.kind == kind
                && version.targets.len() == 1
                && inventory::normalized(&version.targets[0]) == wanted
        })
    };
    let refuse = |version: &Version| {
        let agents = version.reference_count > 0
            || version.blocked_reasons.iter().any(|reason| {
                matches!(
                    reason.as_str(),
                    "pinned" | "pinned_archived_only" | "repin_undo" | "upgrade_undo" | "rollback"
                )
            });
        let (code, message) = if agents {
            ("in_use_by_agents", "agents or their upgrade undo records still use this runtime version")
        } else {
            ("version_busy", "this runtime version cannot be removed now")
        };
        UpgradeError::boxed(
            409,
            code,
            format!("{message} ({})", version.blocked_reasons.join(", ")),
            json!({"references":version.references,"referenceCount":version.reference_count,
                "blockedReasons":version.blocked_reasons}),
        )
    };
    let version = find(inspect()?).ok_or_else(|| {
        UpgradeError::boxed(409, "version_changed", "this runtime version is no longer installed", json!({}))
    })?;
    if version.blocked_reasons.iter().any(|reason| reason != "selected") {
        return Err(refuse(&version));
    }
    let Some(deselect) = deselect else {
        return Ok(json!({"id":version.id}));
    };
    deselect()?;
    inventory::budget::forget_reads();
    let version = find(inspect()?).ok_or_else(|| {
        UpgradeError::boxed(409, "version_changed", "this runtime version is no longer installed", json!({}))
    })?;
    if !version.can_prune {
        return Err(refuse(&version));
    }
    let result = process_recheck(vec![prepare(&version)], &version.targets)
        .pop()
        .expect("one slot")
        .map(finish)
        .unwrap_or_else(|value| value);
    Ok(result)
}

pub fn execute_with(ids: &[String], discard: bool) -> anyhow::Result<Value> {
    ensure!(
        !ids.is_empty() && ids.len() <= 100,
        "select between 1 and 100 runtime versions"
    );
    ensure!(
        ids.iter()
            .all(|id| id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit())),
        "invalid runtime id"
    );
    let mut unique = std::collections::HashSet::new();
    ensure!(
        ids.iter().all(|id| unique.insert(id)),
        "duplicate runtime id"
    );
    let budget = inventory::budget::Scope::enter(plan::DEADLINE, Default::default());
    let home = crate::config::paths::runtime_dir().context(RecheckUnavailable)?;
    let layout = layout();
    let _upgrade = layout
        .as_ref()
        .map(|layout| {
            crate::upgrade::state::OperationLock::try_acquire(layout)
                .and_then(|guard| guard.context("runtime operation busy"))
        })
        .transpose()
        .context(RecheckUnavailable)?;
    let _references = before_deadline(crate::runtime::reference_guard::try_exclusive)
        .context(RecheckUnavailable)?;
    let path = crate::session::store::cutex_sessions_path().context(RecheckUnavailable)?;
    // Snapshot under the store's normal read lock, then do all filesystem/process
    // work outside the writer lock. Component/reference fences still exclude pins.
    let inspect = || {
        inspect_snapshot(&path, |snapshot| {
            inventory::inspect_reference_snapshot(&home, layout.as_ref(), snapshot, None, false)
        })
        .context(RecheckUnavailable)
    };
    let mut current = inspect()?;
    inventory::budget::check()?;
    // Ids are content identities: a version's id is unchanged by discarding its undo records.
    let discarded = if discard { discard_undo(ids, &current) } else { Discarded::default() };
    let released = &discarded.touched;
    if !released.is_empty() {
        // Undo records are gone already: a failing recheck answers per id (200) so the client
        // still learns which undo records went, rather than a bare 503.
        inventory::budget::forget_reads();
        match inspect().and_then(|again| inventory::budget::check().map(|()| again)) {
            Ok(again) => current = again,
            Err(error) => {
                let reason = if error.is::<inventory::budget::DeadlineExceeded>() { RECHECK_TIMEOUT } else { RECHECK_UNAVAILABLE };
                return Ok(refused_all(ids, &discarded, reason));
            }
        }
    }
    let mut slots = Vec::new();
    for id in ids {
        if inventory::budget::check().is_err() {
            slots.push(Err(
                json!({"id":id,"status":"refused","freedBytes":0,"reason":RECHECK_TIMEOUT}),
            ));
            continue;
        }
        let slot = match current.versions.iter().find(|version| version.id == *id) {
            _ if discarded.failed.contains(id) => Err(json!({"id":id,"status":"refused","freedBytes":0,"reason":"io_error"})),
            None => Err(json!({"id":id,"status":"refused","freedBytes":0,"reason":"not_found"})),
            Some(version) if !version.can_prune => Err(
                json!({"id":id,"status":"refused","freedBytes":0,"reason":version.blocked_reasons.first().map(String::as_str).unwrap_or("inspection_failed")}),
            ),
            Some(version) => prepare(version),
        };
        slots.push(slot);
    }
    let context = current
        .versions
        .iter()
        .flat_map(|v| v.targets.iter().cloned())
        .collect::<Vec<_>>();
    let mut slots = process_recheck(slots, &context);
    if inventory::budget::check().is_err() {
        slots = slots
            .into_iter()
            .map(|slot| slot.and_then(|staged| Err(restore(staged, RECHECK_TIMEOUT))))
            .collect();
    }
    drop(budget);
    // Unlink outside the session writer lock. The reference + component fences still exclude new
    // references, while unrelated session persistence can proceed during a large directory removal.
    let results = slots
        .into_iter()
        .map(|slot| slot.map(finish).unwrap_or_else(|value| value))
        .collect::<Vec<_>>();
    let freed = results
        .iter()
        .map(|value| value["freedBytes"].as_u64().unwrap_or(0))
        .sum::<u64>();
    let results = results
        .into_iter()
        .map(|mut value| {
            if value["id"].as_str().is_some_and(|id| released.contains(id)) {
                value["undoDiscarded"] = json!(true);
            }
            value
        })
        .collect::<Vec<_>>();
    Ok(json!({"freedBytes":freed,"results":results}))
}

pub fn handle(stream: &mut TcpStream, request: &SimpleHttpRequest) -> anyhow::Result<()> {
    let trace = std::sync::Arc::new(inventory::timing::Trace::default());
    let _timing_scope = inventory::timing::Scope::enter(trace.clone());
    let mut timing = (request.method == "GET").then_some(trace);
    let result = match request.method.as_str() {
        "GET" => (|| {
            let home = crate::config::paths::runtime_dir()?;
            let layout = layout();
            let path = crate::session::store::cutex_sessions_path()?;
            let key = home.clone();
            let job = plan::start(key, move || {
                let snapshot_stage = inventory::timing::stage("session_snapshot");
                let store = crate::session::store::runtime_references_at(&path)?;
                drop(snapshot_stage);
                let list = inventory::inspect_reference_snapshot(
                    &home,
                    layout.as_ref(),
                    &store,
                    None,
                    true,
                )?;
                Ok(json!({"versions":list.versions}))
            })?;
            timing = Some(job.trace.clone());
            plan::wait(stream, &job, plan::DEADLINE)
        })(),
        "POST" => (|| {
            let body: Request = serde_json::from_slice(&request.body)?;
            execute_with(&body.ids, body.discard_undo)
        })(),
        _ => {
            return super::server::write_v2_error(
                stream,
                405,
                "Method Not Allowed",
                "method_not_allowed",
                "use GET or POST /v2/runtimes/prune",
                false,
                json!({}),
            );
        }
    };
    let _diagnostics =
        timing.map(|trace| super::error_log::operation_scope("runtimePrune", trace.snapshot()));
    match result {
        Ok(body) => write_json_response(stream, 200, "OK", &body),
        Err(error)
            if error.is::<inventory::budget::DeadlineExceeded>() && request.method == "POST" =>
        {
            super::server::write_v2_error(
                stream,
                503,
                "Service Unavailable",
                RECHECK_TIMEOUT,
                "runtime cleanup recheck exceeded its deadline; refresh and retry",
                true,
                json!({}),
            )
        }
        Err(error) if request.method == "POST" && error.is::<RecheckUnavailable>() => {
            super::server::write_v2_error(
                stream,
                503,
                "Service Unavailable",
                RECHECK_UNAVAILABLE,
                "runtime cleanup could not verify current references; refresh and retry",
                true,
                json!({}),
            )
        }
        Err(_) => super::server::write_v2_error(
            stream,
            if request.method == "GET" { 503 } else { 409 },
            if request.method == "GET" {
                "Service Unavailable"
            } else {
                "Conflict"
            },
            if request.method == "GET" {
                "runtime_prune_unavailable"
            } else {
                "runtime_prune_refused"
            },
            "runtime cleanup could not establish current authority; refresh and retry",
            request.method == "GET",
            json!({}),
        ),
    }
}

#[cfg(test)]
#[path = "runtime_prune_tests.rs"]
mod tests;

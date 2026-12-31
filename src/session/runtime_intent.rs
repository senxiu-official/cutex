//! Durable runtime online intent and restore candidates after an unclean stop
//! (capability `runtime-restore-candidates`).
//!
//! Linux host, 2026-10-13: after a power loss nothing said which agents had been
//! online, so the owner brought ~20 back by hand. This store keeps the owner's
//! intent: an agent is added when its runtime goes online (owner, CLI, auto
//! wake) and removed only on a requested `cutex/runtime/offline` / `close`
//! (or archive / delete). Process death and host shutdown never clear it.
//!
//! On Management startup, after dead runtimes were reconciled, every intended
//! agent that is no longer online (and not archived) becomes a restore
//! candidate: the previous stop was unclean (host reboot, crash, killed
//! service). `GET /v2/runtimes/restore-candidates` lists them; the owner
//! restores them through the ordinary `cutex/runtime/online` or dismisses the
//! list (`DELETE`), which also drops the dismissed agents' intent. Management
//! automatically restores eligible daemon-owned ACP runtimes only with a
//! matching local identity: kernel boot ID on Linux or macOS, and interactive
//! logon identity on Windows. Old intents without that proof stay on the restore list.
//!
//! File: `<cutex runtime dir>/runtime-intent/online.json`, created on the
//! first write. Only Management writes it (one process; a process-local lock
//! orders writers).

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::session::model::{CutexSessionRecord, CutexSessionStore};

mod maintenance;
pub use maintenance::reserve_boot_online_admission;

pub const PATH: &str = "/v2/runtimes/restore-candidates";
pub const CAPABILITY: &str = "runtime-restore-candidates";

static LOCK: Mutex<()> = Mutex::new(());

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OnlineIntent {
    pub last_online_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restore_epoch: Option<String>,
}

impl OnlineIntent {
    /// Check the individual intent so that a second daemon restart after a
    /// reboot does not pick up intents still awaiting the owner's restore.
    pub fn matches_restore_epoch(&self, current: &str) -> bool {
        !current.is_empty() && self.restore_epoch.as_deref() == Some(current)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UncleanStop {
    /// When a Management start found intended runtimes offline.
    pub detected_at: String,
    /// `host_rebooted` (boot or interactive logon changed) or
    /// `runtimes_exited` (no known boot or logon change).
    pub reason: String,
    pub candidates: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IntentState {
    #[serde(default)]
    pub version: u32,
    #[serde(default)]
    pub intents: BTreeMap<String, OnlineIntent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unclean: Option<UncleanStop>,
    /// Host boot time seen by the last Management start (RFC 3339).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boot_time: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    boot_online: Option<BootOnline>,
}

impl IntentState {
    /// A current ACP intent cannot authorize recovery against a stale boot
    /// record. Startup detection must first reconcile the boot epoch.
    pub fn acp_restore_pending(&self, epoch: &str, id: &str) -> bool {
        self.intents.get(id).is_some_and(|intent| intent.matches_restore_epoch(epoch))
            && self.boot_online.as_ref().is_none_or(|boot| {
                boot.epoch == epoch && !boot.failures.contains_key(id)
            })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BootOnline {
    epoch: String,
    detected_at: String,
    pending: BTreeSet<String>,
    failures: BTreeMap<String, String>,
    // A waiting worker has not claimed a start. Unlike failures these
    // reasons are visible to the owner without blocking another admission.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    deferred: BTreeMap<String, String>,
}

pub fn store_path() -> anyhow::Result<PathBuf> {
    Ok(crate::config::paths::runtime_dir()?.join("runtime-intent").join("online.json"))
}

fn load_at(path: &Path) -> anyhow::Result<IntentState> {
    match std::fs::read(path) {
        Ok(bytes) => Ok(serde_json::from_slice(&bytes)?),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(IntentState::default()),
        Err(error) => Err(error.into()),
    }
}

fn save_at(path: &Path, state: &IntentState) -> anyhow::Result<()> {
    if let Some(parent) = path.parent() {
        crate::profiles::materialize::create_private_dir_all(parent)?;
    }
    let mut state = state.clone();
    state.version = 1;
    crate::config::atomic::write_private_pretty_json_atomic(path, &state, "runtime online intent")
}

/// Read-modify-write under the process lock. A missing file stays missing
/// when `update` reports no change.
fn update_at<T>(path: &Path, update: impl FnOnce(&mut IntentState) -> (bool, T)) -> anyhow::Result<T> {
    let _guard = LOCK.lock().map_err(|_| anyhow::anyhow!("runtime intent lock poisoned"))?;
    let mut state = load_at(path)?;
    let (changed, value) = update(&mut state);
    if changed {
        save_at(path, &state)?;
    }
    Ok(value)
}

// ---------------------------------------------------------------------------
// Intent

pub fn note_online_at(path: &Path, cutex_session_id: &str, now: &str) -> anyhow::Result<()> {
    let restore_epoch = crate::platform::restore_epoch::current();
    note_online_with_epoch(path, cutex_session_id, now, restore_epoch.as_deref())
}

fn note_online_with_epoch(
    path: &Path,
    cutex_session_id: &str,
    now: &str,
    restore_epoch: Option<&str>,
) -> anyhow::Result<()> {
    update_at(path, |state| {
        state.intents.insert(cutex_session_id.to_string(), OnlineIntent {
            last_online_at: now.to_string(),
            restore_epoch: restore_epoch.map(str::to_owned),
        });
        if let Some(boot) = state.boot_online.as_mut() {
            boot.pending.remove(cutex_session_id);
            boot.failures.remove(cutex_session_id);
            boot.deferred.remove(cutex_session_id);
        }
        (true, ())
    })
}

pub fn note_offline_at(path: &Path, cutex_session_id: &str) -> anyhow::Result<()> {
    update_at(path, |state| {
        let mut changed = state.intents.remove(cutex_session_id).is_some();
        if let Some(boot) = state.boot_online.as_mut() {
            changed |= boot.pending.remove(cutex_session_id);
            changed |= boot.failures.remove(cutex_session_id).is_some();
            changed |= boot.deferred.remove(cutex_session_id).is_some();
        }
        if let Some(unclean) = &mut state.unclean {
            let before = unclean.candidates.len();
            unclean.candidates.retain(|id| id != cutex_session_id);
            changed |= unclean.candidates.len() != before;
        }
        (changed, ())
    })
}

/// The current intent store (empty when it does not exist yet).
pub fn load() -> anyhow::Result<IntentState> {
    let path = store_path()?;
    let _guard = LOCK.lock().map_err(|_| anyhow::anyhow!("runtime intent lock poisoned"))?;
    load_at(&path)
}

/// Best effort: the runtime went online (never fails the request).
pub fn note_online(cutex_session_id: &str) {
    let result = store_path()
        .and_then(|path| note_online_at(&path, cutex_session_id, &chrono::Utc::now().to_rfc3339()));
    if let Err(error) = result {
        eprintln!("runtime intent: could not record {cutex_session_id} online: {error:#}");
    }
}

/// Best effort: an offline / close / archive was requested.
pub fn note_offline(cutex_session_id: &str) {
    let result = store_path().and_then(|path| note_offline_at(&path, cutex_session_id));
    if let Err(error) = result {
        eprintln!("runtime intent: could not record {cutex_session_id} offline: {error:#}");
    }
}

// ---------------------------------------------------------------------------
// Startup detection

/// Whether the record's runtime counts as online now: a binding whose
/// process is not proven gone (previous boot, exited, reused PID).
pub fn record_online(record: &CutexSessionRecord) -> bool {
    record.app_server_runtime.is_some()
        && !crate::session::boot_fence::with_host_probe(|host| crate::session::boot_fence::binding_is_proven_gone(record, host))
}

/// [`record_online`] with this process's runtime view, for every answer given
/// while Management runs. A Claude session keeps no `app_server_runtime`
/// binding: its adapter connection, live at the record's generation, is the
/// only evidence (what `runtime.status` of the session resource reports).
pub fn record_online_with(record: &CutexSessionRecord, load_status: crate::management::server::ManagementRuntimeStatusLoader) -> bool {
    if record.claude_session.is_none() {
        return record_online(record);
    }
    load_status(&record.cutex_session_id)
        .ok()
        .flatten()
        .is_some_and(|status| status.connected && status.runtime_generation == record.runtime_generation)
}

fn candidate_ids(state: &IntentState, sessions: &CutexSessionStore, online: &dyn Fn(&CutexSessionRecord) -> bool) -> Vec<String> {
    state
        .intents
        .keys()
        .filter(|id| sessions.sessions.get(*id).is_some_and(|record| !crate::agent_management::agent_execution_blocked(&record) && !online(record)))
        .cloned()
        .collect()
}

/// Management startup (after dead runtimes were reconciled): record an
/// unclean stop when intended runtimes are offline. Candidates of an earlier,
/// undismissed unclean stop are kept. Returns the candidate count.
pub fn detect_unclean_stop_at(
    path: &Path,
    sessions: &CutexSessionStore,
    online: &dyn Fn(&CutexSessionRecord) -> bool,
    boot_time: Option<&str>,
    restore_epoch: Option<&str>,
    now: &str,
) -> anyhow::Result<usize> {
    detect_startup_at(path, sessions, online, boot_time, restore_epoch, now, None)
}

fn detect_startup_at(
    path: &Path,
    sessions: &CutexSessionStore,
    online: &dyn Fn(&CutexSessionRecord) -> bool,
    boot_time: Option<&str>,
    restore_epoch: Option<&str>,
    now: &str,
    local_host: Option<&str>,
) -> anyhow::Result<usize> {
    update_at(path, |state| {
        let boot_changed = matches!((state.boot_time.as_deref(), boot_time), (Some(previous), Some(current)) if !same_boot(previous, current));
        let mut changed = boot_time.is_some() && state.boot_time.as_deref() != boot_time;
        if let Some(boot_time) = boot_time {
            state.boot_time = Some(boot_time.to_string());
        }
        // Agents archived or deleted since are no longer intended.
        let before = state.intents.len();
        state.intents.retain(|id, _| sessions.sessions.get(id).is_some_and(|record| !crate::agent_management::agent_execution_blocked(&record)));
        changed |= state.intents.len() != before;
        let fresh = candidate_ids(state, sessions, online);
        let epoch_changed = restore_epoch.is_some_and(|current| fresh.iter().any(|id| {
            state.intents[id].restore_epoch.as_deref().is_some_and(|previous| previous != current)
        }));
        if let (Some(host), Some(epoch)) = (local_host, restore_epoch) {
            let previous = state.boot_online.as_ref().map(|boot| boot.epoch.as_str());
            if previous != Some(epoch) {
                let rebooted = previous.is_some() || boot_changed || epoch_changed;
                state.boot_online = Some(BootOnline {
                    epoch: epoch.to_owned(),
                    detected_at: now.to_owned(),
                    pending: sessions.sessions.values()
                        .filter(|record| rebooted
                            && crate::runtime::lifecycle::cutex_session_host_is_local(&record.host_id, host)
                            && !crate::agent_management::agent_execution_blocked(record)
                            && record.effective_auto_online_on_boot()
                            && !online(record))
                        .map(|record| record.cutex_session_id.clone())
                        .collect(),
                    failures: BTreeMap::new(),
                    deferred: BTreeMap::new(),
                });
                changed = true;
            } else if let Some(boot) = state.boot_online.as_mut() {
                // A previous daemon's admission wait no longer exists.
                changed |= !boot.deferred.is_empty();
                boot.deferred.clear();
            }
        }
        if fresh.is_empty() {
            return (changed, state.unclean.as_ref().map_or(0, |u| u.candidates.len()));
        }
        let reason = if boot_changed || epoch_changed { "host_rebooted" } else { "runtimes_exited" };
        let unclean = state.unclean.get_or_insert_with(|| UncleanStop {
            detected_at: now.to_string(),
            reason: reason.to_string(),
            candidates: Vec::new(),
        });
        let mut all: BTreeSet<String> = unclean.candidates.iter().cloned().collect();
        all.extend(fresh);
        unclean.candidates = all.into_iter().collect();
        if boot_changed || epoch_changed {
            unclean.reason = reason.to_string();
        }
        (true, unclean.candidates.len())
    })
}

/// Boot times are derived from uptime and may jitter by a second or two.
fn same_boot(previous: &str, current: &str) -> bool {
    match (chrono::DateTime::parse_from_rfc3339(previous), chrono::DateTime::parse_from_rfc3339(current)) {
        (Ok(previous), Ok(current)) => (previous - current).num_seconds().abs() <= 30,
        _ => previous == current,
    }
}

/// Management startup with the real host and session store (best effort).
pub fn detect_unclean_stop_at_startup() {
    let result = (|| -> anyhow::Result<usize> {
        let sessions = crate::session::store::load_cutex_session_store()?;
        let restore_epoch = crate::platform::restore_epoch::current();
        crate::session::boot_fence::with_host_probe(|host| {
            let boot = host.boot_time.map(|time| time.to_rfc3339());
            let online = |record: &CutexSessionRecord| {
                record.app_server_runtime.is_some()
                    && !crate::session::boot_fence::binding_is_proven_gone(record, host)
            };
            detect_startup_at(
                &store_path()?, &sessions, &online, boot.as_deref(),
                restore_epoch.as_deref(), &chrono::Utc::now().to_rfc3339(),
                Some(&crate::platform::host::current_host_name()),
            )
        })
    })();
    match result {
        Ok(0) => {}
        Ok(count) => println!("runtime restore: {count} agent(s) were online before an unclean stop"),
        Err(error) => eprintln!("runtime restore detection warning: {error:#}"),
    }
}

pub fn pending_boot_online(epoch: &str) -> anyhow::Result<BTreeSet<String>> {
    Ok(load()?.boot_online.filter(|boot| boot.epoch == epoch)
        .map(|boot| boot.pending).unwrap_or_default())
}

/// Publish or clear a temporary admission reason only for this worker's
/// original pending request. ACP carries its exact intent, boot its epoch.
/// False means the worker must retire without launching or writing again.
pub fn set_restore_deferred(
    epoch: &str, id: &str, acp: Option<&OnlineIntent>, reason: Option<&str>,
) -> anyhow::Result<bool> {
    set_restore_deferred_at(&store_path()?, epoch, id, acp, reason)
}

fn set_restore_deferred_at(
    path: &Path, epoch: &str, id: &str, acp: Option<&OnlineIntent>, reason: Option<&str>,
) -> anyhow::Result<bool> {
    update_at(path, |state| {
        let Some(boot) = state.boot_online.as_mut().filter(|boot| boot.epoch == epoch) else {
            return (false, false);
        };
        let pending = match acp {
            Some(expected) => expected.matches_restore_epoch(epoch) && state.intents.get(id) == Some(expected),
            None => boot.pending.contains(id),
        };
        if !pending || boot.failures.contains_key(id) {
            return (false, false);
        }
        let changed = match reason {
            Some(code) if boot.deferred.get(id).is_none_or(|old| old != code) => {
                boot.deferred.insert(id.to_owned(), code.to_owned());
                true
            }
            Some(_) => false,
            None => boot.deferred.remove(id).is_some(),
        };
        (changed, true)
    })
}

/// A workspace migration may encounter an offline runtime before the startup
/// recovery workers get a chance to run. Check the same startup state here.
pub fn startup_wants_online(record: &CutexSessionRecord) -> anyhow::Result<bool> {
    let Some(epoch) = crate::platform::restore_epoch::current() else { return Ok(false); };
    let state = load()?;
    let id = &record.cutex_session_id;
    let same_boot_acp = record.dsh_session.as_ref().is_some_and(crate::runtime::dsh::uses_daemon_transport)
        && state.acp_restore_pending(&epoch, id);
    let opted_in = state.boot_online.as_ref()
        .is_some_and(|boot| boot.epoch == epoch && boot.pending.contains(id))
        && record.effective_auto_online_on_boot();
    Ok(same_boot_acp || opted_in)
}

/// Consume the plan before a launch. A daemon crash or restart does not retry
/// a request that may already have reached a runtime.
pub fn claim_boot_online(epoch: &str, id: &str) -> anyhow::Result<bool> {
    claim_boot_online_at(&store_path()?, epoch, id, None)
}

pub fn fail_pending_boot_online(epoch: &str, id: &str, reason: &str) -> anyhow::Result<()> {
    claim_boot_online_at(&store_path()?, epoch, id, Some(reason)).map(|_| ())
}

fn claim_boot_online_at(path: &Path, epoch: &str, id: &str, failure: Option<&str>) -> anyhow::Result<bool> {
    update_at(path, |state| {
        let Some(boot) = state.boot_online.as_mut().filter(|boot| boot.epoch == epoch) else {
            return (false, false);
        };
        if !boot.pending.remove(id) {
            return (false, false);
        }
        boot.deferred.remove(id);
        if let Some(reason) = failure {
            boot.failures.insert(id.to_owned(), reason.to_owned());
        }
        (true, true)
    })
}

/// Called under the same session reservation as the claim, only when
/// admission declined before publication. Never renew an older boot epoch.
pub fn defer_claimed_boot_online(epoch: &str, id: &str) -> anyhow::Result<bool> {
    update_at(&store_path()?, |state| {
        let Some(boot) = state.boot_online.as_mut().filter(|boot| boot.epoch == epoch) else {
            return (false, false);
        };
        if boot.failures.contains_key(id) {
            return (false, false);
        }
        (boot.pending.insert(id.to_owned()), true)
    })
}

pub fn note_acp_restore_failure(epoch: &str, id: &str, expected: &OnlineIntent, reason: &str) -> anyhow::Result<()> {
    note_acp_restore_failure_at(&store_path()?, epoch, id, expected, reason)
}

fn note_acp_restore_failure_at(path: &Path, epoch: &str, id: &str, expected: &OnlineIntent, reason: &str) -> anyhow::Result<()> {
    update_at(path, |state| {
        if state.intents.get(id) != Some(expected) || !state.acp_restore_pending(epoch, id) {
            return (false, ());
        }
        let Some(boot) = state.boot_online.as_mut().filter(|boot| boot.epoch == epoch) else {
            return (false, ());
        };
        boot.deferred.remove(id);
        boot.failures.insert(id.to_owned(), reason.to_owned());
        (true, ())
    })
}

pub fn note_boot_online_failure(epoch: &str, id: &str, reason: &str) -> anyhow::Result<()> {
    note_boot_online_failure_at(&store_path()?, epoch, id, reason)
}

fn note_boot_online_failure_at(path: &Path, epoch: &str, id: &str, reason: &str) -> anyhow::Result<()> {
    update_at(path, |state| {
        let Some(boot) = state.boot_online.as_mut().filter(|boot| boot.epoch == epoch) else {
            return (false, ());
        };
        boot.deferred.remove(id);
        boot.failures.insert(id.to_owned(), reason.to_owned());
        (true, ())
    })
}

// ---------------------------------------------------------------------------
// Resource

/// `GET /v2/runtimes/restore-candidates`. Candidates that are online again,
/// archived, deleted or no longer intended are left out.
pub fn candidates_resource_at(
    path: &Path,
    sessions: &CutexSessionStore,
    online: &dyn Fn(&CutexSessionRecord) -> bool,
    host_id: &str,
) -> anyhow::Result<Value> {
    let state = {
        let _guard = LOCK.lock().map_err(|_| anyhow::anyhow!("runtime intent lock poisoned"))?;
        load_at(path)?
    };
    let mut ids: BTreeSet<&String> = state.unclean.iter().flat_map(|stop| &stop.candidates).collect();
    if let Some(boot) = &state.boot_online {
        ids.extend(boot.failures.keys());
        ids.extend(boot.deferred.keys());
    }
    let items: Vec<Value> = ids.into_iter()
        .filter_map(|id| {
            let intent = state.intents.get(id);
            let boot = state.boot_online.as_ref();
            let failure = boot.and_then(|boot| boot.failures.get(id));
            let deferred = boot.and_then(|boot| boot.deferred.get(id));
            if intent.is_none() && failure.is_none() && deferred.is_none() { return None; }
            let record = sessions.sessions.get(id)?;
            (!crate::agent_management::agent_execution_blocked(&record) && !online(record)).then(|| {
                let mut item = json!({
                    "cutexSessionId": id,
                    "displayName": crate::session::metadata::cutex_session_display_name(record),
                    "lastOnlineAt": intent.map(|intent| &intent.last_online_at),
                });
                // Older clients read both reasons here. A terminal failure wins
                // even when a stale wait is present for the same session.
                if let Some(code) = failure.or(deferred) {
                    item["autoOnlineFailure"] = json!(code);
                    if failure.is_none() {
                        item["autoOnlineWaiting"] = json!(true);
                    }
                }
                item
            })
        })
        .collect();
    let unclean_since = state.unclean.as_ref().map(|stop| &stop.detected_at)
        .or_else(|| state.boot_online.as_ref().map(|boot| &boot.detected_at));
    let reason = state.unclean.as_ref().map(|stop| stop.reason.as_str()).unwrap_or("host_rebooted");
    Ok(json!({
        "hostId": host_id,
        "uncleanSince": if items.is_empty() { Value::Null } else { json!(unclean_since) },
        "reason": if items.is_empty() { Value::Null } else { json!(reason) },
        "items": items,
    }))
}

/// `DELETE /v2/runtimes/restore-candidates`: forget the unclean stop and the
/// intent of every listed agent still offline (the owner chose not to
/// restore them). Returns how many were dismissed.
pub fn dismiss_at(
    path: &Path,
    sessions: &CutexSessionStore,
    online: &dyn Fn(&CutexSessionRecord) -> bool,
) -> anyhow::Result<usize> {
    update_at(path, |state| {
        let unclean = state.unclean.take();
        let mut ids: BTreeSet<String> = unclean.iter().flat_map(|stop| stop.candidates.iter().cloned()).collect();
        if let Some(boot) = &state.boot_online {
            ids.extend(boot.failures.keys().cloned());
            ids.extend(boot.deferred.keys().cloned());
        }
        let mut dismissed = 0;
        for id in &ids {
            let offline = sessions.sessions.get(id).is_none_or(|record| crate::agent_management::agent_execution_blocked(&record) || !online(record));
            if offline {
                let mut removed = state.intents.remove(id).is_some();
                if let Some(boot) = state.boot_online.as_mut() {
                    removed |= boot.failures.remove(id).is_some();
                    removed |= boot.deferred.remove(id).is_some();
                    boot.pending.remove(id);
                }
                dismissed += usize::from(removed);
            }
        }
        (unclean.is_some() || dismissed != 0, dismissed)
    })
}

pub fn is_path(path: &str) -> bool {
    path == PATH
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store(ids: &[&str]) -> CutexSessionStore {
        let mut sessions = CutexSessionStore::default();
        for id in ids {
            let record = CutexSessionRecord::new(
                (*id).into(),
                Some(uuid::Uuid::new_v4().to_string()),
                "private".into(),
                "/private".into(),
                None,
            )
            .unwrap();
            sessions.sessions.insert((*id).into(), record);
        }
        sessions
    }

    fn temp() -> PathBuf {
        std::env::temp_dir().join(format!("cutex-runtime-intent-{}", uuid::Uuid::new_v4())).join("online.json")
    }

    #[test]
    fn boot_auto_online_is_opt_in_and_claimed_once_with_manual_failure_fallback() {
        let path = temp();
        let mut sessions = store(&["cutex.auto", "cutex.manual", "cutex.archived", "cutex.stopped"]);
        for id in ["cutex.auto", "cutex.archived", "cutex.stopped"] {
            sessions.sessions.get_mut(id).unwrap().auto_online_on_boot = Some(true);
        }
        sessions.sessions.get_mut("cutex.archived").unwrap().archive_state = crate::session::model::CutexSessionArchiveState::Retired;
        let host = sessions.sessions["cutex.auto"].host_id.clone();
        let offline = |_: &CutexSessionRecord| false;
        detect_startup_at(&path, &sessions, &offline, None, Some("boot-1"), "t0", Some(&host)).unwrap();
        assert!(load_at(&path).unwrap().boot_online.unwrap().pending.is_empty());
        note_online_with_epoch(&path, "cutex.manual", "t1", Some("boot-1")).unwrap();
        detect_startup_at(&path, &sessions, &offline, None, Some("boot-2"), "t2", Some(&host)).unwrap();
        let boot = load_at(&path).unwrap().boot_online.unwrap();
        assert_eq!(boot.pending, BTreeSet::from(["cutex.auto".into(), "cutex.stopped".into()]));
        note_offline_at(&path, "cutex.stopped").unwrap();
        assert!(!claim_boot_online_at(&path, "boot-1", "cutex.auto", None).unwrap());
        assert!(claim_boot_online_at(&path, "boot-2", "cutex.auto", None).unwrap());
        note_boot_online_failure_at(&path, "boot-2", "cutex.auto", "runtime_unavailable").unwrap();
        detect_startup_at(&path, &sessions, &offline, None, Some("boot-2"), "t3", Some(&host)).unwrap();
        assert!(!claim_boot_online_at(&path, "boot-2", "cutex.auto", None).unwrap());
        assert!(!claim_boot_online_at(&path, "boot-2", "cutex.stopped", None).unwrap());
        let candidates = candidates_resource_at(&path, &sessions, &offline, &host).unwrap();
        assert_eq!(candidates["items"][0]["autoOnlineFailure"], "runtime_unavailable");
        assert!(candidates["items"][0]["lastOnlineAt"].is_null());
        assert_eq!(candidates["items"][1]["cutexSessionId"], "cutex.manual");
        assert_eq!(dismiss_at(&path, &sessions, &offline).unwrap(), 2);
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    #[test]
    fn startup_failures_surface_offline_agents_without_retry_or_stale_failure() {
        if crate::test_support::test_runs_in_private_home(
            "session::runtime_intent::tests::startup_failures_surface_offline_agents_without_retry_or_stale_failure",
        ) {
            return;
        }
        let path = temp();
        let mut sessions = store(&["cutex.acp", "cutex.boot"]);
        sessions.sessions.get_mut("cutex.boot").unwrap().auto_online_on_boot = Some(true);
        let host = sessions.sessions["cutex.boot"].host_id.clone();
        let offline = |_: &CutexSessionRecord| false;
        detect_startup_at(&path, &sessions, &offline, None, Some("boot-1"), "t0", Some(&host)).unwrap();
        detect_startup_at(&path, &sessions, &offline, None, Some("boot-2"), "t1", Some(&host)).unwrap();
        assert!(claim_boot_online_at(&path, "boot-2", "cutex.boot", Some("maintenance_in_progress")).unwrap());
        assert!(!claim_boot_online_at(&path, "boot-2", "cutex.boot", None).unwrap());

        note_online_with_epoch(&path, "cutex.acp", "t2", Some("boot-2")).unwrap();
        let expected = load_at(&path).unwrap().intents["cutex.acp"].clone();
        let timeout = "workspace_migration_wait_timeout";
        note_acp_restore_failure_at(&path, "boot-2", "cutex.acp", &expected, timeout).unwrap();
        detect_startup_at(&path, &sessions, &offline, None, Some("boot-2"), "t3", Some(&host)).unwrap();
        assert!(!load_at(&path).unwrap().acp_restore_pending("boot-2", "cutex.acp"));
        let candidates = candidates_resource_at(&path, &sessions, &offline, &host).unwrap();
        assert_eq!(candidates["items"][0]["autoOnlineFailure"], timeout);
        assert_eq!(candidates["items"][1]["autoOnlineFailure"], "maintenance_in_progress");
        assert!(candidates["items"][1]["lastOnlineAt"].is_null());

        note_online_with_epoch(&path, "cutex.acp", "t4", Some("boot-2")).unwrap();
        note_acp_restore_failure_at(&path, "boot-2", "cutex.acp", &expected, timeout).unwrap();
        assert!(load_at(&path).unwrap().acp_restore_pending("boot-2", "cutex.acp"));
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    #[test]
    fn current_acp_intent_waits_for_stale_boot_epoch_to_be_reconciled() {
        let path = temp();
        let id = "cutex.acp";
        let sessions = store(&[id]);
        let host = &sessions.sessions[id].host_id;
        let offline = |_: &CutexSessionRecord| false;
        detect_startup_at(&path, &sessions, &offline, None, Some("old"), "t0", Some(host)).unwrap();
        note_online_with_epoch(&path, id, "t1", Some("now")).unwrap();
        let state = load_at(&path).unwrap();
        let intent = &state.intents[id];
        assert!(intent.matches_restore_epoch("now"));
        assert!(!state.acp_restore_pending("now", id));
        assert!(!set_restore_deferred_at(&path, "now", id, Some(intent), Some("admission_busy")).unwrap());
        assert_eq!(load_at(&path).unwrap(), state);

        detect_startup_at(&path, &sessions, &offline, None, Some("now"), "t2", Some(host)).unwrap();
        assert!(load_at(&path).unwrap().acp_restore_pending("now", id));
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    #[test]
    fn restore_candidate_waiting_flag_requires_deferred_without_a_terminal_failure() {
        let path = temp();
        let sessions = store(&["cutex.busy", "cutex.failed", "cutex.manual", "cutex.waiting"]);
        let host = sessions.sessions["cutex.busy"].host_id.clone();
        let offline = |_: &CutexSessionRecord| false;
        note_online_with_epoch(&path, "cutex.manual", "t0", Some("now")).unwrap();
        detect_startup_at(&path, &sessions, &offline, None, Some("now"), "t1", Some(&host)).unwrap();
        let mut state = load_at(&path).unwrap();
        let boot = state.boot_online.as_mut().unwrap();
        boot.deferred.insert("cutex.busy".into(), "admission_busy".into());
        boot.deferred.insert("cutex.waiting".into(), "maintenance_in_progress".into());
        // A stale deferred entry must not override a failure, even if another
        // session is still waiting with that very same failure code.
        boot.deferred.insert("cutex.failed".into(), "admission_busy".into());
        boot.failures.insert("cutex.failed".into(), "maintenance_in_progress".into());
        save_at(&path, &state).unwrap();

        let body = candidates_resource_at(&path, &sessions, &offline, &host).unwrap();
        let items = body["items"].as_array().unwrap();
        assert_eq!(items.len(), 4);
        let item = |id: &str| items.iter().find(|row| row["cutexSessionId"] == id).unwrap();
        assert_eq!(item("cutex.busy")["autoOnlineFailure"], "admission_busy");
        assert_eq!(item("cutex.busy")["autoOnlineWaiting"], true);
        assert_eq!(item("cutex.waiting")["autoOnlineFailure"], "maintenance_in_progress");
        assert_eq!(item("cutex.waiting")["autoOnlineWaiting"], true);
        assert_eq!(item("cutex.failed")["autoOnlineFailure"], "maintenance_in_progress");
        assert!(item("cutex.failed").get("autoOnlineWaiting").is_none());
        assert!(item("cutex.manual").get("autoOnlineWaiting").is_none());
        assert!(item("cutex.manual").get("autoOnlineFailure").is_none());
        crate::management::v2::schema_export::assert_valid("runtime-restore", "restoreCandidates", &body);
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    #[test]
    fn deferred_restore_is_visible_without_claiming_and_cannot_replace_newer_state() {
        if crate::test_support::test_runs_in_private_home(
            "session::runtime_intent::tests::deferred_restore_is_visible_without_claiming_and_cannot_replace_newer_state",
        ) {
            return;
        }
        let path = temp();
        let mut sessions = store(&["cutex.acp", "cutex.boot"]);
        sessions.sessions.get_mut("cutex.boot").unwrap().auto_online_on_boot = Some(true);
        let host = sessions.sessions["cutex.boot"].host_id.clone();
        let offline = |_: &CutexSessionRecord| false;
        for epoch in ["old", "now"] {
            detect_startup_at(&path, &sessions, &offline, None, Some(epoch), epoch, Some(&host)).unwrap();
        }
        note_online_with_epoch(&path, "cutex.acp", "t1", Some("now")).unwrap();
        let expected = load_at(&path).unwrap().intents["cutex.acp"].clone();
        let acp = |reason| set_restore_deferred_at(&path, "now", "cutex.acp", Some(&expected), reason).unwrap();
        let boot = |reason| set_restore_deferred_at(&path, "now", "cutex.boot", None, reason).unwrap();
        let items = || candidates_resource_at(&path, &sessions, &offline, &host).unwrap()["items"].clone();
        let busy = Some("admission_busy");
        assert!(!set_restore_deferred_at(&path, "old", "cutex.boot", None, busy).unwrap());
        assert!(acp(busy) && boot(busy));
        let waiting = items();
        assert_eq!(waiting.as_array().unwrap().len(), 2);
        assert!(waiting.as_array().unwrap().iter().all(|row| row["autoOnlineFailure"] == "admission_busy"));
        assert!(waiting.as_array().unwrap().iter().all(|row| row["autoOnlineWaiting"] == true));
        assert!(load_at(&path).unwrap().acp_restore_pending("now", "cutex.acp"));
        assert!(boot(Some("maintenance_in_progress")));
        assert_eq!(items()[1]["autoOnlineFailure"], "maintenance_in_progress");
        assert!(claim_boot_online_at(&path, "now", "cutex.boot", None).unwrap());
        assert!(!claim_boot_online_at(&path, "now", "cutex.boot", None).unwrap());
        assert!(!boot(busy));
        note_online_with_epoch(&path, "cutex.acp", "t2", Some("now")).unwrap();
        assert_eq!(items(), json!([]));
        assert!(!acp(busy));
        let newer = load_at(&path).unwrap().intents["cutex.acp"].clone();
        assert!(set_restore_deferred_at(&path, "now", "cutex.acp", Some(&newer), busy).unwrap());
        assert!(!acp(None));
        assert_eq!(items()[0]["autoOnlineFailure"], "admission_busy");
        note_acp_restore_failure_at(&path, "now", "cutex.acp", &newer, "workspace_migration_wait_timeout").unwrap();
        note_boot_online_failure_at(&path, "now", "cutex.boot", "runtime_unavailable").unwrap();
        assert!(!boot(None) && !boot(busy));
        assert!(!set_restore_deferred_at(&path, "now", "cutex.acp", Some(&newer), busy).unwrap());
        assert_eq!(items()[0]["autoOnlineFailure"], "workspace_migration_wait_timeout");
        assert_eq!(items()[1]["autoOnlineFailure"], "runtime_unavailable");
        assert!(items().as_array().unwrap().iter().all(|row| row.get("autoOnlineWaiting").is_none()));
        assert!(load_at(&path).unwrap().boot_online.unwrap().deferred.is_empty());
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    #[test]
    fn deferred_boot_only_candidate_can_be_dismissed_or_stopped_without_a_start() {
        let path = temp();
        let mut sessions = store(&["cutex.boot"]);
        let id = "cutex.boot";
        sessions.sessions.get_mut(id).unwrap().auto_online_on_boot = Some(true);
        let host = sessions.sessions[id].host_id.clone();
        let offline = |_: &CutexSessionRecord| false;
        let startup = |epoch| detect_startup_at(&path, &sessions, &offline, None, Some(epoch), "t", Some(&host)).unwrap();
        startup("old");
        for epoch in ["dismiss", "stop"] {
            startup(epoch);
            let busy = || set_restore_deferred_at(&path, epoch, id, None, Some("admission_busy")).unwrap();
            assert!(busy());
            startup(epoch);
            assert!(load_at(&path).unwrap().boot_online.unwrap().deferred.is_empty());
            assert!(busy());
            if epoch == "dismiss" {
                assert_eq!(dismiss_at(&path, &sessions, &offline).unwrap(), 1);
            } else {
                note_offline_at(&path, id).unwrap();
            }
            assert!(!busy());
            assert!(!claim_boot_online_at(&path, epoch, id, None).unwrap());
            assert_eq!(candidates_resource_at(&path, &sessions, &offline, &host).unwrap()["items"], json!([]));
        }
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    #[test]
    fn requested_offline_clears_intent_but_process_death_does_not() {
        // Startup and candidate reads both consult the default archive authority.
        if crate::test_support::test_runs_in_private_home(
            "session::runtime_intent::tests::requested_offline_clears_intent_but_process_death_does_not",
        ) {
            return;
        }
        let path = temp();
        let sessions = store(&["cutex.a", "cutex.b", "cutex.c"]);
        note_online_with_epoch(&path, "cutex.a", "2026-10-13T01:00:00Z", None).unwrap();
        note_online_with_epoch(&path, "cutex.b", "2026-10-13T01:05:00Z", None).unwrap();
        note_online_with_epoch(&path, "cutex.c", "2026-10-13T01:06:00Z", None).unwrap();
        note_offline_at(&path, "cutex.c").unwrap();
        // First start ever records the boot time only... and finds a and b
        // offline (they died with the host).
        let offline = |_: &CutexSessionRecord| false;
        assert_eq!(detect_unclean_stop_at(&path, &sessions, &offline, Some("2026-10-13T00:00:00Z"), None, "2026-10-13T02:00:00Z").unwrap(), 2);
        let body = candidates_resource_at(&path, &sessions, &offline, "devbox").unwrap();
        assert_eq!(body["uncleanSince"], "2026-10-13T02:00:00Z");
        assert_eq!(body["reason"], "runtimes_exited");
        let ids: Vec<_> = body["items"].as_array().unwrap().iter().map(|i| i["cutexSessionId"].as_str().unwrap()).collect();
        assert_eq!(ids, ["cutex.a", "cutex.b"]);
        assert_eq!(body["items"][1]["lastOnlineAt"], "2026-10-13T01:05:00Z");
        assert!(body["items"][0]["displayName"].is_string());
        // a is restored: it leaves the list; b is still offline.
        let a_online = |record: &CutexSessionRecord| record.cutex_session_id == "cutex.a";
        let body = candidates_resource_at(&path, &sessions, &a_online, "devbox").unwrap();
        assert_eq!(body["items"].as_array().unwrap().len(), 1);
        // Dismiss drops b's intent; a (online) keeps its intent.
        assert_eq!(dismiss_at(&path, &sessions, &a_online).unwrap(), 1);
        let state = load_at(&path).unwrap();
        assert!(state.unclean.is_none());
        assert_eq!(state.intents.keys().collect::<Vec<_>>(), ["cutex.a"]);
        let body = candidates_resource_at(&path, &sessions, &a_online, "devbox").unwrap();
        assert_eq!(body, json!({"hostId":"devbox","uncleanSince":null,"reason":null,"items":[]}));
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    #[test]
    fn clean_start_records_nothing_and_reboot_is_reported() {
        let path = temp();
        let sessions = store(&["cutex.a"]);
        let online = |_: &CutexSessionRecord| true;
        // No intent, nothing to write.
        assert_eq!(detect_unclean_stop_at(&path, &sessions, &online, None, None, "t0").unwrap(), 0);
        assert!(!path.exists());
        note_online_with_epoch(&path, "cutex.a", "t1", None).unwrap();
        assert_eq!(detect_unclean_stop_at(&path, &sessions, &online, Some("2026-10-12T00:00:00Z"), None, "t2").unwrap(), 0);
        assert!(load_at(&path).unwrap().unclean.is_none());
        // Reboot: new boot time, the runtime is gone.
        let offline = |_: &CutexSessionRecord| false;
        assert_eq!(detect_unclean_stop_at(&path, &sessions, &offline, Some("2026-10-13T00:00:00Z"), None, "t3").unwrap(), 1);
        let unclean = load_at(&path).unwrap().unclean.unwrap();
        assert_eq!((unclean.reason.as_str(), unclean.detected_at.as_str()), ("host_rebooted", "t3"));
        // A requested offline removes the candidate too.
        note_offline_at(&path, "cutex.a").unwrap();
        assert_eq!(candidates_resource_at(&path, &sessions, &offline, "h").unwrap()["items"], json!([]));
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    #[test]
    fn rebooted_intent_stays_manual_across_daemon_restarts_until_owner_restores_it() {
        // Keep the same archive authority across all simulated restarts.
        if crate::test_support::test_runs_in_private_home(
            "session::runtime_intent::tests::rebooted_intent_stays_manual_across_daemon_restarts_until_owner_restores_it",
        ) {
            return;
        }
        let path = temp();
        let sessions = store(&["cutex.a"]);
        let offline = |_: &CutexSessionRecord| false;
        let boot_time = "2026-10-12T00:00:00Z";
        let old_logon = "windows-logon:100:00000000:00001000";
        let new_logon = "windows-logon:200:00000000:00002000";
        let eligible = |epoch| {
            load_at(&path).unwrap().intents["cutex.a"].matches_restore_epoch(epoch)
        };
        note_online_with_epoch(&path, "cutex.a", "2026-10-12T01:00:00Z", Some(old_logon)).unwrap();
        detect_unclean_stop_at(&path, &sessions, &offline, Some(boot_time), Some(old_logon), "t0").unwrap();
        assert!(eligible(old_logon), "same logon, daemon restarted");

        // Fast Startup clears the interactive logon but retains the kernel boot.
        for startup in ["t1", "t2"] {
            detect_unclean_stop_at(&path, &sessions, &offline, Some(boot_time), Some(new_logon), startup).unwrap();
            assert!(!eligible(new_logon));
            let candidates = candidates_resource_at(&path, &sessions, &offline, "h").unwrap();
            assert_eq!(candidates["reason"], "host_rebooted");
            assert_eq!(candidates["items"][0]["cutexSessionId"], "cutex.a");
        }

        note_online_with_epoch(&path, "cutex.a", "2026-10-12T02:10:00Z", Some(new_logon)).unwrap();
        assert!(eligible(new_logon), "owner restored after signing back in");
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    #[test]
    fn linux_reboot_with_earlier_wall_clock_keeps_intent_manual() {
        let path = temp();
        let sessions = store(&["cutex.a"]);
        let offline = |_: &CutexSessionRecord| false;
        let old_boot = "linux-boot:00000000-0000-4000-8000-000000000001";
        let new_boot = "linux-boot:00000000-0000-4000-8000-000000000002";
        note_online_with_epoch(&path, "cutex.a", "2026-10-12T01:00:00Z", Some(old_boot)).unwrap();
        detect_unclean_stop_at(&path, &sessions, &offline, Some("2026-10-11T00:00:00Z"), Some(new_boot), "t1").unwrap();
        let intent = load_at(&path).unwrap().intents.remove("cutex.a").unwrap();
        assert!(intent.matches_restore_epoch(old_boot));
        assert!(!intent.matches_restore_epoch(new_boot));
        let candidates = candidates_resource_at(&path, &sessions, &offline, "h").unwrap();
        assert_eq!(candidates["items"][0]["cutexSessionId"], "cutex.a");
        assert_eq!(candidates["reason"], "host_rebooted");
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    #[test]
    fn linux_soft_reboot_with_same_boot_id_keeps_intent_manual() {
        // The intent file is local, but the retirement check uses the default store.
        if crate::test_support::test_runs_in_private_home(
            "session::runtime_intent::tests::linux_soft_reboot_with_same_boot_id_keeps_intent_manual",
        ) {
            return;
        }
        let path = temp();
        let sessions = store(&["cutex.a"]);
        let offline = |_: &CutexSessionRecord| false;
        let boot = "2026-10-12T00:00:00Z";
        let initial = "linux-boot:00000000-0000-4000-8000-000000000001:soft-reboots:0";
        let restarted = "linux-boot:00000000-0000-4000-8000-000000000001:soft-reboots:1";
        note_online_with_epoch(&path, "cutex.a", "2026-10-12T01:00:00Z", Some(initial)).unwrap();
        detect_unclean_stop_at(&path, &sessions, &offline, Some(boot), Some(restarted), "t1").unwrap();
        assert!(!load_at(&path).unwrap().intents["cutex.a"].matches_restore_epoch(restarted));
        let candidates = candidates_resource_at(&path, &sessions, &offline, "h").unwrap();
        assert_eq!(candidates["items"][0]["cutexSessionId"], "cutex.a");
        assert_eq!(candidates["reason"], "host_rebooted");
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    #[test]
    fn legacy_intent_without_restore_identity_stays_manual() {
        let intent: OnlineIntent =
            serde_json::from_value(json!({"lastOnlineAt": "2026-10-12T01:00:00Z"})).unwrap();
        assert!(intent.restore_epoch.is_none());
        assert!(!intent.matches_restore_epoch("linux-boot:00000000-0000-4000-8000-000000000001"));
    }

    #[test]
    fn archived_and_deleted_agents_are_never_candidates() {
        let path = temp();
        let mut sessions = store(&["cutex.a", "cutex.b"]);
        note_online_with_epoch(&path, "cutex.a", "t1", None).unwrap();
        note_online_with_epoch(&path, "cutex.b", "t1", None).unwrap();
        note_online_with_epoch(&path, "cutex.gone", "t1", None).unwrap();
        sessions.sessions.get_mut("cutex.b").unwrap().archive_state = crate::session::model::CutexSessionArchiveState::Retired;
        let offline = |_: &CutexSessionRecord| false;
        assert_eq!(detect_unclean_stop_at(&path, &sessions, &offline, None, None, "t2").unwrap(), 1);
        assert_eq!(load_at(&path).unwrap().intents.keys().collect::<Vec<_>>(), ["cutex.a"]);
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    fn claude_status(connected: bool, runtime_generation: u64) -> crate::app_server::manager::AppServerManagedRuntimeStatus {
        crate::app_server::manager::AppServerManagedRuntimeStatus {
            claude_diagnostics: None,
            background_work: Default::default(),
            cutex_session_id: "cutex.claude".into(),
            thread_id: "thread".into(),
            runtime_generation,
            connected,
            active_turn_id: None,
            active_turn_observed_at: None,
            thread_status: None,
            thread_status_observed_at: None,
            thread_settings: None,
            thread_settings_source: None,
            thread_settings_complete: false,
            thread_settings_observed_at: None,
            runtime_workspace_roots: None,
            instruction_sources: None,
            resume_snapshot_observed_at: None,
            work: Default::default(),
            event_method_counts: Default::default(),
            same_service_context_v1: false,
            initialized_user_agent: None,
            last_event_at: None,
            last_error: None,
        }
    }

    fn claude_sessions() -> CutexSessionStore {
        let mut sessions = store(&["cutex.claude"]);
        let record = sessions.sessions.get_mut("cutex.claude").unwrap();
        record.claude_session = Some(serde_json::from_value(json!({
            "deployment": {"python": "/fixture/python", "adapter_source": "/fixture/adapter",
                "claude_cli": "/fixture/claude", "claude_home": "/fixture/home", "tui_binary": "/fixture/tui"},
            "thread_id": "thread", "state_dir": "/fixture/state", "model": "sonnet"
        })).unwrap());
        record.runtime_generation = 2;
        sessions
    }

    #[test]
    fn a_claude_session_is_online_by_its_connection_at_the_current_generation() {
        let sessions = claude_sessions();
        let record = &sessions.sessions["cutex.claude"];
        assert!(record.app_server_runtime.is_none());
        assert!(!record_online(record));
        assert!(record_online_with(record, |_| Ok(Some(claude_status(true, 2)))));
        assert!(!record_online_with(record, |_| Ok(Some(claude_status(false, 2)))), "disconnected");
        assert!(!record_online_with(record, |_| Ok(Some(claude_status(true, 1)))), "an earlier runtime");
        assert!(!record_online_with(record, |_| Ok(None)), "not known to this process");
        assert!(!record_online_with(record, |_| anyhow::bail!("unavailable")));
    }

    #[test]
    fn a_session_without_claude_keeps_the_binding_rule() {
        let sessions = store(&["cutex.host"]);
        assert!(!record_online_with(&sessions.sessions["cutex.host"], |_| panic!("the binding decides")));
    }

    #[test]
    fn a_connected_claude_agent_is_not_listed_nor_forgotten_as_a_restore_candidate() {
        let path = temp();
        let sessions = claude_sessions();
        note_online_with_epoch(&path, "cutex.claude", "t1", None).unwrap();
        // Management starting: nothing connected yet, so it is a candidate.
        assert_eq!(detect_unclean_stop_at(&path, &sessions, &record_online, None, None, "t2").unwrap(), 1);
        let connected = |record: &CutexSessionRecord| record_online_with(record, |_| Ok(Some(claude_status(true, 2))));
        let body = candidates_resource_at(&path, &sessions, &connected, "h").unwrap();
        assert_eq!((body["items"].clone(), body["uncleanSince"].clone()), (json!([]), Value::Null));
        assert_eq!(dismiss_at(&path, &sessions, &connected).unwrap(), 0);
        assert!(load_at(&path).unwrap().intents.contains_key("cutex.claude"));
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }
}

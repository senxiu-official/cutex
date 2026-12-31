//! Owner-only host diagnostics. A finding is an observation, never permission
//! to kill a process. Fixes recheck the observed occurrence under writer locks.
use crate::platform::lock_accounting::checked_operation;
use crate::http::server::{write_json_response, SimpleHttpRequest};
use crate::management::server::ManagementRequestContext;
use crate::session::model::{CutexSessionRecord, CutexSessionRuntimeBackend, CutexSessionStore};
use anyhow::Context;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::TcpStream,
    path::Path,
};

pub const PATH: &str = "/v2/health";
pub const FIX_PATH: &str = "/v2/health/fix";
const MAX_FIX_IDS: usize = 1000;
#[cfg(unix)]
#[path = "health_profile_permissions.rs"]
mod profile_permissions;
#[path = "health_preview.rs"]
mod preview;
pub fn is_path(path: &str) -> bool {
    matches!(path.split('?').next(), Some(PATH | FIX_PATH))
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Fix {
    pub action: String,
    pub safe: bool,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Finding {
    pub id: String,
    pub code: String,
    pub severity: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cutex_session_id: Option<String>,
    pub detail: Value,
    pub fix: Option<Fix>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FixRequest {
    #[serde(default)]
    pub finding_ids: Option<Vec<String>>,
    #[serde(default = "yes")]
    pub dry_run: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview_token: Option<String>,
}
fn yes() -> bool {
    true
}

fn finding(
    code: &str,
    record: Option<&CutexSessionRecord>,
    detail: Value,
    action: Option<&str>,
) -> Finding {
    // The identity includes the observed runtime occurrence. A reused session
    // or changed PID cannot accidentally authorize a different cleanup.
    let evidence = json!([
        code,
        record.map(|r| (
            &r.cutex_session_id,
            r.revision,
            r.runtime_generation,
            r.runtime_pid,
            r.alden_pid,
            &r.app_server_runtime,
            &r.current_runtime_agent_id,
            &r.app_server_launch_claim_id,
            &r.pending_launch_id
        )),
        detail,
        action
    ]);
    Finding {
        id: format!("health-{:x}", Sha256::digest(evidence.to_string())),
        code: code.into(),
        severity: "warn".into(),
        cutex_session_id: record.map(|r| r.cutex_session_id.clone()),
        detail,
        fix: action.map(|action| Fix {
            action: action.into(),
            safe: true,
        }),
    }
}

fn pids(record: &CutexSessionRecord) -> Vec<u32> {
    record
        .runtime_pid
        .into_iter()
        .chain(record.alden_pid)
        .chain(record.app_server_runtime.as_ref().map(|b| b.pid))
        .collect()
}

/// Fail closed on process-query errors. Windows' general-purpose helper falls
/// back to tasklist and treats a failed fallback as absence, which is unsuitable
/// for an owner cleanup decision (and expensive for many stale records).
/// Also the liveness check of the Claude dead-adapter cleanup.
pub(crate) fn process_may_be_running(pid: u32) -> bool {
    if pid == 0 || (cfg!(unix) && pid > i32::MAX as u32) {
        return true;
    }
    #[cfg(windows)]
    unsafe {
        use windows_sys::Win32::Foundation::{
            CloseHandle, GetLastError, ERROR_INVALID_PARAMETER, STILL_ACTIVE,
        };
        use windows_sys::Win32::System::Threading::{
            GetExitCodeProcess, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
        };
        let handle = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid);
        if handle.is_null() {
            return GetLastError() != ERROR_INVALID_PARAMETER;
        }
        let mut exit_code = 0;
        let known = GetExitCodeProcess(handle, &mut exit_code) != 0;
        CloseHandle(handle);
        !known || exit_code == STILL_ACTIVE as u32
    }
    #[cfg(not(windows))]
    {
        crate::platform::process::process_is_running(pid)
    }
}
fn local(record: &CutexSessionRecord) -> bool {
    crate::runtime::lifecycle::cutex_session_host_is_local(
        &record.host_id,
        &crate::platform::host::current_host_name(),
    ) && matches!(
        record.runtime_backend,
        CutexSessionRuntimeBackend::Host
            | CutexSessionRuntimeBackend::HostForeground
            | CutexSessionRuntimeBackend::ClaudeSubscription
            | CutexSessionRuntimeBackend::Dsh
            | CutexSessionRuntimeBackend::Kimi
            | CutexSessionRuntimeBackend::Antigravity
    )
}
fn has_launch_claim(record: &CutexSessionRecord) -> bool {
    record.app_server_launch_claim_id.is_some() || record.pending_launch_id.is_some()
}

fn recorded_pids_absent(pids: &[u32], running: &dyn Fn(u32) -> bool) -> bool {
    !pids.is_empty() && pids.iter().all(|pid| *pid > 0 && !running(*pid))
}

fn session_findings(store: &CutexSessionStore, running: &dyn Fn(u32) -> bool) -> Vec<Finding> {
    let mut ids: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for record in store.sessions.values() {
        if let Some(id) = &record.current_runtime_agent_id {
            ids.entry(id).or_default().push(&record.cutex_session_id);
        }
    }
    for sessions in ids.values_mut() {
        sessions.sort_unstable();
    }
    let mut result = Vec::new();
    for record in store.sessions.values().filter(|record| local(record)) {
        let pids = pids(record);
        let observed_dead = recorded_pids_absent(&pids, running);
        let clear = (observed_dead && !has_launch_claim(record)).then_some("clear_runtime_fields");
        if has_launch_claim(record) && (observed_dead || pids.iter().all(|pid| *pid == 0)) {
            result.push(finding("unverified_launch_claim", Some(record), json!({
                "pids":pids,
                "appServerClaim":record.app_server_launch_claim_id.is_some(),
                "pendingLaunch":record.pending_launch_id.is_some(),
                "criterion":"launch ownership requires separate recovery evidence"
            }), None));
        }
        if observed_dead {
            result.push(finding("stale_runtime_claim", Some(record), json!({"pids":pids,"criterion":"all recorded PIDs absent; pending launch evidence prevents cleanup"}), clear));
        }
        if let Some(id) = &record.current_runtime_agent_id {
            if ids[id.as_str()].len() > 1 {
                result.push(finding("duplicate_runtime_agent_id", Some(record), json!({"runtimeAgentId":id,"sessions":ids[id.as_str()],"criterion":"same runtime identity claimed by multiple records"}), clear));
            }
            // Claude binds its connection in claude_session, not app_server_runtime.
            let has_binding = match record.runtime_backend {
                CutexSessionRuntimeBackend::ClaudeSubscription => record
                    .claude_session
                    .as_ref()
                    .and_then(|session| session.connection_id.as_deref())
                    .is_some_and(|connection| {
                        !connection.is_empty() && *id == format!("claude.{connection}")
                    }),
                _ => record.app_server_runtime.is_some(),
            };
            if !has_binding {
                result.push(finding("orphan_runtime_id", Some(record), json!({"runtimeAgentId":id,"criterion":"runtime identity without binding; missing or live PID is report-only"}), clear));
            }
        }
        if record.runtime_backend == CutexSessionRuntimeBackend::ClaudeSubscription && observed_dead
        {
            result.push(finding(
                "claude_dead_adapter",
                Some(record),
                json!({"pids":pids,"criterion":"adapter PID absent; no pending launch"}),
                clear,
            ));
        }
        if !observed_dead { if let Some(finding) = preboot_finding(record) { result.push(finding); } }
        if let Some(claude) = &record.claude_session {
            let missing: Vec<_> = [
                &claude.deployment.python,
                &claude.deployment.adapter_source,
                &claude.deployment.claude_cli,
                &claude.deployment.tui_binary,
            ]
            .into_iter()
            .filter(|path| matches!(path.try_exists(), Ok(false)))
            .map(|path| path.display().to_string())
            .collect();
            if !missing.is_empty() {
                result.push(finding("missing_runtime_package", Some(record), json!({"missing":missing,
                    "criterion":"pinned Claude deployment files absent","nextAction":"owner must repair the pinned Claude deployment"}), None));
            }
        }
        if let Some(contract) = &record.explicit_launch {
            let mut package = super::runtime_packages::PackageSummary::from_manifest(
                &contract.bundle_manifest,
                None,
            );
            if matches!(contract.bundle_manifest.try_exists(), Ok(false)) {
                package
                    .missing
                    .push(contract.bundle_manifest.display().to_string());
            }
            if !package.missing.is_empty() {
                let repairable = !crate::session::archive::record_has_runtime_claim(record)
                    && record.agent_enabled
                    && !record.is_retired()
                    && record.runtime_backend == CutexSessionRuntimeBackend::Host
                    && record.registration_class
                        == crate::agent_bus::model::AgentRegistrationClass::Persistent
                    && crate::agent_management::missing_package_files(contract)
                        .is_ok_and(|files| !files.is_empty());
                result.push(finding("missing_runtime_package", Some(record), json!({"missing":package.missing,
                    "criterion":"pinned package files absent","nextAction":"runtime-package review/repair; native thread and selected package must validate"}), repairable.then_some("repair_runtime_package")));
            }
        }
    }
    result
}

#[cfg(unix)]
fn profile_directory_findings(root: &Path) -> anyhow::Result<Vec<Finding>> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let metadata = match std::fs::symlink_metadata(root) {
        Ok(metadata) if metadata.is_dir() => metadata,
        Ok(_) => return Ok(Vec::new()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error).context("inspect profiles directory permissions"),
    };
    let mut directories = vec![(root.to_path_buf(), metadata)];
    for entry in checked_operation!(DirectoryScan, std::fs::read_dir(root)).context("list profile directories for health scan")? {
        let entry = entry?;
        let metadata = std::fs::symlink_metadata(entry.path())?;
        if metadata.is_dir() {
            directories.push((entry.path(), metadata));
        }
    }
    directories.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(directories
        .into_iter()
        .filter_map(|(path, metadata)| {
            let mode = metadata.permissions().mode() & 0o7777;
            (mode & 0o022 != 0).then(|| {
                finding(
                    "profile_directory_writable",
                    None,
                    json!({
                        "path":path,
                        "mode":format!("{mode:04o}"),
                        "uid":metadata.uid(),
                        "device":metadata.dev(),
                        "inode":metadata.ino(),
                        "criterion":"profile auth ancestor is group/other writable; profile launches may be refused",
                        "nextAction":"Owner: review this directory, then run chmod 0700 on this exact path. Existing permissions are never changed automatically.",
                        "nextActionZhCN":"请由所有者检查此目录，再对这个确切路径执行 chmod 0700。现有目录权限不会自动修改。",
                        "repairCommand":["chmod","0700","--",path]
                    }),
                    (metadata.uid() == unsafe { libc::geteuid() } && mode & 0o400 != 0)
                        .then_some("secure_profile_directory"),
                )
            })
        })
        .collect())
}

/// Codex profiles whose official Z.ai / BigModel base URL is the Chat
/// Completions path (`/api/coding/paas/v4`): Codex speaks the Responses API,
/// which those vendors serve at `/api/v1`. Report-only: the owner repairs
/// the profile (`PATCH /v2/profiles/{id} {"providerBaseUrl": …}`).
fn profile_endpoint_findings(accounts: &[crate::profiles::model::StoredAccount]) -> Vec<Finding> {
    accounts
        .iter()
        .filter(|account| account.cli_kind == crate::profiles::model::CliKind::Codex)
        .filter_map(|account| {
            let base_url = crate::profiles::inspect::account_model_api_base(account)?;
            let suggested = crate::profiles::providers::glm_responses_base_url_for(&base_url)?;
            Some(finding(
                "profile_chat_completions_endpoint",
                None,
                json!({
                    "profileId": account.id,
                    "profileName": account.name,
                    "baseUrl": base_url,
                    "suggestedBaseUrl": suggested,
                    "criterion": "official GLM Coding Plan Chat Completions path; Codex profiles need the Responses endpoint",
                    "nextAction": format!("Owner: change this profile's base URL to {suggested} (PATCH /v2/profiles/{{id}} providerBaseUrl). Profiles are never rewritten automatically."),
                    "nextActionZhCN": format!("请由所有者把此 Profile 的 Base URL 改为 {suggested}（PATCH /v2/profiles/{{id}} providerBaseUrl）。不会自动修改 Profile。"),
                }),
                None,
            ))
        })
        .collect()
}

fn load_accounts() -> anyhow::Result<Vec<crate::profiles::model::StoredAccount>> {
    let path = crate::config::paths::accounts_path()?;
    match std::fs::read(&path) {
        Ok(bytes) => Ok(serde_json::from_slice::<crate::profiles::model::AccountsStore>(&bytes)
            .context("parse profile store for health scan")?
            .accounts),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(error) => Err(error).context("read profile store for health scan"),
    }
}

fn integration_dedupe_findings(root: &Path) -> Vec<Finding> {
    match super::integration_events::integration_dedupe_health(root) {
        Ok(()) => Vec::new(),
        Err(error) => vec![finding(
            "integration_dedupe_unavailable",
            None,
            json!({
                "reason": error.to_string().chars().take(512).collect::<String>(),
                "nextAction":"Stop writers, preserve the dedupe files and inspect migration/integrity/pending state; do not delete or recreate the ledger"
            }),
            None,
        )],
    }
}

// The background worker stops for the lifetime of this daemon. Retain its
// terminal error in memory so reporting a failed write needs no further I/O.
static BACKFILL_STOPPED: std::sync::OnceLock<Finding> = std::sync::OnceLock::new();

pub fn report_delegation_backfill_stopped(error: &anyhow::Error) {
    BACKFILL_STOPPED.get_or_init(|| backfill_stopped_finding(error));
}

fn backfill_stopped_finding(error: &anyhow::Error) -> Finding {
    let mut issue = finding("delegation_summary_backfill_stopped", None, json!({
        "reason": format!("{error:#}").chars().take(512).collect::<String>(),
        "nextAction": "Delegation summary backfill stopped. Affected lists may scan history and load slowly. Resolve the storage error and restart the daemon to resume.",
        "nextActionZhCN": "委托摘要回填已停止。受影响的列表会扫描历史记录，加载可能较慢。请修复存储错误并重启守护进程以继续回填。"
    }), None);
    issue.severity = "error".into();
    issue
}

fn scheduler_worker_finding(code: &str, worker: &crate::asks::scheduler_health::Worker) -> Option<Finding> {
    let (reason, restarts) = worker.finding()?;
    let mut issue = finding(code, None, json!({ "reason": reason, "restartCount": restarts }), None);
    issue.severity = "error".into();
    Some(issue)
}

fn admission_session_findings(worker: &crate::asks::scheduler_health::Worker) -> Vec<Finding> {
    worker
        .panicking_sessions()
        .into_iter()
        .map(|session| {
            let mut issue = finding(
                "admission_session_panicked",
                None,
                json!({"sessionId": session}),
                None,
            );
            issue.cutex_session_id = Some(session);
            issue
        })
        .collect()
}

fn upgrade_settings_finding(layout: &crate::upgrade::layout::Layout) -> Option<Finding> {
    crate::upgrade::state::Settings::try_load(layout).err().map(|_| finding(
        "upgrade_settings_invalid",
        None,
        json!({
            "path": layout.settings_path(),
            "message": "Upgrade settings are unreadable or invalid. Automatic upgrade actions are paused until valid settings are saved."
        }),
        None,
    ))
}

fn upgrade_online_restoration_finding(
    layout: &crate::upgrade::layout::Layout,
    store: &CutexSessionStore,
) -> Option<Finding> {
    let run = crate::upgrade::state::State::load(layout).run?;
    if !run.phase.terminal() {
        return None;
    }
    let finished_at = run.finished_at.as_deref().and_then(|at| chrono::DateTime::parse_from_rfc3339(at).ok());
    let sessions: BTreeSet<_> = run.extra.get("pendingOnlineRestoration")?.as_array()?
        .iter()
        .filter_map(Value::as_str)
        .filter(|id| {
            let Some(session) = store.sessions.get(*id) else { return false };
            if session.current_runtime_agent_id.as_deref().is_some_and(|id| !id.is_empty()) {
                return false;
            }
            let updated_at = chrono::DateTime::parse_from_rfc3339(&session.updated_at).ok();
            !updated_at.as_ref().zip(finished_at.as_ref()).is_some_and(|(updated, finished)| updated > finished)
        })
        .collect();
    if sessions.is_empty() {
        return None;
    }
    Some(finding(
        "upgrade_online_restoration_pending",
        None,
        json!({
            "runId": run.run_id,
            "cutexSessionIds": sessions,
            "message": "The latest upgrade could not request online restoration for these sessions. Review their current state before bringing them online."
        }),
        None,
    ))
}

pub fn scan() -> anyhow::Result<Value> {
    let store = crate::session::store::load_cutex_session_store_shared()?;
    let mut findings = session_findings(&store, &process_may_be_running);
    findings.extend(integration_dedupe_findings(&crate::config::paths::runtime_dir()?.join("management-v2")));
    if let Some(detail) = super::runtime_journal::health() {
        let code = detail["condition"].as_str().unwrap_or("event_journal_unavailable");
        findings.push(finding(code, None, detail.clone(), None));
    }
    use crate::asks::scheduler_health::{ADMISSION, SCHEDULER};
    findings.extend(scheduler_worker_finding("delegation_scheduler_unavailable", &SCHEDULER));
    findings.extend(scheduler_worker_finding("admission_worker_unavailable", &ADMISSION));
    findings.extend(admission_session_findings(&ADMISSION));
    findings.extend(BACKFILL_STOPPED.get().cloned());
    if let Some(layout) = super::upgrade_api::layout() {
        findings.extend(upgrade_settings_finding(&layout));
        findings.extend(upgrade_online_restoration_finding(&layout, &store));
    }
    // Report-only and best-effort: a profile store problem must not hide the
    // other findings.
    if let Ok(accounts) = load_accounts() {
        findings.extend(profile_endpoint_findings(&accounts));
    }
    #[cfg(unix)]
    findings.extend(profile_directory_findings(
        &crate::profiles::materialize::materialized_profiles_dir()?,
    )?);
    let repository = super::agent_bus_state::agent_bus_message_repository()?;
    let config = crate::config::store::load_codez_config();
    let bus = crate::agent_bus::client::AgentBusHttpClient::from_config(&config);
    let stuck = super::agent_bus_stuck::list_view(
        repository,
        &bus,
        super::agent_bus_stuck::DEFAULT_MIN_AGE_SECS,
        None,
        1,
        crate::platform::now_epoch_secs(),
        &|_| None,
    )?;
    findings.extend(stored_bus_findings(&stuck, repository)?);
    Ok(
        json!({"contractVersion":super::model::CONTRACT_VERSION,"scannedAt":chrono::Utc::now().to_rfc3339(),"findings":findings,"claudeObservers":super::claude_observer::diagnostics()}),
    )
}

pub(crate) fn stored_bus_findings(
    stuck: &Value,
    repository: &super::agent_bus_state::AgentBusMessageRepository,
) -> anyhow::Result<Vec<Finding>> {
    let alarms = crate::agent_bus::alarms::health_snapshot()?;
    let ids: Vec<_> = alarms.as_array().into_iter().flatten().filter_map(|alarm| {
        crate::agent_bus::alarms::retire::queued_id(alarm["state"].as_str()?, alarm["message_id"].as_str()?)
            .map(str::to_owned)
    }).collect();
    let present = repository.present_alarm_ids(&ids)?;
    bus_findings(stuck, &alarms, &|id| Ok(present.contains(id)))
}

pub(crate) fn bus_findings(
    stuck: &Value,
    alarms: &Value,
    exists: &dyn Fn(&str) -> anyhow::Result<bool>,
) -> anyhow::Result<Vec<Finding>> {
    let mut findings = Vec::new();
    if stuck["total"].as_u64().unwrap_or(0) > 0 {
        findings.push(finding("stuck_bus_messages", None, json!({"count":stuck["total"],"nextAction":super::agent_bus_stuck::LIST_PATH,"liveQueue":stuck["liveQueue"]}), None));
    }
    for alarm in alarms.as_array().into_iter().flatten() {
        if let Some(message_id) = crate::agent_bus::alarms::retire::queued_id(
            alarm["state"].as_str().unwrap_or_default(), alarm["message_id"].as_str().unwrap_or_default(),
        ) {
            if !exists(message_id)? {
                findings.push(finding("lost_alarms", None, json!({"alarmId":alarm["alarm_id"],"messageId":message_id,"to":alarm["to"],
                    "criterion":"queued alarm without durable Bus record; no replay"}), None));
            }
        }
    }
    Ok(findings)
}

/// Apply only a still-identical observation. Re-evaluated inside the shared
/// cross-process session writer lock, and Claude's controller lock if needed.
fn clear_observed(
    path: &Path,
    expected: &Finding,
    running: &dyn Fn(u32) -> bool,
) -> anyhow::Result<bool> {
    if expected.code == "claude_preboot_adapter" { return clear_preboot_observed(path, expected); }
    let id = expected
        .cutex_session_id
        .as_deref()
        .context("finding has no session")?;
    let Some((key, record)) = crate::session::store::load_session_row(path, id)? else {
        return Ok(false);
    };
    if record.cutex_session_id != id {
        return Ok(false);
    }
    let _controller = if let Some(session) = record.claude_session.as_ref() {
        if crate::runtime::claude::adapter_is_reachable(&record) {
            return Ok(false);
        }
        let lock = crate::runtime::claude::lock(session)?;
        if !crate::runtime::claude::adapter_scope_is_empty(&record, session)? {
            return Ok(false);
        }
        Some(lock)
    } else {
        None
    };
    crate::session::store::with_locked_session_rows(path, |rows| {
        // The caller checked the finding against a fresh scan. Fence the
        // exact row and recheck only its process evidence under the lock.
        if rows.session(&key) != Some(&record)
            || !local(&record)
            || has_launch_claim(&record)
            || !recorded_pids_absent(&pids(&record), running)
            || finding(&expected.code, Some(&record), expected.detail.clone(),
                Some("clear_runtime_fields")) != *expected
        {
            return Ok(false);
        }
        rows.preserve_unmodified_json(&key);
        let record = rows
            .session_mut(&key)
            .context("finding session disappeared")?;
        crate::session::runtime_reconciliation::clear_runtime_fields(record, false);
        rows.commit()?;
        Ok(true)
    })
}

fn preboot_finding(record: &CutexSessionRecord) -> Option<Finding> {
    if record.runtime_backend != CutexSessionRuntimeBackend::ClaudeSubscription || !local(record) { return None; }
    let evidence = crate::runtime::claude::preboot_claim_evidence(record).ok().flatten()?;
    let safe = !has_launch_claim(record);
    Some(finding("claude_preboot_adapter", Some(record), json!({"evidence":evidence,
        "criterion":"exact recorded adapter descriptor predates this OS boot; today's PID occupant is not that adapter"}),
        safe.then_some("clear_runtime_fields")))
}

fn clear_preboot_observed(path: &Path, expected: &Finding) -> anyhow::Result<bool> {
    use crate::session::store::{load_session_row, with_locked_session_rows};
    let id = expected.cutex_session_id.as_deref().context("finding has no session")?;
    let Some((key, record)) = load_session_row(path, id)? else { return Ok(false) };
    // All native/process/descriptor checks precede the store writer lock.
    if crate::runtime::claude::adapter_is_reachable(&record) { return Ok(false); }
    let Some(session) = record.claude_session.as_ref() else { return Ok(false) };
    let _controller = crate::runtime::claude::lock(session)?;
    if !crate::runtime::claude::adapter_scope_is_empty(&record, session)? {
        return Ok(false);
    }
    let Some((fresh_key, fresh)) = load_session_row(path, &key)? else { return Ok(false) };
    if fresh_key != key || fresh.cutex_session_id != id || preboot_finding(&fresh).as_ref() != Some(expected) { return Ok(false); }
    with_locked_session_rows(path, |rows| {
        // No whole-host scan or process/file IO while the writer is held. The
        // controller lease fences descriptor writers; the row CAS fences edits.
        if rows.session(&key) != Some(&fresh) { return Ok(false); }
        rows.preserve_unmodified_json(&key);
        let current = rows.session_mut(&key).context("finding session disappeared")?;
        current.runtime_pid = None;
        current.current_runtime_agent_id = None;
        current.updated_at = chrono::Utc::now().to_rfc3339();
        rows.commit()?;
        Ok(true)
    })
}

/// A fix that stopped part way: the error, and what was already done
/// (those fixes stay applied: each wrote its audit record and event).
#[derive(Debug)]
pub struct FixFailure {
    pub error: anyhow::Error,
    pub applied: Vec<String>,
    pub skipped: Vec<Value>,
    /// The finding whose fix failed (`None`: failed before or after the fixes).
    pub failed: Option<String>,
}

impl FixFailure {
    fn before_any(error: anyhow::Error) -> Self {
        Self { error, applied: Vec::new(), skipped: Vec::new(), failed: None }
    }

    /// Stable error code for a refused or interrupted fix.
    pub fn code(&self) -> &'static str {
        if format!("{:#}", self.error).starts_with("finding_changed:") {
            "finding_changed"
        } else if self.error.to_string().starts_with("preview_required:") {
            "preview_required"
        } else if self.error.to_string().starts_with("preview_limit:") {
            "preview_limit"
        } else {
            "health_fix_failed"
        }
    }

    /// Error `details`: the fixes applied before the failure and the one
    /// that failed, so a caller knows what changed.
    pub fn details(&self) -> Value {
        json!({"applied": self.applied, "skipped": self.skipped, "failedFindingId": self.failed})
    }
}

impl std::fmt::Display for FixFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:#}", self.error)?;
        if !self.applied.is_empty() {
            write!(f, " (already applied: {})", self.applied.join(", "))?;
        }
        Ok(())
    }
}

impl std::error::Error for FixFailure {}

struct FixOutcome {
    applied: Vec<String>,
    skipped: Vec<Value>,
    planned: Vec<Value>,
}

/// The mutation succeeded, but a later durability or reporting step failed.
/// Preserve this distinction in the API's applied list before returning failure.
#[derive(Debug)]
struct RepairAlreadyApplied(anyhow::Error);
impl std::fmt::Display for RepairAlreadyApplied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "fix applied, but recording the outcome failed: {:#}", self.0)
    }
}
impl std::error::Error for RepairAlreadyApplied {}

/// Walk the selected findings in order and report what was applied before
/// the first failure.
fn apply_findings(
    findings: &[Finding],
    selected: &BTreeSet<String>,
    dry_run: bool,
    mut apply_one: impl FnMut(&Finding) -> anyhow::Result<()>,
) -> Result<FixOutcome, FixFailure> {
    let mut outcome = FixOutcome { applied: Vec::new(), skipped: Vec::new(), planned: Vec::new() };
    let mut planned_actions = BTreeSet::new();
    for finding in findings.iter().filter(|f| selected.contains(&f.id)) {
        let Some(fix) = &finding.fix else {
            outcome.skipped.push(json!({"id":finding.id,"reason":"report_only"}));
            continue;
        };
        if finding.cutex_session_id.as_ref().is_some_and(|id| {
            !planned_actions.insert((id, &fix.action))
        }) {
            outcome.skipped.push(json!({"id":finding.id,"reason":"resolved_by_previous_fix"}));
            continue;
        }
        if dry_run {
            outcome.planned.push(json!({"id":finding.id,"fix":finding.fix}));
            continue;
        }
        match apply_one(finding) {
            Ok(()) => outcome.applied.push(finding.id.clone()),
            Err(error) => {
                if error.downcast_ref::<RepairAlreadyApplied>().is_some() {
                    outcome.applied.push(finding.id.clone());
                }
                return Err(FixFailure {
                    error,
                    applied: outcome.applied,
                    skipped: outcome.skipped,
                    failed: Some(finding.id.clone()),
                })
            }
        }
    }
    Ok(outcome)
}

pub fn fix(request: &FixRequest, context: ManagementRequestContext) -> Result<Value, FixFailure> {
    let initial = scan().map_err(FixFailure::before_any)?;
    let findings: Vec<Finding> = serde_json::from_value(initial["findings"].clone())
        .map_err(|error| FixFailure::before_any(error.into()))?;
    let selected: BTreeSet<String> = request
        .finding_ids
        .clone()
        .unwrap_or_else(|| findings.iter().map(|f| f.id.clone()).collect())
        .into_iter()
        .collect();
    let known: BTreeSet<_> = findings.iter().map(|f| f.id.as_str()).collect();
    if !selected.iter().all(|id| known.contains(id.as_str())) {
        return Err(FixFailure::before_any(anyhow::anyhow!(
            "finding_changed: selected finding no longer exists; scan again"
        )));
    }
    let outcome = apply_findings(&findings, &selected, request.dry_run, |finding| {
        apply_fix(finding, context)
    })?;
    let after = if request.dry_run { Ok(initial) } else { scan() }.map_err(|error| FixFailure {
        error,
        applied: outcome.applied.clone(),
        skipped: outcome.skipped.clone(),
        failed: None,
    })?;
    Ok(
        json!({"applied":outcome.applied,"skipped":outcome.skipped,"planned":outcome.planned,"dryRun":request.dry_run,"findings":after["findings"]}),
    )
}

fn apply_fix(finding: &Finding, context: ManagementRequestContext) -> anyhow::Result<()> {
    #[cfg(unix)]
    if finding.fix.as_ref().is_some_and(|fix| fix.action == "secure_profile_directory") {
        let path = profile_permissions::repair(
            &crate::profiles::materialize::materialized_profiles_dir()?, finding,
        )?;
        crate::agent_bus::audit::append_agent_bus_audit_record(json!({
            "event":"health_fixed", "timestamp":chrono::Utc::now().to_rfc3339(),
            "findingId":finding.id, "code":finding.code, "path":path,
            "action":finding.fix, "mode":"0700"
        })).map_err(|error| RepairAlreadyApplied(error.context("health audit failed; inspect the current directory and preserve this response")))?;
        return Ok(());
    }
    if finding
        .fix
        .as_ref()
        .is_some_and(|fix| fix.action == "repair_runtime_package")
    {
        repair_package(finding, context)?;
    } else {
        anyhow::ensure!(
            clear_observed(
                &crate::session::store::cutex_sessions_path()?,
                finding,
                &process_may_be_running
            )?,
            "finding_changed: runtime evidence changed; scan again"
        );
    }
    let id = finding.cutex_session_id.clone().context("finding without a session")?;
    crate::agent_bus::audit::append_agent_bus_audit_record(
        json!({"event":"health_fixed","timestamp":chrono::Utc::now().to_rfc3339(),"findingId":finding.id,"code":finding.code,"cutexSessionId":id,"action":finding.fix}),
    ).map_err(RepairAlreadyApplied)?;
    if finding
        .fix
        .as_ref()
        .is_some_and(|fix| fix.action != "repair_runtime_package")
    {
        let notify = || -> anyhow::Result<()> {
            use crate::session::store::{cutex_sessions_path, load_session_row};
            let Some((_, row)) = load_session_row(&cutex_sessions_path()?, &id)? else {
                return Ok(());
            };
            if row.runtime_pid.is_some() || row.current_runtime_agent_id.is_some()
                || row.app_server_runtime.is_some() || has_launch_claim(&row)
            {
                return Ok(());
            }
            super::server::append_cutex_event(
                super::repository::management_v2_repository()?,
                &id,
                Default::default(),
                "cutex/runtime/offline",
                json!({"runtimeGeneration":row.runtime_generation,"backend":row.runtime_backend,"status":"offline","reason":format!("health: {}", finding.code),"occurredAt":chrono::Utc::now().to_rfc3339()}),
            )?;
            Ok(())
        };
        notify().map_err(RepairAlreadyApplied)?;
    }
    Ok(())
}

fn repair_package(finding: &Finding, context: ManagementRequestContext) -> anyhow::Result<()> {
    use crate::agent_management::ExplicitLaunchRequest;
    let principal = crate::management::control_plane::HumanManagementPrincipal::authenticated();
    let id = crate::role_revision::CutexSessionId::new(
        finding
            .cutex_session_id
            .clone()
            .context("package session absent")?,
    )
    .map_err(|e| anyhow::anyhow!("invalid session id: {e:?}"))?;
    let current = crate::session::store::load_cutex_session_store_shared()?;
    anyhow::ensure!(
        session_findings(&current, &process_may_be_running).contains(finding),
        "finding_changed: package evidence changed"
    );
    // Both existing operations recheck the native thread, offline state,
    // generation, contract and selected package under their mutation locks.
    let value = (context.explicit_launch_action)(
        &principal,
        &ExplicitLaunchRequest::ReviewRuntimePackageUpgrade {
            cutex_session_id: id,
        },
    )
    .map_err(|e| anyhow::anyhow!("finding_changed: package repair review refused: {e}"))?;
    let review: crate::agent_management::RuntimePackageUpgradeReview =
        serde_json::from_value(value)?;
    anyhow::ensure!(
        review.repair.is_some(),
        "finding_changed: package no longer requires repair"
    );
    (context.explicit_launch_action)(
        &principal,
        &ExplicitLaunchRequest::ApplyRuntimePackageUpgrade {
            action_id: crate::agent_management::AgentActionId::new(finding.id.clone())?,
            review,
        },
    )
    .map_err(|e| anyhow::anyhow!("finding_changed: package repair refused: {e}"))?;
    Ok(())
}

pub fn start_scan() {
    if !crate::config::store::load_codez_config()
        .health
        .scan_on_start
    {
        return;
    }
    let _ = std::thread::Builder::new()
        .name("cutex-health-scan".into())
        .spawn(|| match scan() {
            Ok(report) => {
                if let Some(findings) = report["findings"].as_array() {
                    for f in findings {
                        if f["severity"] == "warn" || f["severity"] == "error" {
                            eprintln!("health warning: {} ({})", f["code"], f["id"]);
                        }
                    }
                }
            }
            Err(error) => eprintln!("health scan unavailable: {error:#}"),
        });
}

fn error(stream: &mut TcpStream, status: u16, code: &str, message: &str) -> anyhow::Result<()> {
    super::server::write_v2_error(
        stream,
        status,
        match status {
            400 => "Bad Request",
            405 => "Method Not Allowed",
            503 => "Service Unavailable",
            _ => "Conflict",
        },
        code,
        message,
        false,
        json!({}),
    )
}
fn reviewed_fix(request: &FixRequest, context: ManagementRequestContext) -> Result<Value, FixFailure> {
    if !request.dry_run && !preview::accepts(request) {
        return Err(FixFailure::before_any(anyhow::anyhow!(
            "preview_required: preview the fixes and confirm the exact planned IDs"
        )));
    }
    let mut result = fix(request, context)?;
    if request.dry_run {
        attach_preview_token(&mut result)?;
    }
    Ok(result)
}

fn attach_preview_token(result: &mut Value) -> Result<(), FixFailure> {
    let ids: Vec<_> = result["planned"].as_array().into_iter().flatten()
        .filter_map(|item| item["id"].as_str()).collect();
    if ids.len() > MAX_FIX_IDS {
        return Err(FixFailure::before_any(anyhow::anyhow!(
            "preview_limit: select at most {MAX_FIX_IDS} finding IDs per preview"
        )));
    }
    if !ids.is_empty() {
        result["previewToken"] = json!(preview::issue(ids).map_err(FixFailure::before_any)?);
    }
    Ok(())
}

pub fn handle(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    context: ManagementRequestContext,
) -> anyhow::Result<()> {
    match (
        request.method.as_str(),
        request.path.split('?').next().unwrap_or_default(),
    ) {
        ("GET", PATH) => match scan() {
            Ok(report) => write_json_response(stream, 200, "OK", &report),
            Err(e) => error(stream, 503, "health_unavailable", &format!("{e:#}")),
        },
        ("POST", FIX_PATH) => {
            let parsed: FixRequest = match serde_json::from_slice(&request.body) {
                Ok(parsed) => parsed,
                Err(e) => return error(stream, 400, "invalid_request", &e.to_string()),
            };
            if parsed.finding_ids.as_ref().is_some_and(|ids| {
                ids.len() > MAX_FIX_IDS || ids.iter().any(|id| id.is_empty() || id.len() > 200)
            }) {
                return error(
                    stream,
                    400,
                    "invalid_request",
                    &format!("findingIds accepts at most {MAX_FIX_IDS} nonempty IDs of at most 200 bytes"),
                );
            }
            if parsed.preview_token.as_ref().is_some_and(|token| token.len() > 100 || parsed.dry_run) {
                return error(stream, 400, "invalid_request", "invalid previewToken");
            }
            let key = match request
                .headers
                .get("idempotency-key")
                .filter(|s| !s.trim().is_empty() && s.len() <= 200)
            {
                Some(key) => key,
                None => {
                    return error(
                        stream,
                        400,
                        "invalid_request",
                        "Idempotency-Key is required (1-200 bytes)",
                    )
                }
            };
            let repo = super::request_idempotency::request_idempotency_repository()?;
            use super::request_idempotency::BeginRequest;
            match repo.begin(FIX_PATH, key, &serde_json::to_value(&parsed)?)? {
                BeginRequest::Completed(response) => {
                    write_json_response(stream, response.status, &response.reason, &response.body)
                }
                BeginRequest::Forward(claim) => {
                    let (status, body) = match reviewed_fix(&parsed, context) {
                        Ok(result) => (200, result),
                        // Lists the fixes applied before the failure.
                        Err(failure) => (
                            409,
                            json!({"contractVersion":2,"error":{"source":"cutex","code":failure.code(),"message":format!("{:#}", failure.error),"retryable":false,"details":failure.details()}}),
                        ),
                    };
                    let reason = if status == 200 { "OK" } else { "Conflict" };
                    repo.complete(&claim, status, reason, body.clone())?;
                    write_json_response(stream, status, reason, &body)
                }
                BeginRequest::Conflict => error(
                    stream,
                    409,
                    "idempotency_conflict",
                    "Idempotency-Key was used with different arguments",
                ),
                _ => error(
                    stream,
                    409,
                    "request_in_progress",
                    "Request is pending or its outcome is unknown; inspect health before retrying",
                ),
            }
        }
        _ => error(
            stream,
            405,
            "method_not_allowed",
            "use GET /v2/health or POST /v2/health/fix",
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn health_lists_failed_online_restorations_from_the_latest_terminal_upgrade() {
        use crate::upgrade::{
            layout::Layout,
            manifest::{MigrationClass, Mode},
            stage::fixtures::temp,
            state::{record_run, PackageRun, Phase, Run, RunKind},
        };

        let layout = Layout::at(temp("health-upgrade-online"));
        let mut x = record("cutex.x", None);
        let mut y = record("cutex.y", None);
        x.current_runtime_agent_id = None;
        y.current_runtime_agent_id = None;
        let mut sessions = store(vec![x, y]);
        assert!(upgrade_online_restoration_finding(&layout, &sessions).is_none());
        let mut run = Run::new(RunKind::Apply, "r239", "r240", Mode::Full, MigrationClass::RollbackSafe, 60, PackageRun::During);
        run.extra.insert("pendingOnlineRestoration".into(), json!(["cutex.x", "cutex.y", "cutex.gone"]));
        record_run(&layout, &run).unwrap();
        assert!(upgrade_online_restoration_finding(&layout, &sessions).is_none());
        run.fail(Phase::Deferred, "quiesce_deferred", "could not quiesce");
        run.finished_at = Some("2026-10-11T00:00:00Z".into());
        record_run(&layout, &run).unwrap();
        let finding = upgrade_online_restoration_finding(&layout, &sessions).unwrap();
        assert_eq!(finding.code, "upgrade_online_restoration_pending");
        assert_eq!(finding.severity, "warn");
        assert_eq!(finding.detail["runId"], run.run_id);
        assert_eq!(finding.detail["cutexSessionIds"], json!(["cutex.x", "cutex.y"]));
        assert!(finding.fix.is_none());

        sessions.sessions.get_mut("cutex.x").unwrap().current_runtime_agent_id = Some("restored-runtime".into());
        let finding = upgrade_online_restoration_finding(&layout, &sessions).unwrap();
        assert_eq!(finding.detail["cutexSessionIds"], json!(["cutex.y"]));
        sessions.sessions.get_mut("cutex.y").unwrap().updated_at = "2026-10-10T21:00:00.001-03:00".into();
        assert!(upgrade_online_restoration_finding(&layout, &sessions).is_none());

        sessions.sessions.get_mut("cutex.x").unwrap().current_runtime_agent_id = None;
        assert!(upgrade_online_restoration_finding(&layout, &sessions).is_some());
        let mut next = Run::new(RunKind::Apply, "r239", "r240", Mode::Full, MigrationClass::RollbackSafe, 60, PackageRun::During);
        next.enter(Phase::Committed, None);
        record_run(&layout, &next).unwrap();
        assert!(upgrade_online_restoration_finding(&layout, &sessions).is_none());
        std::fs::remove_dir_all(&layout.base).unwrap();
    }

    #[test]
    fn health_reports_invalid_upgrade_settings_until_repaired() {
        use crate::upgrade::{layout::Layout, stage::fixtures::temp, state::Settings};

        let layout = Layout::at(temp("health-upgrade-settings"));
        assert!(upgrade_settings_finding(&layout).is_none());
        std::fs::create_dir_all(layout.upgrade_dir()).unwrap();
        std::fs::write(layout.settings_path(), b"{").unwrap();
        let finding = upgrade_settings_finding(&layout).unwrap();
        assert_eq!(finding.code, "upgrade_settings_invalid");
        assert_eq!(finding.severity, "warn");
        assert!(finding.fix.is_none());
        Settings::default().save(&layout).unwrap();
        assert!(upgrade_settings_finding(&layout).is_none());
        std::fs::remove_dir_all(layout.base).unwrap();
    }

    #[test]
    fn health_reports_backfill_stop_with_last_error_and_no_automatic_fix() {
        let error = anyhow::anyhow!("disk full").context("project history backfill stopped after 5 failures");
        let issue = serde_json::to_value(backfill_stopped_finding(&error)).unwrap();
        assert_eq!(issue["code"], "delegation_summary_backfill_stopped");
        assert_eq!(issue["severity"], "error");
        assert_eq!(issue["detail"]["reason"], "project history backfill stopped after 5 failures: disk full");
        assert!(issue["detail"]["nextActionZhCN"].as_str().unwrap().contains("重启守护进程"));
        assert!(issue["fix"].is_null());
        assert!(issue.get("cutexSessionId").is_none());
    }

    #[test]
    fn health_reports_an_admission_worker_panic_until_a_good_pass() {
        let worker = crate::asks::scheduler_health::Worker::new("injected-admission");
        let attempts = std::cell::Cell::new(0);
        let code = "admission_worker_unavailable";
        worker.supervise(
            || {
                attempts.set(attempts.get() + 1);
                if attempts.get() == 1 {
                    panic!("injected admission panic");
                }
                worker.tick_finished(true);
                Ok::<(), &'static str>(())
            },
            |_| {
                let report = serde_json::to_value(scheduler_worker_finding(code, &worker).unwrap()).unwrap();
                assert_eq!(report["code"], code);
                assert_eq!(report["severity"], "error");
                assert_eq!(report["detail"], json!({"reason":"restarting","restartCount":1}));
            },
        );
        assert_eq!(attempts.get(), 2);
        assert!(scheduler_worker_finding(code, &worker).is_none());
    }


    #[test]
    fn a_repeated_session_panic_leaves_later_sessions_admissible_and_reports_its_id() {
        let worker = crate::asks::scheduler_health::Worker::new("injected-admission");
        assert!(worker.claim());
        worker.supervise(
            || {
                let mut retried = Vec::new();
                let mut admitted = Vec::new();
                for session in ["panics", "healthy-a", "panics", "healthy-b"] {
                    worker.run_admission_session(
                        session,
                        || {
                            if session == "panics" {
                                panic!("injected per-session panic");
                            }
                            admitted.push(session);
                        },
                        |session| retried.push(session.to_owned()),
                    );
                    worker.tick_finished(true);
                }
                assert_eq!(retried, ["panics", "panics"]);
                assert_eq!(admitted, ["healthy-a", "healthy-b"]);
                assert!(scheduler_worker_finding("admission_worker_unavailable", &worker).is_none());
                let issues = admission_session_findings(&worker);
                assert_eq!(issues.len(), 1);
                assert_eq!(issues[0].code, "admission_session_panicked");
                assert_eq!(issues[0].cutex_session_id.as_deref(), Some("panics"));
                worker.run_admission_session("panics", || {}, |_| unreachable!());
                assert!(admission_session_findings(&worker).is_empty());
                Ok::<(), &'static str>(())
            },
            |_| panic!("the whole worker should not restart"),
        );
    }

    #[test]
    fn glm_profiles_on_the_chat_completions_path_get_a_report_only_warning() {
        use crate::profiles::lifecycle::{create_profile, NewProfile, NewProfileKind};
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let create = |name: &str, preset: &str, base_url: Option<&str>| {
            create_profile(&NewProfile {
                name: name.into(),
                kind: NewProfileKind::ApiKey,
                preset: crate::profiles::providers::find_preset(preset),
                base_url: base_url.map(str::to_string),
                model: None,
                api_key: None,
            })
            .unwrap()
        };
        let old = create("old-glm", "zai", Some("https://api.z.ai/api/coding/paas/v4"));
        let fixed = create("new-glm", "zai", None);
        let relay = create("relay", "custom", Some("https://relay.example.com/api/coding/paas/v4"));
        let findings = profile_endpoint_findings(&[old.clone(), fixed, relay]);
        assert_eq!(findings.len(), 1);
        assert_eq!(findings[0].code, "profile_chat_completions_endpoint");
        assert_eq!(findings[0].detail["profileId"], old.id);
        assert_eq!(findings[0].detail["suggestedBaseUrl"], "https://api.z.ai/api/v1");
        assert!(findings[0].fix.is_none());
    }
    fn record(id: &str, pid: Option<u32>) -> CutexSessionRecord {
        let mut record = CutexSessionRecord::new_at(
            id.into(),
            None,
            crate::platform::host::current_host_name(),
            std::env::temp_dir().display().to_string(),
            None,
            "2026-10-11T00:00:00Z".into(),
        )
        .unwrap();
        record.runtime_pid = pid;
        record.current_runtime_agent_id = Some("same-runtime".into());
        record
    }
    fn store(records: Vec<CutexSessionRecord>) -> CutexSessionStore {
        CutexSessionStore {
            sessions: records
                .into_iter()
                .map(|r| (r.cutex_session_id.clone(), r))
                .collect(),
            ..Default::default()
        }
    }
    fn claude_record(root: &Path) -> CutexSessionRecord {
        let mut r = record("cutex.claude", Some(43210));
        r.runtime_backend = CutexSessionRuntimeBackend::ClaudeSubscription;
        r.current_runtime_agent_id = Some("claude.connection".into());
        r.claude_session = Some(crate::runtime::claude::ClaudeSession {
            deployment: crate::runtime::claude::ClaudeDeployment {
                python: root.join("python"),
                adapter_source: root.join("claude-r9"),
                claude_cli: root.join("claude"),
                claude_home: root.join("account"),
                tui_binary: root.join("tui"),
            },
            thread_id: "thread".into(),
            state_dir: root.join("state"),
            model: "sonnet".into(),
            effort: None,
            instructions: String::new(),
            allow_write: true,
            allow_exec: true,
            write_explicit: false,
            exec_explicit: false,
            native_session_id: Some("native-session".into()),
            connection_id: Some("connection".into()),
            initial_permission_mode: None,
        });
        r
    }
    #[test]
    fn claude_connection_is_bound_even_with_an_older_pinned_deployment() {
        let root = crate::config::paths::runtime_dir()
            .unwrap()
            .join(format!("health-claude-{}", uuid::Uuid::new_v4()));
        for name in ["claude-r9", "claude-r10", "account"] {
            std::fs::create_dir_all(root.join(name)).unwrap();
        }
        for name in ["python", "claude", "tui"] {
            std::fs::write(root.join(name), b"fixture").unwrap();
        }
        let r = claude_record(&root);
        assert!(r.app_server_runtime.is_none());
        assert!(session_findings(&store(vec![r.clone()]), &|_| true).is_empty());
        let dead = session_findings(&store(vec![r.clone()]), &|_| false);
        assert_eq!(dead.len(), 2);
        for code in ["stale_runtime_claim", "claude_dead_adapter"] {
            assert!(dead.iter().any(|f| f.code == code && f.fix.is_some()));
        }
        std::fs::remove_dir(root.join("claude-r9")).unwrap();
        let missing = session_findings(&store(vec![r]), &|_| true);
        assert_eq!(missing.len(), 1);
        assert_eq!(missing[0].code, "missing_runtime_package");
        assert!(missing[0].fix.is_none());
        assert_eq!(missing[0].detail["missing"], json!([root.join("claude-r9")]));
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn claude_missing_or_mismatched_connections_are_still_orphans() {
        for connection in [None, Some(""), Some("different-connection")] {
            let mut r = claude_record(Path::new("absent-health-fixture"));
            r.claude_session.as_mut().unwrap().connection_id = connection.map(str::to_owned);
            for running in [false, true] {
                let findings = session_findings(&store(vec![r.clone()]), &|_| running);
                let orphan = findings
                    .iter()
                    .find(|f| f.code == "orphan_runtime_id")
                    .unwrap();
                assert_eq!(orphan.fix.is_some(), !running);
            }
        }
        let mut r = claude_record(Path::new("absent-health-fixture"));
        r.claude_session = None;
        assert!(session_findings(&store(vec![r]), &|_| true)
            .iter()
            .any(|f| f.code == "orphan_runtime_id" && f.fix.is_none()));
    }
    #[test]
    fn dead_claim_duplicate_orphan_and_claude_have_safe_fixes() {
        let mut claude = record("cutex.claude", Some(43210));
        claude.runtime_backend = CutexSessionRuntimeBackend::ClaudeSubscription;
        let mut s = store(vec![record("cutex.native", Some(43211)), claude]);
        let findings = session_findings(&s, &|_| false);
        for code in [
            "stale_runtime_claim",
            "duplicate_runtime_agent_id",
            "orphan_runtime_id",
            "claude_dead_adapter",
        ] {
            assert!(
                findings.iter().any(|f| f.code == code && f.fix.is_some()),
                "{code}"
            );
        }
        for r in s.sessions.values_mut() {
            crate::session::runtime_reconciliation::clear_runtime_fields(r, false);
        }
        assert!(session_findings(&s, &|_| false).is_empty());
    }
    #[test]
    fn live_unknown_zero_and_launching_pids_never_have_a_cleanup() {
        for pid in [None, Some(0), Some(std::process::id())] {
            let s = store(vec![record("cutex.a", pid), record("cutex.b", pid)]);
            assert!(session_findings(&s, &|_| true)
                .iter()
                .all(|f| f.fix.is_none()));
        }
        let mut r = record("cutex.launching", Some(43210));
        r.app_server_launch_claim_id = Some("launch-owner-not-verified".into());
        assert!(session_findings(&store(vec![r]), &|_| false)
            .iter()
            .all(|f| f.fix.is_none()));
    }
    #[test]
    fn unverified_claim_without_pid_is_visible_without_a_cleanup() {
        let mut r = record("cutex.launching", None);
        r.current_runtime_agent_id = None;
        r.pending_launch_id = Some("legacy-launch-id".into());
        let findings = session_findings(&store(vec![r]), &|_| false);
        assert_eq!(findings.len(), 1);
        assert_eq!(findings[0].code, "unverified_launch_claim");
        assert!(findings[0].fix.is_none());
        assert_eq!(findings[0].detail["pendingLaunch"], true);
    }

    #[test]
    fn preview_lists_one_action_per_session_even_with_overlapping_findings() {
        let s = store(vec![record("cutex.first", Some(43210)), record("cutex.second", Some(43211))]);
        let findings = session_findings(&s, &|_| false);
        let selected = findings.iter().map(|finding| finding.id.clone()).collect();
        let outcome = apply_findings(&findings, &selected, true, |_| unreachable!()).unwrap();
        assert_eq!(outcome.planned.len(), 2);
        assert_eq!(outcome.skipped.len(), 4);
    }

    #[test]
    fn missing_manifest_is_report_only_even_without_runtime_claim() {
        let mut r = record("cutex.package", None);
        r.explicit_launch = Some(crate::agent_management::ExplicitLaunchContract {
            version: 4,
            migration_action_id: None,
            native_id: "native".into(),
            native_home: std::env::temp_dir(),
            bundle_manifest: std::env::temp_dir().join(format!("absent-{}", uuid::Uuid::new_v4())),
            bundle_sha256: crate::role_revision::Sha256::new("a".repeat(64)).unwrap(),
        });
        let findings = session_findings(&store(vec![r]), &|_| false);
        assert!(findings
            .iter()
            .any(|f| f.code == "missing_runtime_package" && f.fix.is_none()));
    }
    #[test]
    fn recheck_refuses_changed_pid_and_duplicate_fix_is_noop() {
        let dir = std::env::temp_dir().join(format!("cutex-health-test-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("cutex-sessions.json");
        crate::session::store::with_locked_session_rows(&path, |rows| {
            rows.insert_session("cutex.health", record("cutex.health", Some(43210)));
            rows.commit()?;
            Ok(())
        })
        .unwrap();
        let s = crate::session::store::load_cutex_session_store_from_path(&path).unwrap();
        let observed = session_findings(&s, &|_| false)
            .into_iter()
            .find(|f| f.code == "stale_runtime_claim")
            .unwrap();
        assert!(!clear_observed(&path, &observed, &|_| true).unwrap());
        crate::session::store::with_locked_session_rows(&path, |rows| {
            rows.session_mut("cutex.health").unwrap().app_server_launch_claim_id = Some("new-launch".into());
            rows.commit()?;
            Ok(())
        }).unwrap();
        assert!(!clear_observed(&path, &observed, &|_| false).unwrap());
        crate::session::store::with_locked_session_rows(&path, |rows| {
            rows.session_mut("cutex.health").unwrap().app_server_launch_claim_id = None;
            rows.commit()?;
            Ok(())
        }).unwrap();
        assert_eq!(
            crate::session::store::load_cutex_session_store_from_path(&path)
                .unwrap()
                .sessions["cutex.health"]
                .runtime_pid,
            Some(43210)
        );
        let fresh = crate::session::store::load_cutex_session_store_from_path(&path).unwrap();
        let observed = session_findings(&fresh, &|_| false)
            .into_iter()
            .find(|finding| finding.code == "stale_runtime_claim")
            .unwrap();
        assert!(clear_observed(&path, &observed, &|_| false).unwrap());
        assert!(!clear_observed(&path, &observed, &|_| false).unwrap());
        crate::session::store::close_session_store(&path);
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn a_failed_fix_reports_the_fixes_already_applied() {
        let s = store(vec![record("cutex.first", Some(43210)), record("cutex.second", Some(43211)), record("cutex.third", Some(43212))]);
        let findings: Vec<Finding> = session_findings(&s, &|_| false)
            .into_iter()
            .filter(|f| f.code == "stale_runtime_claim")
            .collect();
        assert_eq!(findings.len(), 3);
        let selected: BTreeSet<String> = findings.iter().map(|f| f.id.clone()).collect();
        let mut calls = 0;
        let failure = apply_findings(&findings, &selected, false, |_| {
            calls += 1;
            if calls == 2 {
                anyhow::bail!("finding_changed: runtime evidence changed; scan again")
            }
            Ok(())
        })
        .err()
        .unwrap();
        assert_eq!(calls, 2, "stops at the first failure");
        assert_eq!(failure.applied, vec![findings[0].id.clone()]);
        assert_eq!(failure.failed.as_deref(), Some(findings[1].id.as_str()));
        assert_eq!(failure.code(), "finding_changed");
        let details = failure.details();
        assert_eq!(details["applied"], json!([findings[0].id]));
        assert_eq!(details["failedFindingId"], json!(findings[1].id));
        assert!(failure.to_string().contains("already applied"));
        // A failure before any fix lists none.
        let failure = apply_findings(&findings, &selected, false, |_| anyhow::bail!("disk full")).err().unwrap();
        assert!(failure.applied.is_empty());
        assert_eq!(failure.code(), "health_fix_failed");
        // A dry run applies nothing.
        let outcome = apply_findings(&findings, &selected, true, |_| unreachable!()).ok().unwrap();
        assert_eq!((outcome.applied.len(), outcome.planned.len()), (0, 3));
    }
    #[test]
    fn oversized_preview_does_not_issue_an_unusable_token() {
        let planned: Vec<_> = (0..MAX_FIX_IDS).map(|id| json!({"id": id.to_string()})).collect();
        let mut result = json!({"planned": planned});
        attach_preview_token(&mut result).unwrap();
        assert!(result["previewToken"].is_string());

        let mut planned = result["planned"].as_array().unwrap().clone();
        planned.push(json!({"id": "extra"}));
        let mut result = json!({"planned": planned});
        assert_eq!(attach_preview_token(&mut result).unwrap_err().code(), "preview_limit");
        assert!(result.get("previewToken").is_none());
    }

    #[test]
    fn request_defaults_to_dry_run_and_rejects_unknown_fields() {
        assert!(
            serde_json::from_value::<FixRequest>(json!({}))
                .unwrap()
                .dry_run
        );
        assert!(serde_json::from_value::<FixRequest>(json!({"force":true})).is_err());
        assert!(serde_json::from_value::<FixRequest>(json!({"dryRun":"false"})).is_err());
    }
    #[test]
    fn stuck_messages_and_lost_alarms_are_report_only_and_do_not_replay() {
        let alarms = json!([
            {"alarm_id":"lost","message_id":"alarm-lost","state":"queued","to":"cutex.a"},
            {"alarm_id":"saved","message_id":"alarm-saved","state":"queued","to":"cutex.a"},
            {"alarm_id":"later","message_id":"alarm-later","state":"scheduled","to":"cutex.a"}
        ]);
        let findings = bus_findings(
            &json!({"total":3,"liveQueue":{"available":false}}),
            &alarms,
            &|id| Ok(id == "alarm-saved"),
        )
        .unwrap();
        assert_eq!(findings.len(), 2);
        assert_eq!(findings[0].code, "stuck_bus_messages");
        assert_eq!(findings[0].detail["count"], 3);
        assert_eq!(findings[1].code, "lost_alarms");
        assert_eq!(findings[1].detail["alarmId"], "lost");
        assert!(findings.iter().all(|f| f.fix.is_none()));
    }
    #[cfg(unix)]
    #[test]
    fn writable_profile_directory_scan_is_read_only_and_explicit_fixes_are_planned() {
        use std::os::unix::fs::PermissionsExt;

        let _guard = crate::config::paths::test_home_env_lock();
        let home = crate::config::paths::home_dir().unwrap();
        let root = home.join(format!("health-profiles-{}", uuid::Uuid::new_v4()));
        assert!(profile_directory_findings(&root).unwrap().is_empty());
        assert!(!root.exists(), "scan never creates directories");
        for (name, mode) in [
            ("", 0o775),
            ("group", 0o770),
            ("other", 0o702),
            ("safe", 0o700),
            ("readable", 0o755),
        ] {
            let path = root.join(name);
            std::fs::create_dir_all(&path).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
        }
        let nested = root.join("safe/nested");
        std::fs::create_dir(&nested).unwrap();
        std::fs::set_permissions(&nested, std::fs::Permissions::from_mode(0o777)).unwrap();
        std::fs::write(root.join("not-a-directory"), b"fixture").unwrap();
        std::os::unix::fs::symlink(&nested, root.join("linked-directory")).unwrap();
        let findings = profile_directory_findings(&root).unwrap();
        assert_eq!(findings.len(), 3);
        assert!(findings.iter().all(|f| f.code == "profile_directory_writable"
            && f.severity == "warn"
            && f.fix.as_ref().is_some_and(|fix| fix.action == "secure_profile_directory")));
        assert_eq!(findings[0].detail["path"], json!(root));
        assert_eq!(findings[0].detail["mode"], "0775");
        assert_eq!(
            findings[0].detail["repairCommand"],
            json!(["chmod", "0700", "--", root])
        );
        let selected = findings.iter().map(|f| f.id.clone()).collect();
        let outcome =
            apply_findings(&findings, &selected, true, |_| unreachable!()).unwrap();
        assert!(outcome.applied.is_empty());
        assert_eq!(outcome.planned.len(), 3);
        for finding in &findings {
            let path = Path::new(finding.detail["path"].as_str().unwrap());
            let mode = std::fs::metadata(path).unwrap().permissions().mode() & 0o7777;
            assert_eq!(finding.detail["mode"], format!("{mode:04o}"));
        }
        assert_eq!(findings, profile_directory_findings(&root).unwrap());
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn health_config_optout_roundtrips() {
        let cfg: crate::profiles::model::CodezConfig =
            serde_json::from_value(json!({"health":{"scan_on_start":false}})).unwrap();
        assert!(!cfg.health.scan_on_start);
        assert_eq!(
            serde_json::to_value(cfg).unwrap()["health"]["scan_on_start"],
            false
        );
        assert!(
            crate::profiles::model::CodezConfig::default()
                .health
                .scan_on_start
        );
    }
    #[test]
    fn dedupe_corruption_is_owner_visible_without_an_automatic_destructive_fix() {
        let root =
            std::env::temp_dir().join(format!("cutex-dedupe-health-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        assert!(integration_dedupe_findings(&root).is_empty());
        std::fs::write(
            root.join("integration-event-dedupe-v1.json"),
            b"broken synthetic ledger",
        )
        .unwrap();
        let findings = integration_dedupe_findings(&root);
        assert_eq!(findings.len(), 1);
        assert_eq!(findings[0].code, "integration_dedupe_unavailable");
        assert_eq!(findings[0].severity, "warn");
        assert!(findings[0].fix.is_none());
        assert_eq!(
            std::fs::read(root.join("integration-event-dedupe-v1.json")).unwrap(),
            b"broken synthetic ledger"
        );
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
#[path = "downgrade_drill.rs"]
mod downgrade_drill;

#[cfg(test)]
mod occurrence_preboot_tests {
    use super::*;
    use crate::session::store::{load_cutex_session_store_from_path, save_cutex_session_store_to_path};
    #[test]
    fn occurrence_preboot_health_rechecks_only_exact_target_and_preserves_foreign_process_and_history() {
        let root=std::env::temp_dir().join(format!("claude-health-preboot-{}",uuid::Uuid::new_v4()));std::fs::create_dir_all(&root).unwrap();
        let listener=std::net::TcpListener::bind(("127.0.0.1",0)).unwrap();let port=listener.local_addr().unwrap().port();
        let mut record=CutexSessionRecord::new("cutex.private-preboot".into(),None,crate::platform::host::current_host_name(),root.to_string_lossy().into_owned(),None).unwrap();
        record.runtime_backend=CutexSessionRuntimeBackend::ClaudeSubscription;record.runtime_generation=34;record.runtime_pid=Some(std::process::id());record.current_runtime_agent_id=Some("claude.original".into());
        record.claude_session=Some(serde_json::from_value(json!({"deployment":{"python":"unused","adapter_source":"unused","claude_cli":"unused","claude_home":"unused","tui_binary":"unused"},
            "thread_id":"thread","state_dir":root,"model":"sonnet","instructions":"","connection_id":"original","native_session_id":"history-kept","allow_write":false,"allow_exec":false})).unwrap());
        std::fs::write(root.join("server.json"),json!({"endpoint":format!("ws://127.0.0.1:{port}"),"runtimeId":"prior-boot-server","pid":std::process::id()}).to_string()).unwrap();
        std::fs::write(root.join("cutex-mcp-binding.json"),json!({"threadId":"thread","runtimeAgentId":"claude.original","generation":34,"token":"private test only"}).to_string()).unwrap();
        std::fs::write(root.join("rpc-token"),b"private fixture only").unwrap();
        let old=crate::platform::process::system_boot_time().unwrap()-chrono::Duration::seconds(30);
        std::fs::File::options().write(true).open(root.join("server.json")).unwrap().set_times(std::fs::FileTimes::new().set_modified(old.into())).unwrap();
        std::fs::write(root.join("old-lock-file"),b"must not delete").unwrap();
        let binding=std::fs::read(root.join("cutex-mcp-binding.json")).unwrap();let ready=std::fs::read(root.join("server.json")).unwrap();
        let path=root.join("sessions.json");let mut store=CutexSessionStore::default();store.sessions.insert(record.cutex_session_id.clone(),record.clone());
        let mut other=record.clone();other.cutex_session_id="cutex.unrelated".into();other.runtime_pid=None;other.current_runtime_agent_id=None;store.sessions.insert(other.cutex_session_id.clone(),other.clone());save_cutex_session_store_to_path(&path,&store).unwrap();
        let finding=preboot_finding(&record).unwrap();assert_eq!(finding.code,"claude_preboot_adapter");assert!(finding.fix.unwrap().safe);
        let finding=preboot_finding(&record).unwrap();
        let mut replacement=load_cutex_session_store_from_path(&path).unwrap();replacement.sessions.get_mut(&record.cutex_session_id).unwrap().runtime_generation=35;save_cutex_session_store_to_path(&path,&replacement).unwrap();
        assert!(!clear_observed(&path,&finding,&|_|true).unwrap(),"changed generation must refuse the old finding");
        let mut current=load_cutex_session_store_from_path(&path).unwrap();current.sessions.insert(record.cutex_session_id.clone(),record.clone());save_cutex_session_store_to_path(&path,&current).unwrap();
        let selected=preboot_finding(&load_cutex_session_store_from_path(&path).unwrap().sessions[&record.cutex_session_id]).unwrap();
        assert!(clear_observed(&path,&selected,&|_|true).unwrap());
        assert_eq!(crate::platform::process::process_liveness(std::process::id()),Some(true));
        let after=load_cutex_session_store_from_path(&path).unwrap();let target=&after.sessions[&record.cutex_session_id];
        assert!(target.runtime_pid.is_none() && target.current_runtime_agent_id.is_none());assert_eq!(target.runtime_generation,34);assert_eq!(target.claude_session,record.claude_session);assert_eq!(after.sessions[&other.cutex_session_id],other);
        assert_eq!(std::fs::read(root.join("cutex-mcp-binding.json")).unwrap(),binding);assert_eq!(std::fs::read(root.join("server.json")).unwrap(),ready);assert_eq!(std::fs::read(root.join("old-lock-file")).unwrap(),b"must not delete");
        drop(listener);crate::session::store::close_session_store(&path);std::fs::remove_dir_all(root).unwrap();
    }
}

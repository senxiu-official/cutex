//! Owner-controlled ACP component repins. The session lane covers the idle
//! probe, stop, pin commit and restart, including concurrent input admission.
use std::fs;
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::ensure;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::http::server::{write_json_response, SimpleHttpRequest};
use crate::management::control_plane::HumanManagementPrincipal;
use crate::management::server::ManagementRequestContext;
use crate::platform::lock_accounting::checked_operation;
use crate::runtime::acp_pin::Pin;
use crate::session::model::CutexSessionRecord;

use super::server::{dispatch_runtime_mutation, write_v2_error, ValidatedCutexRequest};
mod workflow;
use workflow::{Idle, Occurrence, Progress, Runtime};

const RUNTIME: &str = "/acp-runtime";

pub(super) fn parse_path(path: &str) -> Option<(String, bool)> {
    let rest = path.split('?').next()?.strip_prefix("/v2/sessions/")?;
    if let Some(id) = rest.strip_suffix("/acp-runtime/repin") {
        return super::claude_runtime_api::decode_id(id).map(|id| (id, true));
    }
    super::claude_runtime_api::decode_id(rest.strip_suffix(RUNTIME)?).map(|id| (id, false))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Pending {
    session_id: String,
    request_id: String,
    previous: String,
    target: String,
    requested_at: String,
    #[serde(default)]
    restart_generation: Option<u64>,
    #[serde(default)]
    failure: Option<String>,
    #[serde(default)]
    old_pin: Option<Pin>,
    #[serde(default)]
    target_pin: Option<Pin>,
    #[serde(default)]
    use_previous: bool,
    #[serde(default)]
    restart_at: Option<i64>,
    #[serde(default)]
    retry_at: Option<i64>,
    #[serde(default)]
    probe_failed_at: Option<i64>,
    #[serde(default)]
    rollback_at: Option<i64>,
    #[serde(default)]
    restart_expired_retry: bool,
    #[serde(default)]
    rollback_expired_retry: bool,
    #[serde(default)]
    rollback: Option<Fault>,
    #[serde(default)]
    error: Option<Fault>,
    #[serde(default)]
    finished_at: Option<i64>,
}

impl Pending {
    fn new(
        row: &CutexSessionRecord,
        target: &Pin,
        use_previous: bool,
        request_id: Option<String>,
    ) -> Self {
        let session = row.dsh_session.as_ref().unwrap();
        let current = Pin::current(session);
        Self {
            session_id: row.cutex_session_id.clone(),
            request_id: request_id.unwrap_or_else(|| format!("acp-repin-{}", uuid::Uuid::new_v4())),
            previous: current.release(session.flavor),
            target: target.release(session.flavor),
            requested_at: chrono::Utc::now().to_rfc3339(),
            old_pin: Some(current),
            target_pin: Some(target.clone()),
            use_previous,
            restart_generation: None,
            restart_at: None,
            retry_at: None,
            probe_failed_at: None,
            rollback_at: None,
            restart_expired_retry: false,
            rollback_expired_retry: false,
            rollback: None,
            failure: None,
            error: None,
            finished_at: None,
        }
    }

    fn request_time(&self) -> i64 {
        chrono::DateTime::parse_from_rfc3339(&self.requested_at).map_or(0, |time| time.timestamp())
    }

    fn new_pin(&self) -> Result<&Pin, Fault> {
        self.target_pin.as_ref().ok_or_else(|| {
            Fault::new(
                "acp_repin_target_missing",
                "the target binding is unavailable",
            )
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fault {
    code: String,
    message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    cause_code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rollback_code: Option<String>,
    #[serde(skip)]
    retryable: bool,
}

impl Fault {
    fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            cause_code: None,
            rollback_code: None,
            retryable: false,
        }
    }

    fn retry(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            retryable: true,
            ..Self::new(code, message)
        }
    }

    fn result(code: &str, cause: &Self, rollback: Option<Self>) -> Self {
        let mut result = Self::new(code, cause.message.clone());
        result.cause_code = Some(cause.code.clone());
        if let Some(rollback) = rollback {
            result.message = format!("{} (rollback: {})", result.message, rollback.message);
            result.rollback_code = Some(rollback.code);
        }
        result
    }
}

#[derive(Serialize, Deserialize)]
struct Previous {
    session_id: String,
    flavor: crate::runtime::dsh::AcpFlavor,
    old_pin: Pin,
    new_pin: Pin,
    #[serde(default)]
    request_id: Option<String>,
}

fn dir() -> anyhow::Result<PathBuf> {
    Ok(crate::config::paths::runtime_dir()?.join(PENDING_DIR))
}

fn pending_path(id: &str) -> anyhow::Result<PathBuf> {
    Ok(dir()?.join(format!(
        "{}.json",
        crate::role_revision::sha256_bytes(id.as_bytes()).as_str()
    )))
}

fn previous_dir() -> anyhow::Result<PathBuf> {
    Ok(crate::config::paths::runtime_dir()?.join(PREVIOUS_DIR))
}

const PENDING_DIR: &str = "acp-repins";
const PREVIOUS_DIR: &str = "acp-repin-previous";

fn previous_path(id: &str) -> anyhow::Result<PathBuf> {
    Ok(previous_dir()?.join(pending_path(id)?.file_name().expect("hashed repin name")))
}

fn previous(row: &CutexSessionRecord) -> anyhow::Result<Option<Previous>> {
    let path = previous_path(&row.cutex_session_id)?;
    let Some(history) = read_json::<Previous>(&path)? else {
        return Ok(None);
    };
    let session = row.dsh_session.as_ref().unwrap();
    ensure!(
        history.session_id == row.cutex_session_id && history.flavor == session.flavor,
        "previous repin identity mismatch"
    );
    Ok((history.new_pin == Pin::current(session)).then_some(history))
}

fn remember(history: &Previous) -> anyhow::Result<()> {
    crate::config::atomic::write_private_pretty_json_atomic(
        &previous_path(&history.session_id)?,
        history,
        "previous ACP pin",
    )
}

fn read_json<T: serde::de::DeserializeOwned>(path: &std::path::Path) -> anyhow::Result<Option<T>> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn read(id: &str) -> anyhow::Result<Option<Pending>> {
    match fs::read(pending_path(id)?) {
        Ok(bytes) => {
            let pending: Pending = serde_json::from_slice(&bytes)?;
            ensure!(pending.session_id == id, "ACP repin identity mismatch");
            Ok(Some(pending))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn save(pending: &Pending) -> anyhow::Result<()> {
    crate::config::atomic::write_private_pretty_json_atomic(
        &pending_path(&pending.session_id)?,
        pending,
        "pending ACP repin",
    )
}

fn clear(id: &str) -> anyhow::Result<()> {
    remove(&pending_path(id)?)
}

fn remove(path: &std::path::Path) -> anyhow::Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

#[derive(Debug)]
struct MissingSession;

impl std::fmt::Display for MissingSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("session not found")
    }
}
impl std::error::Error for MissingSession {}

fn record(id: &str) -> anyhow::Result<CutexSessionRecord> {
    record_with(id, false)
}

/// `archived_offline`: an archived (not permanently retired) agent that is offline may still
/// move its pin, so batch upgrades release old versions. Its repin is offline only and never
/// starts the runtime; the pending worker keeps refusing archived rows.
fn record_with(id: &str, archived_offline: bool) -> anyhow::Result<CutexSessionRecord> {
    let row = crate::session::store::shared_session_row(id)?.ok_or(MissingSession)?;
    ensure!(
        crate::runtime::lifecycle::cutex_session_host_is_local(
            &row.host_id,
            &crate::platform::host::current_host_name()
        ),
        "this runtime is managed on another host"
    );
    ensure!(
        row.dsh_session.as_ref().is_some_and(
            |session| !session.spike && session.flavor.backend() == row.runtime_backend
        ),
        "this session has no managed ACP runtime"
    );
    if archived_offline && row.is_retired() && row.app_server_runtime.is_none() {
        crate::agent_management::ensure_agent_not_permanently_retired(&row)
            .map_err(|error| anyhow::anyhow!("{error}"))?;
        let mut active = (*row).clone();
        active.archive_state = crate::session::model::CutexSessionArchiveState::Active;
        crate::runtime::dsh::require_control(&active)?;
        return Ok((*row).clone());
    }
    crate::runtime::dsh::require_control(&row)?;
    Ok((*row).clone())
}

fn approval_changes(row: &CutexSessionRecord, target: &Pin) -> Vec<&'static str> {
    use crate::runtime::dsh::{release_uses_daemon_transport, uses_daemon_transport};
    let session = row.dsh_session.as_ref().unwrap();
    let current = uses_daemon_transport(session);
    let target_isolated = release_uses_daemon_transport(session.flavor, &target.release(session.flavor));
    let mut changes = approval_policy_changes(row, target);
    match (current, target_isolated) {
        (false, true) => changes.push("acp_approval_isolation_gained"),
        (true, false) => changes.push("acp_approval_isolation_lost"),
        (false, false) => changes.push("acp_approval_isolation_unavailable"),
        (true, true) => {}
    }
    changes
}

fn approval_policy_changes(row: &CutexSessionRecord, target: &Pin) -> Vec<&'static str> {
    use crate::runtime::dsh::AcpFlavor::*;
    let session = row.dsh_session.as_ref().unwrap();
    let current = Pin::current(session);
    let (prefix, minimum) = match session.flavor {
        Dsh => ("dsh-r", 7),
        Kimi => ("kimi-r", 9),
        Antigravity => ("antigravity-r", 5),
    };
    let new_policy = |pin: &Pin| {
        crate::components::adapter_round(&pin.release(session.flavor), prefix)
            .is_some_and(|round| round >= minimum)
    };
    let direction = (new_policy(&current), new_policy(target));
    let (sandbox, approval) = crate::runtime::dsh::permission_knobs(row);
    if session.flavor == Antigravity && sandbox == "workspace-write" && approval == "never" {
        let round = |pin: &Pin| crate::components::adapter_round(&pin.release(session.flavor), prefix);
        let auto_approves = |pin| round(pin).is_some_and(|v| v >= 6);
        if !auto_approves(&current) && auto_approves(target) {
            return vec!["antigravity_workspace_edits_auto_approve"];
        }
        if (round(&current) != Some(5) && round(target) == Some(5))
            || (auto_approves(&current) && !auto_approves(target)) {
            return vec!["antigravity_workspace_edits_refused"];
        }
    }
    if direction.0 == direction.1 {
        return vec![];
    }
    if session.flavor == Kimi && approval == "ask" {
        let mut changes = vec![if direction.1 { "kimi_approval_can_remember_for_session" }
            else { "kimi_approval_session_grant_unavailable" }];
        if sandbox == "danger-full-access" {
            changes.push(if direction.1 { "kimi_full_access_requests_approval" }
                else { "kimi_full_access_uses_yolo" });
        }
        return changes;
    }
    let code = match (session.flavor, sandbox, approval, direction.1) {
        (Dsh, "workspace-write", "never", true) => "dsh_workspace_commands_refused",
        (Dsh, "workspace-write", "never", false) => "dsh_workspace_commands_use_native_policy",
        (Kimi, "workspace-write", "never", true) => "kimi_workspace_edits_auto_approve",
        (Kimi, "workspace-write", "never", false) => "kimi_workspace_uses_native_policy",
        (Antigravity, "danger-full-access", "never", true) => {
            "antigravity_full_access_auto_approves"
        }
        (Antigravity, "danger-full-access", "never", false) => {
            "antigravity_full_access_refuses_tools"
        }
        _ => return vec![],
    };
    vec![code]
}

fn view(row: &CutexSessionRecord, selected: &anyhow::Result<Pin>) -> anyhow::Result<Value> {
    let session = row.dsh_session.as_ref().unwrap();
    let current = Pin::current(session);
    let pending = read(&row.cutex_session_id);
    let previous = previous(row);
    let state_error = if pending.is_err() { Some("acp_repin_state_unreadable") }
        else if previous.is_err() { Some("acp_repin_previous_unreadable") } else { None };
    let pending = pending.ok().flatten();
    let previous = previous.ok().flatten();
    let selected_release = selected
        .as_ref()
        .ok()
        .map(|pin| pin.release(session.flavor));
    let compatible = selected
        .as_ref()
        .ok()
        .and_then(|pin| pin.check(session).err());
    let failure = pending.as_ref().and_then(|item| item.failure.as_ref());
    let pending_active = pending.as_ref().filter(|item| item.failure.is_none());
    Ok(json!({
        "cutexSessionId": row.cutex_session_id,
        "flavor": session.flavor.runtime_name(),
        "current": {"release": current.release(session.flavor), "missing": current.missing(),
            "approvalIsolationCode": (!crate::runtime::dsh::uses_daemon_transport(session))
                .then_some("acp_approval_isolation_unavailable")},
        "selected": selected.as_ref().ok().map(|pin| json!({"release": pin.release(session.flavor), "approvalChanges": approval_changes(row, pin)})),
        "previous": previous.as_ref().map(|history| json!({"release": history.old_pin.release(session.flavor),
            "missing": history.old_pin.missing(), "approvalChanges": approval_changes(row, &history.old_pin)})),
        "selectedError": selected.as_ref().err().or(compatible.as_ref()).map(ToString::to_string),
        "stateError": state_error,
        "upgradeAvailable": state_error != Some("acp_repin_state_unreadable")
            && selected.as_ref().is_ok_and(|pin| pin != &current) && compatible.is_none()
            && !pending_active.is_some_and(|item| selected_release.as_deref() == Some(item.target.as_str())),
        "pending": pending.as_ref().map(|item| json!({
            "requestId": item.request_id, "release": item.target, "requestedAt": item.requested_at,
            "state": if failure.is_some() { "failed" } else if item.rollback.is_some() { "rollingBack" }
                else if item.restart_generation.is_some() { "restarting" } else { "waitingForIdle" },
            "reason": failure, "error": item.error,
        })),
    }))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RepinRequest {
    target: String,
    request_id: Option<String>,
}

pub(super) fn handle(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    context: ManagementRequestContext,
    id: &str,
    repin: bool,
) -> anyhow::Result<()> {
    let refusal = |stream: &mut TcpStream, status, reason, code, message: &str| {
        write_v2_error(stream, status, reason, code, message, false, json!({}))
    };
    if (repin && request.method != "POST") || (!repin && request.method != "GET") {
        return refusal(
            stream,
            405,
            "Method Not Allowed",
            "method_not_allowed",
            "use GET to view and POST to repin",
        );
    }
    let _reference = crate::runtime::reference_guard::reserve_acp_lifecycle()?;
    let lane = super::user_input::session_input_lock(id)?;
    let _operation = if repin { Some(lane.reserve()?) } else { None };
    let row = match record_with(id, true) {
        Ok(row) => row,
        Err(error) if error.is::<MissingSession>() => {
            return refusal(
                stream,
                404,
                "Not Found",
                "session_not_found",
                "session not found",
            );
        }
        Err(error) => {
            return refusal(
                stream,
                409,
                "Conflict",
                "acp_repin_refused",
                &error.to_string(),
            );
        }
    };
    let session = row.dsh_session.as_ref().unwrap();
    let selected = Pin::selected(session.flavor);
    if !repin {
        return write_json_response(stream, 200, "OK", &view(&row, &selected)?);
    }
    let body: RepinRequest = match serde_json::from_slice(&request.body) {
        Ok(body) => body,
        Err(error) => {
            return refusal(
                stream,
                400,
                "Bad Request",
                "invalid_request",
                &error.to_string(),
            );
        }
    };
    if body
        .request_id
        .as_ref()
        .is_some_and(|id| id.is_empty() || id.len() > 128 || id.chars().any(char::is_control))
    {
        return refusal(
            stream,
            400,
            "Bad Request",
            "invalid_request",
            "requestId must be 1 to 128 bytes and contain no control characters",
        );
    }
    let request_id = body.request_id.as_ref().map(|id| {
        format!(
            "acp-repin-{}",
            crate::role_revision::sha256_bytes(id.as_bytes()).as_str()
        )
    });
    let prior = previous(&row).ok().flatten();
    let existing = match read(id) {
        Ok(existing) => existing,
        Err(_) => return refusal(stream, 409, "Conflict", "acp_repin_state_unreadable",
            "this session's pending ACP repin could not be read"),
    };
    if let Some(item) = existing
        .as_ref()
        .filter(|item| request_id.as_ref() == Some(&item.request_id))
    {
        if item.target != body.target {
            return refusal(
                stream,
                409,
                "Conflict",
                "acp_repin_request_conflict",
                "requestId was used for a different ACP target",
            );
        }
        return respond(
            stream,
            &row,
            &selected,
            if item.failure.is_some() {
                "failed"
            } else {
                "deferred"
            },
            &item.previous,
            &item.target,
        );
    }
    if let Some(history) = prior
        .as_ref()
        .filter(|history| request_id.is_some() && history.request_id == request_id)
    {
        let target = history.new_pin.release(session.flavor);
        if target != body.target {
            return refusal(
                stream,
                409,
                "Conflict",
                "acp_repin_request_conflict",
                "requestId was used for a different ACP target",
            );
        }
        return respond(
            stream,
            &row,
            &selected,
            "applied",
            &history.old_pin.release(session.flavor),
            &target,
        );
    }
    let selected_release = selected
        .as_ref()
        .ok()
        .map(|pin| pin.release(session.flavor));
    if let (Some(history), Ok(selected_pin)) = (prior.as_ref(), selected.as_ref()) {
        if selected_release.as_ref() == Some(&body.target)
            && history.old_pin.release(session.flavor) == body.target
            && &history.old_pin != selected_pin
        {
            return refusal(stream, 409, "Conflict", "acp_repin_target_ambiguous",
                "the previous and selected ACP bindings have the same release label");
        }
    }
    let (target, use_previous) = if let Some(pin) = prior
        .as_ref()
        .map(|history| &history.old_pin)
        .filter(|pin| pin.release(session.flavor) == body.target)
    {
        (pin, true)
    } else if let Some(target) = selected
        .as_ref()
        .ok()
        .filter(|_| selected_release.as_ref() == Some(&body.target))
    {
        (target, false)
    } else if let Err(error) = &selected {
        return refusal(
            stream,
            409,
            "Conflict",
            "acp_runtime_not_installed",
            &error.to_string(),
        );
    } else {
        return write_v2_error(
            stream,
            409,
            "Conflict",
            "acp_runtime_changed",
            "the selected ACP runtime changed",
            false,
            json!({"selected": selected_release}),
        );
    };
    let release = body.target;
    let existing = existing.filter(|item| item.failure.is_none());
    if let Some(item) = &existing {
        if item.target == release && item.target_pin.as_ref().is_none_or(|pin| pin == target) {
            return respond(
                stream,
                &row,
                &selected,
                "deferred",
                &item.previous,
                &release,
            );
        }
        if item.restart_generation.is_some() {
            return refusal(
                stream,
                409,
                "Conflict",
                "acp_repin_in_progress",
                "the previous repin is finishing a restart or rollback",
            );
        }
    }
    if let Err(error) = target
        .check(session)
        .and_then(|()| target.verify(session.flavor))
    {
        return refusal(
            stream,
            409,
            "Conflict",
            "acp_repin_refused",
            &error.to_string(),
        );
    }
    let current = Pin::current(session);
    let previous = current.release(session.flavor);
    let outcome = if &current == target {
        clear(id)?;
        "unchanged"
    } else if row.app_server_runtime.is_none() {
        // An offline request has synchronous effects only. A failed CAS must
        // not leave a staged request for the background worker to apply later.
        clear(id)?;
        let history = Previous {
            session_id: id.to_owned(),
            flavor: session.flavor,
            old_pin: current,
            new_pin: target.clone(),
            request_id,
        };
        let path = previous_path(id)?;
        let saved = fs::read(&path).ok();
        // An archived agent keeps no undo record: the batch upgrade exists to release old versions.
        if !row.is_retired() {
            remember(&history)?;
        }
        if let Err(error) = target.commit(&row) {
            if let Some(saved) = saved {
                crate::config::atomic::write_private_bytes_atomic(&path, &saved)?;
            } else {
                remove(&path)?;
            }
            return refusal(
                stream,
                409,
                "Conflict",
                "acp_repin_offline_commit_failed",
                &error.to_string(),
            );
        }
        if row.is_retired() {
            remove(&path)?;
        }
        "applied"
    } else {
        save(&Pending::new(&row, target, use_previous, request_id))?;
        "deferred"
    };
    respond(
        stream,
        &record_with(id, true)?,
        &selected,
        outcome,
        &previous,
        &release,
    )
}

fn respond(
    stream: &mut TcpStream,
    row: &CutexSessionRecord,
    selected: &anyhow::Result<Pin>,
    outcome: &str,
    previous: &str,
    release: &str,
) -> anyhow::Result<()> {
    write_json_response(
        stream,
        200,
        "OK",
        &json!({
            "result": {"outcome": outcome, "previous": previous, "target": release},
            "runtime": view(row, selected)?,
        }),
    )
}

struct Daemon {
    context: ManagementRequestContext,
    id: String,
    request_id: String,
}

impl Daemon {
    fn row(&self) -> Result<CutexSessionRecord, Fault> {
        record(&self.id)
            .map_err(|error| Fault::new("acp_repin_session_unavailable", error.to_string()))
    }

    fn lifecycle(&self, row: &CutexSessionRecord, online: bool, suffix: &str) -> Result<(), Fault> {
        let repository = super::repository::management_v2_repository()
            .map_err(|error| Fault::retry("acp_repin_store_busy", error.to_string()))?;
        let owner = HumanManagementPrincipal::authenticated();
        let generation = row.runtime_generation;
        let runtime = json!({"runtime": {"runtimeGeneration": generation}});
        let mut params =
            json!({"expectedRuntimeGeneration": generation, "reason": "ACP runtime repin"});
        if online {
            params["openVisibleTerminal"] = json!(false);
        }
        let request = ValidatedCutexRequest {
            request_id: format!("{}:{suffix}:{generation}", self.request_id),
            method: if online {
                "cutex/runtime/online"
            } else {
                "cutex/runtime/offline"
            }
            .into(),
            params,
        };
        let _dispatch = online.then(|| crate::maintenance::reserve_recipient_dispatch(&row.cutex_session_id))
            .transpose().map_err(|error| {
                let (_, _, code, message, _) = super::server::maintenance_dispatch_refusal(&error);
                Fault::retry(code, message)
            })?;
        let result = dispatch_runtime_mutation(
            repository,
            |id, method, params| {
                if online {
                    (self.context.online_session)(Some(&owner), id, params)
                } else {
                    (self.context.mutate_session)(id, method, params)
                }
            },
            &row.cutex_session_id,
            &runtime,
            &request,
        )
        .map_err(|error| {
            if matches!(
                error.code.as_str(),
                "revision_conflict"
                    | "launch_claim_host_busy"
                    | "host_busy"
                    | "runtime_busy"
                    | "runtime_transition_in_progress"
                    | "request_busy"
            ) || (error.retryable && !error.outcome_unknown && error.stage != "runtime")
            {
                Fault::retry(error.code, error.message)
            } else {
                Fault::new(error.code, error.message)
            }
        })?;
        if online && result["status"] != "online" {
            return Err(Fault::new(
                "acp_repin_start_not_ready",
                "the ACP runtime did not become online",
            ));
        }
        Ok(())
    }
}

impl Runtime for Daemon {
    fn occurrence(&mut self) -> Result<Occurrence, Fault> {
        let row = self.row()?;
        let intended_online = crate::session::runtime_intent::load()
            .map_err(|error| Fault::retry("acp_repin_intent_unavailable", error.to_string()))?
            .intents
            .contains_key(&self.id);
        Ok(Occurrence {
            pin: Pin::current(row.dsh_session.as_ref().unwrap()),
            generation: row.runtime_generation,
            bound: row.app_server_runtime.is_some(),
            live: crate::session::runtime_intent::record_online(&row),
            intended_online,
        })
    }

    fn idle(&mut self) -> Idle {
        let Ok(row) = self.row() else {
            return Idle::Unavailable;
        };
        let thread = &row.dsh_session.as_ref().unwrap().thread_id;
        let reply = crate::app_server::client::with_rpc_deadline(
            Instant::now() + Duration::from_secs(3),
            || {
                (self.context.forward_native_request)(
                    &self.id,
                    json!({
                        "id": uuid::Uuid::new_v4().to_string(), "method": "thread/busy", "params": {"threadId": thread},
                    }),
                )
            },
        );
        match reply
            .ok()
            .and_then(|reply| reply.pointer("/result/busy").and_then(Value::as_bool))
        {
            Some(true) => Idle::Busy,
            Some(false) => {
                // Cover durable submissions to older adapters that do not
                // advertise their queued work in thread/busy.
                match super::agent_bus_state::agent_bus_message_repository()
                    .and_then(|repo| repo.acp_submitted_wake_pending(&self.id))
                {
                    Ok(false) => Idle::Yes,
                    Ok(true) => Idle::Busy,
                    Err(_) => Idle::Unavailable,
                }
            }
            None => Idle::Unavailable,
        }
    }

    fn verify(&mut self, pin: &Pin, check_selected: bool) -> Result<(), Fault> {
        let row = self.row()?;
        let session = row.dsh_session.as_ref().unwrap();
        if check_selected && Pin::selected(session.flavor).as_ref().ok() != Some(pin) {
            return Err(Fault::new(
                "acp_runtime_changed",
                "the selected ACP runtime changed",
            ));
        }
        pin.check(session)
            .and_then(|()| pin.verify(session.flavor))
            .map_err(|error| Fault::new("acp_repin_binding_unavailable", error.to_string()))
    }

    fn checkpoint(&mut self, pending: &Pending) -> Result<(), Fault> {
        save(pending).map_err(|error| Fault::retry("acp_repin_store_busy", error.to_string()))
    }

    fn stop(&mut self, occurrence: &Occurrence) -> Result<(), Fault> {
        let row = self.row()?;
        compare_occurrence(&row, occurrence)?;
        self.lifecycle(&row, false, "offline")
    }

    fn commit(&mut self, occurrence: &Occurrence, target: &Pin) -> Result<(), Fault> {
        let row = self.row()?;
        compare_occurrence(&row, occurrence)?;
        target.commit(&row).map_err(|error| {
            if error.is::<crate::runtime::acp_pin::PinConflict>() {
                Fault::retry("revision_conflict", error.to_string())
            } else {
                Fault::new("acp_repin_commit_failed", error.to_string())
            }
        })
    }

    fn start(&mut self, request_suffix: &str) -> Result<(), Fault> {
        self.lifecycle(&self.row()?, true, request_suffix)?;
        crate::asks::wake::note_owner_start(&self.id);
        Ok(())
    }

    fn restore_online_intent(&mut self) -> Result<(), Fault> {
        crate::session::runtime_intent::store_path()
            .and_then(|path| {
                crate::session::runtime_intent::note_online_at(
                    &path,
                    &self.id,
                    &chrono::Utc::now().to_rfc3339(),
                )
            })
            .map_err(|error| Fault::retry("acp_repin_intent_unavailable", error.to_string()))?;
        crate::asks::wake::note_owner_start(&self.id);
        Ok(())
    }
}

fn compare_occurrence(row: &CutexSessionRecord, expected: &Occurrence) -> Result<(), Fault> {
    if row.runtime_generation != expected.generation
        || row.app_server_runtime.is_some() != expected.bound
        || Pin::current(row.dsh_session.as_ref().unwrap()) != expected.pin
    {
        return Err(Fault::retry(
            "revision_conflict",
            "the runtime occurrence changed before repin",
        ));
    }
    Ok(())
}

fn json_paths(dir: &std::path::Path) -> anyhow::Result<Vec<PathBuf>> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(vec![]),
        Err(error) => return Err(error.into()),
    };
    let mut paths = Vec::new();
    for entry in entries {
        let entry = entry?;
        if entry.path().extension().and_then(|ext| ext.to_str()) == Some("json")
            && entry.file_type()?.is_file()
        {
            paths.push(entry.path());
        }
    }
    Ok(paths)
}

/// Read under the existing component reference fence before pruning. The old
/// and destination bindings remain available across a daemon restart.
pub(crate) fn referenced_adapters() -> anyhow::Result<Vec<PathBuf>> {
    referenced_adapters_at(&crate::config::paths::runtime_dir()?)
}

pub(super) fn referenced_adapters_at(home: &Path) -> anyhow::Result<Vec<PathBuf>> {
    Ok(adapter_references_at(home)?.into_iter().map(|reference| reference.path).collect())
}

/// One adapter an ACP repin record keeps: a pending repin's old or target binding,
/// or (`undo`) the binding the session's last applied repin can go back to.
pub(super) struct AdapterReference {
    pub session_id: String,
    pub path: PathBuf,
    pub undo: bool,
    /// The record file this reference was read from.
    pub file: PathBuf,
}

pub(super) fn adapter_references_at(home: &Path) -> anyhow::Result<Vec<AdapterReference>> {
    let mut adapters = Vec::new();
    for path in json_paths(&home.join(PENDING_DIR))? {
        if let Some(pending) = reference_file::<Pending>(&path)?.filter(|item| item.failure.is_none()) {
            for pin in [pending.old_pin, pending.target_pin].into_iter().flatten() {
                adapters.push(AdapterReference { session_id: pending.session_id.clone(), path: pin.adapter().to_owned(), undo: false, file: path.clone() });
            }
        }
    }
    for path in json_paths(&home.join(PREVIOUS_DIR))? {
        if let Some(previous) = reference_file::<Previous>(&path)? {
            adapters.push(AdapterReference { session_id: previous.session_id.clone(), path: previous.old_pin.adapter().to_owned(), undo: true, file: path.clone() });
        }
    }
    Ok(adapters)
}

/// The owner gave up undoing this session's last ACP repin (runtime cleanup `discardUndo`,
/// under the runtime reference fence): its previous binding no longer keeps a version.
pub(crate) fn discard_previous(file: &Path, session_id: &str) -> anyhow::Result<()> {
    match reference_file::<Previous>(file)? {
        Some(previous) if previous.session_id == session_id => remove(file),
        _ => Ok(()),
    }
}

fn reference_file<T: serde::de::DeserializeOwned>(path: &std::path::Path) -> anyhow::Result<Option<T>> {
    match read_json(path) {
        Err(error) if error.is::<serde_json::Error>() => {
            eprintln!("ACP runtime repin {:?}: unreadable state", path.file_name());
            Ok(None)
        }
        result => result,
    }
}

fn obsolete_failure(pending: &Pending, row: &CutexSessionRecord, now: i64) -> bool {
    let finished = pending
        .finished_at
        .unwrap_or_else(|| pending.request_time());
    let recovered = crate::session::runtime_intent::record_online(row)
        && chrono::DateTime::parse_from_rfc3339(&row.updated_at)
            .is_ok_and(|time| time.timestamp() > finished);
    recovered || now >= finished + 24 * 60 * 60
}

fn prepare_legacy(pending: &mut Pending, row: &CutexSessionRecord) -> anyhow::Result<()> {
    if pending.target_pin.is_some() {
        return Ok(());
    }
    let session = row.dsh_session.as_ref().unwrap();
    let current = Pin::current(session);
    if current.release(session.flavor) == pending.previous {
        pending.old_pin = Some(current.clone());
    }
    if current.release(session.flavor) == pending.target {
        pending.target_pin = Some(current);
    } else if let Some(pin) = Pin::selected(session.flavor)
        .ok()
        .filter(|pin| pin.release(session.flavor) == pending.target)
    {
        pending.target_pin = Some(pin);
    }
    save(pending)
}

fn sweep_one(
    context: ManagementRequestContext,
    path: &std::path::Path,
    now: i64,
    cleanup: bool,
) -> anyhow::Result<()> {
    let Some(found) = read_json::<Pending>(path)? else {
        return Ok(());
    };
    if pending_path(&found.session_id)? != path
        || found.retry_at.is_some_and(|retry| retry > now)
        || (found.failure.is_some() && !cleanup)
    {
        return Ok(());
    }
    let _reference = crate::runtime::reference_guard::reserve_acp_lifecycle()?;
    let lane = super::user_input::session_input_lock(&found.session_id)?;
    let Ok(_operation) = lane.try_lock() else {
        return Ok(());
    };
    let Some(mut pending) = read(&found.session_id)? else {
        return Ok(());
    };
    let row = match record(&pending.session_id) {
        Ok(row) => row,
        Err(error) => {
            let raw = crate::session::store::shared_session_row(&pending.session_id)?;
            if raw
                .as_ref()
                .is_none_or(|row| crate::agent_management::agent_execution_blocked(row))
            {
                remove(&previous_path(&pending.session_id)?)?;
                return clear(&pending.session_id);
            }
            return Err(error);
        }
    };
    if pending.failure.is_some() {
        return if obsolete_failure(&pending, &row, now) {
            clear(&pending.session_id)
        } else {
            Ok(())
        };
    }
    prepare_legacy(&mut pending, &row)?;
    let mut runtime = Daemon {
        context,
        id: pending.session_id.clone(),
        request_id: pending.request_id.clone(),
    };
    match workflow::advance(&mut runtime, &mut pending, now) {
        Progress::Done => {
            if let (Some(old_pin), Some(new_pin)) = (pending.old_pin, pending.target_pin) {
                remember(&Previous {
                    session_id: pending.session_id.clone(),
                    flavor: row.dsh_session.unwrap().flavor,
                    old_pin,
                    new_pin,
                    request_id: Some(pending.request_id.clone()),
                })?;
            }
            clear(&pending.session_id)
        }
        Progress::Waiting => save(&pending),
        Progress::Failed(error) => {
            pending.failure = Some(error.message.clone());
            pending.error = Some(error);
            pending.finished_at = Some(now);
            save(&pending)
        }
    }
}

fn sweep(context: ManagementRequestContext, cleanup: bool) -> anyhow::Result<()> {
    let now = chrono::Utc::now().timestamp();
    for path in json_paths(&dir()?)? {
        if let Err(error) = sweep_one(context, &path, now, cleanup) {
            eprintln!("ACP runtime repin {:?}: {error:#}", path.file_name());
        }
    }
    if !cleanup {
        return Ok(());
    }
    // Previous pins are intentionally retained for an owner-initiated reversal,
    // but must not pin components for a removed or archived session forever.
    for path in json_paths(&previous_dir()?)? {
        let Some(previous) = reference_file::<Previous>(&path)? else {
            continue;
        };
        let lane = super::user_input::session_input_lock(&previous.session_id)?;
        let Ok(_operation) = lane.try_lock() else {
            continue;
        };
        if crate::session::store::shared_session_row(&previous.session_id)?
            .as_ref()
            .is_none_or(|row| crate::agent_management::agent_execution_blocked(row))
        {
            remove(&path)?;
        }
    }
    Ok(())
}

pub fn start(context: ManagementRequestContext) -> anyhow::Result<()> {
    std::thread::Builder::new()
        .name("cutex-acp-repin".into())
        .spawn(move || {
            let mut cleanup_at = Instant::now();
            loop {
                checked_operation!(RetrySleep, std::thread::sleep(Duration::from_secs(2)));
                let cleanup = Instant::now() >= cleanup_at;
                if cleanup {
                    cleanup_at = Instant::now() + Duration::from_secs(60);
                }
                if let Err(error) = sweep(context, cleanup) {
                    eprintln!("ACP runtime repin sweep: {error:#}");
                }
            }
        })?;
    Ok(())
}

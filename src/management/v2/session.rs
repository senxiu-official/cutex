#[cfg(test)]
use std::collections::HashMap;
use std::collections::HashSet;
#[cfg(test)]
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::atomic::Ordering;

use anyhow::Context;
use chrono::Utc;
use serde::Deserialize;
use serde::Serialize;
use serde_json::json;
use serde_json::Value;

use crate::agent_bus::model::AgentRegistrationClass;
use crate::app_server::manager::AppServerManagedRuntimeStatus;
use crate::config::paths::runtime_dir;
use crate::im::registry::ImRegistry;
use crate::management::v2::repository::EventRepository;
use crate::platform::process::process_is_running;
use crate::session::model::CutexSessionArchiveState;
use crate::session::model::CutexSessionRecord;
use crate::session::model::CutexSessionRuntimeBackend;
use crate::session::model::CutexSessionStore;
use crate::session::model::LaunchProfileSource;

use super::activity::session_activity;
use super::activity::SessionActivityState;

pub const MAX_REQUEST_BYTES: usize = 16 * 1024 * 1024;
pub const CUTEX_METHOD_REGISTRY_VERSION: u8 = 3;

pub const CUTEX_METHOD_REGISTRY_INDEX: &str = include_str!("schema/cutex-method-registry-v3.json");

/// Digest of the embedded method registry index, computed from the compiled bytes.
pub fn cutex_method_registry_index_sha256() -> String {
    use sha2::Digest;
    format!("{:x}", sha2::Sha256::digest(CUTEX_METHOD_REGISTRY_INDEX.as_bytes()))
}

pub const CUTEX_METHOD_REGISTRY_METHODS: &[&str] = &[
    "cutex/session/get",
    "cutex/session/retire",
    "cutex/session/restore",
    "cutex/session/defaults/update",
    super::acp_approval_api::METHOD,
    "cutex/session/autoOnlineOnBoot/update",
    "cutex/session/memberSettings/revert",
    "cutex/session/profile/set",
    "cutex/session/profile/clear",
    "cutex/session/metadata/update",
    "cutex/session/profile/switch",
    "cutex/session/history/revert",
    super::incoming_review::PREPARE_METHOD,
    super::incoming_review::CONFIRM_METHOD,
    super::incoming_review::CLOSE_METHOD,
    super::incoming_review::ITEM_METHOD,
    super::incoming_review::RULE_METHOD,
    "cutex/session/files/revert",
    "cutex/session/delete",
    "cutex/session/fork",
    "cutex/session/groups/get",
    "cutex/session/groups/set",
    "cutex/session/groups/add",
    "cutex/session/groups/remove",
    "cutex/session/visibility/show",
    "cutex/session/visibility/hide",
    "cutex/runtime/online",
    "cutex/runtime/offline",
    "cutex/runtime/close",
    "cutex/focus/get",
    "cutex/focus/set",
    "cutex/focus/clear",
    "cutex/userInput/submit",
    "cutex/userInput/queue/list",
    "cutex/userInput/queue/move",
    "cutex/userInput/queue/steer",
    "cutex/userInput/queue/yield",
    "cutex/userInput/queue/update",
    "cutex/userInput/queue/remove",
    "cutex/userInput/queue/flush",
    "cutex/userInput/queue/pause",
    "cutex/userInput/queue/resume",
    "cutex/turn/stop",
    "cutex/ask/create",
    "cutex/ask/stop",
    "cutex/ask/close",
    "cutex/ask/retry",
    "cutex/ask/respond",
    "cutex/ask/resume",
    "cutex/ask/reopen",
    "cutex/agentBus/wake",
    "cutex/asks/pause",
    "cutex/asks/resume",
    "cutex/agent/pause",
    "cutex/agent/resume",
    "cutex/ownerNotify/ack",
    "cutex/ownerNotify/reply",
    "cutex/ownerNotify/dismiss",
    "cutex/ownerNotify/delete",
    "cutex/safetyCheck/grant",
    "cutex/safetyCheck/dismiss",
    "cutex/input/get",
    "cutex/input/list",
    "cutex/input/dismiss",
    "cutex/input/dispose",
    "cutex/input/lease/release",
    "cutex/userInput/queue/merge",
    "cutex/input/retry",
    "cutex/input/interruptSend",
    "cutex/input/hold",
    "cutex/input/skipWait",
];

#[cfg(test)]
#[test]
fn method_registry_indexes_and_request_enum_match() {
    let index: Value = serde_json::from_str(CUTEX_METHOD_REGISTRY_INDEX).unwrap();
    let schema: Value = serde_json::from_str(include_str!("schema/cutex-methods-v2.json")).unwrap();
    let registry: Vec<_> = index["methods"].as_array().unwrap().iter().map(|v| v.as_str().unwrap()).collect();
    let requests: Vec<_> = schema.pointer("/$defs/request/properties/method/enum").unwrap().as_array().unwrap().iter().map(|v| v.as_str().unwrap()).collect();
    assert_eq!(registry, CUTEX_METHOD_REGISTRY_METHODS);
    assert_eq!(registry, requests);
}

pub fn cutex_method_is_registered(method: &str) -> bool {
    CUTEX_METHOD_REGISTRY_METHODS.contains(&method)
}

const SESSION_PROJECTION_FILE: &str = "session-projection-state.json";

static ACTIVITY_LOAD_WARNING_EMITTED: AtomicBool = AtomicBool::new(false);
static ACTIVITY_LOAD_FAILURES: AtomicU64 = AtomicU64::new(0);

pub(super) fn activity_load_failures() -> u64 {
    ACTIVITY_LOAD_FAILURES.load(Ordering::Relaxed)
}

pub type RuntimeStatusLoader = fn(&str) -> anyhow::Result<Option<AppServerManagedRuntimeStatus>>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FocusState {
    revision: u64,
    owner: String,
    mobile_muted: bool,
    source: Option<String>,
    updated_at: Option<String>,
}

impl Default for FocusState {
    fn default() -> Self {
        Self {
            revision: 1,
            owner: "none".to_string(),
            mobile_muted: false,
            source: None,
            updated_at: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct SessionProjectionEntry {
    revision: u64,
    fingerprint: String,
    focus: FocusState,
}

impl Default for SessionProjectionEntry {
    fn default() -> Self {
        Self {
            revision: 1,
            fingerprint: String::new(),
            focus: FocusState::default(),
        }
    }
}

pub fn session_list_resource(
    registry: &ImRegistry,
    load_runtime_status: RuntimeStatusLoader,
    repository: &EventRepository,
) -> anyhow::Result<Value> {
    session_list_resource_with_hidden(registry, load_runtime_status, repository, false)
}

/// Owner listing. `include_hidden` is only honoured for the Management root
/// credential (enforced by the route); hidden rows carry `"visible": false`.
/// Since `im-exposure-retired` only local-only sessions without the IM flag
/// can still be hidden; persistent agents are always listed.
pub fn session_list_resource_with_hidden(
    registry: &ImRegistry,
    load_runtime_status: RuntimeStatusLoader,
    repository: &EventRepository,
    include_hidden: bool,
) -> anyhow::Result<Value> {
    let store = crate::session::store::session_catalog(false)?;
    let host_id = crate::platform::host::current_host_name();
    let management = management_identity(repository)?;
    let projection_inputs = listed_session_rows(&store, registry, &host_id, include_hidden)
        .into_iter()
        .map(|(record, visible)| {
            Ok((
                record,
                visible,
                load_runtime_status(&record.cutex_session_id)?,
            ))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    // Prepare resources before reading the small persisted projection rows.
    let context = ProjectionContext::default();
    let prepared = projection_inputs
        .into_iter()
        .map(|(record, visible, runtime_status)| {
            Ok(ListingRow::Active(
                record.cutex_session_id.clone(),
                prepare_session_projection(
                    record,
                    visible,
                    runtime_status,
                    load_activity_best_effort(&record.cutex_session_id).as_ref(),
                    &management,
                    &context,
                )?,
            ))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    let sessions = finish_listing(prepared)?;
    Ok(json!({
        "contractVersion": 2,
        "hostId": host_id,
        "management": management,
        // session-claude-runtime: compared with each Claude session's
        // runtime.claudeRuntime by clients offering the upgrade.
        "claudeRuntime": super::claude_runtime_api::host_selected_json(),
        "sessions": sessions,
    }))
}

fn listed_session_rows<'a>(
    store: &'a CutexSessionStore, registry: &ImRegistry, host_id: &str, include_hidden: bool,
) -> Vec<(&'a CutexSessionRecord, bool)> {
    let mut seen = HashSet::new();
    let mut records = store.sessions.values()
        .filter(|record| crate::runtime::lifecycle::cutex_session_host_is_local(&record.host_id, host_id))
        .filter(|record| record.is_active() && is_durable_management_session(record))
        .filter(|record| seen.insert(&record.cutex_session_id))
        .filter_map(|record| {
            let visible = session_is_visible(registry, record);
            (visible || include_hidden).then_some((record, visible))
        })
        .collect::<Vec<_>>();
    records.sort_by(|(left, _), (right, _)| left.cutex_session_id.cmp(&right.cutex_session_id));
    records
}

use crate::app_server::work_state::WorkState;

fn bound_observer<'a>(record: &CutexSessionRecord, status: Option<&'a AppServerManagedRuntimeStatus>)
    -> Option<&'a AppServerManagedRuntimeStatus>
{
    status.filter(|s| s.connected && matches_runtime_binding(record, s))
}

fn foreground_work(record: &CutexSessionRecord, status: Option<&AppServerManagedRuntimeStatus>,
    pause: impl FnOnce() -> Value) -> WorkState
{
    let Some(status) = bound_observer(record, status) else {
        return WorkState::Unknown;
    };
    let state = status.work_state();
    if state == WorkState::Held { status.work_state_for_pause(&pause()) } else { state }
}

/// The host summary only needs identity, conversation activity and liveness.
/// It uses the same membership and runtime-state rules as the full resource.
pub(super) fn summary_inputs(
    registry: &ImRegistry, load_runtime_status: RuntimeStatusLoader,
) -> anyhow::Result<Vec<Value>> {
    // Summary already refreshes the shared snapshot for project metadata.
    // Borrow only the persistent session map, releasing the store before
    // activity/status IO. A damaged unrelated receipt must not hide agents.
    let store = crate::session::store::with_cutex_session_store(|snapshot| {
        let mut store = CutexSessionStore::default();
        store.sessions = snapshot.sessions.clone();
        store
    }).or_else(|_| crate::session::store::session_catalog(false))?;
    let host_id = crate::platform::host::current_host_name();
    let context = ProjectionContext::default();
    let rows = listed_session_rows(&store, registry, &host_id, false);
    // Keep only one visible set. Concurrent callers can start cold rather
    // than waiting on another request's I/O or runtime status callbacks.
    static LAST: std::sync::Mutex<Option<super::session_row_store::VisibleRows<SessionActivityState>>> =
        std::sync::Mutex::new(None);
    let activity_repo = if rows.is_empty() { None } else {
        runtime_dir().and_then(|root| super::activity::activity_repository(&root.join("management-v2"))).ok()
    };
    let previous = LAST.lock().unwrap_or_else(|e| e.into_inner()).take();
    let snapshot = activity_repo.as_ref().and_then(|repo| {
        let ids = rows.iter().map(|(record, _)| record.cutex_session_id.as_str()).collect::<Vec<_>>();
        repo.visible_rows(&ids, previous).ok()
    });
    let result = rows.into_iter().map(|(record, _)| {
            let status = load_runtime_status(&record.cutex_session_id)?;
            let RuntimeProjection { status, state, expected_stop, connection_reason } = runtime_projection(record, status)?;
            let work = foreground_work(record, status.as_ref(), || context.pause_view(&record.cutex_session_id).0);
            let observed = bound_observer(record, status.as_ref()).filter(|s| s.observed_foreground_turn());
            let fallback;
            let activity = match snapshot.as_ref().and_then(|s| s.get(&record.cutex_session_id)) {
                Some(value) => value,
                None => {
                    fallback = match &activity_repo {
                        Some(repo) => activity_best_effort(repo.get(&record.cutex_session_id)),
                        None => load_activity_best_effort(&record.cutex_session_id),
                    };
                    fallback.as_ref()
                }
            };
            Ok(json!({
                "cutexSessionId": record.cutex_session_id,
                "lifecycle": record.archive_state.label(),
                "displayName": crate::session::metadata::cutex_session_presented_name(record),
                "createdAt": record.created_at,
                "activity": activity_resource(activity),
                "runtime": {
                    "status": state,
                    "appServerConnected": state == "online",
                    "connectionReason": connection_reason,
                    "workState": work,
                    // Private summary inputs, never serialized into SessionResource.
                    "observedForegroundTurn": observed.is_some(),
                    "legacyWorkingGap": observed.is_some_and(|s| s.legacy_working_gap()),
                    "runtimeGeneration": record.runtime_generation,
                    "activeTurnId": status.as_ref().and_then(|status| status.active_turn_id.as_deref()),
                    "activeTurnObservedAt": status.as_ref().and_then(|status| status.active_turn_observed_at.as_deref()),
                    "lastEventAt": status.as_ref().and_then(|status| status.last_event_at.as_deref()),
                    "lastError": status.as_ref().filter(|_| !expected_stop).and_then(|status| status.last_error.as_deref()),
                },
            }))
        })
        .collect();
    if let Some(snapshot) = snapshot {
        let old = LAST.lock().unwrap_or_else(|e| e.into_inner()).replace(snapshot);
        drop(old);
    }
    result
}

pub(super) fn hidden_runtime_generation(
    id: &str, registry: &ImRegistry, load: RuntimeStatusLoader,
) -> anyhow::Result<Option<u64>> {
    let Some(record) = crate::session::store::shared_session_row(id)? else { return Ok(None) };
    if record.cutex_session_id != id || session_is_visible(registry, &record)
        || !active_session_is_eligible(&record, false, false, &crate::platform::host::current_host_name()) {
        return Ok(None);
    }
    Ok(load(id)?.filter(|status| status.connected && status.runtime_generation == record.runtime_generation)
        .map(|status| status.runtime_generation))
}

/// Eligibility-only snapshot for read routes which do not consume session
/// projection fields (queue/list and focus/get). Avoid native status, activity,
/// event-stream metadata and a redundant queue snapshot before the actual read.
pub fn read_route_resource(
    cutex_session_id:&str,
    registry:&ImRegistry,
    require_visible:bool,
) -> anyhow::Result<Option<Value>> {
    let Some(shared_record) = crate::session::store::shared_session_row(cutex_session_id)? else {return Ok(None);
    };
    let record = &*shared_record;
    Ok(read_route_snapshot(record,session_is_visible(registry,record),require_visible,&crate::platform::host::current_host_name(),))
}

fn read_route_snapshot(record:&CutexSessionRecord,visible:bool,require_visible:bool,host:&str,)->Option<Value> {
    active_session_is_eligible(record,visible,require_visible,host)
        .then(||json!({"cutexSessionId":record.cutex_session_id}))
}

/// Internal online-submit routing inputs, never a public session resource.
/// `None` means the caller MUST fall back to the complete resource path: it
/// does not distinguish absent, hidden, offline or a changing runtime binding.
/// No activity, pending-request, projection or event-repository reads occur.
pub fn online_submit_resource(
    cutex_session_id: &str,
    registry: &ImRegistry,
    load_runtime_status: RuntimeStatusLoader,
    require_visible: bool,
) -> anyhow::Result<Option<Value>> {
    let Some(shared_record) = crate::session::store::shared_session_row(cutex_session_id)? else {
        return Ok(None);
    };
    let record = &*shared_record;
    if !active_session_is_eligible(record, session_is_visible(registry, record),
        require_visible, &crate::platform::host::current_host_name(),) {
        return Ok(None);
    }
    let status = load_runtime_status(cutex_session_id)?;
    Ok(online_submit_snapshot(record, status.as_ref()))
}

/// Exact-ID owner requests can address hidden sessions. Snapshot only the
/// binding, without registry, queue, runtime or history projection.
pub(super) fn owner_ingress_resource(session: &str) -> anyhow::Result<Option<Value>> {
    let Some(record) = crate::session::store::shared_session_row(session)? else { return Ok(None) };
    Ok((record.cutex_session_id == session && active_session_is_eligible(
        &record, true, false, &crate::platform::host::current_host_name(),
    )).then(|| json!({
        "cutexSessionId": session,
        "native": { "threadId": record.app_server_thread_id() },
    })))
}

fn active_session_is_eligible(record: &CutexSessionRecord, visible: bool, require_visible: bool, host: &str,) -> bool {
    crate::runtime::lifecycle::cutex_session_host_is_local(&record.host_id, host)
        && !record.is_retired()
        && is_durable_management_session(record)
        && (!require_visible || visible)
}

fn online_submit_snapshot(record: &CutexSessionRecord, status: Option<&AppServerManagedRuntimeStatus>,) -> Option<Value> {
    let thread = record.app_server_thread_id().filter(|thread| !thread.trim().is_empty())?;
    let status = status.filter(|status| { status.connected
        && status.cutex_session_id == record.cutex_session_id
        && status.thread_id == thread
        && record.runtime_generation > 0
        && record.runtime_generation <= super::model::MAX_SAFE_SEQUENCE
        && status.runtime_generation == record.runtime_generation
    })?;
    // offline_submit's connected branch reads appServerConnected/threadId and
    // delegates straight to dispatch_user_input_submit, which only uses threadId.
    // In particular this must never enter the offline StartPlan branch or a CAS mutation.
    Some(json!({
        "cutexSessionId": record.cutex_session_id,
        "native": { "threadId": thread },
        "runtime": { "appServerConnected": true, "status": "online", "runtimeGeneration": status.runtime_generation },
    }))
}

/// Project already-read catalog records without re-reading the session store.
pub(super) fn catalog_resources(
    records: &[std::sync::Arc<CutexSessionRecord>], registry: &ImRegistry,
    load: RuntimeStatusLoader, repository: &EventRepository,
) -> anyhow::Result<Vec<Value>> {
    let management = management_identity(repository)?;
    let context = ProjectionContext::default();
    let projects = load_agent_management_snapshot_best_effort();
    let host = crate::platform::host::current_host_name();
    let rows = records.iter().map(|record| {
        if !crate::runtime::lifecycle::cutex_session_host_is_local(&record.host_id, &host)
            || !is_durable_management_session(record) { return Ok(ListingRow::Ready(Value::Null)); }
        let activity = load_activity_best_effort(&record.cutex_session_id);
        if record.is_retired() {
            let mut value = retired_session_resource_value_with(record, activity.as_ref(), &context);
            annotate_retired_session_project(&mut value, record, projects.as_deref());
            return Ok(ListingRow::Ready(value));
        }
        let prepared = prepare_session_projection(record, session_is_visible(registry, record),
            load(&record.cutex_session_id)?, activity.as_ref(), &management, &context)?;
        Ok(ListingRow::Active(record.cutex_session_id.clone(), prepared))
    }).collect::<anyhow::Result<Vec<_>>>()?;
    finish_listing(rows)
}

pub fn session_resource(
    cutex_session_id: &str,
    registry: &ImRegistry,
    load_runtime_status: RuntimeStatusLoader,
    repository: &EventRepository,
) -> anyhow::Result<Option<Value>> {
    session_resource_with_visibility(
        cutex_session_id,
        registry,
        load_runtime_status,
        repository,
        SessionView::Visible,
    )
}

pub fn session_resource_including_hidden(
    cutex_session_id: &str,
    registry: &ImRegistry,
    load_runtime_status: RuntimeStatusLoader,
    repository: &EventRepository,
) -> anyhow::Result<Option<Value>> {
    session_resource_with_visibility(
        cutex_session_id,
        registry,
        load_runtime_status,
        repository,
        SessionView::IncludingHidden,
    )
}

pub fn session_resource_including_archive(
    cutex_session_id: &str,
    registry: &ImRegistry,
    load_runtime_status: RuntimeStatusLoader,
    repository: &EventRepository,
) -> anyhow::Result<Option<Value>> {
    let Some(shared_record) = crate::session::store::shared_session_row(cutex_session_id)?
    else {
        return Ok(None);
    };
    let record = &*shared_record;
    if !crate::runtime::lifecycle::cutex_session_host_is_local(
        &record.host_id,
        &crate::platform::host::current_host_name(),
    ) || !is_durable_management_session(record)
    {
        return Ok(None);
    }
    if record.is_retired() {
        return retired_session_resource(cutex_session_id);
    }
    let visible = session_is_visible(registry, record);
    Ok(Some(project_session(
        record,
        visible,
        load_runtime_status(&record.cutex_session_id)?,
        load_activity_best_effort(&record.cutex_session_id).as_ref(),
        &management_identity(repository)?,
    )?))
}

pub(super) enum SessionView {
    Visible,
    IncludingHidden,
    /// Only for a receipt that cannot reach a submit route.
    RejectedIngress,
}

pub(super) fn session_resource_with_visibility(
    cutex_session_id: &str,
    registry: &ImRegistry,
    load_runtime_status: RuntimeStatusLoader,
    repository: &EventRepository,
    view: SessionView,
) -> anyhow::Result<Option<Value>> {
    let Some(shared_record) = crate::session::store::shared_session_row(cutex_session_id)?
    else {
        return Ok(None);
    };
    let record = &*shared_record;
    let visible = session_is_visible(registry, record);
    let require_visible = matches!(view, SessionView::Visible);
    if !active_session_is_eligible(record, visible, require_visible, &crate::platform::host::current_host_name(),) {
        return Ok(None);
    }
    let status = load_runtime_status(&record.cutex_session_id)?;
    if matches!(view, SessionView::RejectedIngress) {
        // Preserve live binding, generation and stop observation. There
        // is no UI consumer of an already rejected attachment's resource.
        let runtime = runtime_projection(record, status)?;
        return Ok(Some(json!({
            "cutexSessionId": record.cutex_session_id,
            "native": { "threadId": record.app_server_thread_id() },
            "runtime": { "appServerConnected": runtime.state == "online" },
        })));
    }
    Ok(Some(project_session(
        record,
        visible,
        status,
        load_activity_best_effort(&record.cutex_session_id).as_ref(),
        &management_identity(repository)?,
    )?))
}

pub fn management_identity(repository: &EventRepository) -> anyhow::Result<Value> {
    let metadata = repository.stream_metadata()?;
    Ok(json!({
        "eventStream": metadata,
        "nativeRequestPolicy": {
            "version": 2,
            "sha256": super::native_requests::native_request_policy_sha256(),
            "allowRulesSha256": super::native_requests::native_request_allow_rules_sha256(),
        },
        "cutexMethodRegistry": {
            "version": CUTEX_METHOD_REGISTRY_VERSION,
            "indexSha256": cutex_method_registry_index_sha256(),
            "schemaSha256": super::contract_validation::cutex_method_schema_sha256(),
            "capabilities": {
                "sessionArchive": {
                    "version": 1,
                    "states": ["active", "retired"],
                    "retireMethod": "cutex/session/retire",
                    "restoreMethod": "cutex/session/restore",
                    "archiveQuery": "GET /v2/sessions?lifecycle=retired",
                    "archiveView": "GET /v2/sessions/{cutexSessionId}?lifecycle=retired",
                    "retireRequiresRuntimeFence": false,
                    "retireStopsRuntime": true,
                    "restoreStartsRuntime": false,
                },
                "sessionActivity": {
                    "version": 3,
                    "source": "native_app_server_events",
                    "fields": [
                        "runtimeGeneration",
                        "lastOutputAt",
                        "lastOutputCompletedAt",
                        "lastTurnCompletedAt",
                        "lastFileChangeAt",
                        "lastTurnStartedAt",
                        "lastConversationAt",
                        "lastOutput",
                        "lastToolCall",
                        "lastTurnError"
                    ],
                    "changesSessionRevision": false,
                }
            },
        },
        "maxRequestBytes": MAX_REQUEST_BYTES,
    }))
}

pub fn retired_session_list_resource() -> anyhow::Result<Value> {
    retired_session_list_resource_with_stats(false)
}

pub(super) fn retired_session_list_resource_with_stats(include_stats: bool) -> anyhow::Result<Value> {
    // The shared snapshot is current as of this read (no whole-store copy).
    let store = crate::session::store::session_catalog(true)?;
    let host_id = crate::platform::host::current_host_name();
    let projects = load_agent_management_snapshot_best_effort();
    let context = ProjectionContext::default();
    let records: Vec<_> = store.sessions.values()
        .filter(|record| crate::runtime::lifecycle::cutex_session_host_is_local(&record.host_id, &host_id))
        .filter(|record| record.is_retired() && is_durable_management_session(record))
        .collect();
    let details = include_stats.then(|| super::archive::details::read(&records));
    let mut sessions = records.into_iter().map(|record| {
            let mut value = retired_session_resource_value_with(
                record,
                load_activity_best_effort(&record.cutex_session_id).as_ref(),
                &context,
            );
            annotate_retired_session_project(&mut value, record, projects.as_deref());
            if let Some(details) = &details { details.annotate(record, &mut value); }
            value
        })
        .collect::<Vec<_>>();
    sessions.sort_by(|left, right| {
        left.get("cutexSessionId")
            .and_then(Value::as_str)
            .cmp(&right.get("cutexSessionId").and_then(Value::as_str))
    });
    Ok(json!({
        "contractVersion": 2,
        "hostId": host_id,
        "lifecycle": CutexSessionArchiveState::Retired.label(),
        "sessions": sessions,
    }))
}

pub fn retired_session_resource(cutex_session_id: &str) -> anyhow::Result<Option<Value>> {
    let shared_record = crate::session::store::shared_session_row(cutex_session_id)?;
    let record = shared_record.as_deref().filter(|record| {
        record.cutex_session_id == cutex_session_id
            && crate::runtime::lifecycle::cutex_session_host_is_local(
                &record.host_id,
                &crate::platform::host::current_host_name(),
            )
            && record.is_retired()
            && is_durable_management_session(record)
    });
    Ok(record.map(|record| {
        let mut value =
            retired_session_resource_value(record, load_activity_best_effort(&record.cutex_session_id).as_ref());
        let projects = load_agent_management_snapshot_best_effort();
        annotate_retired_session_project(&mut value, record, projects.as_deref());
        value
    }))
}

fn load_agent_management_snapshot_best_effort(
) -> Option<std::sync::Arc<crate::agent_management::AgentManagementSnapshot>> {
    crate::agent_management::AgentManagementStore::open_default()
        .and_then(|store| store.snapshot_shared().map_err(anyhow::Error::new))
        .ok()
}

/// Archived sessions carry their project like host rows do (`projectId`,
/// `projectName`; null = no project). When the project store is unreadable the
/// keys are left out, so clients treat the list as unscoped instead of
/// misfiling every archived agent as project-less.
fn annotate_retired_session_project(
    value: &mut Value,
    record: &CutexSessionRecord,
    snapshot: Option<&crate::agent_management::AgentManagementSnapshot>,
) {
    let Some(snapshot) = snapshot else {
        return;
    };
    let project = snapshot.agent_by_session(&record.cutex_session_id)
        .and_then(|agent| crate::agent_management::current_project_id(snapshot, agent));
    match project {
        Some(id) => {
            let presentation = crate::agent_management::effective_presentation(
                &id,
                snapshot.project_presentations.get(&id),
            );
            value["projectId"] = json!(id.as_str());
            value["projectName"] = json!(presentation.display_name);
        }
        None => {
            value["projectId"] = Value::Null;
            value["projectName"] = Value::Null;
        }
    }
}

/// Claude sessions: `claudeAccount {id, label, kind, isDefault}`, the Claude
/// account currently bound to the session, resolved from its login home.
/// Absent on other sessions.
fn insert_claude_account(object: &mut serde_json::Map<String, Value>, record: &CutexSessionRecord) {
    // Creation binding, updated together with a supported PA profile change.
    // Older sessions may lack it. The credential reference contains no secret.
    if let Some(binding) = &record.profile_binding {
        object.insert("launchBinding".to_string(), binding.to_wire());
    }
    if record.claude_session.is_none() {
        return;
    }
    let registry = crate::runtime::claude_accounts::load_cached();
    if let Some(account) = crate::runtime::claude_accounts::session_account_json(&registry, record) {
        if account["kind"] == "subscription" && crate::runtime::claude::account_switch::supported(record) {
            object.insert("claudeAccountSwitch".to_string(), Value::Bool(true));
        }
        object.insert("claudeAccount".to_string(), account);
    }
}

/// Claude sessions: `runtime.claudeRuntime {release, pendingRelease}`, the
/// pinned Claude runtime and a repin waiting for the next fresh start
/// (capability `session-claude-runtime`). Absent on other sessions. Part of
/// the fingerprint, so a repin moves the session revision.
fn insert_claude_runtime(value: &mut Value, record: &CutexSessionRecord, context: &ProjectionContext) {
    if let Some(pin) = super::claude_runtime_api::session_pin_json(record, |deployment| {
        context.claude_display(deployment)
    }) {
        value["runtime"]["claudeRuntime"] = pin;
    }
}

pub(super) fn retired_session_resource_value(
    record: &CutexSessionRecord,
    activity: Option<&SessionActivityState>,
) -> Value {
    retired_session_resource_value_with(record, activity, &ProjectionContext::default())
}

fn retired_session_resource_value_with(
    record: &CutexSessionRecord,
    activity: Option<&SessionActivityState>,
    context: &ProjectionContext,
) -> Value {
    let mut value = retired_session_resource_fields(record, activity, context);
    insert_claude_account(value.as_object_mut().expect("session resource object"), record,);
    insert_claude_runtime(&mut value, record, context);
    super::acp_approval_api::insert(&mut value, record);
    value
}

fn retired_session_resource_fields(
    record: &CutexSessionRecord,
    activity: Option<&SessionActivityState>,
    context: &ProjectionContext,
) -> Value {
    let mut value = json!({
        "autoRetry": null,
        "contractVersion": 2,
        "cutexSessionId": record.cutex_session_id,
        "revision": record.durable_revision(),
        "lifecycle": record.archive_state.label(),
        "retiredAt": record.retired_at,
        "hostId": record.host_id,
        "displayName": crate::session::metadata::cutex_session_presented_name(record),
        "threadName": record.thread_name,
        "cwd": record.cwd,
        "managedCwd": record.managed_cwd,
        "profile": record.profile,
        "configuredProfile": record.profile,
        "effectiveNextLaunch": effective_next_launch_with(record, context),
        // Presentation metadata, as on active sessions (an archived agent
        // keeps its name, note and avatar in lists).
        "formalAgentName": record.formal_agent_name,
        "displayNameOverride": record.display_name_override,
        "note": record.note,
        "avatar": record.avatar,
        "avatarPicture": crate::session::model::session_avatar_picture(record),
        "avatarMode": record.avatar_mode,
        "createdBy": record.created_by,
        "badge": record.badge,
        "groups": normalized_groups(&record.agent_groups),
        "registrationClass": if record.registration_class == AgentRegistrationClass::Persistent {
            "persistent"
        } else {
            "local_only"
        },
        "native": { "threadId": record.app_server_thread_id() },
        "workState": "unknown",
        "runtime": {
            "workState": "unknown",
            "backend": runtime_backend_name(record.runtime_backend),
            "status": "offline",
            "appServerConnected": false,
            "connectionReason": "session_offline",
            "pausedAtTool": false,
            "runtimeGeneration": record.runtime_generation,
            "runtimeAgentId": Value::Null,
            "pendingServerRequests": [],
        },
        "memoryInjection": record.memory_injection,
        "autoOnlineOnBoot": record.effective_auto_online_on_boot(),
        "runtimeDefaults": runtime_defaults_resource(record),
        "activity": activity_resource(activity),
        "createdAt": record.created_at,
        "updatedAt": record.updated_at,
    });
    if record.formal_agent_name.as_deref().is_some_and(crate::profiles::identity::has_profile_name) {
        value["nameIsProfile"] = json!(true);
    }
    context.archive.annotate(&mut value, record);
    annotate_agent_activity(&mut value,activity);
    annotate_continuation_capabilities(&mut value);
    let (_,reasons,available)=context.pause_view(&record.cutex_session_id);
    value["pauseReasons"]=reasons;
    value["pauseReasonsAvailable"]=json!(available);
    value
}

fn paused_at_tool_boundary(pause: &Value, active_turn_id: Option<&str>) -> bool {
    active_turn_id.is_some_and(|active| {
        pause["phase"] == "paused" && pause["held"].as_array().is_some_and(|held| {
            held.iter().any(|call| call["turnId"].as_str() == Some(active))
        })
    })
}

fn annotate_continuation_capabilities(value:&mut Value){
    if let Some(runtime)=value.get_mut("runtime").and_then(Value::as_object_mut) {
        runtime.insert("continuationWakeKinds".into(),json!(crate::asks::continuation::runtime::WAKE_KINDS),);
        runtime.insert("continuationChildKinds".into(),json!(crate::asks::continuation::runtime::CHILD_KINDS),);
    }
}

fn annotate_agent_activity(value:&mut Value,activity:Option<&SessionActivityState>){
    let online=value.pointer("/runtime/status").and_then(Value::as_str).map(|s|s=="online");
    let busy = match value["workState"].as_str() {
        Some("generating" | "toolExecuting") => Some(true),
        Some("idle" | "held") => Some(false),
        _ => None,
    };
    let generation=value.pointer("/runtime/runtimeGeneration").and_then(Value::as_u64);
    let fields=super::activity::agent_projection(activity,online,busy,generation,chrono::Utc::now());
    value.as_object_mut().unwrap().extend(fields.as_object().unwrap().clone());
}

pub fn focus_resource(cutex_session_id: &str) -> anyhow::Result<Value> {
    with_projection_entry(cutex_session_id, |entry| {
        ensure_focus_timestamp(&mut entry.focus);
        serde_json::to_value(&entry.focus).context("Failed to serialize management v2 focus")
    })
}

fn reasoning_resolution_resource(record: &CutexSessionRecord) -> Value {
    use crate::profiles::reasoning::{is_default, EffortSource};
    let live_claude = record.claude_session.is_some() && record.runtime_pid.is_some()
        && record.claude_model_handshake.is_some();
    let captured = record.reasoning_resolution.as_ref();
    let configured = if live_claude && captured.is_some() {
        captured.and_then(|saved| saved.resolution.configured.as_deref())
    } else {
        record.claude_session.as_ref().and_then(|session| session.effort.map(|value| value.as_str()))
            .or_else(|| record.reasoning_defaults.as_deref().filter(|value| !is_default(value)))
    };
    let model = if live_claude && captured.is_some() {
        captured.map(|saved| saved.requested_model.as_str())
    } else {
        record.claude_session.as_ref().map(|session| session.model.as_str())
            .or(record.model_defaults.as_deref())
            .or_else(|| captured.map(|saved| saved.requested_model.as_str()))
    };
    let handshake = record.claude_model_handshake.as_ref();
    let resolved = model.and_then(|model| handshake.and_then(|sdk| sdk.resolved_models.get(model)));
    let display = resolved.and_then(|target| handshake?.resolved_model_display.get(target));
    if let Some(saved) = captured.filter(|saved|
        model == Some(saved.requested_model.as_str()) && saved.resolution.configured.as_deref() == configured)
    {
        return json!({ "configured": configured, "value": saved.resolution.value, "source": saved.resolution.source,
            "sourceVersion": saved.resolution.source_version, "skipped": saved.resolution.skipped,
            "requestedModel": model, "resolvedModel": resolved.or(saved.resolved_model.as_ref()),
            "resolvedModelSource": resolved.map(|_| "sdkHandshake"),
            "resolvedDisplayName": display.map(|display| &display.resolved_display_name),
            "resolvedDisplayVersion": display.and_then(|display| display.resolved_display_version.as_ref()) });
    }
    let unsupported = model.and_then(|id| handshake.and_then(|sdk| sdk.supported_effort_levels.get(id)))
        .is_some_and(Vec::is_empty);
    let source = if configured.is_some() { EffortSource::Session }
        else if unsupported { EffortSource::Unsupported } else { EffortSource::Unreported };
    json!({"configured": configured, "value": configured, "source": source, "skipped": [],
        "requestedModel": model, "resolvedModel": resolved, "resolvedModelSource": resolved.map(|_| "sdkHandshake"),
        "resolvedDisplayName": display.map(|display| &display.resolved_display_name),
        "resolvedDisplayVersion": display.and_then(|display| display.resolved_display_version.as_ref())})
}

fn apply_live_native_reasoning(resolution: &mut Value, settings: &Value) {
    let Some(model) = settings["model"].as_str() else { return };
    let model_changed = resolution["requestedModel"] != model;
    if model_changed {
        resolution["requestedModel"] = json!(model);
        resolution["skipped"] = json!([]);
    }
    if let Some(effort) = settings["effort"].as_str() {
        if model_changed || resolution["value"] != effort {
            resolution["value"] = json!(effort);
            resolution["source"] = json!(crate::profiles::reasoning::EffortSource::Runtime);
            resolution["sourceVersion"] = Value::Null;
        }
    } else if model_changed {
        resolution["value"] = Value::Null;
        resolution["source"] = json!(crate::profiles::reasoning::EffortSource::Unreported);
        resolution["sourceVersion"] = Value::Null;
    }
}

#[cfg(test)]
#[test]
fn native_model_switch_reports_the_new_models_observed_effort() {
    let mut resolution = json!({
        "requestedModel": "old-model", "configured": null, "value": "high",
        "source": "profile", "sourceVersion": "old", "skipped": [{"value": "max"}]
    });
    apply_live_native_reasoning(&mut resolution, &json!({"model": "new-model", "effort": "medium"}));
    assert_eq!(resolution, json!({
        "requestedModel": "new-model", "configured": null, "value": "medium",
        "source": "runtime", "sourceVersion": null, "skipped": []
    }));
    apply_live_native_reasoning(&mut resolution, &json!({"model": "third-model"}));
    assert_eq!(resolution["value"], Value::Null);
    assert_eq!(resolution["source"], "unreported");
}

pub fn runtime_defaults_resource(record: &CutexSessionRecord) -> Value {
    let mut defaults = json!({
        "memoryInjection": record.memory_injection,
        "autoOnlineOnBoot": record.effective_auto_online_on_boot(),
        "backend": runtime_backend_name(record.runtime_backend),
        "managedCwd": record.managed_cwd,
        "permissions": record.permission_defaults,
        "approvalPolicy": record.approval_policy,
        "sandboxMode": record.sandbox_mode,
        "model": record.model_defaults,
        "reasoningEffort": record.reasoning_defaults,
        "cliArgs": record.default_cli_args,
        "groups": normalized_groups(&record.agent_groups),
    });
    if record.claude_session.is_some() || record.reasoning_resolution.is_some() {
        defaults["reasoningResolution"] = reasoning_resolution_resource(record);
    }
    // session-fast-mode: only when the session has its own tier (absent =
    // the profile config decides), so the frozen v2 field set stays as is.
    if let Some(tier) = &record.service_tier {
        defaults["serviceTier"] = json!(tier);
    }
    // Claude sessions only (claude-tools-settings); applied at the next start.
    // Rules not set for the session follow the profile's current rule.
    if let Some(claude) = &record.claude_session {
        let (write, exec) = crate::runtime::claude::effective_tools(record, claude)
            .unwrap_or((claude.allow_write, claude.allow_exec));
        defaults["claudeAllowWrite"] = json!(write);
        defaults["claudeAllowExec"] = json!(exec);
    }
    defaults
}

fn activity_resource(activity: Option<&SessionActivityState>) -> Value {
    let activity = activity.cloned().unwrap_or_default();
    let mut resource = json!({
        "revision": activity.revision,
        "runtimeGeneration": activity.runtime_generation,
        "lastOutputAt": activity.last_output_at,
        "lastOutputCompletedAt": activity.last_output_completed_at,
        "lastTurnCompletedAt": activity.last_turn_completed_at,
        "lastFileChangeAt": activity.last_file_change_at,
        "lastTurnStartedAt": activity.last_turn_started_at,
        "lastConversationAt": activity.conversation_at(),
        // turn-error-surface: the last failed turn until a later one completes.
        "lastTurnError": activity.last_turn_error.as_ref().map(super::activity::LastTurnError::resource),
    });
    let object = resource
        .as_object_mut()
        .expect("session activity resource is an object");
    if let Some(output) = activity.last_output.as_ref() {
        object.insert("lastOutput".to_string(), output_resource(output));
    }
    if let Some(tool) = activity.last_tool_call.as_ref() {
        object.insert("lastToolCall".to_string(), tool_resource(tool));
    }
    resource
}

fn output_resource(output: &crate::observability::SafeOutputProjection) -> Value {
    let mut value = json!({
        "cutexSessionId": output.association.cutex_session_id,
        "class": output.class,
        "displayText": output.display_text,
        "updatedAt": output.updated_at,
        "runtimeGeneration": output.runtime_generation,
    });
    insert_task_association(&mut value, &output.association);
    value
}

fn tool_resource(tool: &crate::observability::SafeToolCallProjection) -> Value {
    let mut value = json!({
        "cutexSessionId": tool.association.cutex_session_id,
        "class": tool.class,
        "status": tool.status,
        "displayText": tool.display_text,
        "updatedAt": tool.updated_at,
        "runtimeGeneration": tool.runtime_generation,
    });
    insert_task_association(&mut value, &tool.association);
    value
}

fn insert_task_association(
    value: &mut Value,
    association: &crate::observability::ObservationAssociation,
) {
    let object = value
        .as_object_mut()
        .expect("observability resource is an object");
    if let Some(project_id) = association.project_id.as_ref() {
        object.insert("projectId".to_string(), json!(project_id));
    }
    if let Some(assignment_id) = association.assignment_id.as_ref() {
        object.insert("assignmentId".to_string(), json!(assignment_id));
    }
    if let Some(attempt_number) = association.attempt_number {
        object.insert("attemptNumber".to_string(), json!(attempt_number));
    }
}

fn load_activity_best_effort(id: &str) -> Option<SessionActivityState> {
    activity_best_effort(session_activity(id))
}

fn activity_best_effort(result: anyhow::Result<Option<SessionActivityState>>) -> Option<SessionActivityState> {
    match result {
        Ok(states) => {
            ACTIVITY_LOAD_WARNING_EMITTED.store(false, Ordering::Relaxed);
            states
        }
        Err(error) => {
            // Board cache and revert journal guards can still be live. Count
            // every failure even if the warning is suppressed or the queue is full.
            ACTIVITY_LOAD_FAILURES.fetch_add(1, Ordering::Relaxed);
            if !ACTIVITY_LOAD_WARNING_EMITTED.swap(true, Ordering::Relaxed) {
                crate::platform::lock_accounting::async_report(
                    "warning: session activity projection is unavailable; returning null activity:",
                    move || format!("{error:#}"),
                );
            }
            None
        }
    }
}

fn tui_is_known_attached(record: &CutexSessionRecord, app_server_connected: bool) -> bool {
    app_server_connected
        && record.runtime_backend == CutexSessionRuntimeBackend::CuteAlden
        && record.alden_pid.is_some_and(process_is_running)
}

pub fn set_focus(
    cutex_session_id: &str,
    expected_revision: Option<u64>,
    owner: &str,
    mobile_muted: bool,
    source: Option<String>,
) -> anyhow::Result<Value> {
    if !matches!(owner, "pc" | "mobile" | "backend" | "none") {
        anyhow::bail!("focus owner is outside the v2 contract");
    }
    with_projection_entry(cutex_session_id, |entry| {
        if let Some(expected_revision) = expected_revision.filter(|expected| *expected != entry.focus.revision) {
            anyhow::bail!(
                "focus revision conflict: expected {expected_revision}, current {}",
                entry.focus.revision
            );
        }
        if entry.focus.revision >= crate::management::v2::model::MAX_SAFE_SEQUENCE {
            anyhow::bail!("focus revision exhausted the JSON-safe integer range");
        }
        entry.focus.revision += 1;
        entry.focus.owner = owner.to_string();
        entry.focus.mobile_muted = mobile_muted;
        entry.focus.source = source;
        entry.focus.updated_at = Some(Utc::now().to_rfc3339());
        serde_json::to_value(&entry.focus).context("Failed to serialize management v2 focus")
    })
}

pub fn clear_focus(cutex_session_id: &str, expected_revision: Option<u64>,) -> anyhow::Result<Value> {
    set_focus(cutex_session_id, expected_revision, "none", false, None)
}

fn project_session(
    record: &CutexSessionRecord,
    visible: bool,
    runtime_status: Option<AppServerManagedRuntimeStatus>,
    activity: Option<&SessionActivityState>,
    management: &Value,
) -> anyhow::Result<Value> {
    let prepared = prepare_session_projection(
        record,
        visible,
        runtime_status,
        activity,
        management,
        &ProjectionContext::default(),
    )?;
    with_projection_entry(&record.cutex_session_id, |entry| {
        apply_session_projection(prepared, entry)
    })
}

#[cfg(test)]
pub(super) fn project_session_entry(
    record: &CutexSessionRecord,
    visible: bool,
    runtime_status: Option<AppServerManagedRuntimeStatus>,
    activity: Option<&SessionActivityState>,
    management: &Value,
    entry: &mut SessionProjectionEntry,
) -> anyhow::Result<Value> {
    let prepared = prepare_session_projection(
        record,
        visible,
        runtime_status,
        activity,
        management,
        &ProjectionContext::default(),
    )?;
    apply_session_projection(prepared, entry)
}

/// Per-request inputs shared by every projected row. The global default
/// Profile (for records that inherit it) is read at most once per request,
/// so a config change is visible on the next request.
#[derive(Default)]
struct ProjectionContext {
    claude_displays: std::cell::RefCell<std::collections::HashMap<
        std::path::PathBuf, crate::components::claude_runtime::DisplayVersion,
    >>,
    overload_retry: std::cell::OnceCell<Option<(super::model_overload_retry::State,
        std::collections::BTreeMap<String, crate::asks::model::AdmissionLease>,
        )>,>,
    archive: super::archive::projection::Batch,
    global_default_profile: std::cell::OnceCell<Option<String>>,
    pending_server_requests:
        std::cell::OnceCell<std::collections::HashMap<(String, u64), Vec<Value>>>,
    controls: std::cell::OnceCell<Option<std::sync::Arc<crate::asks::store::AskState>>>,
    pause_views: std::cell::OnceCell<Option<std::collections::BTreeMap<String,(Value,Value)>>>,
    catalog_revisions: std::cell::RefCell<std::collections::HashMap<
        String, Option<CatalogRows>,
    >>,
    launched_catalogs: std::cell::RefCell<std::collections::HashMap<
        (std::path::PathBuf, crate::role_revision::Sha256), Option<CatalogRows>,
    >>,
}

#[derive(Default)]
struct CatalogRows(std::collections::HashMap<String, Value>);

impl CatalogRows {
    fn read(path: &Path, expected: Option<&crate::role_revision::Sha256>) -> anyhow::Result<Self> {
        let file = crate::launch::selected_profile::bounded_asset(&path.canonicalize()?)?;
        anyhow::ensure!(
            expected.is_none_or(|expected| crate::role_revision::sha256_bytes(&file) == *expected),
            "launch catalog bytes no longer match the reviewed file"
        );
        let catalog: Value = serde_json::from_slice(&file)?;
        let rows = catalog["models"].as_array().context("catalog models missing")?;
        let mut indexed = std::collections::HashMap::with_capacity(rows.len());
        for row in rows {
            let id = row["slug"].as_str().context("catalog model is missing its slug")?;
            anyhow::ensure!(indexed.insert(id.to_owned(), row.clone()).is_none(), "duplicate catalog slug");
        }
        Ok(Self(indexed))
    }

    fn runtime_digest(&self, model: &str, settings: Option<&Value>) -> Option<crate::role_revision::Sha256> {
        let row = self.0.get(model)?.as_object()?;
        // Keep new Native fields in the digest by default. The selected slug
        // is already the row key. Picker fields do not change how the active
        // model runs. Access programs, effort and tier are projected below.
        const EXCLUDED_FIELDS: &[&str] = &[
            "slug", "display_name", "description", "visibility", "priority",
            "availability_nux", "upgrade", "supported_in_api",
            "additional_speed_tiers", "default_service_tier", "service_tiers",
            "supported_reasoning_levels", "default_reasoning_level",
        ];
        let mut fields: serde_json::Map<String, Value> = row.iter()
            .filter(|(key, _)| !EXCLUDED_FIELDS.contains(&key.as_str()))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        // Daybreak availability is shown to the caller. Native's turn and
        // continuation logic uses the advertised programs themselves.
        if let Some(programs) = fields.get_mut("available_access_programs").and_then(Value::as_object_mut) {
            programs.remove("daybreak_availability");
            if programs.is_empty() {
                fields.remove("available_access_programs");
            }
        }
        // Preset descriptions and ordering do not affect the allowed effort set.
        let efforts: std::collections::BTreeSet<&str> = row.get("supported_reasoning_levels")
            .and_then(Value::as_array).into_iter().flatten()
            .filter_map(|preset| preset["effort"].as_str()).collect();
        fields.insert("supported_reasoning_levels".into(), json!(efforts));
        // Native's thread settings expose the configured effort (null means it
        // falls back to ModelInfo). A missing observation does not prove that.
        if settings.and_then(|value| value.get("effort")) == Some(&Value::Null) {
            fields.insert("default_reasoning_level".into(), row.get("default_reasoning_level").cloned().unwrap_or(Value::Null));
        }
        // Native sends only the configured tier if ModelInfo supports it. The
        // catalog default and legacy speed hints are picker data. Flex and the
        // server default do not depend on the catalog for OpenAI requests.
        if let Some(tier) = settings.and_then(|value| value["serviceTier"].as_str())
            .filter(|tier| !matches!(*tier, "default" | "flex"))
        {
            let is_supported = row.get("service_tiers").and_then(Value::as_array).is_some_and(|tiers| {
                tiers.iter().any(|entry| entry["id"].as_str() == Some(tier))
            });
            fields.insert("service_tiers".into(), json!(is_supported));
        }
        Some(crate::role_revision::sha256_bytes(&serde_json::to_vec(&fields).ok()?))
    }
}

fn compare_catalog_model(
    profile_id: &str,
    model: Option<&str>,
    settings: Option<&Value>,
    launched: Option<&CatalogRows>,
    current: Option<&CatalogRows>,
) -> Value {
    let launched_digest = model.and_then(|model| launched?.runtime_digest(model, settings));
    let current_digest = model.and_then(|model| current?.runtime_digest(model, settings));
    let restart_required = model.zip(launched).zip(current)
        .filter(|_| launched_digest.is_some() || current_digest.is_some())
        .map(|_| launched_digest != current_digest);
    json!({
        "profileId": profile_id,
        "launchedSha256": launched_digest,
        "currentSha256": current_digest,
        "restartRequired": restart_required,
    })
}

#[test]
fn restart_depends_only_on_the_verified_effective_model_row() {
    let make = |changed| CatalogRows(std::collections::HashMap::from([
        ("a".into(), json!({"slug":"a","context_window":10})),
        ("b".into(), json!({"slug":"b","context_window":changed})),
    ]));
    let launched = make(20);
    let current = make(30);
    let for_model = |model| compare_catalog_model("profile", model, None, Some(&launched), Some(&current));
    let unaffected = for_model(Some("a"));
    assert_eq!(unaffected["restartRequired"], false);
    assert_eq!(unaffected["launchedSha256"], unaffected["currentSha256"]);
    let changed = for_model(Some("b"));
    assert_eq!(changed["restartRequired"], true);
    assert_ne!(changed["launchedSha256"], changed["currentSha256"]);
    assert!(for_model(None)["restartRequired"].is_null());
    assert!(for_model(Some("missing"))["restartRequired"].is_null());
    assert!(compare_catalog_model("profile", Some("b"), None, None, Some(&current))["restartRequired"].is_null());
    let removed = compare_catalog_model("profile", Some("a"), None, Some(&launched), Some(&CatalogRows::default()));
    assert_eq!(removed["restartRequired"], true);
    assert!(removed["currentSha256"].is_null());
    let added = compare_catalog_model("profile", Some("a"), None, Some(&CatalogRows::default()), Some(&current));
    assert_eq!(added["restartRequired"], true);
    assert!(added["launchedSha256"].is_null());
}

#[test]
fn catalog_refresh_ignores_picker_churn_for_a_configured_thread() {
    let catalog = |row| CatalogRows(std::collections::HashMap::from([("sol".into(), row)]));
    let before = json!({
        "slug": "sol", "context_window": 262144, "default_reasoning_level": "low",
        "supported_reasoning_levels": [{"effort": "low", "description": "Old low"}, {"effort": "medium"}],
        "display_name": "Sol", "description": "Old description", "priority": 4,
        "available_access_programs": {"cyber": ["standard"], "daybreak_availability": "default"}, "default_service_tier": "priority",
        "additional_speed_tiers": ["fast"], "service_tiers": [{"id": "priority"}]
    });
    let mut after = before.clone();
    after["default_reasoning_level"] = json!("medium");
    after["supported_reasoning_levels"] = json!([{"effort": "medium"}, {"effort": "low", "description": "New low"}]);
    after["display_name"] = json!("Sol (new)");
    after["description"] = json!("New description");
    after["priority"] = json!(2);
    after["available_access_programs"]["daybreak_availability"] = json!("enrollment_required");
    after["default_service_tier"] = Value::Null;
    after["additional_speed_tiers"] = json!([]);
    after["service_tiers"] = json!([]);
    after["visibility"] = json!("hide");
    after["availability_nux"] = json!({"message": "Updated"});
    after["upgrade"] = json!({"id": "replacement"});
    after["supported_in_api"] = json!(false);

    let launched = catalog(before);
    let compare = |row, settings: Option<&Value>| {
        compare_catalog_model("profile", Some("sol"), settings, Some(&launched), Some(&catalog(row)))
    };
    let configured = json!({"effort": "medium", "serviceTier": "default"});
    let observed = compare(after.clone(), Some(&configured));
    assert_eq!(observed["restartRequired"], false);
    assert_eq!(observed["launchedSha256"], observed["currentSha256"]);
    assert_eq!(compare(after.clone(), None)["restartRequired"], false);
    for settings in [json!({"effort": null}), json!({"effort": "medium", "serviceTier": "priority"})] {
        assert_eq!(compare(after.clone(), Some(&settings))["restartRequired"], true);
    }
    after["supported_reasoning_levels"] = json!([{"effort": "medium"}]);
    assert_eq!(compare(after, Some(&configured))["restartRequired"], true);
}

#[test]
fn catalog_restart_distinguishes_picker_metadata_from_runtime_fields() {
    let row = json!({
        "slug": "gpt-6.3-astra",
        "priority": 1,
        "available_access_programs": {"cyber": ["standard"], "daybreak_availability": "default"},
        "context_window": 262144,
        "experimental_supported_tools": ["apply_patch"],
    });
    let catalog = |row| CatalogRows(std::collections::HashMap::from([("gpt-6.3-astra".into(), row)]));
    let launched = catalog(row.clone());
    let settings = json!({"effort": null, "serviceTier": "default"});
    for (field, value, expected) in [
        ("priority", json!(2), false),
        ("available_access_programs", json!({"cyber": ["standard"], "daybreak_availability": "enrollment_required"}), false),
        ("available_access_programs", json!({"cyber": []}), true),
        ("context_window", json!(131072), true),
        ("experimental_supported_tools", json!([]), true),
    ] {
        let mut changed = row.clone();
        changed[field] = value;
        let current = catalog(changed);
        let status = compare_catalog_model(
            "profile", Some("gpt-6.3-astra"), Some(&settings), Some(&launched), Some(&current),
        );
        assert_eq!(status["restartRequired"], expected, "changed catalog field: {field}");
    }
}

#[test]
fn catalog_digest_includes_r77_and_future_runtime_fields() {
    // These three keys are pinned to Native r77 ModelInfo (2293bed1a5).
    let row = json!({
        "slug": "sol",
        "context_window": 262144,
        "deferred_message_user_tools": false,
        "code_mode_all_tools_schema": false,
        "compress_skill_paths": false,
    });
    let catalog = |row| CatalogRows(std::collections::HashMap::from([("sol".into(), row)]));
    let launched = catalog(row.clone());
    for key in ["deferred_message_user_tools", "code_mode_all_tools_schema", "compress_skill_paths", "future_native_runtime_field"] {
        let mut changed = row.clone();
        changed[key] = json!(true);
        let result = compare_catalog_model("profile", Some("sol"), None, Some(&launched), Some(&catalog(changed)));
        assert_eq!(result["restartRequired"], true, "changed runtime field: {key}");
    }
}

impl ProjectionContext {
    fn model_catalog(&self, record: &CutexSessionRecord, runtime: &AppServerManagedRuntimeStatus) -> Option<Value> {
        if !runtime.connected || record.explicit_launch.is_none()
            || runtime.cutex_session_id != record.cutex_session_id
            || record.app_server_thread_id() != Some(runtime.thread_id.as_str()) {
            return None;
        }
        let path = crate::session::store::cutex_sessions_path().ok()?;
        let receipt = crate::session::store::catalog_runtime_receipt_at(
            &path, record, runtime.runtime_generation, &runtime.thread_id,
        ).ok()??;
        let configuration = &receipt.review.configuration;
        let projection = configuration.selected_projection.as_ref()?;
        let profile_id = &configuration.profile_id;
        let empty = CatalogRows::default();
        let mut launched_catalogs = self.launched_catalogs.borrow_mut();
        let launched = match &projection.catalog {
            Some(file) => launched_catalogs.entry((file.path.clone(), file.sha256.clone()))
                .or_insert_with(|| CatalogRows::read(&file.path, Some(&file.sha256)).ok())
                .as_ref(),
            None => Some(&empty),
        };
        let mut revisions = self.catalog_revisions.borrow_mut();
        let current = revisions.entry(profile_id.clone()).or_insert_with(|| {
            let profile = crate::profiles::store::account_by_key(profile_id).ok().flatten()
                .filter(|profile| profile.id == *profile_id)?;
            match crate::profiles::catalog_api::current_catalog_path(&profile).ok()? {
                Some(path) => CatalogRows::read(&path, None).ok(),
                None => Some(CatalogRows::default()),
            }
        });
        let model = runtime.image_model_for_occurrence(&runtime.thread_id, record.runtime_generation);
        Some(compare_catalog_model(profile_id, model, runtime.thread_settings.as_ref(), launched, current.as_ref()))
    }

    fn claude_display(
        &self,
        deployment: &crate::runtime::claude::ClaudeDeployment,
    ) -> crate::components::claude_runtime::DisplayVersion {
        self.claude_displays
            .borrow_mut()
            .entry(deployment.adapter_source.clone())
            .or_insert_with(|| super::claude_runtime_api::display_of(deployment))
            .clone()
    }

    // Lease, agent and project pause facts belong to the same list request.
    fn controls(&self) -> anyhow::Result<&crate::asks::store::AskState> {
        self.controls.get_or_init(|| crate::asks::store::AskStore::open_default()
            .and_then(|store| store.overview(crate::asks::overview::Scope::Controls)).ok())
            .as_deref().ok_or_else(|| anyhow::anyhow!("session controls unavailable"))
    }

    fn auto_retry(&self, record: &CutexSessionRecord, active_turn: Option<&str>,) -> Option<super::model_overload_retry::AutoRetry> {
        let (retry, leases) = self.overload_retry.get_or_init(|| { (|| -> anyhow::Result<_> {
            let store = super::model_overload_retry::Store::open_default()?;
            if store.is_disabled() { return Ok(None); }
            let leases = self.controls()?.leases.clone();
            Ok(Some((store.snapshot()?, leases)))
        })().ok().flatten()
            }).as_ref()?;
        retry.auto_retry(&record.cutex_session_id, record.app_server_thread_id(), record.runtime_generation,
            leases.get(&record.cutex_session_id), active_turn,)
    }
    fn pause_view(&self,session:&str)->(Value,Value,bool){
        let views=self.pause_views.get_or_init(||( || -> anyhow::Result<_> {
            let roster=crate::memory::load_agent_management_directory()?;
            self.controls().map(|state|{
                let projects=crate::asks::project_control::project_snapshot(state,&roster);
                let ids=state.presence.keys().chain(state.pauses.keys()).cloned().chain(
                    projects.projects.values().flat_map(|p|p.members.iter().cloned())).collect::<std::collections::BTreeSet<_>>();
                let mut processes = Default::default();
                ids.into_iter().map(|id|{
                    let individual=state.presence.get(&id).and_then(|p|p.agent_pause.as_ref());
                    let reasons=crate::asks::agent_pause::reasons(state,&projects,&id,&mut processes);
                    (id,(crate::asks::agent_pause::view(individual),json!(reasons)))
                }).collect()
            })
        })().ok());
        match views{Some(views)=>{let (pause,reasons)=views.get(session).cloned().unwrap_or((Value::Null,json!([])));(pause,reasons,true)}None=>(Value::Null,json!([]),false),}
    }
    fn global_default_profile(&self) -> Option<&str> {
        self.global_default_profile
            .get_or_init(|| {
                crate::config::store::load_codez_config()
                    .default_profile
                    .map(|profile| profile.trim().to_string())
                    .filter(|profile| !profile.is_empty())
            })
            .as_deref()
    }

    /// `[{id, method}]` of the native server requests (approvals, questions,
    /// …) still waiting for an answer in this runtime generation, so a
    /// client that connects later sees them (`session-pending-server-requests`).
    /// The pending-request store is read at most once per request.
    fn pending_server_requests(&self, cutex_session_id: &str, runtime_generation: u64) -> Value {
        let summaries = self.pending_server_requests.get_or_init(|| {
            super::server_requests::pending_summaries().unwrap_or_else(|error| {
                eprintln!("session resource: pending server requests unavailable: {error:#}");
                Default::default()
            })
        });
        Value::Array(
            summaries
                .get(&(cutex_session_id.to_string(), runtime_generation))
                .cloned()
                .unwrap_or_default(),
        )
    }
}

/// A session row built outside the projection lock: the resource without
/// `focus`, and the hash of every field that counts as a change (all but
/// `revision`, `activity`, `focus` and `management.eventStream`).
struct PreparedSessionProjection {
    value: Value,
    fingerprint_base: [u8; 32],
}

/// Feeds serialized JSON straight into a hasher (no intermediate buffer).
struct HashWriter<'a>(&'a mut sha2::Sha256);

impl std::io::Write for HashWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        sha2::Digest::update(self.0, bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn hash_json_field(hasher: &mut sha2::Sha256, key: &str, value: &Value) -> anyhow::Result<()> {
    use sha2::Digest;
    hasher.update(key.as_bytes());
    hasher.update([0]);
    serde_json::to_writer(HashWriter(hasher), value)?;
    hasher.update([0]);
    Ok(())
}

fn session_fingerprint_base(value: &Value) -> anyhow::Result<[u8; 32]> {
    use sha2::Digest;
    let mut hasher = sha2::Sha256::new();
    for (key, field) in value.as_object().expect("session resource object") {
        match key.as_str() {
            // `revision` is the record's own, `activity` changes without a
            // session revision and focus is hashed under the lock.
            "revision" | "activity" | "focus" | "observedAt" | "lastActivityAt" | "activitySource" | "busySince" | "activityStatus" | "idleThresholdSeconds" => {}
            // The host-wide journal cursor advances for other sessions too.
            // Keep its current value in the response, but never count it as
            // this session's change (otherwise every unrelated event rewrites
            // all rows).
            "management" if field.is_object() => {
                hasher.update(key.as_bytes());
                hasher.update([1]);
                for (inner_key, inner) in field.as_object().expect("checked object") {
                    if inner_key != "eventStream" {
                        hash_json_field(&mut hasher, inner_key, inner)?;
                    }
                }
                hasher.update([1]);
            }
            _ => hash_json_field(&mut hasher, key, field)?,
        }
    }
    Ok(hasher.finalize().into())
}

enum ListingRow {
    Active(String, PreparedSessionProjection),
    Ready(Value),
}

type ProjectionRepository = super::session_row_store::Repository<SessionProjectionEntry>;

fn finish_listing(rows: Vec<ListingRow>) -> anyhow::Result<Vec<Value>> {
    if rows.iter().all(|row| matches!(row, ListingRow::Ready(_))) {
        return Ok(rows.into_iter().map(|row| match row {
            ListingRow::Ready(value) => value,
            ListingRow::Active(..) => unreachable!(),
        }).collect());
    }
    let repo = projection_repository(&runtime_dir()?.join("management-v2"))?;
    finish_listing_with(&repo, rows)
}

fn finish_listing_with(repo: &ProjectionRepository, rows: Vec<ListingRow>) -> anyhow::Result<Vec<Value>> {
    let mut output = Vec::with_capacity(rows.len());
    let mut rows = rows.into_iter();
    while !rows.as_slice().is_empty() {
        let batch = &rows.as_slice()[..rows.len().min(128)];
        let count = batch.len();
        let ids = batch.iter().filter_map(|row| match row {
            ListingRow::Active(id, _) => Some(id.as_str()),
            ListingRow::Ready(_) => None,
        }).collect::<Vec<_>>();
        let mut observed = repo.listing_entries(&ids)?;
        for row in rows.by_ref().take(count) {
            output.push(match row {
                ListingRow::Ready(value) => value,
                ListingRow::Active(id, prepared) => {
                    finish_active(repo, &id, prepared, observed.remove(&id))?
                }
            });
        }
    }
    Ok(output)
}

fn finish_active(
    repo: &ProjectionRepository,
    id: &str,
    prepared: PreparedSessionProjection,
    observed: Option<SessionProjectionEntry>,
) -> anyhow::Result<Value> {
    if let Some(entry) = observed {
        if entry.focus.updated_at.is_some()
            && entry.fingerprint == projection_fingerprint(prepared.fingerprint_base, &entry.focus)?
        {
            return attach_focus(prepared.value, &entry.focus);
        }
    }
    // The read snapshot is over. Re-evaluate against the current focus and
    // revision under the writer, even if the row was absent on preflight.
    repo.update(id, |deleted, row| {
        anyhow::ensure!(!deleted, "deleted session projection");
        apply_session_projection(prepared, row.get_or_insert_with(Default::default))
    })
}

fn projection_fingerprint(base: [u8; 32], focus: &FocusState) -> anyhow::Result<String> {
    use sha2::Digest;
    let mut hasher = sha2::Sha256::new();
    hasher.update(base);
    serde_json::to_writer(HashWriter(&mut hasher), focus)?;
    Ok(format!("{:x}", hasher.finalize()))
}

/// Adds the persisted per-session projection state to a prepared row: the
/// focus, and the projection revision that moves when the fingerprint does.
/// Runs under the projection lock, so it only hashes the small focus state.
fn apply_session_projection(
    prepared: PreparedSessionProjection,
    entry: &mut SessionProjectionEntry,
) -> anyhow::Result<Value> {
    ensure_focus_timestamp(&mut entry.focus);
    let fingerprint = projection_fingerprint(prepared.fingerprint_base, &entry.focus)?;
    if !entry.fingerprint.is_empty() && entry.fingerprint != fingerprint {
        entry.revision = entry
            .revision
            .checked_add(1)
            .filter(|revision| *revision <= super::model::MAX_SAFE_SEQUENCE)
            .context("management v2 session revision exhausted")?;
    }
    if entry.fingerprint != fingerprint {
        entry.fingerprint = fingerprint;
    }
    attach_focus(prepared.value, &entry.focus)
}

fn attach_focus(mut value: Value, focus: &FocusState) -> anyhow::Result<Value> {
    value
        .as_object_mut()
        .expect("session resource object")
        .insert("focus".to_string(), serde_json::to_value(focus)?);
    Ok(value)
}

fn matches_runtime_binding(record: &CutexSessionRecord, status: &AppServerManagedRuntimeStatus) -> bool {
    status.cutex_session_id == record.cutex_session_id
        && status.runtime_generation == record.runtime_generation
        && !status.thread_id.trim().is_empty()
        && record.app_server_thread_id() == Some(status.thread_id.as_str())
}

/// Reason for a successfully loaded observation. A failed lookup must be
/// propagated by the caller. This snapshot grants no permission to reconnect.
pub fn runtime_connection_reason(
    record: &CutexSessionRecord,
    status: Option<&AppServerManagedRuntimeStatus>,
) -> Option<&'static str> {
    use crate::session::runtime_stop::{self, StopState};
    if bound_observer(record, status).is_some() {
        return None;
    }
    Some(match runtime_stop::state(&record.cutex_session_id, record.runtime_generation) {
        Some(StopState::Closing) => "runtime_closing",
        Some(StopState::Offline) => "runtime_stopped",
        _ => match status {
            None => "session_offline",
            Some(s) if !matches_runtime_binding(record, s) => "runtime_binding_mismatch",
            Some(_) => "runtime_disconnected",
        },
    })
}

struct RuntimeProjection {
    status: Option<AppServerManagedRuntimeStatus>,
    state: &'static str,
    expected_stop: bool,
    connection_reason: Option<&'static str>,
}

fn runtime_projection(
    record: &CutexSessionRecord,
    status: Option<AppServerManagedRuntimeStatus>,
) -> anyhow::Result<RuntimeProjection> {
    let connection_reason = runtime_connection_reason(record, status.as_ref());
    // Never export another observer's turn, error, or settings under this identity.
    let status = status.filter(|s| matches_runtime_binding(record, s))
        .map(|mut s| { s.mask_disconnected_turn(); s });
    let expected_stop = matches!(connection_reason, Some("runtime_closing" | "runtime_stopped"));
    let state = match connection_reason {
        None => "online",
        Some("runtime_closing") => {
            super::native_events::observe_stop_from_snapshot(&record.cutex_session_id,
                record.runtime_generation, runtime_backend_name(record.runtime_backend),
                status.as_ref().and_then(|s| s.last_error.as_deref()),)?;
            "closing"
        }
        Some("runtime_disconnected") if status.as_ref().is_some_and(|s| s.last_error.is_some()) => "error",
        _ => "offline",
    };
    Ok(RuntimeProjection { status, state, expected_stop, connection_reason })
}

fn prepare_session_projection(
    record: &CutexSessionRecord,
    visible: bool,
    runtime_status: Option<AppServerManagedRuntimeStatus>,
    activity: Option<&SessionActivityState>,
    management: &Value,
    context: &ProjectionContext,
) -> anyhow::Result<PreparedSessionProjection> {
    let inventory = (record.runtime_backend == CutexSessionRuntimeBackend::ClaudeSubscription).then(|| {
        crate::app_server::background_work::claude_inventory_resource(
            runtime_status.as_ref(), &record.cutex_session_id, record.app_server_thread_id().unwrap_or_default(),
            record.runtime_generation)
    });
    let RuntimeProjection { status: runtime_status, state: runtime_state, expected_stop, connection_reason }
        = runtime_projection(record, runtime_status)?;
    let backend = runtime_backend_name(record.runtime_backend);
    let app_server_connected = runtime_state == "online";
    let mut schema = record
        .app_server_runtime
        .as_ref()
        .map(|binding| {
            if let Some(session) = &record.dsh_session { return crate::runtime::dsh::acp_native_schema(session); }
            json!({
                "protocol": "codex-app-server",
                "majorVersion": 2,
                "version": binding.schema_version,
                "sha256": binding.schema_sha256,
                "channel": "experimental",
                // The Codex app-server implements `turn/steer` itself (r47+);
                // its per-turn refusals are mapped by the queue steer route.
                "capabilities": { "experimentalApi": true, "features": { "turnSteer": true, "contextOccupancy": false, "billingUsage": true } },
                "extensions": ["cutex-inter-agent-v2"],
            })
        })
        .or_else(|| record.dsh_session.as_ref().map(crate::runtime::dsh::acp_native_schema))
        .or_else(|| {
            record.claude_session.as_ref().map(|claude| {
                let mut schema = crate::runtime::claude::native_schema(claude);
                // Advertise steer only when the running adapter generation
                // really steers (`claude/capabilities` sameTurnSteering).
                let live = runtime_status.as_ref().filter(|status| status.connected).and_then(|status| {
                    crate::runtime::claude::live_same_turn_steering(&record.cutex_session_id, status.runtime_generation)
                });
                if let Some(features) = schema.pointer_mut("/capabilities/features").filter(|features| features.is_object()) {
                    let steer = crate::runtime::claude::projected_turn_steer(&features["turnSteer"], live);
                    if features.get("turnSteer").is_some() || live.is_some() {
                        features["turnSteer"] = json!(steer);
                    }
                }
                schema
            })
        });
    // Images use the current runtime's steer capability, not just its installed version.
    if let Some(features) = schema.as_mut()
        .and_then(|schema| schema.pointer_mut("/capabilities/features"))
        .filter(|features| features.is_object()) {
        let connected = runtime_status.as_ref().is_some_and(|status| status.connected);
        let can_steer = connected && record.dsh_session.is_none()
            && if record.claude_session.is_some() {
                runtime_status.as_ref().and_then(|status| {
                    crate::runtime::claude::live_same_turn_steering(
                        &record.cutex_session_id, status.runtime_generation,
                    )
                }) == Some(true)
            } else { features.get("turnSteer").and_then(Value::as_bool) == Some(true) };
        super::user_input::image_steering::project_capability(features,
            record.claude_session.is_some(), can_steer,);
        // DSH / Kimi fork / revert run the pinned runtime's session-ops.mjs (r265);
        // a session pinned to an older DSH runtime cannot offer them.
        if let Some(dsh) = &record.dsh_session {
            let ops = !dsh.spike && dsh.adapter.with_file_name("session-ops.mjs").is_file();
            for feature in ["threadFork", "threadRevert"] {
                features[feature] = json!(ops && features[feature] == true);
            }
        }
    }
    let effective_next_launch = effective_next_launch_with(record, context);
    let launched_profile = record
        .app_server_runtime
        .as_ref()
        .and_then(|binding| binding.current_launched_profile());
    let launch_profile_source = record.app_server_runtime.as_ref().and_then(|binding| {
        binding.launched_profile.as_ref().map(|_| {
            binding
                .launch_profile_source
                .as_ref()
                .map(|source| source.as_str())
                .unwrap_or(LaunchProfileSource::Unknown.as_str())
        })
    });
    let (agent_pause,pause_reasons,pause_reasons_available)=context.pause_view(&record.cutex_session_id);
    let work = foreground_work(record, runtime_status.as_ref(), || agent_pause.clone());
    let paused_at_tool = app_server_connected && paused_at_tool_boundary(
        &agent_pause,
        runtime_status.as_ref().and_then(|status| status.active_turn_id.as_deref()),
    );
    let mut value = json!({
        "contractVersion": 2,
        "cutexSessionId": record.cutex_session_id,
        "revision": record.durable_revision(),
        "lifecycle": record.archive_state.label(),
        "retiredAt": record.retired_at,
        "hostId": record.host_id,
        "displayName": crate::session::metadata::cutex_session_presented_name(record),
        "threadName": record.thread_name,
        "cwd": record.cwd,
        "profile": record.profile,
        "configuredProfile": record.profile,
        "effectiveNextLaunch": effective_next_launch,
        "launchedProfile": launched_profile,
        "launchProfileSource": launch_profile_source,
        "groups": normalized_groups(&record.agent_groups),
        "registrationClass": registration_class_value(record)?,
        "visible": visible,
        "agentPause": agent_pause,
        "native": {
            "threadId": record.app_server_thread_id(),
            "schema": schema,
        },
        "runtime": {
            "backend": backend,
            "status": runtime_state,
            "appServerConnected": app_server_connected,
            "runtimeGeneration": record.runtime_generation,
            "runtimeAgentId": record.current_runtime_agent_id,
            "activeTurnId": runtime_status.as_ref().and_then(|status| status.active_turn_id.clone()),
            "activeTurnObservedAt": runtime_status.as_ref().and_then(|status| status.active_turn_observed_at.clone()),
            "threadStatus": runtime_status.as_ref().and_then(|status| status.thread_status.clone()),
            "threadStatusObservedAt": runtime_status.as_ref().and_then(|status| status.thread_status_observed_at.clone()),
            "threadSettings": runtime_status.as_ref().and_then(|status| status.thread_settings.clone()),
            "threadSettingsSource": runtime_status.as_ref().and_then(|status| status.thread_settings_source.clone()),
            "threadSettingsComplete": runtime_status.as_ref().is_some_and(|status| status.thread_settings_complete),
            "threadSettingsObservedAt": runtime_status.as_ref().and_then(|status| status.thread_settings_observed_at.clone()),
            "runtimeWorkspaceRoots": runtime_status.as_ref().and_then(|status| status.runtime_workspace_roots.clone()),
            "instructionSources": runtime_status.as_ref().and_then(|status| status.instruction_sources.clone()),
            "resumeSnapshotObservedAt": runtime_status.as_ref().and_then(|status| status.resume_snapshot_observed_at.clone()),
            "requiresVisibleTerminal": record.runtime_backend == CutexSessionRuntimeBackend::HostForeground,
            "tuiAttached": tui_is_known_attached(record, app_server_connected),
            "lastEventAt": runtime_status.as_ref().and_then(|status| status.last_event_at.clone()),
            "lastError": if expected_stop { None } else { runtime_status.as_ref().and_then(|status| status.last_error.clone()) },
            "pendingServerRequests": context.pending_server_requests(&record.cutex_session_id, record.runtime_generation),
        },
        "memoryInjection": record.memory_injection,
        "autoOnlineOnBoot": record.effective_auto_online_on_boot(),
        "runtimeDefaults": runtime_defaults_resource(record),
        "activity": activity_resource(activity),
        "management": management,
        "createdAt": record.created_at,
        "updatedAt": record.updated_at,
    });
    value["runtime"]["effectiveModel"] = json!(runtime_status.as_ref().and_then(|status| {
        if status.cutex_session_id != record.cutex_session_id { return None; }
        status.image_model_for_occurrence(record.app_server_thread_id()?, record.runtime_generation)
    }));
    value["runtime"]["modelCatalog"] = runtime_status.as_ref()
        .and_then(|status| context.model_catalog(record, status)).unwrap_or(Value::Null);
    if record.runtime_backend == CutexSessionRuntimeBackend::Host && record.reasoning_resolution.is_some() {
        if let Some(settings) = runtime_status.as_ref().filter(|status| status.connected)
            .and_then(|status| status.thread_settings.as_ref())
        {
            apply_live_native_reasoning(&mut value["runtimeDefaults"]["reasoningResolution"], settings);
        }
    }
    value["runtime"]["connectionReason"] = json!(connection_reason);
    value["runtime"]["claudeDiagnostics"] = json!(runtime_status.as_ref().filter(|status| status.connected)
        .and_then(|status| status.claude_diagnostics.as_ref()));
    let work_summary = bound_observer(record, runtime_status.as_ref()).and_then(|s| s.background_work.as_ref());
    value["runtime"]["backgroundWork"] = json!(work_summary.filter(|w| w.running
        || inventory.as_ref().is_none_or(|i| i["activeTasks"].is_u64())));
    if let Some(inventory) = inventory {
        value["runtime"]["backgroundInventory"] = inventory;
    }
    value["workState"] = json!(work);
    value["runtime"]["workState"] = json!(work);
    value["runtime"]["turnState"] = json!(match work {
        WorkState::Generating | WorkState::ToolExecuting => "running",
        WorkState::Held | WorkState::Idle => "idle",
        WorkState::Unknown => "unknown",
    });
    // Presentation metadata (Management `cutex/session/metadata/update`).
    // `displayName` above already prefers `displayNameOverride`.
    let presentation = value.as_object_mut().expect("session resource object");
    presentation.insert(
        "formalAgentName".to_string(),
        json!(record.formal_agent_name),
    );
    if record.formal_agent_name.as_deref().is_some_and(crate::profiles::identity::has_profile_name) {
        presentation.insert("nameIsProfile".to_string(), json!(true));
    }
    presentation.insert(
        "displayNameOverride".to_string(),
        json!(record.display_name_override),
    );
    presentation.insert("note".to_string(), json!(record.note));
    presentation.insert("avatar".to_string(), json!(record.avatar));
    if let Some(picture) = crate::session::model::session_avatar_picture(record) {
        presentation.insert("avatarPicture".to_string(), picture);
    }
    presentation.insert("avatarMode".to_string(), json!(record.avatar_mode));
    presentation.insert("createdBy".to_string(), json!(record.created_by));
    presentation.insert("badge".to_string(), json!(record.badge));
    insert_claude_account(presentation, record);
    insert_claude_runtime(&mut value, record, context);
    value["runtime"]["pausedAtTool"] = Value::Bool(paused_at_tool);
    if matches!(connection_reason, Some("session_offline" | "runtime_disconnected")) && record.is_active() {
        if let Some(code) = super::input_ledger_wake::owner_queue_error_code(record) {
            value["runtime"]["ownerQueueReconnectError"] = json!(code);
        }
    }
    super::acp_approval_api::insert(&mut value, record);
    context.archive.annotate(&mut value, record);
    annotate_agent_activity(&mut value,activity);
    if let Some(observed) = bound_observer(record, runtime_status.as_ref())
        .filter(|s| s.observed_foreground_turn() && (work.busy()
            || (work == WorkState::Unknown && s.short_work_gap())))
    {
        // Keep the same timestamp through brief inter-item gaps. A prior turn
        // in the activity journal must not lend its timestamp to a new one.
        value["busySince"] = json!(observed.active_turn_observed_at);
    }
    annotate_continuation_capabilities(&mut value);
    value["pauseReasons"]=pause_reasons;
    value["pauseReasonsAvailable"]=json!(pause_reasons_available);
    value["autoRetry"] = serde_json::to_value(context.auto_retry(record,
        runtime_status.as_ref().and_then(|s| s.active_turn_id.as_deref()),
        ),)?;
    let fingerprint_base = session_fingerprint_base(&value)?;
    Ok(PreparedSessionProjection {
        value,
        fingerprint_base,
    })
}

fn effective_next_launch_with(record: &CutexSessionRecord, context: &ProjectionContext) -> Value {
    if let Some(session) = &record.claude_session {
        return json!({"profile":Value::Null,"source":"claude_subscription","model":session.model});
    }
    if let Some(profile) = record
        .profile
        .as_deref()
        .map(str::trim)
        .filter(|profile| !profile.is_empty())
    {
        return json!({ "profile": profile, "source": "session_configured" });
    }
    if let Some(profile) = context.global_default_profile() {
        return json!({ "profile": profile, "source": "global_default" });
    }
    json!({ "profile": Value::Null, "source": "unavailable" })
}

fn ensure_focus_timestamp(focus: &mut FocusState) {
    if focus.updated_at.is_none() {
        focus.updated_at = Some(Utc::now().to_rfc3339());
    }
}

/// Owner-listing visibility. Since `im-exposure-retired` every persistent
/// (managed agent) session is visible: the legacy IM exposure flag
/// (`exposed_to_backend`, `agent_create` `expose_to_im`) no longer hides an
/// agent from the owner. Local-only sessions (old CLI-tracked / unmanaged
/// sessions, many of them) keep the old rule: visible only when exposed or
/// visible in the IM registry.
pub(super) fn session_is_visible(registry: &ImRegistry, record: &CutexSessionRecord) -> bool {
    record.registration_class == AgentRegistrationClass::Persistent
        || record.exposed_to_backend
        || registry.sessions.values().any(|entry| {
            entry.visible
                && (entry.session_id == record.cutex_session_id
                    || record.codex_session_id.as_deref() == Some(entry.session_id.as_str()))
        })
}

pub(super) fn is_durable_management_session(record: &CutexSessionRecord) -> bool {
    matches!(
        record.registration_class,
        AgentRegistrationClass::Persistent | AgentRegistrationClass::LocalOnly
    )
}

fn normalized_groups(groups: &[String]) -> Vec<String> {
    let mut groups = groups
        .iter()
        .map(|group| group.trim())
        .filter(|group| !group.is_empty())
        .map(str::to_string)
        .collect::<Vec<_>>();
    groups.sort();
    groups.dedup();
    groups
}

fn runtime_backend_name(backend: CutexSessionRuntimeBackend) -> &'static str {
    match backend {
        CutexSessionRuntimeBackend::Host => "host",
        CutexSessionRuntimeBackend::HostForeground => "host_foreground",
        CutexSessionRuntimeBackend::Docker => "docker",
        CutexSessionRuntimeBackend::CuteAlden => "cute_alden",
        CutexSessionRuntimeBackend::ClaudeSubscription => "claude_subscription",
        CutexSessionRuntimeBackend::Future => "future",
        CutexSessionRuntimeBackend::Dsh => "dsh",
        CutexSessionRuntimeBackend::Kimi => "kimi",
        CutexSessionRuntimeBackend::Antigravity => "antigravity",
    }
}

fn registration_class_value(record: &CutexSessionRecord) -> anyhow::Result<Value> {
    match record.registration_class {
        AgentRegistrationClass::Persistent => Ok(json!("persistent")),
        AgentRegistrationClass::LocalOnly => Ok(json!("local_only")),
        AgentRegistrationClass::Ephemeral => {
            anyhow::bail!("ephemeral agents are not durable management v2 sessions")
        }
    }
}

pub(super) fn projection_repository(root: &Path) -> anyhow::Result<super::session_row_store::Repository<SessionProjectionEntry>> {
    super::session_row_store::Repository::open(root, "session-projection", SESSION_PROJECTION_FILE, |entry| {
        anyhow::ensure!(entry.revision > 0 && entry.revision <= super::model::MAX_SAFE_SEQUENCE,
            "invalid session projection revision");
        anyhow::ensure!(entry.focus.revision > 0 && entry.focus.revision <= super::model::MAX_SAFE_SEQUENCE,
            "invalid session focus revision");
        Ok(())
    })
}

fn with_projection_entry_at<T>(root: &Path, id: &str,
    action: impl FnOnce(&mut SessionProjectionEntry) -> anyhow::Result<T>) -> anyhow::Result<T> {
    projection_repository(root)?.update(id, |deleted, row| {
        anyhow::ensure!(!deleted,"deleted session projection");
        action(row.get_or_insert_with(Default::default))
    })
}

fn with_projection_entry<T>(id: &str,
    action: impl FnOnce(&mut SessionProjectionEntry) -> anyhow::Result<T>) -> anyhow::Result<T> {
    with_projection_entry_at(&runtime_dir()?.join("management-v2"), id, action)
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    use std::path::{Path, PathBuf};
    use std::sync::MutexGuard;

    use uuid::Uuid;

    use super::*;

    #[test]
    fn projection_listing_reads_warm_batches_during_writer_reservation() {
        let root = std::env::temp_dir().join(format!("listing-{}", Uuid::new_v4()));
        let repo = projection_repository(&root).unwrap();
        let rows = |size| {
            let mut rows = vec![ListingRow::Ready(Value::Null)];
            rows.extend((0..size).map(|n| ListingRow::Active(format!("id-{n}"), PreparedSessionProjection {
                value: json!({"n":n}), fingerprint_base: [n as u8; 32],
            })));
            rows.insert(67.min(rows.len()), ListingRow::Ready(json!({"archived":true})));
            rows
        };
        let expected = finish_listing_with(&repo, rows(200)).unwrap();
        assert_eq!(expected[0], Value::Null);
        assert_eq!(expected[67]["archived"], true);
        assert_eq!(expected[201]["n"], 199);
        let peer = rusqlite::Connection::open(root.join("session-projection.sqlite3")).unwrap();
        peer.execute_batch("BEGIN IMMEDIATE").unwrap();
        for (size, statements) in [(1, 1), (100, 1), (200, 2)] {
            let (warm, counts) = crate::store::metrics::measure(|| {
                finish_listing_with(&repo, rows(size)).unwrap()
            });
            if size == 200 { assert_eq!(warm, expected); }
            assert_eq!(counts.rows_visited, size as u64);
            assert_eq!(counts.sql_statements, statements);
            assert_eq!(counts.bytes_written, 0);
        }
        peer.execute_batch("ROLLBACK").unwrap();
        drop(peer);
        drop(repo);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn projection_listing_initializes_legacy_focus_and_respects_revision_limit() {
        let root = std::env::temp_dir().join(format!("listing-{}", Uuid::new_v4()));
        let repo = projection_repository(&root).unwrap();
        repo.update("a", |_, row| {
            *row = Some(SessionProjectionEntry {
                revision: crate::management::v2::model::MAX_SAFE_SEQUENCE,
                ..Default::default()
            });
            Ok(())
        }).unwrap();
        let list = |n| finish_listing_with(&repo, vec![ListingRow::Active(
            "a".into(), PreparedSessionProjection { value: json!({}), fingerprint_base: [n; 32] },
        )]);
        let initial = list(1).unwrap();
        let current = repo.get("a").unwrap().unwrap();
        assert!(current.focus.updated_at.is_some());
        assert_eq!(list(1).unwrap(), initial);
        assert!(list(2).is_err());
        assert_eq!(repo.get("a").unwrap().unwrap(), current);
        drop(repo);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn projection_listing_rechecks_focus_and_deletion_on_a_changed_row() {
        let root = std::env::temp_dir().join(format!("listing-{}", Uuid::new_v4()));
        let repo = projection_repository(&root).unwrap();
        let prepared = |n| PreparedSessionProjection { value: json!({}), fingerprint_base: [n; 32] };
        finish_listing_with(&repo, vec![ListingRow::Active("a".into(), prepared(1))]).unwrap();
        let prior = repo.get("a").unwrap();
        let peer = projection_repository(&root).unwrap();
        peer.update("a", |_, row| {
            let focus = &mut row.as_mut().unwrap().focus;
            focus.owner = "mobile".into();
            focus.revision += 1;
            Ok(())
        }).unwrap();
        let value = finish_active(&repo, "a", prepared(2), prior).unwrap();
        assert_eq!(value["focus"]["owner"], "mobile");
        assert_eq!(value["focus"]["revision"], 2);
        assert_eq!(repo.get("a").unwrap().unwrap().revision, 2);
        let prior = repo.get("a").unwrap();
        peer.forget("a").unwrap();
        assert!(finish_active(&repo, "a", prepared(3), prior).is_err());
        assert!(finish_listing_with(&repo, vec![ListingRow::Active("a".into(), prepared(2))]).is_err());
        assert!(repo.get("a").unwrap().is_none());
        drop(peer);
        drop(repo);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn b31_unknown_gaps_keep_one_attention_turn_without_claiming_idle() {
        use std::sync::{Arc, Mutex};
        use crate::app_server::manager::observe_test_notification;
        thread_local! {
            static SNAPSHOT: std::cell::RefCell<Option<AppServerManagedRuntimeStatus>> =
                const { std::cell::RefCell::new(None) };
        }
        let _home = IsolatedTestHome::new("cutex-b31-continuity").unwrap();
        let (mut record, mut s) = online_submit_fixture();
        record.registration_class = AgentRegistrationClass::Persistent;
        record.host_id = crate::platform::host::current_host_name();
        record.exposed_to_backend = true;
        let mut store = crate::session::store::load_cutex_session_store().unwrap();
        store.sessions.insert(record.cutex_session_id.clone(), record.clone());
        crate::session::store::save_cutex_session_store(&store).unwrap();
        s.active_turn_id = None;
        let status = Arc::new(Mutex::new(s));
        let row = || {
            SNAPSHOT.with(|v| *v.borrow_mut() = Some(status.lock().unwrap().clone()));
            let rows = summary_inputs(&ImRegistry::default(), |_| Ok(SNAPSHOT.with(|v| v.borrow().clone()))).unwrap();
            let input = rows.iter().find(|v| v["cutexSessionId"] == record.cutex_session_id).unwrap();
            super::super::summary::agent_row(input, None, &[], None).unwrap()
        };
        let mut attention = vec![];
        for (method, mut params, expected, legacy) in [
            ("turn/started", json!({"turn":{"id":"t"}}), "unknown", "working"),
            ("item/reasoning/textDelta", json!({"delta":"x"}), "generating", "working"),
            ("item/completed", json!({"item":{"type":"reasoning","id":"r"}}), "unknown", "working"),
            ("thread/status/changed", json!({"status":{"type":"active"}}), "unknown", "working"),
            ("item/started", json!({"item":{"type":"commandExecution","id":"c","processId":"p"}}), "toolExecuting", "working"),
            ("item/completed", json!({"item":{"type":"commandExecution","id":"c"}}), "unknown", "working"),
            ("turn/completed", json!({"turn":{"id":"t","status":"completed"}}), "idle", "idle"),
        ] {
            params["threadId"] = json!("online-submit-thread");
            params["turnId"] = json!("t");
            observe_test_notification(&status, method, params);
            let projected = row();
            assert_eq!(projected["workState"], expected, "{method}");
            assert_eq!(projected["status"], legacy, "{method}");
            attention.push(projected["attentionRunning"].clone());
        }
        assert_eq!(attention[0]["turnId"], "t");
        assert!(attention[..6].iter().all(|entry| entry == &attention[0]));
        assert!(attention[6].is_null());

        // Real Claude commands have neither a process ID nor output deltas.
        // Only legacy summary.status may bridge this gap.
        let notify = |method, mut params: Value| {
            params["threadId"] = json!("online-submit-thread");
            params["turnId"] = json!("next");
            observe_test_notification(&status, method, params);
        };
        notify("turn/started", json!({"turn":{"id":"next"}}));
        for item in [
            json!({"id":"bash","type":"commandExecution","status":"inProgress","processId":null}),
            json!({"id":"search","type":"webSearch","query":"q"}),
        ] {
            notify("item/started", json!({"item":item}));
            let projected = row();
            assert_eq!(projected["workState"], "unknown");
            assert_eq!(projected["status"], "working");
            assert!(!status.lock().unwrap().short_work_gap());
            let snapshot = status.lock().unwrap().clone();
            status.lock().unwrap().connected = false;
            assert_ne!(row()["status"], "working");
            *status.lock().unwrap() = snapshot.clone();
            status.lock().unwrap().runtime_generation += 1;
            assert_ne!(row()["status"], "working");
            *status.lock().unwrap() = snapshot;
            notify("item/completed", json!({"item":item}));
            let projected = row();
            assert_eq!(projected["workState"], "unknown");
            assert_eq!(projected["status"], "working");
            assert!(!status.lock().unwrap().short_work_gap());
        }
        for name in ["AskUserQuestion", "Agent", "Task"] {
            let item = json!({"id":name,"type":"dynamicToolCall","namespace":"claude",
                "tool":name,"status":"inProgress"});
            for method in ["item/started", "item/completed"] {
                notify(method, json!({"item":item}));
                let projected = row();
                assert_eq!(projected["workState"], "unknown");
                assert_eq!(projected["status"], if name == "AskUserQuestion" { "unknown" } else { "working" });
            }
        }
        notify("item/started", json!({"item":{"id":"open","type":"commandExecution",
            "status":"inProgress","processId":null}}));
        assert_eq!(row()["status"], "working");
        notify("turn/completed", json!({"turn":{"id":"next","status":"completed"}}));
        assert_eq!(row()["status"], "idle");
        assert!(row()["attentionRunning"].is_null());
        assert!(!status.lock().unwrap().legacy_working_gap());
    }

    #[test]
    fn b31_unknown_activity_is_not_idle_with_prior_conversation() {
        let activity = SessionActivityState {
            runtime_generation: Some(7),
            last_turn_started_at: Some("2026-12-27T00:00:00Z".into()),
            last_conversation_at: Some("2026-12-27T00:00:00Z".into()),
            ..Default::default()
        };
        let mut value = json!({"workState":"unknown","runtime":{
            "status":"online","runtimeGeneration":7,"activeTurnId":"stale"}});
        annotate_agent_activity(&mut value, Some(&activity));
        assert_eq!(value["activityStatus"], "unknown");
        assert!(value["busySince"].is_null());
    }

    #[test]
    fn short_gap_preserves_busy_since_only_on_its_own_live_binding() {
        use crate::app_server::manager::observe_test_notification;
        let _home = crate::config::paths::test_home_env_lock();
        let (record, mut s) = online_submit_fixture();
        s.active_turn_id = None;
        let status = std::sync::Arc::new(std::sync::Mutex::new(s));
        let context = ProjectionContext::default();
        let project = |s| prepare_session_projection(&record, true, Some(s), None, &json!({}), &context)
            .unwrap().value;
        let notify = |method, mut params: Value| {
            params["threadId"] = json!("online-submit-thread");
            params["turnId"] = json!("t");
            observe_test_notification(&status, method, params);
        };
        notify("turn/started", json!({"turn":{"id":"t"}}));
        let snapshot = || status.lock().unwrap().clone();
        assert!(project(snapshot())["busySince"].is_null());
        notify("item/agentMessage/delta", json!({"delta":"x"}));
        let busy = project(snapshot());
        assert!(busy["busySince"].is_string());
        assert_eq!(busy["activityStatus"], "busy");
        notify("item/completed", json!({"item":{"type":"agentMessage","id":"i"}}));
        let gap = project(snapshot());
        assert_eq!(gap["activityStatus"], "unknown");
        assert_eq!(gap["workState"], "unknown");
        assert_eq!(gap["busySince"], busy["busySince"]);
        let mut disconnected = snapshot();
        disconnected.connected = false;
        let mut stale = snapshot();
        stale.runtime_generation += 1;
        let mut other_thread = snapshot();
        other_thread.thread_id = "child".into();
        for unbound in [disconnected, stale, other_thread] {
            assert!(bound_observer(&record, Some(&unbound)).is_none());
            let projected = project(unbound);
            assert!(projected["busySince"].is_null());
            assert_eq!(projected["workState"], "unknown");
        }
        notify("turn/completed", json!({"turn":{"id":"t","status":"completed"}}));
        assert!(project(snapshot())["busySince"].is_null());
    }

    #[test]
    fn b3_inventory_unread_and_disconnected_are_not_zero_work_proofs() {
        let _home = crate::config::paths::test_home_env_lock();
        let (mut record, mut status) = online_submit_fixture();
        record.runtime_backend = CutexSessionRuntimeBackend::ClaudeSubscription;
        status.background_work = Some(Default::default());
        let context = ProjectionContext::default();
        let project = |s| prepare_session_projection(&record, true, Some(s), None, &json!({}), &context)
            .unwrap().value["runtime"]["backgroundInventory"].clone();
        assert_eq!(project(status.clone())["state"], "unread");
        assert!(project(status.clone())["activeTasks"].is_null());
        status.connected = false;
        assert_eq!(project(status.clone())["state"], "disconnected");
        status.connected = true;
        status.runtime_generation += 1;
        assert_eq!(project(status)["state"], "stale");
    }

    #[test]
    fn foreground_projection_never_accepts_stale_identity_or_persisted_pause_alone() {
        let _home = crate::config::paths::test_home_env_lock();
        let (record, mut status) = online_submit_fixture();
        let context = ProjectionContext::default();
        let pause = json!({"phase":"paused","at":"toolBoundary","toolGate":true,
            "held":[{"turnId":"busy-turn","callId":"waiting"}]});
        context.pause_views.set(Some([(record.cutex_session_id.clone(), (pause, json!([])))].into())).unwrap();
        status.thread_status = Some(json!({"type":"active"}));
        let project = |s| prepare_session_projection(&record, true, Some(s), None, &json!({}), &context)
            .unwrap().value;
        let resource = project(status.clone());
        assert_eq!(resource["runtime"]["turnState"], "unknown");
        assert_eq!(resource["runtime"]["workState"], "unknown");
        assert_eq!(resource["workState"], "unknown");
        status.runtime_generation += 1;
        assert_eq!(project(status)["workState"], "unknown");
    }

    #[test]
    fn owner_queue_reconnect_requires_a_successful_same_occurrence_observation() {
        let _home = crate::config::paths::test_home_env_lock();
        use super::super::input_ledger_wake::owner_queue_disconnected as candidate;
        let (mut record, mut status) = online_submit_fixture();
        record.cutex_session_id = format!("cutex.reconnect-{}", Uuid::new_v4());
        status.cutex_session_id = record.cutex_session_id.clone();
        assert!(!candidate(&record, Ok(Some(status.clone()))).unwrap());
        status.connected = false;
        assert!(candidate(&record, Ok(Some(status.clone()))).unwrap());
        assert!(candidate(&record, Ok(None)).unwrap());
        assert!(candidate(&record, Err(anyhow::anyhow!("observer unavailable"))).is_err(),
            "a failed observation is not proof of disconnection");
        for field in ["generation", "thread", "session"] {
            let mut wrong = status.clone();
            match field {
                "generation" => wrong.runtime_generation += 1,
                "thread" => wrong.thread_id.push('x'),
                _ => wrong.cutex_session_id.push('x'),
            }
            assert!(!candidate(&record, Ok(Some(wrong))).unwrap(), "{field}");
        }
    }

    #[test]
    fn owner_queue_reconnect_failure_is_scoped_to_the_disconnected_occurrence() {
        use super::super::input_ledger_wake::{OwnerQueueError, owner_queue_error};
        let _home = crate::config::paths::test_home_env_lock();
        let (mut record, mut status) = online_submit_fixture();
        record.cutex_session_id = format!("cutex.wake-error-{}", Uuid::new_v4());
        status.cutex_session_id = record.cutex_session_id.clone();
        let project = |record: &CutexSessionRecord, status| {
            prepare_session_projection(record, true, status, None, &json!({}), &ProjectionContext::default())
                .unwrap().value["runtime"]["ownerQueueReconnectError"].clone()
        };
        owner_queue_error(&record, Some(OwnerQueueError::Observation));
        assert_eq!(project(&record, None), "owner_queue_observation_unavailable");
        owner_queue_error(&record, Some(OwnerQueueError::Reconnect));
        assert!(project(&record, Some(status.clone())).is_null());
        status.connected = false;
        assert_eq!(project(&record, Some(status.clone())), "owner_queue_reconnect_failed");
        status.thread_id.push('x');
        assert!(project(&record, Some(status)).is_null());
        let mut newer = record.clone();
        newer.runtime_generation += 1;
        assert!(project(&newer, None).is_null());
        owner_queue_error(&record, None);
        assert!(project(&record, None).is_null());
        owner_queue_error(&record, Some(OwnerQueueError::Reconnect));
        let stop = crate::session::runtime_stop::RequestedStop::begin(&record.cutex_session_id, 7).unwrap();
        assert!(project(&record, None).is_null());
        stop.finish(true).unwrap();
        assert!(project(&record, None).is_null());
        let path = crate::session::runtime_stop::path(&record.cutex_session_id, 7).unwrap();
        std::fs::write(path, b"invalid stop receipt").unwrap();
        assert!(super::super::input_ledger_wake::owner_queue_disconnected(&record, Ok(None)).is_err());
        owner_queue_error(&record, None);
    }

    #[test]
    fn owner_queue_reconnect_never_overrides_a_requested_runtime_stop() {
        let _home = crate::config::paths::test_home_env_lock();
        use super::super::input_ledger_wake::owner_queue_disconnected as candidate;
        let (mut record, _) = online_submit_fixture();
        record.cutex_session_id = format!("cutex.stop-wake-{}", Uuid::new_v4());
        let stop = crate::session::runtime_stop::RequestedStop::begin(&record.cutex_session_id, 7).unwrap();
        let closing = candidate(&record, Ok(None)).unwrap();
        stop.finish(true).unwrap();
        assert!(!closing, "a closing session was selected for reconnect");
        assert!(!candidate(&record, Ok(None)).unwrap(), "a stopped session was selected for reconnect");
        record.runtime_generation += 1;
        assert!(candidate(&record, Ok(None)).unwrap());
    }

    #[test]
    fn paused_at_tool_requires_a_held_call_of_the_current_turn() {
        let _home = crate::config::paths::test_home_env_lock();
        let (record, status) = online_submit_fixture();
        for (phase, held, connected, expected) in [
            ("paused", "busy-turn", true, true),
            ("paused", "older-turn", true, false),
            ("pausing", "busy-turn", true, false),
            ("paused", "busy-turn", false, false),
        ] {
            let context = ProjectionContext::default();
            let pause = json!({"phase": phase, "held": [{"turnId": held}]});
            context.pause_views.set(Some([(record.cutex_session_id.clone(), (pause, json!([])))].into())).unwrap();
            let mut snapshot = status.clone();
            snapshot.connected = connected;
            let resource = prepare_session_projection(&record, true, Some(snapshot), None, &json!({}), &context)
                .unwrap().value;
            assert_eq!(resource["runtime"]["pausedAtTool"], expected);
            if connected {
                assert_eq!(resource["runtime"]["activeTurnId"], "busy-turn");
            }
        }
    }

    #[test]
    fn raw_interrupt_hold_requires_owner_and_the_exact_active_target() {
        const NAME: &str = "management::v2::session::tests::raw_interrupt_hold_requires_owner_and_the_exact_active_target";
        if crate::test_support::test_runs_in_private_home(NAME) { return; }
        use crate::asks::control::{hold_queue_for_owner_interrupt, stop_held, undo_owner_interrupt_hold};
        use crate::management::users::{Principal, authenticated_owner_request, set_current_principal};
        let (record, status) = online_submit_fixture();
        let id = &record.cutex_session_id;
        let thread = status.thread_id.as_str();
        assert!(hold_queue_for_owner_interrupt(id, Some(&status), Some(thread), Some("busy-turn")).unwrap().is_none());
        let _owner = authenticated_owner_request(true);
        set_current_principal(Some(Principal::User { id: "shared".into(), name: "Shared".into(), grant: Default::default() }));
        assert!(hold_queue_for_owner_interrupt(id, Some(&status), Some(thread), Some("busy-turn")).unwrap().is_none());
        set_current_principal(None);
        assert!(hold_queue_for_owner_interrupt(id, Some(&status), Some("side-thread"), Some("busy-turn")).unwrap().is_none());
        assert!(hold_queue_for_owner_interrupt(id, Some(&status), Some(thread), Some("older-turn")).unwrap().is_none());
        let store = crate::asks::store::AskStore::open_default().unwrap();
        let now = chrono::Utc::now();
        let ask_id = store.with_state(|state| {
            use crate::asks::{model::{AttemptRecord, ExecutionState}, store::tests::new_ask};
            let mut request = new_ask("raw-stop-actor", "running work");
            request.target_cutex_session_id = id.to_owned();
            let ask_id = state.create_ask(request, now).unwrap().0.ask_id;
            let mut attempt = AttemptRecord::submitting(1, "input".into(), 7, now.to_rfc3339());
            attempt.turn_id = Some("busy-turn".into());
            state.update_ask(&ask_id, now, |ask| {
                ask.execution = ExecutionState::Running;
                ask.attempts.push(attempt);
            });
            ask_id
        }).unwrap();
        let hold = hold_queue_for_owner_interrupt(id, Some(&status), Some(thread), Some("busy-turn")).unwrap().unwrap();
        store.inspect(|state| {
            assert!(stop_held(state, id) && !state.pauses[id].stop_answer_authorized);
            assert_eq!(state.asks[&ask_id].terminal_cause.as_ref().unwrap().actor,
                crate::asks::terminal_notices::Actor::Owner);
        }).unwrap();
        undo_owner_interrupt_hold(id, hold).unwrap();
        assert!(store.inspect(|state| !stop_held(state, id) && state.asks[&ask_id].terminal_cause.is_none()).unwrap());
    }

    fn online_submit_fixture() -> (CutexSessionRecord, AppServerManagedRuntimeStatus) {
        let mut record = CutexSessionRecord::from_codex_session_id("online-submit-thread").unwrap();
        record.runtime_generation = 7;
        record.host_id = "online-submit-host".into();
        record.registration_class = AgentRegistrationClass::LocalOnly;
        let status = AppServerManagedRuntimeStatus {
            claude_diagnostics: None,
            background_work: Default::default(),
            cutex_session_id: record.cutex_session_id.clone(), thread_id: "online-submit-thread".into(),
            runtime_generation: 7, connected: true, active_turn_id: Some("busy-turn".into()),
            active_turn_observed_at: None, thread_status: None, thread_status_observed_at: None,
            thread_settings: None, thread_settings_source: None, thread_settings_complete: false,
            thread_settings_observed_at: None, runtime_workspace_roots: None, instruction_sources: None,
            resume_snapshot_observed_at: None, work: Default::default(), event_method_counts: HashMap::new(),
            same_service_context_v1: false,
            initialized_user_agent: None, last_event_at: None, last_error: None,
        };
        (record, status)
    }

    #[test]
    fn b34_wrong_binding_cannot_publish_a_live_turn() {
        let _home = crate::config::paths::test_home_env_lock();
        let (record, status) = online_submit_fixture();
        let mut other_thread = status.clone();
        other_thread.thread_id = "other".into();
        let mut other_session = status.clone();
        other_session.cutex_session_id = "other".into();
        let mut other_generation = status;
        other_generation.runtime_generation += 1;
        for mut s in [other_thread, other_session, other_generation] {
            s.last_error = Some("private mismatched runtime".into());
            let value = prepare_session_projection(&record, true, Some(s), None,
                &json!({}), &ProjectionContext::default()).unwrap().value;
            assert_eq!(value["runtime"]["appServerConnected"], false);
            assert_eq!(value["runtime"]["connectionReason"], "runtime_binding_mismatch");
            assert!(value["runtime"]["activeTurnId"].is_null());
            assert!(value["runtime"]["lastError"].is_null());
            assert_eq!(value["workState"], "unknown");
            assert_eq!(value["runtime"]["turnState"], "unknown");
            assert_eq!(value["activityStatus"], "offline");
        }
    }

    #[test]
    fn b34_absent_and_disconnected_have_distinct_reasons_for_idle_and_turn() {
        let _home = crate::config::paths::test_home_env_lock();
        let (record, mut status) = online_submit_fixture();
        let project = |s| prepare_session_projection(&record, true, s, None,
            &json!({}), &ProjectionContext::default()).unwrap().value;
        assert_eq!(project(None)["runtime"]["connectionReason"], "session_offline");
        for active in [false,true] {
            status.active_turn_id = active.then(|| "stale".into());
            status.connected = false;
            status.last_error = active.then(|| "private disconnect detail".into());
            let value = project(Some(status.clone()));
            assert_eq!(value["runtime"]["connectionReason"], "runtime_disconnected");
            assert_eq!(value["runtime"]["status"], if active {"error"} else {"offline"});
            assert!(value["runtime"]["activeTurnId"].is_null());
            assert_eq!(value["activityStatus"], "offline");
            assert_eq!(value["workState"], "unknown");
            assert!(value["busySince"].is_null());
            let row = super::super::summary::agent_row(&value, None, &[], None).unwrap();
            assert_eq!(row["status"], "offline");
            assert_eq!(row["connectionReason"], "runtime_disconnected");
            assert!(!row.to_string().contains("private disconnect detail"));
        }
        status.connected = true;
        status.last_error = Some("request_outcome_unknown".into());
        let online = project(Some(status));
        assert_eq!(online["runtime"]["status"], "online");
        assert_eq!(online["runtime"].get("connectionReason"), Some(&Value::Null));
    }

    #[test]
    fn b34_claude_agent_and_task_cards_only_bridge_the_legacy_display() {
        use crate::app_server::manager::observe_test_notification;
        let _home = crate::config::paths::test_home_env_lock();
        for name in ["Agent","Task","AskUserQuestion"] {
            let (_,mut s) = online_submit_fixture();
            s.active_turn_id = None;
            let status = std::sync::Arc::new(std::sync::Mutex::new(s));
            let notify = |method, mut params: Value| {
                params["threadId"] = json!("online-submit-thread");
                params["turnId"] = json!("t");
                observe_test_notification(&status, method, params);
            };
            notify("turn/started", json!({"turn":{"id":"t"}}));
            let item = json!({"id":"own","type":"dynamicToolCall","tool":name,
                "namespace":"claude","status":"inProgress"});
            for method in ["item/started","item/completed"] {
                notify(method,json!({"item":item}));
                let s = status.lock().unwrap();
                assert_eq!(s.work_state(), WorkState::Unknown);
                assert_eq!(s.legacy_working_gap(), name != "AskUserQuestion", "{name} {method}");
                assert!(!s.short_work_gap());
            }
            if name != "AskUserQuestion" {
                notify("item/started", json!({"item":item}));
                let mut disconnected = status.lock().unwrap().clone();
                disconnected.connected = false;
                assert!(!disconnected.legacy_working_gap());
                notify("claude/toolGate/changed", json!({"held":true,"waiting":[
                    {"threadId":"online-submit-thread","turnId":"t","callId":"own","tool":name}
                ]}));
                let s = status.lock().unwrap();
                assert_eq!(s.work_state(), WorkState::Held);
                assert!(!s.legacy_working_gap());
            }
        }
    }

    #[test]
    fn disconnected_projection_reports_unknown_turn_even_with_stale_running_snapshot() {
        let _home = crate::config::paths::test_home_env_lock();
        let (mut record, mut status) = online_submit_fixture();
        record.cutex_session_id = format!("cutex.disconnected-{}", Uuid::new_v4());
        status.cutex_session_id = record.cutex_session_id.clone();
        status.connected = false;
        status.thread_status = Some(json!({"type":"active"}));
        status.last_error = Some("transport lost".into());
        let value = prepare_session_projection(&record, true, Some(status), None,
            &json!({}), &ProjectionContext::default(),).unwrap().value;
        assert_eq!(value["runtime"]["turnState"], "unknown");
        assert!(value["runtime"]["activeTurnId"].is_null());
        assert!(value["runtime"]["activeTurnObservedAt"].is_null());
        assert_eq!(value["runtime"]["threadStatus"]["type"], "unknown");
        assert_eq!(value["runtime"]["appServerConnected"], false);
    }

    #[test]
    fn stopped_runtime_snapshot_clears_only_the_matching_requested_error() {
        let _home = crate::config::paths::test_home_env_lock();
        use crate::session::runtime_stop::RequestedStop;
        let (mut record, mut status) = online_submit_fixture();
        record.cutex_session_id = format!("cutex.stop-{}", uuid::Uuid::new_v4());
        status.cutex_session_id = record.cutex_session_id.clone();
        status.connected = false;
        status.last_error = Some("connection reset (os error 10054)".into());
        let project = |status| { prepare_session_projection(&record, true, Some(status), None,
            &json!({}), &ProjectionContext::default(),).unwrap().value
        };
        assert_eq!(project(status.clone())["runtime"]["status"], "error");
        assert_eq!(project(status.clone())["runtime"]["continuationWakeKinds"],
            json!(["after", "children", "command", "processExit", "file", "http"]));
        assert_eq!(project(status.clone())["runtime"]["continuationChildKinds"], json!(["delegation"]));
        let stop = RequestedStop::begin(&record.cutex_session_id, 7).unwrap();
        assert_eq!(project(status.clone())["runtime"]["status"], "closing");
        assert_eq!(project(status.clone())["runtime"]["connectionReason"], "runtime_closing");
        stop.finish(true).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let events = super::super::native_events::stop_test_events(&record.cutex_session_id);
            if !events.is_empty() {
                assert_eq!(events.len(), 1, "repeated snapshots share one pending observer");
                assert_eq!(events[0].cutex.as_ref().unwrap().method, "cutex/runtime/offline");
                break;
            }
            assert!(std::time::Instant::now() < deadline, "snapshot closing did not converge");
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let value = project(status.clone());
        assert_eq!(value["runtime"]["status"], "offline");
        assert_eq!(value["runtime"]["connectionReason"], "runtime_stopped");
        assert!(value["runtime"]["lastError"].is_null());
        status.runtime_generation = 6;
        status.connected = true;
        let value = project(status);
        assert_eq!(value["runtime"]["status"], "offline");
        assert_eq!(value["runtime"]["appServerConnected"], false);
    }

    #[test]
    fn read_routes_work_offline_without_exposing_hidden_remote_or_retired_sessions() {
        let (mut record,_)=online_submit_fixture();
        record.codex_session_id=None;record.app_server_runtime=None;record.runtime_generation=0;
        let host="online-submit-host";
        assert_eq!(read_route_snapshot(&record,true,true,host),Some(json!({"cutexSessionId":record.cutex_session_id})));
        assert!(read_route_snapshot(&record,false,true,host).is_none());
        assert!(read_route_snapshot(&record,false,false,host).is_some());
        assert!(read_route_snapshot(&record,true,false,"remote-host").is_none());
        record.archive_state=CutexSessionArchiveState::Retired;
        assert!(read_route_snapshot(&record,true,false,host).is_none());
        record.archive_state=CutexSessionArchiveState::Active;
        record.registration_class=AgentRegistrationClass::Ephemeral;
        assert!(read_route_snapshot(&record,true,false,host).is_none());
    }

    #[test]
    fn online_submit_guards_preserve_active_local_durable_and_visibility_rules() {
        let (mut record, _) = online_submit_fixture();
        let host = "online-submit-host";
        let registry = ImRegistry::default();
        record.exposed_to_backend = false;
        assert!(!session_is_visible(&registry, &record));
        assert!(!active_session_is_eligible(&record, false, true, host));
        assert!(active_session_is_eligible(&record, false, false, host));
        record.exposed_to_backend = true;
        assert!(active_session_is_eligible(&record, session_is_visible(&registry, &record), true, host));
        assert!(!active_session_is_eligible(&record, true, false, "different-host"));
        record.archive_state = CutexSessionArchiveState::Retired;
        assert!(!active_session_is_eligible(&record, true, false, host));
        record.archive_state = CutexSessionArchiveState::Active;
        record.registration_class = AgentRegistrationClass::Ephemeral;
        assert!(!active_session_is_eligible(&record, true, false, host));
        record.registration_class = AgentRegistrationClass::Persistent;
        record.exposed_to_backend = false;
        assert!(active_session_is_eligible(&record, session_is_visible(&registry, &record), true, host));
    }

    #[test]
    fn online_submit_requires_exact_connected_runtime_identity_thread_and_generation() {
        let (record, status) = online_submit_fixture();
        assert!(online_submit_snapshot(&record, Some(&status)).is_some());
        assert!(online_submit_snapshot(&record, None).is_none());
        for mutate in [
            (|s: &mut AppServerManagedRuntimeStatus| s.connected = false) as fn(&mut AppServerManagedRuntimeStatus),
            |s| s.cutex_session_id.push_str("-stale"),
            |s| s.thread_id.push_str("-stale"),
            |s| s.runtime_generation = 0,
            |s| s.runtime_generation = 8,
        ] {
            let (_, mut stale) = online_submit_fixture(); mutate(&mut stale);
            assert!(online_submit_snapshot(&record, Some(&stale)).is_none());
        }
        for generation in [0, super::super::model::MAX_SAFE_SEQUENCE + 1] {
            let (mut record, mut status) = online_submit_fixture();
            record.runtime_generation = generation; status.runtime_generation = generation;
            assert!(online_submit_snapshot(&record, Some(&status)).is_none());
        }
        for thread in [None, Some(String::new()), Some(" ".into())] {
            let (mut unbound, _) = online_submit_fixture(); unbound.codex_session_id = thread;
            assert!(online_submit_snapshot(&unbound, Some(&status)).is_none());
        }
    }

    #[test]
    fn online_submit_snapshot_contains_only_route_fields_with_resource_field_parity() {
        let (record, status) = online_submit_fixture();
        let snapshot = online_submit_snapshot(&record, Some(&status)).unwrap();
        assert_eq!(snapshot, json!({"cutexSessionId":record.cutex_session_id,
            "native":{"threadId":record.app_server_thread_id()},
            "runtime":{"appServerConnected":status.connected,"status":"online", "runtimeGeneration":record.runtime_generation}}));
        for presentation in ["activity", "management", "revision", "focus", "displayName"] {
            assert!(snapshot.get(presentation).is_none());
        }
        assert!(snapshot.pointer("/runtime/pendingServerRequests").is_none());
    }

    #[test]
    fn online_submit_uses_claude_app_server_binding_instead_of_native_history_identity() {
        let (mut record, mut status) = online_submit_fixture();
        record.runtime_backend = CutexSessionRuntimeBackend::ClaudeSubscription;
        record.claude_session = Some(serde_json::from_value(json!({
            "deployment":{"python":"fixture","adapter_source":"fixture","claude_cli":"fixture",
                "claude_home":"fixture","tui_binary":"fixture"},
            "thread_id":"claude-app-server-thread","state_dir":"fixture","model":"fixture",
            "native_session_id":"different-native-history-id"
        })).unwrap(),);
        // A manager still reporting the Codex/history binding cannot use the fast path.
        assert!(online_submit_snapshot(&record, Some(&status)).is_none());
        status.thread_id = "claude-app-server-thread".into();
        let snapshot = online_submit_snapshot(&record, Some(&status)).unwrap();
        assert_eq!(snapshot["native"]["threadId"], json!(record.app_server_thread_id()));
        assert_eq!(snapshot["runtime"]["runtimeGeneration"], record.runtime_generation);
    }


    struct IsolatedTestHome {
        root: PathBuf,
        previous_home: Option<OsString>,
        _environment_guard: MutexGuard<'static, ()>,
    }

    impl IsolatedTestHome {
        fn new(prefix: &str) -> std::io::Result<Self> {
            let environment_guard = crate::config::paths::test_home_env_lock();
            let root = std::env::temp_dir().join(format!(
                "{prefix}-{}",
                &Uuid::new_v4().simple().to_string()[..8]
            ));
            create_owner_only_test_dir(&root)?;
            let previous_home = std::env::var_os("HOME");
            unsafe {
                std::env::set_var("HOME", &root);
            }
            Ok(Self {
                root,
                previous_home,
                _environment_guard: environment_guard,
            })
        }

        fn root(&self) -> &Path {
            &self.root
        }
    }

    impl Drop for IsolatedTestHome {
        fn drop(&mut self) {
            unsafe {
                match self.previous_home.take() {
                    Some(value) => std::env::set_var("HOME", value),
                    None => std::env::remove_var("HOME"),
                }
            }
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    #[cfg(unix)]
    fn create_owner_only_test_dir(path: &Path) -> std::io::Result<()> {
        use std::os::unix::fs::DirBuilderExt;

        let mut builder = fs::DirBuilder::new();
        builder.mode(0o700).create(path)
    }

    #[cfg(not(unix))]
    fn create_owner_only_test_dir(path: &Path) -> std::io::Result<()> {
        fs::create_dir(path)
    }


    #[test]
    fn backend_names_match_frozen_contract() {
        assert_eq!(
            runtime_backend_name(CutexSessionRuntimeBackend::Host),
            "host"
        );
        assert_eq!(
            runtime_backend_name(CutexSessionRuntimeBackend::HostForeground),
            "host_foreground"
        );
        assert_eq!(
            runtime_backend_name(CutexSessionRuntimeBackend::CuteAlden),
            "cute_alden"
        );
    }

    #[test]
    fn management_identity_digests_are_computed_from_embedded_bytes() {
        use sha2::Digest;

        assert_eq!(MAX_REQUEST_BYTES, 16_777_216);
        for digest in [
            cutex_method_registry_index_sha256(),
            super::super::contract_validation::cutex_method_schema_sha256(),
            super::super::native_requests::native_request_policy_sha256(),
            super::super::native_requests::native_request_allow_rules_sha256(),
        ] {
            assert_eq!(digest.len(), 64);
        }
        assert_eq!(
            cutex_method_registry_index_sha256(),
            format!("{:x}", sha2::Sha256::digest(CUTEX_METHOD_REGISTRY_INDEX.as_bytes()))
        );
    }

    #[test]
    fn runtime_defaults_use_the_frozen_v2_field_names() {
        let mut record = CutexSessionRecord::from_codex_session_id("thread-defaults")
            .expect("durable test session");
        record.runtime_backend = CutexSessionRuntimeBackend::HostForeground;
        record.permission_defaults = Some("full-access".to_string());
        record.reasoning_defaults = Some("xhigh".to_string());
        record.agent_groups = vec!["waveline".to_string()];

        assert_eq!(
            runtime_defaults_resource(&record),
            json!({
                "memoryInjection": true,
                "autoOnlineOnBoot": false,
                "backend": "host_foreground",
                "managedCwd": null,
                "permissions": "full-access",
                "approvalPolicy": null,
                "sandboxMode": null,
                "model": null,
                "reasoningEffort": "xhigh",
                "cliArgs": [],
                "groups": ["waveline"],
            })
        );
        record.service_tier = Some("priority".to_string());
        assert_eq!(runtime_defaults_resource(&record)["serviceTier"], "priority");
    }

    #[test]
    fn session_resource_exposes_manager_observed_native_runtime_state() {
        let mut record = CutexSessionRecord::from_codex_session_id("thread-native-state")
            .expect("durable test session");
        record.cutex_session_id = "cutex-native-state".to_string();
        record.runtime_generation = 7;
        let runtime_status = AppServerManagedRuntimeStatus {
            claude_diagnostics: None,
            background_work: Default::default(),
            cutex_session_id: record.cutex_session_id.clone(),
            thread_id: "thread-native-state".to_string(),
            runtime_generation: 7,
            connected: true,
            active_turn_id: Some("turn-active".to_string()),
            active_turn_observed_at: Some("2026-07-24T00:00:03Z".to_string()),
            thread_status: Some(json!({
                "type": "active",
                "activeFlags": ["waitingOnApproval"]
            })),
            thread_status_observed_at: Some("2026-07-24T00:00:02Z".to_string()),
            thread_settings: Some(json!({
                "model": "gpt-test",
                "activePermissionProfile": { "id": ":workspace" },
                "collaborationMode": {
                    "mode": "plan",
                    "settings": {
                        "model": "",
                        "reasoning_effort": "medium",
                        "developer_instructions": null
                    }
                }
            })),
            thread_settings_source: Some("thread/settings/updated".to_string()),
            thread_settings_complete: true,
            thread_settings_observed_at: Some("2026-07-24T00:00:01Z".to_string()),
            runtime_workspace_roots: Some(json!(["/workspace", "/shared"])),
            instruction_sources: Some(json!(["/workspace/AGENTS.md"])),
            resume_snapshot_observed_at: Some("2026-07-24T00:00:00Z".to_string()),
            work: Default::default(),
            event_method_counts: HashMap::new(),
            same_service_context_v1: false,
            initialized_user_agent: Some("test-client".to_string()),
            last_event_at: Some("2026-07-24T00:00:00Z".to_string()),
            last_error: None,
        };
        let mut entry = SessionProjectionEntry::default();
        let activity = SessionActivityState {
            revision: 4,
            runtime_generation: Some(7),
            last_output_at: Some("2026-07-24T00:00:04Z".to_string()),
            last_output_completed_at: Some("2026-07-24T00:00:05Z".to_string()),
            last_turn_completed_at: Some("2026-07-24T00:00:06Z".to_string()),
            last_file_change_at: Some("2026-07-24T00:00:03Z".to_string()),
            last_output: Some(crate::observability::SafeOutputProjection {
                association: crate::observability::ObservationAssociation::session(
                    "cutex-test-session",
                )
                .with_task("assignment-1".to_string(), Some(2)),
                class: crate::observability::SafeOutputClass::FinalVisible,
                display_text: "visible result".to_string(),
                updated_at: "2026-07-24T00:00:05Z".to_string(),
                runtime_generation: 7,
            }),
            last_tool_call: Some(crate::observability::SafeToolCallProjection {
                association: crate::observability::ObservationAssociation::session(
                    "cutex-test-session",
                )
                .with_task("assignment-1".to_string(), Some(2)),
                class: crate::observability::SafeToolCallClass::Command,
                status: crate::observability::SafeToolCallStatus::Finished,
                display_text: "Command".to_string(),
                updated_at: "2026-07-24T00:00:04Z".to_string(),
                runtime_generation: 7,
            }),
            // The profile it ran on stays in the store, not the resource.
            last_turn_error: Some(super::super::activity::LastTurnError {
                turn_id: Some("turn-failed".to_string()),
                message: "unexpected status 401 Unauthorized".to_string(),
                code: "unauthorized".to_string(),
                codex_error_info: json!({"httpConnectionFailed": {"httpStatusCode": 401}}),
                at: "2026-07-24T00:00:06Z".to_string(),
                consecutive: 2,
                profile_id: Some("acct-1".to_string()),
                profile_name: Some("work".to_string()),
            }),
            ..SessionActivityState::default()
        };

        let resource = project_session_entry(
            &record,
            true,
            Some(runtime_status.clone()),
            Some(&activity),
            &json!({}),
            &mut entry,
        )
        .expect("session resource");

        assert_eq!(
            resource.pointer("/runtime/activeTurnId"),
            Some(&json!("turn-active"))
        );
        assert_eq!(
            resource.pointer("/runtime/activeTurnObservedAt"),
            Some(&json!("2026-07-24T00:00:03Z"))
        );
        assert_eq!(
            resource.pointer("/runtime/threadStatus"),
            Some(&json!({
                "type": "active",
                "activeFlags": ["waitingOnApproval"]
            }))
        );
        assert_eq!(
            resource.pointer("/runtime/threadStatusObservedAt"),
            Some(&json!("2026-07-24T00:00:02Z"))
        );
        assert_eq!(
            resource.pointer("/runtime/threadSettings"),
            Some(&json!({
                "model": "gpt-test",
                "activePermissionProfile": { "id": ":workspace" },
                "collaborationMode": {
                    "mode": "plan",
                    "settings": {
                        "model": "",
                        "reasoning_effort": "medium",
                        "developer_instructions": null
                    }
                }
            }))
        );
        assert_eq!(
            resource.pointer("/runtime/threadSettingsSource"),
            Some(&json!("thread/settings/updated"))
        );
        assert_eq!(resource["runtime"]["effectiveModel"], "gpt-test");
        assert!(resource["runtime"]["modelCatalog"].is_null());
        assert_eq!(
            resource.pointer("/runtime/threadSettingsComplete"),
            Some(&json!(true))
        );
        assert_eq!(
            resource.pointer("/runtime/threadSettingsObservedAt"),
            Some(&json!("2026-07-24T00:00:01Z"))
        );
        assert_eq!(
            resource.pointer("/runtime/runtimeWorkspaceRoots"),
            Some(&json!(["/workspace", "/shared"]))
        );
        assert_eq!(
            resource.pointer("/runtime/instructionSources"),
            Some(&json!(["/workspace/AGENTS.md"]))
        );
        assert_eq!(
            resource.pointer("/runtime/resumeSnapshotObservedAt"),
            Some(&json!("2026-07-24T00:00:00Z"))
        );
        assert_eq!(
            resource.get("activity"),
            Some(&json!({
                "revision": 4,
                "runtimeGeneration": 7,
                "lastOutputAt": "2026-07-24T00:00:04Z",
                "lastOutputCompletedAt": "2026-07-24T00:00:05Z",
                "lastTurnCompletedAt": "2026-07-24T00:00:06Z",
                "lastFileChangeAt": "2026-07-24T00:00:03Z",
                // Derived for a state written before session-conversation-activity.
                "lastTurnStartedAt": null,
                "lastConversationAt": "2026-07-24T00:00:06Z",
                "lastTurnError": {
                    "turnId": "turn-failed",
                    "message": "unexpected status 401 Unauthorized",
                    "code": "unauthorized",
                    "codexErrorInfo": {"httpConnectionFailed": {"httpStatusCode": 401}},
                    "at": "2026-07-24T00:00:06Z",
                    "consecutive": 2
                },
                "lastOutput": {
                    "cutexSessionId": "cutex-test-session",
                    "assignmentId": "assignment-1",
                    "attemptNumber": 2,
                    "class": "final_visible",
                    "displayText": "visible result",
                    "updatedAt": "2026-07-24T00:00:05Z",
                    "runtimeGeneration": 7
                },
                "lastToolCall": {
                    "cutexSessionId": "cutex-test-session",
                    "assignmentId": "assignment-1",
                    "attemptNumber": 2,
                    "class": "command",
                    "status": "finished",
                    "displayText": "Command",
                    "updatedAt": "2026-07-24T00:00:04Z",
                    "runtimeGeneration": 7
                }
            }))
        );

        let mut later_activity = activity;
        later_activity.revision = 5;
        later_activity.last_output_at = Some("2026-07-24T00:00:07Z".to_string());
        let later_resource = project_session_entry(
            &record,
            true,
            Some(runtime_status),
            Some(&later_activity),
            &json!({}),
            &mut entry,
        )
        .expect("session resource with later activity");
        assert_eq!(entry.revision, 1);
        assert_eq!(later_resource["revision"], record.durable_revision());
        assert_eq!(
            later_resource.pointer("/activity/lastOutputAt"),
            Some(&json!("2026-07-24T00:00:07Z"))
        );
    }

    #[test]
    fn session_resource_and_list_projection_expose_live_retry_and_revision_changes() {
        use super::super::model_overload_retry::{Phase,State};
        let mut record = CutexSessionRecord::from_codex_session_id("retry-thread").unwrap();
        record.cutex_session_id = "retry-session".into();
        record.runtime_generation = 7;
        let mut state = State::default();
        state.terminal("retry-session", "retry-thread", 7,
            &json!({"id":"failed","status":"failed","error":{"codexErrorInfo":"serverOverloaded"}}),
            None, Utc::now(),);
        let project = |state: State, entry: &mut SessionProjectionEntry| {
            let context = ProjectionContext::default();
            context.overload_retry.set(Some((state, Default::default()))).unwrap();
            context.pause_views.set(Some(Default::default())).unwrap();
            apply_session_projection(prepare_session_projection(&record, true, None, None, &json!({}), &context).unwrap(), entry,).unwrap()
        };
        let mut entry = SessionProjectionEntry::default();
        let resource = project(state.clone(), &mut entry);
        assert_eq!(resource["autoRetry"]["turnId"], "failed");
        assert_eq!(resource["autoRetry"]["phase"], "pending");
        assert_eq!(resource["autoRetry"]["holdsAdmission"], false);
        let revision = entry.revision;
        state.sessions.get_mut("retry-session").unwrap().plan.as_mut().unwrap().phase = Phase::Firing;
        assert_eq!(project(state.clone(), &mut entry)["autoRetry"]["phase"], "firing");
        assert!(entry.revision > revision, "retry transitions change the common session/list fingerprint");
        state.sessions.get_mut("retry-session").unwrap().plan.as_mut().unwrap().phase = Phase::Running;
        assert_eq!(project(state.clone(), &mut entry).get("autoRetry"), Some(&Value::Null));
        let p = state.sessions.get_mut("retry-session").unwrap().plan.as_mut().unwrap();
        p.phase = Phase::Pending; p.runtime_generation = 6;
        assert_eq!(project(state, &mut entry).get("autoRetry"), Some(&Value::Null));
    }

    #[test]
    fn tui_attachment_is_not_inferred_from_the_app_server_process() {
        let mut record =
            CutexSessionRecord::from_codex_session_id("thread-tui").expect("durable test session");
        record.runtime_pid = Some(std::process::id());
        assert!(!tui_is_known_attached(&record, true));

        record.runtime_backend = CutexSessionRuntimeBackend::CuteAlden;
        record.alden_pid = Some(std::process::id());
        assert!(tui_is_known_attached(&record, true));
        assert!(!tui_is_known_attached(&record, false));
    }

    #[test]
    fn legacy_known_launch_projects_unknown_source_without_relabeling() {
        let mut record = CutexSessionRecord::from_codex_session_id("thread-legacy-profile")
            .expect("durable test session");
        record.cutex_session_id = "cutex-legacy-profile".to_string();
        record.profile = Some("configured-profile".to_string());
        record.runtime_backend = CutexSessionRuntimeBackend::CuteAlden;
        record.app_server_runtime = Some(crate::session::model::CutexAppServerRuntimeBinding {
            transport: crate::session::model::CutexAppServerTransport::UnixSocket,
            endpoint: "unix:///tmp/legacy-profile.sock".to_string(),
            pid: 4242,
            runtime_dir: "/tmp/legacy-profile".to_string(),
            launched_profile: Some("legacy-profile".to_string()),
            launched_profile_id: None,
            launch_profile_source: None,
            linux_scope: false,
            auth_token_path: None,
            diagnostic_journal_path: "/tmp/legacy-profile.jsonl".to_string(),
            schema_version: "test".to_string(),
            schema_sha256: "hash".to_string(),
            started_at: "2026-08-15T00:00:00Z".to_string(),
        });
        let mut entry = SessionProjectionEntry::default();
        let resource = project_session_entry(&record, true, None, None, &json!({}), &mut entry)
            .expect("legacy projection");
        assert_eq!(resource["launchedProfile"], "legacy-profile");
        assert_eq!(resource["launchProfileSource"], "unknown");
        assert_eq!(resource["configuredProfile"], "configured-profile");
    }

    #[test]
    fn session_resource_lists_pending_server_requests_of_the_current_generation() {
        // Other tests point HOME (so the store) elsewhere while they run.
        let _home = crate::config::paths::test_home_env_lock();
        let id = format!("cutex.pending-requests-{}", uuid::Uuid::new_v4());
        let mut record = CutexSessionRecord::from_codex_session_id("thread-pending-requests")
            .expect("durable test session");
        record.cutex_session_id = id.clone();
        record.runtime_generation = 5;
        let mut entry = SessionProjectionEntry::default();
        let none = project_session_entry(&record, true, None, None, &json!({}), &mut entry).unwrap();
        assert_eq!(none["runtime"]["pendingServerRequests"], json!([]));
        crate::management::v2::server_requests::record_request(
            &id,
            5,
            json!({"id": 9, "method": "item/fileChange/requestApproval",
                   "params": {"threadId": "thread-pending-requests", "turnId": "turn-1"}}),
        )
        .unwrap();
        crate::management::v2::server_requests::record_request(
            &id,
            4,
            json!({"id": 1, "method": "item/tool/requestUserInput", "params": {}}),
        )
        .unwrap();
        let pending = project_session_entry(&record, true, None, None, &json!({}), &mut entry).unwrap();
        assert_eq!(
            pending["runtime"]["pendingServerRequests"],
            json!([{"id": 9, "method": "item/fileChange/requestApproval"}])
        );
        crate::management::v2::schema_export::assert_valid("sessions", "session", &pending);
        crate::management::v2::server_requests::clear_session(&id).unwrap();
    }

    #[test]
    fn profile_projection_distinguishes_durable_intent_global_fallback_and_unavailable_launch() {
        // IsolatedTestHome changes HOME and removes that directory on drop.
        if crate::test_support::test_runs_in_private_home(
            "management::v2::session::tests::profile_projection_distinguishes_durable_intent_global_fallback_and_unavailable_launch",
        ) {
            return;
        }
        let isolated_home = IsolatedTestHome::new("cutex-profile-projection-test")
            .expect("create isolated test HOME");
        let isolated_root = isolated_home.root().to_path_buf();
        let mut record = CutexSessionRecord::from_codex_session_id("thread-profile-projection")
            .expect("durable test session");
        record.cutex_session_id = "cutex-profile-projection".to_string();
        let mut entry = SessionProjectionEntry::default();

        crate::config::store::save_codez_config(&crate::profiles::model::CodezConfig::default())
            .expect("clear global profile default");
        record.profile = Some("configured".to_string());
        let configured = project_session_entry(&record, true, None, None, &json!({}), &mut entry)
            .expect("configured projection");
        assert_eq!(configured["profile"], "configured");
        assert_eq!(configured["configuredProfile"], "configured");
        assert_eq!(
            configured["effectiveNextLaunch"],
            json!({ "profile": "configured", "source": "session_configured" })
        );

        record.profile = None;
        let global = crate::profiles::model::CodezConfig {
            default_profile: Some("global".to_string()),
            ..Default::default()
        };
        crate::config::store::save_codez_config(&global).expect("save global profile default");
        let fallback = project_session_entry(&record, true, None, None, &json!({}), &mut entry)
            .expect("global fallback projection");
        assert_eq!(fallback["profile"], Value::Null);
        assert_eq!(
            fallback["effectiveNextLaunch"],
            json!({ "profile": "global", "source": "global_default" })
        );

        crate::config::store::save_codez_config(&crate::profiles::model::CodezConfig::default())
            .expect("clear global profile default again");
        let unavailable = project_session_entry(&record, true, None, None, &json!({}), &mut entry)
            .expect("unavailable projection");
        assert_eq!(
            unavailable["effectiveNextLaunch"],
            json!({ "profile": Value::Null, "source": "unavailable" })
        );
        assert!(
            isolated_root.join(crate::config::identity::DATA_NAME).join("config.json").is_file(),
            "fresh profile settings must stay inside the isolated HOME"
        );
        assert!(
            !isolated_root.join(crate::config::identity::LEGACY_DATA_NAME).join("config.json").exists(),
            "a fresh HOME must not gain a second configuration under the legacy root"
        );
        drop(isolated_home);
        // HOME is read after the guard is gone, so another test may already hold it; it must
        // not still be this test's home.
        assert_ne!(
            std::env::var_os("HOME").map(std::path::PathBuf::from),
            Some(isolated_root),
            "the isolated HOME guard must restore the process environment"
        );
    }

    #[test]
    fn im_exposure_flag_no_longer_hides_durable_sessions() {
        let registry = ImRegistry::default();
        let mut durable = CutexSessionRecord::from_codex_session_id("thread-unexposed")
            .expect("durable test session");
        durable.registration_class = AgentRegistrationClass::Persistent;
        durable.exposed_to_backend = false;

        assert!(session_is_visible(&registry, &durable));
        assert!(is_durable_management_session(&durable));
        // Local-only keeps the old flag rule.
        durable.registration_class = AgentRegistrationClass::LocalOnly;
        assert!(!session_is_visible(&registry, &durable));
        durable.exposed_to_backend = true;
        assert!(session_is_visible(&registry, &durable));
        durable.exposed_to_backend = false;

        durable.registration_class = AgentRegistrationClass::Ephemeral;
        assert!(!is_durable_management_session(&durable));
        assert!(!session_is_visible(&registry, &durable));
    }

    fn no_runtime_status(_id: &str) -> anyhow::Result<Option<AppServerManagedRuntimeStatus>> {
        Ok(None)
    }

    #[test]
    fn activity_warning_does_not_block_board_cache() {
        check_activity_warning(true);
    }

    #[test]
    fn activity_warning_does_not_block_revert_journal() {
        check_activity_warning(false);
    }

    fn check_activity_warning(board: bool) {
        use std::{process::Command, sync::mpsc, time::Duration};
        // Isolate process-wide warning state and stderr from parallel tests.
        const CHILD: &str = "CUTEX_ACTIVITY_WARNING_CHILD";
        if crate::config::env::var_os(CHILD).is_none() {
            let output = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", std::thread::current().name().unwrap(), "--nocapture"])
                .env_remove(crate::config::env::current_name(CHILD).as_ref())
                .env(CHILD, "1")
                .output().unwrap();
            let log = String::from_utf8_lossy(&output.stderr);
            assert!(output.status.success(), "{log}");
            assert_eq!(log.matches("warning: session activity projection is unavailable").count(), 2, "{log}");
            assert!(log.contains("unsupported session store version"), "{log}");
            assert!(log.contains("after recovery"), "{log}");
            return;
        }

        let home = IsolatedTestHome::new("activity-warning").unwrap();
        let mut record = CutexSessionRecord::from_codex_session_id("018a0000-0000-7000-8000-00000000a001").unwrap();
        record.registration_class = AgentRegistrationClass::Persistent;
        let id = record.cutex_session_id.clone();
        let mut store = crate::session::store::load_cutex_session_store().unwrap();
        store.sessions.insert(id.clone(), record);
        crate::session::store::save_cutex_session_store(&store).unwrap();
        let events = EventRepository::open(home.root().join("events"), crate::platform::host::current_host_name()).unwrap();
        let registry = ImRegistry::default();
        let root = runtime_dir().unwrap().join("management-v2");
        crate::management::client_tokens::ensure_private_dir(&root).unwrap();
        fs::write(root.join("session-activity-state.json"), br#"{"version":9,"sessions":{}}"#).unwrap();

        let (ready, started) = mpsc::channel();
        let (release, finish) = mpsc::channel();
        let blocker = std::thread::spawn(move || {
            let _stderr = std::io::stderr().lock();
            ready.send(()).unwrap();
            finish.recv_timeout(Duration::from_secs(3))
        });
        started.recv().unwrap();
        if board {
            let body = super::super::board::cold_cache_read(|| {
                session_list_resource_with_hidden(&registry, no_runtime_status, &events, true)
            }).unwrap();
            assert_eq!(body["sessions"][0]["cutexSessionId"], id);
        } else {
            let _journal = crate::files_revert::journal::try_lock(&home.root().join("file-reverts")).unwrap();
            let row = session_resource_including_hidden(&id, &registry, no_runtime_status, &events).unwrap().unwrap();
            assert_eq!(row["cutexSessionId"], id);
        }
        let _ = release.send(());
        blocker.join().unwrap().expect("activity projection waited for stderr");
        assert!(load_activity_best_effort(&id).is_none());
        assert!(activity_best_effort(Ok(None)).is_none());
        assert!(activity_best_effort(Err(anyhow::anyhow!("after recovery"))).is_none());
        assert_eq!(super::super::control_timing::snapshot()["sessionActivityLoadFailures"], 3);
        // A FIFO marker lets the child exit only after both warnings reached stderr.
        let (sent, flushed) = mpsc::channel();
        crate::platform::lock_accounting::async_report("flushed", move || {
            sent.send(()).unwrap();
            String::new()
        });
        flushed.recv_timeout(Duration::from_secs(3)).unwrap();
    }

    #[test]
    fn unexposed_persistent_agents_are_listed_but_unexposed_local_only_stay_hidden() {
        let isolated_home =
            IsolatedTestHome::new("cutex-hidden-root-test").expect("create isolated test HOME");
        let mut hidden = CutexSessionRecord::from_codex_session_id(
            "018a0000-0000-7000-8000-00000000a001"
        )
        .expect("durable test session");
        hidden.registration_class = AgentRegistrationClass::Persistent;
        hidden.exposed_to_backend = false;
        let mut shown = CutexSessionRecord::from_codex_session_id(
            "018a0000-0000-7000-8000-00000000a002"
        )
        .expect("durable test session");
        shown.registration_class = AgentRegistrationClass::Persistent;
        shown.exposed_to_backend = true;
        let mut local = CutexSessionRecord::from_codex_session_id(
            "018a0000-0000-7000-8000-00000000a003"
        )
        .expect("local-only test session");
        local.registration_class = AgentRegistrationClass::LocalOnly;
        local.exposed_to_backend = false;
        let local_id = local.cutex_session_id.clone();
        let hidden_id = hidden.cutex_session_id.clone();
        let mut store = crate::session::store::load_cutex_session_store().expect("empty store");
        store.sessions.insert(hidden_id.clone(), hidden);
        store.sessions.insert(local_id.clone(), local);
        store
            .sessions
            .insert(shown.cutex_session_id.clone(), shown.clone());
        crate::session::store::save_cutex_session_store(&store).expect("save store");
        let repository = EventRepository::open(
            isolated_home.root().join("events"),
            crate::platform::host::current_host_name(),
        )
        .expect("open event repository");
        let registry = ImRegistry::default();
        let ids = |value: &Value| {
            value["sessions"]
                .as_array()
                .expect("sessions")
                .iter()
                .map(|session| session["cutexSessionId"].as_str().unwrap().to_string())
                .collect::<Vec<_>>()
        };

        // An `expose_to_im: false` persistent agent is listed for the owner
        // like any other agent; an unexposed local-only session is not.
        let summary = summary_inputs(&registry, no_runtime_status).expect("summary inputs");
        assert!(!runtime_dir().unwrap().join("management-v2/session-projection.sqlite3").exists());
        let ordinary = session_list_resource(&registry, no_runtime_status, &repository)
            .expect("ordinary list");
        let ordinary_rows = ordinary["sessions"].as_array().unwrap();
        assert_eq!(summary.len(), ordinary_rows.len());
        for (summary, full) in summary.iter().zip(ordinary_rows) {
            for key in ["cutexSessionId", "lifecycle", "displayName", "createdAt", "activity"] {
                assert_eq!(summary[key], full[key], "{key}");
            }
            for key in ["status", "appServerConnected", "connectionReason", "runtimeGeneration", "activeTurnId", "activeTurnObservedAt", "lastEventAt", "lastError"] {
                assert_eq!(summary["runtime"][key], full["runtime"][key], "runtime.{key}");
            }
        }
        let mut expected = vec![hidden_id.clone(), shown.cutex_session_id.clone()];
        expected.sort();
        assert_eq!(ids(&ordinary), expected);
        // Root includeHidden still adds the hidden local-only row.
        let root = session_list_resource_with_hidden(&registry, no_runtime_status, &repository, true)
            .expect("root list");
        let mut root_expected = expected.clone();
        root_expected.push(local_id.clone());
        root_expected.sort();
        assert_eq!(ids(&root), root_expected);
        let local_row = root["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|session| session["cutexSessionId"] == local_id.as_str())
            .unwrap();
        assert_eq!(local_row["visible"], false);
        assert!(session_resource(&local_id, &registry, no_runtime_status, &repository)
            .expect("ordinary exact")
            .is_none());
        let hidden_row = ordinary["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|session| session["cutexSessionId"] == hidden_id.as_str())
            .unwrap();
        assert_eq!(hidden_row["visible"], true);

        let exact = session_resource(&hidden_id, &registry, no_runtime_status, &repository)
            .expect("ordinary exact")
            .expect("unexposed durable session resolves");
        assert_eq!(exact["visible"], true);
        let exact =
            session_resource_including_hidden(&hidden_id, &registry, no_runtime_status, &repository,)
                .expect("root exact")
                .expect("session resolves for root");
        assert_eq!(exact["visible"], true);
    }

    /// PERF-05/06: an unchanged listing neither serializes nor rewrites the
    /// projection file; a record or focus change still moves the projection
    /// revision; the global default Profile is read per request, so a config
    /// change shows on the next listing.
    #[test]
    fn unchanged_listings_skip_projection_writes_and_see_config_changes() {
        if crate::test_support::test_runs_in_private_home(
            "management::v2::session::tests::unchanged_listings_skip_projection_writes_and_see_config_changes",
        ) {
            return;
        }
        let isolated_home =
            IsolatedTestHome::new("cutex-list-projection-test").expect("create isolated test HOME");
        let mut store = crate::session::store::load_cutex_session_store().expect("empty store");
        let mut ids = Vec::new();
        for index in 0..3 {
            let mut record = CutexSessionRecord::from_codex_session_id(&format!(
                "018a0000-0000-7000-8000-00000000b00{index}"
            ))
            .expect("durable test session");
            record.registration_class = AgentRegistrationClass::Persistent;
            ids.push(record.cutex_session_id.clone());
            store.sessions.insert(record.cutex_session_id.clone(), record);
        }
        crate::session::store::save_cutex_session_store(&store).expect("save store");
        let set_default = |profile: Option<&str>| {
            crate::config::store::save_codez_config(&crate::profiles::model::CodezConfig {
                default_profile: profile.map(str::to_string),
                ..Default::default()
            })
            .expect("save global profile default")
        };
        set_default(Some("first"));
        let repository = EventRepository::open(
            isolated_home.root().join("events"),
            crate::platform::host::current_host_name(),
        )
        .expect("open event repository");
        let registry = ImRegistry::default();
        let list = || session_list_resource(&registry, no_runtime_status, &repository).expect("list");
        let launches = |value: &Value| {
            value["sessions"]
                .as_array()
                .unwrap()
                .iter()
                .map(|session| session["effectiveNextLaunch"]["profile"].clone())
                .collect::<Vec<_>>()
        };
        let first = list();
        assert_eq!(launches(&first), vec![json!("first"); 3]);
        let path = runtime_dir().unwrap().join("management-v2").join("session-projection.sqlite3");
        let projection_revision = |id: &str| {
            projection_repository(path.parent().unwrap()).unwrap().get(id).unwrap().unwrap().revision
        };
        let revision = projection_revision(&ids[0]);
        let encoded = crate::store::metrics::store_counters("session-projection").bytes_encoded;
        let stable_rows = |mut value:Value| {
            for row in value["sessions"].as_array_mut().unwrap() {
                // Activity observation is request-time evidence, not a
                // business-state change or a reason to rewrite projections.
                assert!(row["observedAt"].is_string());
                row.as_object_mut().unwrap().remove("observedAt");
            }
            value["sessions"].clone()
        };
        for _ in 0..3 {
            assert_eq!(stable_rows(list()),stable_rows(first.clone()));
        }
        assert_eq!(crate::store::metrics::store_counters("session-projection").bytes_encoded, encoded);

        // A config change is visible on the next request and counts as a change.
        set_default(Some("second"));
        assert_eq!(launches(&list()), vec![json!("second"); 3]);
        assert_eq!(projection_revision(&ids[0]), revision + 1);
        // Focus changes are still part of the fingerprint.
        set_focus(&ids[1], None, "pc", false, None).expect("focus");
        let focused = list();
        assert_eq!(focused["sessions"][1]["focus"]["owner"], "pc");
        assert_eq!(projection_revision(&ids[1]), revision + 2);
        assert_eq!(projection_revision(&ids[2]), revision + 1);
        drop(isolated_home);
    }

    #[test]
    fn retired_projection_carries_project_membership() {
        let root = std::env::temp_dir().join(format!("cutex-retired-project-{}", Uuid::new_v4()));
        let store = crate::agent_management::AgentManagementStore::open(&root).unwrap();
        let project = crate::agent_management::ProjectId::new("project-alpha").unwrap();
        let agent = |id: &str| -> crate::agent_management::ManagedAgentRecord {
            serde_json::from_value(json!({
                "project_id": "project-alpha",
                "created_by_director_session": null,
                "cutex_session_id": id,
                "native_session_id": format!("native-{id}"),
                "spec": {"name": id, "cwd": "/tmp/x", "profile": null, "runtime_backend": "app_server",
                    "model": "m", "reasoning": "medium", "permissions": "default",
                    "approval_policy": "never", "sandbox_mode": "workspace-write", "groups": []},
                "created_at": "2026-10-08T00:00:00Z",
                "retired_at": null
            }))
            .unwrap()
        };
        store
            .with_state(true, |mut state| {
                let record = agent("cutex.archived-in-project");
                state.agents.insert(record.cutex_session_id.clone(), record);
                Ok((state, (), true))
            })
            .unwrap();
        let snapshot = store.snapshot().unwrap();

        let mut record = CutexSessionRecord::from_codex_session_id("thread-retired-project")
            .expect("durable test session");
        record.cutex_session_id = "cutex.archived-in-project".to_string();
        record.archive_state = CutexSessionArchiveState::Retired;
        let mut value = retired_session_resource_value(&record, None);
        annotate_retired_session_project(&mut value, &record, Some(&snapshot));
        assert_eq!(value["projectId"], project.as_str());
        assert!(value["projectName"].is_string());

        record.cutex_session_id = "cutex.archived-independent".to_string();
        let mut value = retired_session_resource_value(&record, None);
        annotate_retired_session_project(&mut value, &record, Some(&snapshot));
        assert!(value.get("projectId").is_some_and(Value::is_null));

        // Unreadable project store: keys absent, so clients do not filter.
        let mut value = retired_session_resource_value(&record, None);
        annotate_retired_session_project(&mut value, &record, None);
        assert!(value.get("projectId").is_none());
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn retired_projection_is_archive_only_and_forces_offline_runtime_identity() {
        let mut record = CutexSessionRecord::from_codex_session_id("thread-retired")
            .expect("durable test session");
        record.cutex_session_id = "cutex-retired".to_string();
        record.registration_class = AgentRegistrationClass::Persistent;
        record.archive_state = CutexSessionArchiveState::Retired;
        record.retired_at = Some("2026-08-10T00:01:00Z".to_string());
        record.revision = 8;
        record.runtime_generation = 4;
        record.current_runtime_agent_id = Some("stale-runtime".to_string());
        record.note = Some("reviewer".to_string());
        record.formal_agent_name=Some("Archived formal name".into());
        record.display_name_override=Some("Owner archive alias".into());

        let resource = retired_session_resource_value(&record, None);

        // Presentation fields stay (the desktop lists archived agents with them).
        assert_eq!(resource["note"], "reviewer");
        assert_eq!(resource["formalAgentName"],"Archived formal name");
        assert_eq!(resource["displayName"],"Owner archive alias");
        assert_eq!(resource["createdBy"],Value::Null,"legacy provenance is never inferred from an archived agent's name or ownership");
        record.created_by=Some(crate::session::model::SessionCreatedBy::Agent {
            cutex_session_id:crate::role_revision::CutexSessionId::new("cutex.original-director").unwrap(),
            role:Some(crate::session::model::SessionCreatorRole::Director),
        });
        let with_creator=retired_session_resource_value(&record,None);
        assert_eq!(with_creator["createdBy"],json!({"kind":"agent","cutexSessionId":"cutex.original-director","role":"director"}));
        for key in ["avatar", "avatarMode", "createdBy", "displayNameOverride", "formalAgentName", "effectiveNextLaunch",] {
            assert!(resource.get(key).is_some(), "{key}");
        }
        assert_eq!(resource["lifecycle"], "retired");
        assert_eq!(resource["retiredAt"], "2026-08-10T00:01:00Z");
        assert_eq!(resource["revision"], 8);
        assert_eq!(resource["runtime"]["status"], "offline");
        assert!(resource["runtime"]["runtimeAgentId"].is_null());
        assert!(resource.get("visible").is_none());
        assert!(resource.get("management").is_none());
        assert_eq!(
            resource.get("activity"),
            Some(&json!({
                "revision": 0,
                "runtimeGeneration": null,
                "lastOutputAt": null,
                "lastOutputCompletedAt": null,
                "lastTurnCompletedAt": null,
                "lastFileChangeAt": null,
                "lastTurnStartedAt": null,
                "lastConversationAt": null,
                "lastTurnError": null
            }))
        );
    }
}

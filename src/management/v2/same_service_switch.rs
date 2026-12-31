use std::net::TcpStream;

use serde::Deserialize;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::agent_management::{profile_scope, AgentManagementStore};
use crate::app_server::manager::AppServerManagedRuntimeStatus;
use crate::http::server::write_json_response;
use crate::launch::stock::{current_configuration, StockConfiguration};
use crate::management::server::ManagementRequestContext;
use crate::profiles::model::{CliKind, StoredAccount};
use crate::profiles::{settings_api, store as accounts, switch_groups};
use crate::session::model::{CutexSessionRecord, CutexSessionRuntimeBackend};
use crate::session::{same_service_switch as actions, store};
use actions::route_identity;

use super::server::{decode_path_segment, write_v2_error};

mod execute;
pub(crate) use execute::resume_pending;
pub use execute::settle_offline_recovery;
#[cfg(test)]
pub(crate) use execute::{settle_test_action, settle_test_offline_recovery};

const CONTEXT_BUDGET: usize = 256 * 1024;

pub(super) fn preview_path(path: &str) -> Option<String> {
    decode_path_segment(
        path.strip_prefix("/v2/sessions/")?
            .strip_suffix("/same-service-switch/preview")?,
    )
}

pub(super) fn submit_path(path: &str) -> Option<String> {
    decode_path_segment(
        path.strip_prefix("/v2/sessions/")?
            .strip_suffix("/same-service-switch")?,
    )
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SubmitRequest {
    action_id: String,
    preview_id: Uuid,
}

pub(super) fn handle_submit(
    stream: &mut TcpStream,
    context: ManagementRequestContext,
    session: &str,
    body: &[u8],
) -> anyhow::Result<()> {
    let Ok(request) = serde_json::from_slice::<SubmitRequest>(body) else {
        return preview_error(
            stream,
            ("invalid_arguments", "Invalid same-service switch request"),
        );
    };
    let lane = super::server::cutex_request_lock(session)?;
    let Ok(_operation) = lane.lock_with_timeout(std::time::Duration::from_millis(200)) else {
        return preview_error(stream, BUSY);
    };
    let Some(record) =
        store::shared_session_row(session)?.filter(|record| record.cutex_session_id == session)
    else {
        return write_v2_error(
            stream,
            404,
            "Not Found",
            "session_not_found",
            "Session not found",
            false,
            json!({}),
        );
    };
    if actions::read_receipt(session, &request.action_id)?.is_none() {
        if super::profile_switch::pending_switch(session).is_some() {
            return preview_error(stream, BUSY);
        }
        if actions::load_preview(session, request.preview_id)?.is_some_and(|preview| {
            preview.session_revision != record.durable_revision()
                || preview.runtime_generation != record.runtime_generation
        }) {
            return preview_error(stream, STALE);
        }
    }
    let receipt = match actions::begin(session, &request.action_id, request.preview_id)? {
        actions::Begin::Claimed(receipt) | actions::Begin::Replay(receipt) => receipt,
        actions::Begin::Refused(code) => {
            return preview_error(
                stream,
                match code {
                    "invalid_arguments" => (code, "Invalid same-service action ID"),
                    "idempotency_conflict" => {
                        (code, "Action ID was already used with a different preview")
                    }
                    "profile_switch_busy" => BUSY,
                    _ => STALE,
                },
            )
        }
    };
    if matches!(
        receipt.status,
        actions::Status::Scheduled | actions::Status::Running
    ) {
        execute::schedule(context, session, &receipt.action_id)?;
        return write_json_response(
            stream,
            202,
            "Accepted",
            &receipt_response(session, &receipt),
        );
    }
    if receipt
        .failure
        .as_ref()
        .is_some_and(|failure| failure.recovery == actions::Recovery::Unconfirmed)
    {
        execute::schedule(context, session, &receipt.action_id)?;
    }
    write_json_response(stream, 200, "OK", &receipt_response(session, &receipt))
}

pub(super) fn read_path(path: &str) -> Option<(String, Option<String>)> {
    let path = path.strip_prefix("/v2/sessions/")?;
    if let Some(session) = path.strip_suffix("/same-service-switch") {
        return Some((decode_path_segment(session)?, None));
    }
    let (session, action) = path.split_once("/same-service-switch/")?;
    Some((
        decode_path_segment(session)?,
        Some(decode_path_segment(action)?),
    ))
}

pub(super) fn handle_read(
    stream: &mut TcpStream,
    context: ManagementRequestContext,
    session: &str,
    action: Option<&str>,
) -> anyhow::Result<()> {
    let Some(record) =
        store::shared_session_row(session)?.filter(|record| record.cutex_session_id == session)
    else {
        return write_v2_error(
            stream,
            404,
            "Not Found",
            "session_not_found",
            "Session not found",
            false,
            json!({}),
        );
    };
    if let Some(action) = action {
        let Some(receipt) = actions::read_receipt(session, action)? else {
            return write_v2_error(
                stream,
                404,
                "Not Found",
                "profile_switch_action_not_found",
                "Same-service switch action not found",
                false,
                json!({}),
            );
        };
        // The owner's "check result" also retries an unconfirmed recovery
        // (which only ever stops the target and lands on the source account).
        // Read-only and chat-only device tokens never trigger it.
        let full_scope = crate::management::listeners::current_client_token()
            .is_none_or(|token| token.scope == crate::management::client_tokens::DeviceScope::Full);
        if full_scope
            && receipt.recovery_unconfirmed()
            && actions::active(session)?.as_deref() == Some(action)
        {
            execute::schedule(context, session, action)?;
        }
        return write_json_response(stream, 200, "OK", &receipt_response(session, &receipt));
    }

    let groups = switch_groups::read()?;
    let source = source_account(&record)?;
    let mut targets = Vec::new();
    if let Some(source) = source.as_ref() {
        if let Some(group) = groups
            .groups
            .iter()
            .find(|group| group.profile_ids.contains(&source.id))
        {
            let runtime = (context.load_runtime_status)(session)?;
            let offline_supported = offline_native_supported(&record);
            let scope = project_scope(session)?;
            for id in group.profile_ids.iter().filter(|id| *id != &source.id) {
                let Some(target) = profile_by_id(Some(id))? else { continue };
                let reason = eligibility(
                    &record, source, &target, runtime.as_ref(), offline_supported, &scope,
                )
                .map(|(code, message)| json!({"code": code, "message": message}));
                targets.push(json!({"profileId": target.id, "eligible": reason.is_none(), "reason": reason}));
            }
        }
    }
    let reason = source.is_none().then(|| {
        json!({
            "code": "profile_switch_source_unverified",
            "message": "The session has no verified source account",
        })
    });
    write_json_response(
        stream,
        200,
        "OK",
        &json!({
            "sessionRevision": record.durable_revision(),
            "groupRevision": groups.revision,
            "sourceProfileId": source.map(|profile| profile.id),
            "targets": targets,
            "reason": reason,
            "activeActionId": actions::active(session)?,
        }),
    )
}

fn source_account(record: &CutexSessionRecord) -> anyhow::Result<Option<StoredAccount>> {
    if let Some(binding) = record.app_server_runtime.as_ref() {
        return profile_by_id(binding.launched_profile_id.as_deref());
    }
    let Some(pin) = record
        .explicit_launch
        .as_ref()
        .filter(|pin| pin.version == 4 && is_offline(record))
    else {
        return Ok(None);
    };
    let evidence =
        store::stock_evidence_at(&store::cutex_sessions_path()?, record, &[], Some("runtime"))?;
    let last = crate::agent_management::latest_runtime_receipt(&evidence, &record.cutex_session_id)
        .filter(|receipt| {
            receipt.stage == crate::agent_management::StockRuntimeStage::Ready
                && &receipt.review.contract == pin
                && receipt.error.is_none()
        })
        .and_then(|receipt| receipt.binding.as_ref())
        .and_then(|binding| binding.launched_profile_id.clone());
    let configured_id = match record.profile.as_deref() {
        Some(profile) if !super::feature_profiles::is_reserved(profile) => {
            accounts::account_by_key(profile)?.map(|account| account.id)
        }
        _ => None,
    };
    let id = if last == configured_id {
        last
    } else {
        actions::settled_boundary(&record.cutex_session_id)?
            .filter(|boundary| {
                boundary.native_thread_id == pin.native_id
                    && Some(&boundary.profile_id) == configured_id.as_ref()
            })
            .map(|boundary| boundary.profile_id)
            .or(last)
    };
    profile_by_id(id.as_deref())
}

fn profile_by_id(id: Option<&str>) -> anyhow::Result<Option<StoredAccount>> {
    match id {
        Some(id) if !super::feature_profiles::is_reserved(id) => accounts::account_by_id(id),
        _ => Ok(None),
    }
}

fn is_offline(record: &CutexSessionRecord) -> bool {
    !crate::session::archive::record_has_runtime_claim(record) && record.pending_launch_id.is_none()
}

fn offline_native_supported(record: &CutexSessionRecord) -> bool {
    if !is_offline(record) {
        return false;
    }
    let Some(pin) = record
        .explicit_launch
        .as_ref()
        .filter(|pin| pin.version == 4)
    else {
        return false;
    };
    let Ok(bundle) = crate::launch::stock::StockBundle::load_running(pin) else {
        return false;
    };
    crate::launch::thread_retention::supports_same_service_context(
        &bundle.executable,
        &pin.native_home,
    )
    .unwrap_or(false)
}

fn project_scope(session: &str) -> anyhow::Result<profile_scope::Policy> {
    let id = crate::role_revision::CutexSessionId::new(session.to_owned())
        .map_err(|_| anyhow::anyhow!("invalid durable session ID"))?;
    let roster = AgentManagementStore::open_default()?.snapshot_shared()?;
    let project = roster
        .current_project_memberships
        .get(&id)
        .and_then(|membership| membership.project_id.as_ref());
    project
        .map(|project| profile_scope::read(&roster, project))
        .transpose()
        .map(|policy| policy.unwrap_or_default())
        .map_err(Into::into)
}

type Refusal = (&'static str, &'static str);
const UNSUPPORTED: Refusal = (
    "profile_switch_runtime_unsupported",
    "This session lacks verified same-service resume support",
);
const BUSY: Refusal = (
    "profile_switch_busy",
    "The session is busy with another operation or background work",
);
const STALE: Refusal = (
    "profile_switch_preview_stale",
    "The session or account changed before the preview could be saved",
);
const UNVERIFIED: Refusal = (
    "profile_switch_source_unverified",
    "The session has no verified source account",
);
const UNAVAILABLE: Refusal = (
    "profile_switch_target_unavailable",
    "The target account has no verified Native launch configuration",
);
const CONTEXT_UNAVAILABLE: Refusal = (
    "profile_switch_context_unavailable",
    "The Native runtime could not verify the completed context boundary",
);

fn eligibility(
    record: &CutexSessionRecord,
    source: &StoredAccount,
    target: &StoredAccount,
    runtime: Option<&AppServerManagedRuntimeStatus>,
    offline_supported: bool,
    scope: &profile_scope::Policy,
) -> Option<Refusal> {
    if source.cli_kind != CliKind::Codex || target.cli_kind != CliKind::Codex {
        return Some((
            "profile_switch_cli_mismatch",
            "Same-service switching requires Codex accounts",
        ));
    }
    if !settings_api::allow_session_switch(source) || !settings_api::allow_session_switch(target) {
        return Some((
            "profile_switch_disallowed",
            "Both accounts must allow session switching",
        ));
    }
    if !scope.allows_id(&target.id) {
        return Some((
            "profile_switch_target_unavailable",
            "The target account is outside the project's account scope",
        ));
    }
    let Some(pin) = record.explicit_launch.as_ref() else {
        return Some(UNSUPPORTED);
    };
    if pin.version != 4
        || record.is_retired()
        || record.workflow_profile_id().is_some()
        || !matches!(
            record.runtime_backend,
            CutexSessionRuntimeBackend::Host | CutexSessionRuntimeBackend::HostForeground
        )
        || record.app_server_thread_id() != Some(pin.native_id.as_str())
    {
        return Some(UNSUPPORTED);
    }
    if is_offline(record) {
        return (!offline_supported).then_some(UNSUPPORTED);
    }
    let Some(runtime) = runtime.filter(|runtime| {
        runtime.connected
            && runtime.same_service_context_v1
            && runtime.thread_id == pin.native_id
            && runtime.runtime_generation == record.runtime_generation
    }) else {
        return Some(UNSUPPORTED);
    };
    if runtime
        .background_work
        .as_ref()
        .map_or(true, |work| !work.complete || work.running)
    {
        return Some(BUSY);
    }
    None
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PreviewRequest {
    target_profile_id: String,
    expected_revision: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NativeBoundary {
    thread_id: String,
    source_rollout_items: usize,
    through_turn_id: Option<String>,
    truncated: bool,
}

pub(super) fn handle_preview(
    stream: &mut TcpStream,
    context: ManagementRequestContext,
    session: &str,
    body: &[u8],
) -> anyhow::Result<()> {
    let Ok(request) = serde_json::from_slice::<PreviewRequest>(body) else {
        return preview_error(
            stream,
            ("invalid_arguments", "Invalid same-service preview request"),
        );
    };
    let Some(record) =
        store::shared_session_row(session)?.filter(|record| record.cutex_session_id == session)
    else {
        return write_v2_error(
            stream,
            404,
            "Not Found",
            "session_not_found",
            "Session not found",
            false,
            json!({}),
        );
    };
    let revision = record.durable_revision();
    if revision != request.expected_revision {
        return preview_error(
            stream,
            (
                "revision_conflict",
                "Refresh the session before preparing a switch",
            ),
        );
    }
    if actions::active(session)?.is_some()
        || super::profile_switch::pending_switch(session).is_some()
    {
        return preview_error(stream, BUSY);
    }
    let Some(source) = source_account(&record)? else {
        return preview_error(stream, UNVERIFIED);
    };
    let Some(target) = profile_by_id(Some(&request.target_profile_id))?
    else {
        return preview_error(stream, UNAVAILABLE);
    };
    let groups = switch_groups::read()?;
    if source.id == target.id
        || !groups.groups.iter().any(|group| {
            group.profile_ids.contains(&source.id) && group.profile_ids.contains(&target.id)
        })
    {
        return preview_error(
            stream,
            (
                "profile_switch_group_required",
                "Source and target must share a same-service group",
            ),
        );
    }

    let runtime = (context.load_runtime_status)(session)?;
    let scope = project_scope(session)?;
    let offline_supported = offline_native_supported(&record);
    if let Some(reason) = eligibility(
        &record,
        &source,
        &target,
        runtime.as_ref(),
        offline_supported,
        &scope,
    ) {
        return preview_error(stream, reason);
    }
    let Some(thread) = record.app_server_thread_id() else {
        return preview_error(stream, UNSUPPORTED);
    };
    let was_online = !is_offline(&record);
    let waiting = runtime
        .as_ref()
        .filter(|runtime| runtime.connected)
        .and_then(|runtime| runtime.active_turn_id.clone());
    let Ok(source_configuration) = current_configuration(&record) else {
        return preview_error(stream, UNVERIFIED);
    };
    if source_configuration.profile_id != source.id {
        return preview_error(stream, UNVERIFIED);
    }
    let Ok(target_configuration) = target_configuration(&record, &target) else {
        return preview_error(stream, UNAVAILABLE);
    };
    let (through_turn_id, coverage, source_rollout_items) = if waiting.is_some() {
        let Some(response) = native_read(
            context,
            session,
            "thread/turns/list",
            json!({
                "threadId": thread, "limit": 20, "itemsView": "notLoaded"
            }),
        ) else {
            return preview_error(stream, CONTEXT_UNAVAILABLE);
        };
        let Some(turns) = response["data"].as_array() else {
            return preview_error(stream, CONTEXT_UNAVAILABLE);
        };
        let turn = turns.iter().find_map(|turn| {
            (turn["status"] == "completed")
                .then(|| turn["id"].as_str())
                .flatten()
                .map(str::to_owned)
        });
        if turn.is_none() && !response["nextCursor"].is_null() {
            return preview_error(stream, CONTEXT_UNAVAILABLE);
        }
        (turn, "unknown", None)
    } else {
        let Some(boundary) = native_boundary(context, &record) else {
            return preview_error(stream, CONTEXT_UNAVAILABLE);
        };
        (
            boundary.through_turn_id,
            if boundary.truncated {
                "truncated"
            } else {
                "complete"
            },
            Some(boundary.source_rollout_items),
        )
    };
    let latest = store::shared_session_row(session)?;
    let latest_runtime = (context.load_runtime_status)(session)?;
    if !latest.is_some_and(|latest| {
        latest.durable_revision() == revision
            && latest.runtime_generation == record.runtime_generation
            && is_offline(&latest) != was_online
    }) || (was_online
        && !latest_runtime.is_some_and(|latest| {
            latest.connected
                && latest.thread_id == thread
                && latest.runtime_generation == record.runtime_generation
                && latest.active_turn_id == waiting
        }))
    {
        return preview_error(stream, STALE);
    }

    let endpoint = url::Url::parse(&target_configuration.provider.base_url)
        .ok()
        .filter(|url| matches!(url.scheme(), "http" | "https"))
        .map(|url| url.origin().ascii_serialization());
    let preview = actions::Preview {
        preview_id: Uuid::new_v4(),
        expires_at: chrono::Utc::now() + chrono::Duration::minutes(5),
        source_profile_id: source.id.clone(),
        target_profile_id: target.id.clone(),
        target_endpoint: endpoint,
        target_model: target_configuration.model.clone(),
        session_revision: revision,
        group_revision: groups.revision,
        runtime_generation: record.runtime_generation,
        native_thread_id: thread.to_string(),
        was_online,
        source_route: route_identity(&source_configuration)?,
        target_route: route_identity(&target_configuration)?,
        boundary: actions::Boundary {
            through_turn_id,
            waiting_for_turn_id: waiting,
        },
        source_rollout_items,
    };
    actions::save_preview(session, preview.clone())?;
    write_json_response(
        stream,
        200,
        "OK",
        &json!({
            "previewId": preview.preview_id,
            "expiresAt": preview.expires_at,
            "sourceProfileId": preview.source_profile_id,
            "targetProfileId": preview.target_profile_id,
            "targetEndpoint": preview.target_endpoint,
            "targetModel": preview.target_model,
            "sessionRevision": preview.session_revision,
            "when": if preview.boundary.waiting_for_turn_id.is_some() { "afterTurn" } else { "now" },
            "boundary": preview.boundary,
            "context": { "coverage": coverage, "estimatedTokens": null, "cache": "cold" },
        }),
    )
}

fn preview_error(stream: &mut TcpStream, (code, message): Refusal) -> anyhow::Result<()> {
    let (status, reason) = if code == "invalid_arguments" {
        (400, "Bad Request")
    } else {
        (409, "Conflict")
    };
    write_v2_error(stream, status, reason, code, message, false, json!({}))
}

fn native_read(
    context: ManagementRequestContext,
    session: &str,
    method: &str,
    params: Value,
) -> Option<Value> {
    let response = (context.forward_native_request)(
        session,
        json!({
            "jsonrpc": "2.0", "id": Uuid::new_v4().to_string(), "method": method, "params": params,
        }),
    )
    .ok()?;
    response.get("result").cloned()
}

fn native_boundary(
    context: ManagementRequestContext,
    record: &CutexSessionRecord,
) -> Option<NativeBoundary> {
    let session = record.cutex_session_id.as_str();
    let thread = record.app_server_thread_id()?;
    let method = "thread/sameServiceBoundary/read";
    let params = json!({"threadId": thread, "maxBytes": CONTEXT_BUDGET});
    let result = if is_offline(record) {
        let (mut endpoint, home) = (context.open_offline_history)(session).ok()?;
        if home != record.explicit_launch.as_ref()?.native_home {
            return None;
        }
        endpoint.request(method, params).ok()?
    } else {
        native_read(context, session, method, params)?
    };
    let boundary = serde_json::from_value::<NativeBoundary>(result).ok()?;
    (boundary.thread_id == thread && boundary.source_rollout_items > 0).then_some(boundary)
}

pub(super) fn target_configuration(
    record: &CutexSessionRecord,
    target: &StoredAccount,
) -> anyhow::Result<StockConfiguration> {
    let candidate = target_record(record, target)?;
    let config = current_configuration(&candidate)?;
    anyhow::ensure!(
        config.profile_id == target.id
            && config.selected_projection.is_some()
            && config.provider.wire_api == "responses",
        "target account does not support same-service Native launch"
    );
    Ok(config)
}

pub(super) fn target_record(
    record: &CutexSessionRecord,
    target: &StoredAccount,
) -> anyhow::Result<CutexSessionRecord> {
    let mut candidate = record.clone();
    candidate.profile = Some(target.name.clone());
    candidate.provider_family = Some(crate::profiles::providers::provider_family(target).0);
    (candidate.model_defaults, candidate.reasoning_defaults) =
        super::profile_switch::target_defaults(&target.name);
    if record.profile_binding.is_some() {
        use crate::profiles::runtime_variants as variants;
        let plan = variants::plan(target, Some(variants::primary_id(target)))
            .map_err(|error| anyhow::anyhow!("invalid target runtime variant ({})", error.code))?;
        candidate.profile_binding = Some(plan.binding(
            candidate.model_defaults.clone(),
            candidate.reasoning_defaults.clone(),
            None,
        ));
    }
    candidate.reasoning_resolution = crate::launch::stock::fresh_effort_resolution(&candidate)?;
    Ok(candidate)
}

fn receipt_response(session: &str, receipt: &actions::Receipt) -> Value {
    json!({
        "actionId": receipt.action_id,
        "status": receipt.status,
        "sourceProfileId": receipt.preview.source_profile_id,
        "targetProfileId": receipt.preview.target_profile_id,
        "effectiveProfileId": receipt.effective_profile_id,
        "cutexSessionId": session,
        "nativeThreadId": receipt.preview.native_thread_id,
        "throughTurnId": receipt.through_turn_id,
        "failure": receipt.failure,
    })
}

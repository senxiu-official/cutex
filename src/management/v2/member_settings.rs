use crate::platform::lock_accounting::checked_operation;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::agent_management::profile_scope::{UltrafastFailure, UltrafastPolicy};
use crate::agent_management::{
    AgentManagementInvocation, AgentManagementSnapshot, AgentManagementStore, ProjectId,
    ProjectLifecycle, current_project_id, member_scope, project_entry,
};
use crate::app_server::manager::AppServerManagedRuntimeStatus;
use crate::app_server::ultrafast::Availability;
use crate::management::server::{ManagementNativeForwardError, ManagementRequestContext};
use crate::personal_assistants::paset::{MemberAccess, SETTINGS_CAPABILITY};
use crate::role_revision::CutexSessionId;
use crate::session::model::{CutexAppServerRuntimeBinding, CutexSessionRecord};

use super::model::{CutexMessage, EventCorrelation, EventSource, PendingEvent};
use super::repository::EventRepository;
use super::server::{
    ValidatedCutexRequest, cutex_request_lock, dispatch_session_defaults_update,
    owner_session_resource,
};
use super::user_input::UserInputExecutionError;

pub const TOOL: &str = "member_settings";
pub const BUS_PATH: &str = "/api/agent-management/v1/member-settings";
pub const DIRECTOR_PATH: &str = "/v2/agent-management/member-settings/internal";
pub const EVENT: &str = "cutex/session/memberSettingsChanged";
pub const UNKNOWN_EVENT: &str = "cutex/session/memberSettingsOutcomeUnknown";
const UNKNOWN: &str = "member_settings_outcome_unknown";
const INCOMPLETE: &str = "thread_settings_incomplete";
const INCOMPLETE_MESSAGE: &str = "The runtime did not report the current model, reasoning effort, and speed. Ask the owner to update the member's model settings from its conversation, then retry.";
pub const REVERT: &str = "cutex/session/memberSettings/revert";

pub fn tool() -> Value {
    json!({
        "name": TOOL,
        "description": "Update the scope, model, reasoning effort or speed of a current member of a project you direct. After assigning work clearly outside a member’s scope, update it here. Scope is a routing hint and grants no permissions. Changes apply to subsequent turns or at next start. The member's account and runtime must offer the selection. Ultrafast requires the owner's project policy. Retry only the exact original call with the same action_id.",
        "inputSchema": {
            "type": "object",
            "additionalProperties": false,
            "required": ["target"],
            "anyOf": [{"required":["model"]},{"required":["reasoning"]},{"required":["serviceTier"]},{"required":["scope"]}],
            "properties": {
                "target":{"type":"string","description":"Session ID or exact formal name in your own project."},
                "project_id":{"type":"string","description":"Required if you direct more than one project."},
                "model":{"type":"string"},
                "reasoning":{"type":"string"},
                "serviceTier":{"type":"string","enum":["default","standard","priority","fast","ultrafast"]},
                "scope":{"type":["string","null"],"maxLength":80,"description":"Single-line project role. Omit to keep, null to clear. Scope-only writes do not touch the runtime."},
                "action_id":{"type":"string"}
            }
        }
    })
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Args {
    pub action_id: crate::agent_management::AgentActionId,
    pub project_id: Option<ProjectId>,
    pub target: String,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "member_scope::deserialize_update")]
    pub scope: Option<Option<String>>,
    pub model: Option<String>,
    pub reasoning: Option<String>,
    #[serde(rename = "serviceTier")]
    pub service_tier: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Forward {
    pub invocation: AgentManagementInvocation,
    pub args: Args,
}

fn canonical_tier(input: &str) -> Option<&str> {
    match input {
        "default" | "standard" => Some("default"),
        "priority" | "fast" => Some("priority"),
        "ultrafast" => Some("ultrafast"),
        _ => None,
    }
}

/// Catalog selection comes from the same pinned runtime that will apply the change.
/// Older runtimes already advertise Fast independently of optional feature reports.
pub fn annotate_available_tiers(
    response: &mut Value,
    requirements: Option<&Value>,
    features: Option<&Value>,
    claude: bool,
) {
    let policy = requirements.and_then(|r| r.pointer("/requirements/featureRequirements"));
    let enabled = |name: &str| {
        features
            .and_then(|f| f["data"].as_array())
            .and_then(|rows| {
                rows.iter()
                    .find(|row| row["name"] == name)
                    .and_then(|row| row["enabled"].as_bool())
            })
    };
    let fast = enabled("fast_mode") != Some(false)
        && policy.and_then(|p| p["fast_mode"].as_bool()) != Some(false);
    let ultrafast = !claude
        && enabled("ultrafast_mode") == Some(true)
        && requirements.is_some_and(|r| r["supportsIndependentSpeedModes"] == true || fast)
        && policy.and_then(|p| p["ultrafast_mode"].as_bool()) != Some(false);
    let Some(rows) = response
        .pointer_mut("/result/data")
        .and_then(Value::as_array_mut)
    else {
        return;
    };
    for row in rows {
        let mut allowed = row["serviceTiers"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|tier| match tier["id"].as_str().and_then(canonical_tier) {
                Some("priority") => fast,
                Some("ultrafast") => ultrafast,
                _ => false,
            })
            .filter_map(|tier| {
                Some(json!({
                    "id": canonical_tier(tier["id"].as_str()?)?,
                    "name": tier["name"].as_str()?,
                    "description": tier["description"].as_str().unwrap_or_default()
                }))
            })
            .collect::<Vec<_>>();
        if fast
            && !allowed.iter().any(|tier| tier["id"] == "priority")
            && row["additionalSpeedTiers"]
                .as_array()
                .is_some_and(|options| options.iter().any(|choice| choice == "fast"))
        {
            allowed.push(json!({"id":"priority","name":"Fast","description":""}));
        }
        row["availableServiceTiers"] = Value::Array(allowed);
        let offers_ultrafast = row["serviceTiers"].as_array().is_some_and(|tiers| {
            tiers.iter().any(|tier| tier["id"] == "ultrafast")
        });
        row["ultrafastAvailability"] = json!(if claude || !offers_ultrafast
            || policy.and_then(|p| p["ultrafast_mode"].as_bool()) == Some(false)
            || (features.is_some() && enabled("ultrafast_mode") != Some(true))
        {
            "unsupported"
        } else if requirements.is_none() || features.is_none() {
            "unknown"
        } else if ultrafast {
            "supported"
        } else {
            "unsupported"
        });
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Settings {
    model: Option<String>,
    reasoning_effort: Option<String>,
    service_tier: Option<String>,
}

impl Settings {
    fn current(
        session: &Value,
        live: Option<&AppServerManagedRuntimeStatus>,
    ) -> Result<Self, &'static str> {
        let settings = match live {
            Some(runtime) => runtime
                .thread_settings
                .as_ref()
                .filter(|settings| {
                    settings["model"].is_string() && runtime.thread_settings_complete
                })
                .ok_or("settings_unavailable")?,
            None => &session["runtimeDefaults"],
        };
        Ok(Self::from_values(
            settings,
            if live.is_some() {
                "effort"
            } else {
                "reasoningEffort"
            },
        ))
    }

    fn before_write(
        session: &Value,
        live: Option<&AppServerManagedRuntimeStatus>,
    ) -> Result<Self, &'static str> {
        let Some(runtime) = live.filter(|runtime| !runtime.thread_settings_complete) else {
            return Self::current(session, live);
        };
        // Bootstrap reports the values we can change and audit, even though it
        // doesn't provide the full settings notification. Missing differs from null.
        if !matches!(
            runtime.thread_settings_source.as_deref(),
            Some("thread/start" | "thread/resume")
        ) {
            return Err(INCOMPLETE);
        }
        let values = runtime.thread_settings.as_ref().ok_or(INCOMPLETE)?;
        if !values["model"]
            .as_str()
            .is_some_and(|model| !model.is_empty())
            || !["effort", "serviceTier"]
                .into_iter()
                .all(|key| matches!(values.get(key), Some(Value::Null | Value::String(_))))
        {
            return Err(INCOMPLETE);
        }
        Ok(Self::from_values(values, "effort"))
    }

    fn from_values(settings: &Value, effort_key: &str) -> Self {
        let string = |key: &str| settings[key].as_str().map(str::to_owned);
        Self {
            model: string("model"),
            reasoning_effort: string(effort_key),
            service_tier: string("serviceTier")
                .map(|tier| canonical_tier(&tier).map(str::to_owned).unwrap_or(tier)),
        }
    }

    fn changes(&self, after: &Self) -> Map<String, Value> {
        let mut changes = Map::new();
        for (key, before, after) in [
            ("model", &self.model, &after.model),
            (
                "reasoningEffort",
                &self.reasoning_effort,
                &after.reasoning_effort,
            ),
            ("serviceTier", &self.service_tier, &after.service_tier),
        ] {
            if before != after {
                changes.insert(key.to_string(), json!({"before":before,"after":after}));
            }
        }
        changes
    }

    fn patch(&self, after: &Self, live: bool) -> Value {
        Value::Object(
            self.changes(after)
                .into_iter()
                .map(|(key, change)| {
                    let key = if live && key == "reasoningEffort" {
                        "effort".into()
                    } else {
                        key
                    };
                    (key, change["after"].clone())
                })
                .collect(),
        )
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Authority {
    project: ProjectId,
    epoch: u64,
    target: CutexSessionId,
    ultrafast: crate::agent_management::profile_scope::ResolvedUltrafastPolicy,
}

fn record(id: &CutexSessionId) -> Result<std::sync::Arc<CutexSessionRecord>, &'static str> {
    crate::session::store::shared_session_row(id.as_str())
        .map_err(|_| "settings_unavailable")?
        .filter(|row| {
            row.archive_state == crate::session::model::CutexSessionArchiveState::Active
                && row.retired_at.is_none()
        })
        .ok_or("member_not_found")
}

fn authorize(
    snapshot: &AgentManagementSnapshot,
    request: &Forward,
) -> Result<Authority, &'static str> {
    authorize_with(snapshot, request, record)
}

fn authorize_with(
    snapshot: &AgentManagementSnapshot,
    request: &Forward,
    load_record: impl Fn(&CutexSessionId) -> Result<std::sync::Arc<CutexSessionRecord>, &'static str>,
) -> Result<Authority, &'static str> {
    let caller =
        load_record(&request.invocation.caller_cutex_session).map_err(|_| "director_required")?;
    if caller.current_runtime_agent_id.as_deref()
        != Some(request.invocation.caller_runtime_agent_id.as_str())
    {
        return Err("director_occurrence_changed");
    }
    let mut projects = snapshot.projects.values().filter(|authority| {
        authority.authorized_director_session == request.invocation.caller_cutex_session
            && request
                .args
                .project_id
                .as_ref()
                .is_none_or(|project| project == &authority.project_id)
    });
    let authority = projects.next().ok_or("director_required")?;
    if projects.next().is_some() {
        return Err("project_selection_required");
    }
    let (_, project) =
        project_entry(snapshot, &authority.project_id).ok_or("project_unavailable")?;
    if project.lifecycle != ProjectLifecycle::Active {
        return Err("project_archived");
    }
    let target = request.args.target.trim();
    let mut matches = snapshot
        .agents
        .values()
        .filter(|member| {
            member.cutex_session_id != request.invocation.caller_cutex_session
                && member.retired_at.is_none()
                && snapshot
                    .reversible_archive_projection
                    .get(&member.cutex_session_id)
                    != Some(&true)
                && current_project_id(snapshot, member).as_ref() == Some(&authority.project_id)
        })
        .filter_map(|member| {
            let row = load_record(&member.cutex_session_id).ok()?;
            (row.host_id
                .eq_ignore_ascii_case(&crate::platform::host::current_host_name())
                && (member.cutex_session_id.as_str() == target
                    || row.formal_agent_name.as_deref() == Some(target)))
            .then_some((member.cutex_session_id.clone(), row))
        });
    let (target, row) = matches.next().ok_or("member_not_found")?;
    if matches.next().is_some() {
        return Err("member_ambiguous");
    }
    authority_for_target(snapshot, &authority.project_id, authority.authority_epoch, target, &row)
}

fn authority_for_target(
    snapshot: &AgentManagementSnapshot,
    project: &ProjectId,
    epoch: u64,
    target: CutexSessionId,
    row: &CutexSessionRecord,
) -> Result<Authority, &'static str> {
    Ok(Authority {
        project: project.clone(),
        epoch,
        target,
        ultrafast: crate::agent_management::profile_scope::resolve_ultrafast_id(
            snapshot, project, row.app_server_runtime.as_ref()
                .and_then(|binding| binding.current_launched_profile_ref().id)
                .or_else(|| row.profile.as_deref().and_then(crate::profiles::identity::id_for_reference)).as_deref(),
        ).map_err(|_| "project_unavailable")?,
    })
}

#[derive(Clone, Copy)]
enum SettingsActor<'a> {
    Director,
    PersonalAssistant(&'a MemberAccess<'a>),
}

impl SettingsActor<'_> {
    fn authority(
        self, snapshot: &AgentManagementSnapshot, request: &Forward,
    ) -> anyhow::Result<Result<Authority, &'static str>> {
        let Self::PersonalAssistant(access) = self else {
            return Ok(authorize(snapshot, request));
        };
        let row = access.check(snapshot, SETTINGS_CAPABILITY)?;
        let membership_revision = snapshot.current_project_memberships.get(access.target())
            .map_or(0, |membership| membership.revision);
        Ok(authority_for_target(snapshot, access.project(), membership_revision, access.target().clone(), &row))
    }

    fn receipt_namespace(self, request: &Forward) -> String {
        let session = request.invocation.caller_cutex_session.as_str();
        match self {
            Self::Director => session.to_owned(),
            Self::PersonalAssistant(access) => format!("pa-member-settings:{}:{session}", access.caller().assistant_id()),
        }
    }

    fn audit(self, request: &Forward) -> Value {
        let session = &request.invocation.caller_cutex_session;
        let kind = match self {
            Self::Director => "director",
            Self::PersonalAssistant(_) => "personalAssistant",
        };
        let mut actor = json!({"kind":kind, "sessionId":session});
        if let Some(name) = record(session).ok().and_then(|row| row.formal_agent_name.clone()) {
            actor["displayName"] = json!(name);
        }
        actor
    }

    fn notice(self, request: &Forward) -> Option<crate::agent_bus::operation_notices::Actor> {
        match self {
            Self::Director => pa_notice_actor(request),
            Self::PersonalAssistant(access) => Some(crate::agent_bus::operation_notices::Actor::PersonalAssistant {
                session: access.caller().session_id().as_str().into(),
            }),
        }
    }

    fn with_write<T>(
        self, snapshot: &AgentManagementSnapshot, effect: impl FnOnce() -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        match self {
            Self::Director => effect(),
            Self::PersonalAssistant(access) => access.with_write(snapshot, SETTINGS_CAPABILITY, |_| effect()),
        }
    }
}

struct View {
    session: Value,
    runtime: Option<AppServerManagedRuntimeStatus>,
    binding: Option<CutexAppServerRuntimeBinding>,
    profile: String,
    kind: crate::session::model::CutexSessionRuntimeBackend,
    settings: Settings,
}

fn load(
    context: ManagementRequestContext,
    repository: &EventRepository,
    id: &str,
) -> Result<View, &'static str> {
    let registry = (context.load_registry)().map_err(|_| "settings_unavailable")?;
    let session =
        owner_session_resource(id, &registry, context.load_runtime_status, repository, true)
            .map_err(|_| "settings_unavailable")?
            .ok_or("member_not_found")?;
    let view = load_current(context, id, session)?;
    if view.runtime.is_some()
        && view
            .binding
            .as_ref()
            .and_then(|binding| binding.current_launched_profile())
            .is_some_and(|launched| launched != view.profile)
    {
        return Err("profile_switch_pending");
    }
    Ok(view)
}

fn load_current(
    context: ManagementRequestContext,
    id: &str,
    session: Value,
) -> Result<View, &'static str> {
    let id = CutexSessionId::new(id).map_err(|_| "member_not_found")?;
    let row = record(&id)?;
    if session["revision"].as_u64() != Some(row.durable_revision()) {
        return Err("member_settings_changed");
    }
    let runtime = (context.load_runtime_status)(id.as_str())
        .map_err(|_| "settings_unavailable")?
        .filter(|runtime| {
            runtime.connected && runtime.runtime_generation == row.runtime_generation
        });
    if runtime.is_none() && row.runtime_pid.is_some() {
        return Err("runtime_unavailable");
    }
    let profile = row.profile.clone().ok_or("profile_unavailable")?;
    let settings = Settings::before_write(&session, runtime.as_ref())?;
    Ok(View {
        session,
        runtime,
        binding: row.app_server_runtime.clone(),
        profile,
        kind: row.runtime_backend,
        settings,
    })
}

fn native(
    context: ManagementRequestContext,
    id: &str,
    generation: u64,
    rpc_id: &str,
    method: &str,
    params: Value,
) -> Result<Value, ManagementNativeForwardError> {
    (context.forward_native_request)(
        id,
        json!({
            "id": rpc_id, "method": method, "params":params,
            "_cutexMemberSettingsGeneration":generation,
        }),
    )
}

fn profile_model_row(
    account: &crate::profiles::model::StoredAccount,
    model: &str,
) -> Result<Value, &'static str> {
    let profile = crate::profiles::catalog_api::models_resource(account)
        .map_err(|_| "catalog_unavailable")?;
    let models = profile["models"]
        .as_array()
        .filter(|models| !models.is_empty())
        .ok_or("catalog_unavailable")?;
    models
        .iter()
        .find(|row| row["id"] == model || row["requestModel"] == model)
        .cloned()
        .ok_or("invalid_model")
}

fn runtime_model_row(
    context: ManagementRequestContext,
    id: &str,
    generation: u64,
    model: &str,
    profile_model: &Value,
) -> Result<Value, &'static str> {
    let mut cursor = Value::Null;
    for _ in 0..32 {
        let response = native(
            context,
            id,
            generation,
            &Uuid::new_v4().to_string(),
            "model/list",
            json!({"limit":100,"includeHidden":true,"cursor":cursor}),
        )
        .map_err(|_| "catalog_unavailable")?;
        let rows = response
            .pointer("/result/data")
            .and_then(Value::as_array)
            .ok_or("catalog_unavailable")?;
        if let Some(row) = rows.iter().find(|row| {
            let matches = |value: &Value| {
                value.as_str().is_some_and(|candidate| {
                    candidate == model
                        || profile_model["id"] == candidate
                        || profile_model["requestModel"] == candidate
                })
            };
            matches(&row["id"]) || matches(&row["model"])
        }) {
            return Ok(row.clone());
        }
        cursor = response["result"]["nextCursor"].clone();
        if cursor.is_null() || rows.is_empty() {
            return Err("runtime_lacks_model");
        }
    }
    Err("catalog_unavailable")
}

fn selection_rows(
    context: ManagementRequestContext,
    id: &str,
    view: &View,
    model: &str,
    args: &Args,
    policy: UltrafastPolicy,
) -> Result<(Value, Value), &'static str> {
    let account = crate::profiles::store::account_by_key(&view.profile)
        .map_err(|_| "profile_unavailable")?
        .ok_or("profile_unavailable")?;
    if args.model.is_some() {
        // Explicit selection, even of the current name, requires both catalogs.
        let profile = profile_model_row(&account, model)?;
        let row = match &view.runtime {
            Some(runtime) => {
                runtime_model_row(context, id, runtime.runtime_generation, model, &profile)?
            }
            None => Value::Null,
        };
        return Ok((profile, row));
    }

    // The observed model may be a live alias missing from the account's
    // current catalog. Resetting speed needs no capability except for Always,
    // which must still enforce a supported or already active Ultrafast tier.
    if args.reasoning.is_none()
        && args
            .service_tier
            .as_deref()
            .is_none_or(|tier| canonical_tier(tier) == Some("default"))
        && policy != UltrafastPolicy::Always
    {
        return Ok((Value::Null, Value::Null));
    }

    let Some(runtime) = &view.runtime else {
        // Offline, only the account can prove an effort or non-default tier.
        return match profile_model_row(&account, model) {
            Ok(profile) => Ok((profile, Value::Null)),
            Err("invalid_model") => Ok((Value::Null, Value::Null)),
            Err(error) => Err(error),
        };
    };
    let generation = runtime.runtime_generation;
    match runtime_model_row(context, id, generation, model, &Value::Null) {
        Ok(row) => Ok((Value::Null, row)),
        Err("runtime_lacks_model") => {
            // Preserve established id/requestModel aliases. A display name
            // alone must never confer another model's capabilities.
            let profile = profile_model_row(&account, model).map_err(|_| "catalog_unavailable")?;
            let row = runtime_model_row(context, id, generation, model, &profile)?;
            Ok((profile, row))
        }
        Err(error) => Err(error),
    }
}

fn selected(
    context: ManagementRequestContext,
    id: &str,
    view: &View,
    args: &Args,
    policy: UltrafastPolicy,
) -> Result<(Settings, Option<UltrafastFailure>), &'static str> {
    use crate::session::model::CutexSessionRuntimeBackend::ClaudeSubscription;
    if view.kind.is_acp() {
        let features = &view.session["native"]["schema"]["capabilities"]["features"];
        let changes_live = features["threadSettingsUpdate"]
            .as_bool()
            .unwrap_or(features["textInputOnly"] == false);
        if view.runtime.is_none() || !changes_live {
            return Err("runtime_settings_fixed");
        }
        if args.service_tier.is_some() {
            return Err("service_tier_unavailable");
        }
    }
    if view.runtime.is_none() && view.kind == ClaudeSubscription {
        return Err("runtime_settings_offline");
    }
    let model = args
        .model
        .as_deref()
        .or(view.settings.model.as_deref())
        .or_else(|| {
            view.session
                .pointer("/effectiveNextLaunch/model")
                .and_then(Value::as_str)
        })
        .or_else(|| {
            view.session
                .pointer("/launchBinding/model")
                .and_then(Value::as_str)
        })
        .ok_or("settings_unavailable")?;
    let (profile_row, runtime_row) = selection_rows(context, id, view, model, args, policy)?;
    resolve_selection(view, args, policy, model, &profile_row, &runtime_row)
}

fn resolve_selection(
    view: &View,
    args: &Args,
    policy: UltrafastPolicy,
    model: &str,
    profile_row: &Value,
    runtime_row: &Value,
) -> Result<(Settings, Option<UltrafastFailure>), &'static str> {
    use UltrafastPolicy::{Always, Never};
    let live = view.runtime.is_some();
    if policy == Never
        && args.service_tier.as_deref() == Some("ultrafast")
        && view.settings.service_tier.as_deref() != Some("ultrafast")
    {
        return Err("director_ultrafast_disabled");
    }
    let model = runtime_row["model"]
        .as_str()
        .or_else(|| profile_row["requestModel"].as_str())
        .unwrap_or(model);
    let model_changed = args.model.is_some() && view.settings.model.as_deref() != Some(model);
    let mut after = view.settings.clone();
    if args.model.is_some() {
        after.model = Some(model.to_owned());
    }

    let offers_effort = |effort: &str| {
        if live {
            runtime_row["supportedReasoningEfforts"]
                .as_array()
                .is_some_and(|levels| {
                    levels
                        .iter()
                        .any(|level| level["reasoningEffort"] == effort)
                })
        } else {
            profile_row["supportedReasoningEfforts"]
                .as_array()
                .is_some_and(|levels| levels.iter().any(|level| level == effort))
        }
    };
    if let Some(effort) = args.reasoning.as_deref() {
        if !offers_effort(effort) {
            return Err("invalid_reasoning_effort");
        }
        after.reasoning_effort = Some(effort.to_owned());
    } else if model_changed
        && after
            .reasoning_effort
            .as_deref()
            .is_some_and(|level| !offers_effort(level))
    {
        let row = if live { runtime_row } else { profile_row };
        after.reasoning_effort = row["defaultReasoningEffort"]
            .as_str()
            .filter(|level| offers_effort(level))
            .map(str::to_owned);
    }

    let offers_tier = |tier: &str| {
        tier == "default"
            || (live
                && runtime_row["availableServiceTiers"]
                    .as_array()
                    .is_some_and(|rows| rows.iter().any(|row| row["id"] == tier)))
            || (!live
                && tier == "priority"
                && profile_row["serviceTiers"].as_array().is_some_and(|rows| {
                    rows.iter()
                        .any(|row| row["id"].as_str().and_then(canonical_tier) == Some(tier))
                }))
    };
    let availability = Availability::from_catalog(runtime_row);
    let force_ultrafast = policy == Always && offers_tier("ultrafast");
    let preserve_ultrafast = policy == Always
        && view.settings.service_tier.as_deref() == Some("ultrafast")
        && availability == Availability::Unknown;
    if preserve_ultrafast && model_changed {
        return Err("project_profile_ultrafast_required");
    }
    if let Some(tier) = args.service_tier.as_deref() {
        let tier = canonical_tier(tier).ok_or("invalid_service_tier")?;
        if (force_ultrafast || preserve_ultrafast) && tier != "ultrafast" {
            return Err("project_profile_ultrafast_required");
        }
        if !offers_tier(tier) {
            if policy == Always && tier == "ultrafast" && availability == Availability::Unknown {
                return Err("service_tier_unverified");
            }
            return Err("service_tier_unavailable");
        }
        after.service_tier = Some(tier.to_owned());
    } else if model_changed
        && after
            .service_tier
            .as_deref()
            .is_some_and(|tier| !offers_tier(tier))
    {
        after.service_tier = Some("default".into());
    }
    if force_ultrafast {
        after.service_tier = Some("ultrafast".into());
    } else if policy == Always && availability == Availability::Unsupported
        && (after.service_tier.as_deref() == Some("ultrafast")
            || (after.service_tier.is_none()
                && (runtime_row["defaultServiceTier"] == "ultrafast"
                    || profile_row["defaultServiceTier"] == "ultrafast")))
    {
        after.service_tier = Some("default".into());
    }
    if policy == Never
        && model_changed
        && after.service_tier.is_none()
        && (runtime_row["defaultServiceTier"] == "ultrafast"
            || profile_row["defaultServiceTier"] == "ultrafast")
    {
        return Err("director_ultrafast_disabled");
    }
    if policy == Never
        && after.service_tier.as_deref() == Some("ultrafast")
        && (model_changed || view.settings.service_tier != after.service_tier)
    {
        return Err("director_ultrafast_disabled");
    }
    let ultrafast_unapplied_reason = (policy == Always).then_some(match availability {
        Availability::Unsupported => UltrafastFailure::Unavailable,
        Availability::Supported | Availability::Unknown => UltrafastFailure::Unverified,
    });
    Ok((after, ultrafast_unapplied_reason))
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Receipt {
    request_sha: String,
    target_session_id: String,
    project_id: ProjectId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ultrafast_policy: Option<crate::agent_management::profile_scope::ResolvedUltrafastPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ultrafast_unapplied_reason: Option<UltrafastFailure>,
    actor: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    notice_actor: Option<crate::agent_bus::operation_notices::Actor>,
    action_id: String,
    effective_when: String,
    before: Settings,
    expected: Settings,
    observed_after: Option<Settings>,
    on_generation: Option<u64>,
    thread_id: Option<String>,
    before_observed_at: Option<String>,
    before_revision: Option<u64>,
    #[serde(default)]
    allow_reasoning_normalization: bool,
    #[serde(default)]
    terminal_unknown: bool,
    #[serde(default)]
    unknown_audit_published: bool,
    acknowledged: bool,
    changed_at: String,
    reverts_event_id: Option<String>,
    published: bool,
    refusal: Option<String>,
}

fn receipt_id(namespace: &str, action: &str) -> Uuid {
    let digest = Sha256::digest(format!("member-settings:{namespace}\0{action}"));
    Uuid::from_bytes(digest[..16].try_into().expect("SHA-256 prefix is 16 bytes"))
}

fn receipt_path(id: Uuid) -> anyhow::Result<PathBuf> {
    Ok(crate::config::paths::config_dir()?
        .join("runtime")
        .join("member-settings")
        .join(format!("{id}.json")))
}

fn read_receipt(id: Uuid) -> anyhow::Result<Option<Receipt>> {
    match std::fs::read(receipt_path(id)?) {
        Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn save_receipt(id: Uuid, receipt: &Receipt) -> anyhow::Result<()> {
    use crate::agent_bus::operation_notices::{Actor, Change, Fact, Setting, SettingsSummary};
    let mut value = serde_json::to_value(receipt)?;
    let actor = receipt.notice_actor.clone().or_else(|| (receipt.actor["kind"] == "owner").then_some(Actor::Owner));
    if let Some(actor) = actor.filter(|_| !receipt.terminal_unknown && receipt.refusal.is_none()) {
        if let Some(changes) = receipt.observed_after.as_ref().map(|after| receipt.before.changes(after))
            .filter(|changes| !changes.is_empty())
        {
            let mut summary = SettingsSummary::default();
            for (key, field) in [("model", Setting::Model), ("reasoningEffort", Setting::Effort)] {
                if let Some(diff) = changes.get(key) {
                    summary.change(field, diff["before"].as_str(), diff["after"].as_str().or(Some("default")));
                }
            }
            if let Some(diff) = changes.get("serviceTier") {
                summary.tier(diff["before"].as_str(), diff["after"].as_str().or(Some("default")));
            }
            let change = if receipt.effective_when == "nextTurn" {
                Change::LiveSettings
            } else {
                Change::NextLaunchSettings
            };
            let at = chrono::DateTime::parse_from_rfc3339(&receipt.changed_at)?.timestamp();
            value["operationNotice"] = serde_json::to_value(Fact::member(id.to_string(), at, receipt.before_revision,
                actor, change, receipt.target_session_id.clone(), Some(receipt.project_id.as_str().into()))
                .with_settings(summary))?;
        }
    }
    crate::config::atomic::write_private_pretty_json_atomic(
        &receipt_path(id)?,
        &value,
        "member settings receipt",
    )
}

fn refused(code: &str) -> Value {
    if code == INCOMPLETE {
        return json!({"ok":false,"code":code,"message":INCOMPLETE_MESSAGE});
    }
    json!({"ok":false,"code":code})
}

fn pending(id: Uuid, receipt: &Receipt) -> Value {
    json!({"ok":true,"state":"pending","code":"member_settings_outcome_pending",
        "actionId":receipt.action_id,"targetSessionId":receipt.target_session_id,"receiptId":id.to_string()})
}

fn publish(id: Uuid, mut receipt: Receipt, repository: &EventRepository) -> anyhow::Result<Value> {
    if let Some(ref refusal) = receipt.refusal {
        return Ok(refused(refusal));
    }
    let Some(after) = receipt.observed_after.as_ref() else {
        return Ok(pending(id, &receipt));
    };
    let changes = receipt.before.changes(after);
    let with_policy = |mut value: Value| {
        let failure = (after.service_tier.as_deref() != Some("ultrafast")).then(|| {
            receipt
                .ultrafast_unapplied_reason
                .unwrap_or(UltrafastFailure::Unavailable)
        });
        if let Some(outcome) = receipt
            .ultrafast_policy
            .and_then(|policy| policy.outcome_with_failure(failure))
        {
            value["ultrafastPolicy"] = outcome;
        }
        value
    };
    if changes.is_empty() {
        return Ok(
            with_policy(json!({"ok":true,"state":"unchanged","actionId":receipt.action_id,
            "targetSessionId":receipt.target_session_id,"effectiveWhen":receipt.effective_when})),
        );
    }
    if !receipt.published {
        append_audit(repository, id, &receipt, EVENT, changes)?;
        receipt.published = true;
        save_receipt(id, &receipt)?;
    }
    Ok(
        with_policy(json!({"ok":true,"state":"applied","actionId":receipt.action_id,"targetSessionId":receipt.target_session_id,
        "effectiveWhen":receipt.effective_when,"auditEventId":id.to_string()})),
    )
}

fn append_audit(
    repository: &EventRepository,
    event_id: Uuid,
    receipt: &Receipt,
    method: &str,
    changes: Map<String, Value>,
) -> anyhow::Result<()> {
    let mut params = json!({
        "actionId":receipt.action_id,"projectId":receipt.project_id,"targetSessionId":receipt.target_session_id,
        "actor":receipt.actor,"changedAt":receipt.changed_at,"effectiveWhen":receipt.effective_when,
    });
    if method == UNKNOWN_EVENT {
        params["code"] = json!(UNKNOWN);
        params["requestedChanges"] = Value::Object(changes);
    } else {
        params["changes"] = Value::Object(changes);
    }
    if let Some(ref original) = receipt.reverts_event_id {
        params["revertsEventId"] = json!(original);
    }
    repository.append(PendingEvent {
        cutex_session_id: receipt.target_session_id.clone(),
        host_id: crate::platform::host::current_host_name(),
        source: EventSource::Cutex,
        schema: None,
        correlation: EventCorrelation {
            management_request_id: Some(format!("member-settings-outbox:{event_id}")),
            ..Default::default()
        },
        native: None,
        cutex: Some(CutexMessage {
            method: method.into(),
            params,
        }),
    })?;
    Ok(())
}

fn publish_unknown(
    id: Uuid,
    mut receipt: Receipt,
    repository: &EventRepository,
    same_call: bool,
) -> anyhow::Result<Value> {
    let audit_id = receipt_id("unknown-audit", &id.to_string());
    if !receipt.unknown_audit_published {
        append_audit(
            repository,
            audit_id,
            &receipt,
            UNKNOWN_EVENT,
            receipt.before.changes(&receipt.expected),
        )?;
        receipt.unknown_audit_published = true;
        save_receipt(id, &receipt)?;
    }
    if same_call {
        return Ok(pending(id, &receipt));
    }
    if !receipt.terminal_unknown {
        receipt.terminal_unknown = true;
        save_receipt(id, &receipt)?;
    }
    Ok(json!({"ok":false,"state":"unknown","code":UNKNOWN,
        "actionId":receipt.action_id,"targetSessionId":receipt.target_session_id,
        "receiptId":id.to_string(),"auditEventId":audit_id.to_string()}))
}

fn settings_observation(
    receipt: &Receipt,
    context: ManagementRequestContext,
) -> Option<(Settings, bool)> {
    if let Some(generation) = receipt.on_generation {
        let runtime = (context.load_runtime_status)(&receipt.target_session_id).ok()??;
        if !runtime.connected
            || runtime.runtime_generation != generation
            || receipt.thread_id.as_deref() != Some(runtime.thread_id.as_str())
        {
            return None;
        }
        let from_update = runtime.thread_settings_source.as_deref()
            == Some("thread/settings/updated")
            && runtime.thread_settings_observed_at.is_some()
            && runtime.thread_settings_observed_at != receipt.before_observed_at;
        return Settings::current(&Value::Null, Some(&runtime))
            .ok()
            .map(|settings| (settings, from_update));
    }
    let id = CutexSessionId::new(receipt.target_session_id.as_str()).ok()?;
    let row = record(&id).ok()?;
    let value = json!({"runtimeDefaults":{
        "model":row.model_defaults,"reasoningEffort":row.reasoning_defaults,"serviceTier":row.service_tier
    }});
    let next_revision = receipt
        .before_revision
        .and_then(|revision| revision.checked_add(1));
    Settings::current(&value, None)
        .ok()
        .map(|settings| (settings, next_revision == Some(row.revision)))
}

fn settle(
    id: Uuid,
    receipt: Receipt,
    context: ManagementRequestContext,
    repository: &EventRepository,
    same_call: bool,
) -> anyhow::Result<Value> {
    settle_observed(id, receipt, repository, same_call, |r| {
        settings_observation(r, context)
    })
}

fn settle_observed(
    id: Uuid,
    mut receipt: Receipt,
    repository: &EventRepository,
    same_call: bool,
    observe: impl Fn(&Receipt) -> Option<(Settings, bool)>,
) -> anyhow::Result<Value> {
    if receipt.terminal_unknown {
        return publish_unknown(id, receipt, repository, false);
    }
    if receipt.observed_after.is_some() || receipt.refusal.is_some() {
        return publish(id, receipt, repository);
    }

    let deadline = Instant::now() + Duration::from_millis(if same_call { 750 } else { 0 });
    loop {
        if let Some((settings, fresh)) = observe(&receipt) {
            // Acknowledged model changes can normalize implicit reasoning. Learn
            // it only while the original write still holds the session lane.
            let normalized = same_call
                && receipt.acknowledged
                && receipt.on_generation.is_some()
                && receipt.allow_reasoning_normalization
                && settings.model == receipt.expected.model
                && settings.service_tier == receipt.expected.service_tier;
            let exact = settings == receipt.expected;
            if (fresh && (exact || normalized))
                || (receipt.on_generation.is_none() && receipt.acknowledged && exact)
            {
                receipt.observed_after = Some(settings);
                receipt.changed_at = chrono::Utc::now().to_rfc3339();
                save_receipt(id, &receipt)?;
                return publish(id, receipt, repository);
            }
        }
        if Instant::now() >= deadline {
            return publish_unknown(id, receipt, repository, same_call);
        }
        checked_operation!(RetrySleep, std::thread::sleep(Duration::from_millis(15)));
    }
}

fn apply(
    id: Uuid,
    mut receipt: Receipt,
    view: View,
    context: ManagementRequestContext,
    repository: &EventRepository,
    authority_fence: Option<crate::platform::lock_accounting::FileGuard>,
    persist_intent: impl FnOnce(&Receipt) -> anyhow::Result<()>,
) -> anyhow::Result<Value> {
    if receipt.before == receipt.expected {
        receipt.observed_after = Some(receipt.expected.clone());
        persist_intent(&receipt)?;
        drop(authority_fence);
        return publish(id, receipt, repository);
    }

    // Commit the authorized intent before giving up the roster fence. The
    // session lane still orders the effect and its observation. Exact replay
    // can settle the receipt if the process stops, without re-sending the write.
    persist_intent(&receipt)?;
    drop(authority_fence);
    let mut patch = receipt
        .before
        .patch(&receipt.expected, view.runtime.is_some());
    if let Some(runtime) = view.runtime {
        patch["threadId"] = json!(runtime.thread_id);
        match native(
            context,
            &receipt.target_session_id,
            runtime.runtime_generation,
            &id.to_string(),
            "thread/settings/update",
            patch,
        ) {
            Ok(response) if response.get("result").is_some() => receipt.acknowledged = true,
            Ok(_) => receipt.refusal = Some("runtime_settings_refused".into()),
            Err(ManagementNativeForwardError::BeforeForward(_)) => {
                receipt.refusal = Some("runtime_settings_not_forwarded".into())
            }
            Err(_) => {}
        }
    } else {
        let request = ValidatedCutexRequest {
            request_id: id.to_string(),
            method: "cutex/session/defaults/update".into(),
            params: json!({"patch":patch,"expectedRevision":view.session["revision"]}),
        };
        match dispatch_session_defaults_update(
            repository,
            context.mutate_session,
            &receipt.target_session_id,
            &view.session,
            &request,
        ) {
            Ok(_) => receipt.acknowledged = true,
            Err(error) if !error.outcome_unknown => receipt.refusal = Some(error.code),
            Err(_) => {}
        }
    }
    save_receipt(id, &receipt)?;
    settle(id, receipt, context, repository, true)
}

fn scope_receipt_key(id: Uuid) -> String {
    format!("member-settings-scope:{id}")
}

fn pa_notice_actor(request: &Forward) -> Option<crate::agent_bus::operation_notices::Actor> {
    let caller = request.invocation.caller_cutex_session.as_str();
    crate::personal_assistants::Store::open_default()
        .and_then(|store| store.for_session(caller))
        .ok()
        .filter(|row| row.enabled && row.session_id.as_deref() == Some(caller))
        .map(|_| crate::agent_bus::operation_notices::Actor::PersonalAssistant { session: caller.into() })
}

fn write_scope(
    roster: &AgentManagementStore,
    request: &Forward,
    id: Uuid,
    digest: &str,
    scope: Option<String>,
    actor: SettingsActor<'_>,
) -> anyhow::Result<Value> {
    let notice_actor = actor.notice(request);
    let _authority_fence = roster.lock_mutations()?;
    if read_receipt(id)?.is_some_and(|receipt| receipt.request_sha != digest) {
        return Ok(refused("action_id_payload_conflict"));
    }
    if matches!(actor, SettingsActor::Director)
        && !member_scope::local_active_session(&request.invocation.caller_cutex_session)
    {
        return Ok(refused("director_required"));
    }
    let snapshot = roster.directory_snapshot_shared()?;
    let authority = match actor.authority(&snapshot, request)? {
        Ok(authority) => authority,
        Err(code) => return Ok(refused(code)),
    };
    let key = scope_receipt_key(id);
    actor.with_write(&snapshot, || {
        Ok(roster.with_operation_state(true, |mut state, facts| {
            if let Some(previous) = state.tool_action_receipts.get(&key) {
                let response = if previous["digest"] == digest
                    && previous["projectId"] == authority.project.as_str()
                    && previous["targetSessionId"] == authority.target.as_str()
                {
                    previous["response"].clone()
                } else {
                    refused("action_id_payload_conflict")
                };
                return Ok((state, response, false));
            }
            let changed = member_scope::set(&mut state, &authority.project, &authority.target, scope)?;
            if let Some(notice_actor) = notice_actor.filter(|_| changed) {
                use crate::agent_bus::operation_notices::{Change, Fact};
                facts.push(Fact::member(key.clone(), chrono::Utc::now().timestamp(), Some(state.store_revision + 1),
                    notice_actor, Change::PermissionsChanged, authority.target.as_str().into(),
                    Some(authority.project.as_str().into())));
            }
            let response = json!({
                "ok":true, "state":if changed { "applied" } else { "unchanged" },
                "actionId":request.args.action_id, "targetSessionId":authority.target, "effectiveWhen":"immediate"
            });
            let mut receipt = json!({
                "digest":digest, "projectId":authority.project, "targetSessionId":authority.target, "response":response
            });
            if matches!(actor, SettingsActor::PersonalAssistant(_)) {
                receipt["actor"] = actor.audit(request);
            }
            state.tool_action_receipts.insert(key, receipt);
            Ok((state, response, true))
        })?)
    })
}

fn finish_scope(
    mut runtime_result: Value,
    roster: &AgentManagementStore,
    request: &Forward,
    id: Uuid,
    digest: &str,
    scope: Option<Option<String>>,
    project: &ProjectId,
    actor: SettingsActor<'_>,
) -> anyhow::Result<Value> {
    if let Some(scope) = scope.filter(|_| matches!(runtime_result["state"].as_str(), Some("applied" | "unchanged"))) {
        let mut scoped_request = request.clone();
        scoped_request.args.project_id = Some(project.clone());
        scoped_request.args.target = runtime_result["targetSessionId"].as_str()
            .ok_or_else(|| anyhow::anyhow!("member settings receipt has no target"))?.to_owned();
        let result = match write_scope(roster, &scoped_request, id, digest, scope, actor) {
            Err(error) if error.downcast_ref::<crate::personal_assistants::Fault>().is_some() => {
                refused(crate::personal_assistants::error_status(&error).1)
            }
            result => result?,
        };
        runtime_result["scopeState"] = json!(result["state"].as_str().unwrap_or("refused"));
        if result["ok"] != true {
            runtime_result["scopeCode"] = result["code"].clone();
        }
    }
    Ok(runtime_result)
}

pub(super) fn invoke(
    request: Forward,
    context: ManagementRequestContext,
    repository: &EventRepository,
) -> anyhow::Result<Value> {
    invoke_as(request, context, repository, SettingsActor::Director)
}

pub(crate) fn invoke_pa(
    access: &MemberAccess<'_>,
    args: Args,
    context: ManagementRequestContext,
) -> anyhow::Result<Value> {
    let request = Forward { invocation: access.caller().invocation().clone(), args };
    invoke_as(request, context, super::repository::management_v2_repository()?, SettingsActor::PersonalAssistant(access))
}

fn invoke_as(
    request: Forward,
    context: ManagementRequestContext,
    repository: &EventRepository,
    actor: SettingsActor<'_>,
) -> anyhow::Result<Value> {
    let args = &request.args;
    let id = receipt_id(&actor.receipt_namespace(&request), args.action_id.as_str());
    let digest = format!("{:x}", Sha256::digest(serde_json::to_vec(args)?));
    let runtime_change = args.model.is_some() || args.reasoning.is_some() || args.service_tier.is_some();
    let scope = match args.scope.as_ref().map(|value| member_scope::clean(value.as_deref())).transpose() {
        Ok(scope) => scope,
        Err(_) => return Ok(refused("invalid_scope")),
    };
    let roster = AgentManagementStore::open_default()?;
    if let SettingsActor::PersonalAssistant(access) = actor {
        let snapshot = roster.directory_snapshot_shared()?;
        access.check(&snapshot, SETTINGS_CAPABILITY)?;
    }
    if roster.snapshot_shared()?.tool_action_receipt(&scope_receipt_key(id))
        .is_some_and(|receipt| receipt["digest"] != digest)
    {
        return Ok(refused("action_id_payload_conflict"));
    }
    if let Some(receipt) = read_receipt(id)? {
        if receipt.request_sha != digest {
            return Ok(refused("action_id_payload_conflict"));
        }
        let project = receipt.project_id.clone();
        let lane = cutex_request_lock(&receipt.target_session_id)?;
        let _session = lane.reserve()?;
        let result = settle(id, read_receipt(id)?.unwrap_or(receipt), context, repository, false)?;
        drop(_session);
        return finish_scope(result, &roster, &request, id, &digest, scope, &project, actor);
    }
    if !args.model.as_deref().is_none_or(valid_argument)
        || !args.reasoning.as_deref().is_none_or(valid_argument)
        || !valid_argument(&args.target)
        || (!runtime_change && scope.is_none())
    {
        return Ok(refused("invalid_arguments"));
    }

    if !runtime_change {
        return write_scope(&roster, &request, id, &digest, scope.expect("validated scope-only input"), actor);
    }
    let snapshot = roster.directory_snapshot_shared()?;
    let authority = match actor.authority(&snapshot, &request)? {
        Ok(authority) => authority,
        Err(code) => return Ok(refused(code)),
    };
    let target = authority.target.as_str();
    let view = match load(context, repository, target) {
        Ok(view) => view,
        Err(code) => return Ok(refused(code)),
    };
    let (expected, ultrafast_unapplied_reason) =
        match selected(context, target, &view, args, authority.ultrafast.policy) {
            Ok(selection) => selection,
            Err(code) => return Ok(refused(code)),
        };
    let notice_actor = actor.notice(&request);

    // Host authority precedes the session lane (the same order used by
    // lifecycle). Catalog reads can wait on Native, so they run outside both.
    let _authority_fence = roster.lock_mutations()?;
    if roster.snapshot_shared()?.tool_action_receipt(&scope_receipt_key(id))
        .is_some_and(|receipt| receipt["digest"] != digest)
    {
        return Ok(refused("action_id_payload_conflict"));
    }
    let lane = cutex_request_lock(target)?;
    let _session = match lane.try_lock() {
        Ok(reservation) => reservation,
        Err(super::session_coordination::ReservationError::WouldBlock) => {
            return Ok(refused("member_busy"));
        }
        Err(error) => return Err(error.into()),
    };
    if let Some(receipt) = read_receipt(id)? {
        if receipt.request_sha != digest {
            return Ok(refused("action_id_payload_conflict"));
        }
        let project = receipt.project_id.clone();
        drop(_authority_fence);
        let result = settle(id, receipt, context, repository, false)?;
        drop(_session);
        return finish_scope(result, &roster, &request, id, &digest, scope, &project, actor);
    }
    let snapshot = roster.directory_snapshot_shared()?;
    if actor.authority(&snapshot, &request)?.ok().as_ref() != Some(&authority) {
        let code = match actor {
            SettingsActor::Director => "director_authority_changed",
            SettingsActor::PersonalAssistant(_) => "member_authority_changed",
        };
        return Ok(refused(code));
    }
    let fresh = match load_current(context, target, view.session.clone()) {
        Ok(fresh) => fresh,
        Err(code) => return Ok(refused(code)),
    };
    let occurrence = |view: &View| {
        view.runtime
            .as_ref()
            .map(|runtime| (runtime.thread_id.clone(), runtime.runtime_generation))
    };
    if view.profile != fresh.profile
        || view.kind != fresh.kind
        || view.settings != fresh.settings
        || view.binding != fresh.binding
        || occurrence(&view) != occurrence(&fresh)
    {
        return Ok(refused("member_settings_changed"));
    }
    let generation = view
        .runtime
        .as_ref()
        .map(|runtime| runtime.runtime_generation);
    let result = apply(
        id,
        Receipt {
            request_sha: digest.clone(),
            target_session_id: target.to_owned(),
            project_id: authority.project.clone(),
            ultrafast_policy: Some(authority.ultrafast),
            ultrafast_unapplied_reason,
            actor: actor.audit(&request),
            notice_actor,
            action_id: args.action_id.as_str().to_owned(),
            effective_when: if generation.is_some() {
                "nextTurn"
            } else {
                "nextStart"
            }
            .into(),
            allow_reasoning_normalization: args.reasoning.is_none()
                && view.settings.model != expected.model,
            before: view.settings,
            expected,
            observed_after: None,
            on_generation: generation,
            thread_id: view
                .runtime
                .as_ref()
                .map(|runtime| runtime.thread_id.clone()),
            before_observed_at: fresh
                .runtime
                .as_ref()
                .and_then(|runtime| runtime.thread_settings_observed_at.clone()),
            before_revision: view.session["revision"].as_u64(),
            terminal_unknown: false,
            unknown_audit_published: false,
            acknowledged: false,
            changed_at: chrono::Utc::now().to_rfc3339(),
            reverts_event_id: None,
            published: false,
            refusal: None,
        },
        fresh,
        context,
        repository,
        Some(_authority_fence),
        |receipt| actor.with_write(&snapshot, || save_receipt(id, receipt)),
    )?;
    drop(_session);
    finish_scope(result, &roster, &request, id, &digest, scope, &authority.project, actor)
}

fn valid_argument(value: &str) -> bool {
    !value.is_empty() && value.len() <= 256 && !value.chars().any(char::is_control)
}

fn operation_error(code: &str) -> UserInputExecutionError {
    UserInputExecutionError {
        stage: "member_settings".into(),
        code: code.into(),
        message: if code == INCOMPLETE { INCOMPLETE_MESSAGE } else { code }.into(),
        retryable: false,
        details: json!({}),
        outcome_unknown: false,
    }
}

pub(super) fn revert(
    context: ManagementRequestContext,
    repository: &EventRepository,
    target: &str,
    request: &ValidatedCutexRequest,
    owner: bool,
) -> Result<Value, UserInputExecutionError> {
    if !owner {
        return Err(operation_error("owner_required"));
    }
    let persist = |_: anyhow::Error| operation_error("member_settings_audit_unavailable");
    let original_id = request.params["eventId"]
        .as_str()
        .and_then(|s| Uuid::parse_str(s).ok())
        .ok_or_else(|| operation_error("invalid_arguments"))?;
    let lane = cutex_request_lock(target).map_err(persist)?;
    let _session = lane
        .reserve()
        .map_err(|_| operation_error("settings_unavailable"))?;
    let original = read_receipt(original_id)
        .map_err(persist)?
        .filter(|r| r.target_session_id == target && r.published)
        .ok_or_else(|| operation_error("member_settings_event_not_found"))?;
    let applied = original
        .observed_after
        .ok_or_else(|| operation_error("member_settings_event_not_found"))?;
    let id = receipt_id(&format!("owner:{target}"), &request.request_id);
    if let Some(receipt) = read_receipt(id).map_err(persist)? {
        if receipt.reverts_event_id.as_deref() != Some(original_id.to_string().as_str()) {
            return Err(operation_error("action_id_payload_conflict"));
        }
        return owner_result(settle(id, receipt, context, repository, false).map_err(persist)?);
    }
    let view = load(context, repository, target).map_err(operation_error)?;
    let mut expected = view.settings.clone();
    let mut inverse = Args {
        action_id: crate::agent_management::AgentActionId::new(&id.to_string())
            .map_err(|_| operation_error("invalid_arguments"))?,
        project_id: None,
        target: target.into(),
        scope: None,
        model: None,
        reasoning: None,
        service_tier: None,
    };
    for (name, before, after, current, desired, param) in [
        (
            "model",
            &original.before.model,
            &applied.model,
            &view.settings.model,
            &mut expected.model,
            &mut inverse.model,
        ),
        (
            "reasoningEffort",
            &original.before.reasoning_effort,
            &applied.reasoning_effort,
            &view.settings.reasoning_effort,
            &mut expected.reasoning_effort,
            &mut inverse.reasoning,
        ),
        (
            "serviceTier",
            &original.before.service_tier,
            &applied.service_tier,
            &view.settings.service_tier,
            &mut expected.service_tier,
            &mut inverse.service_tier,
        ),
    ] {
        if before == after {
            continue;
        }
        if current != after {
            return Err(operation_error("member_settings_revert_conflict"));
        }
        if view.runtime.is_some() && before.is_none() && name != "serviceTier" {
            return Err(operation_error(
                "member_settings_previous_value_unavailable",
            ));
        }
        *desired = before.clone();
        *param = before.clone();
    }
    selected(context, target, &view, &inverse,
        crate::agent_management::profile_scope::UltrafastPolicy::DirectorOptional).map_err(operation_error)?;
    let generation = view
        .runtime
        .as_ref()
        .map(|runtime| runtime.runtime_generation);
    owner_result(
        apply(
            id,
            Receipt {
                request_sha: original_id.to_string(),
                target_session_id: target.into(),
                project_id: original.project_id,
                ultrafast_policy: None,
                ultrafast_unapplied_reason: None,
                actor: json!({"kind":"owner"}),
                notice_actor: None,
                action_id: request.request_id.clone(),
                effective_when: if generation.is_some() {
                    "nextTurn"
                } else {
                    "nextStart"
                }
                .into(),
                before: view.settings.clone(),
                expected,
                observed_after: None,
                on_generation: generation,
                thread_id: view
                    .runtime
                    .as_ref()
                    .map(|runtime| runtime.thread_id.clone()),
                before_observed_at: view
                    .runtime
                    .as_ref()
                    .and_then(|runtime| runtime.thread_settings_observed_at.clone()),
                before_revision: view.session["revision"].as_u64(),
                terminal_unknown: false,
                unknown_audit_published: false,
                allow_reasoning_normalization: false,
                acknowledged: false,
                changed_at: chrono::Utc::now().to_rfc3339(),
                reverts_event_id: Some(original_id.to_string()),
                published: false,
                refusal: None,
            },
            view,
            context,
            repository,
            None,
            |receipt| save_receipt(id, receipt),
        )
        .map_err(persist)?,
    )
}

fn owner_result(result: Value) -> Result<Value, UserInputExecutionError> {
    if let Some(code) = result["code"].as_str().filter(|_| result["ok"] == false) {
        let mut error = operation_error(code);
        if code == UNKNOWN {
            error.outcome_unknown = true;
            error.details =
                json!({"receiptId":result["receiptId"],"auditEventId":result["auditEventId"]});
        }
        return Err(error);
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    const RESUMED_MEMBER: &str = "cutex.member";
    const RESUMED_THREAD: &str = "resumed-native-thread";
    const RESUMED_GENERATION: u64 = 8;

    thread_local! {
        static RESUMED_RUNTIME: std::cell::RefCell<Option<AppServerManagedRuntimeStatus>> =
            const { std::cell::RefCell::new(None) };
    }

    fn resumed_runtime(settings: Value) -> AppServerManagedRuntimeStatus {
        AppServerManagedRuntimeStatus {
            cutex_session_id: RESUMED_MEMBER.into(),
            thread_id: RESUMED_THREAD.into(),
            runtime_generation: RESUMED_GENERATION,
            connected: true,
            thread_settings: Some(settings),
            thread_settings_source: Some("thread/resume".into()),
            thread_settings_complete: false,
            thread_settings_observed_at: Some("2026-12-02T00:00:00Z".into()),
            claude_diagnostics: None,
            background_work: None,
            active_turn_id: None,
            active_turn_observed_at: None,
            thread_status: None,
            thread_status_observed_at: None,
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

    #[test]
    fn incomplete_resume_cannot_supply_before_values() {
        for (source, settings) in [
            (
                "thread/resume",
                json!({"model":"","effort":null,"serviceTier":null}),
            ),
            ("thread/resume", json!({"model":"model","serviceTier":null})),
            ("thread/resume", json!({"model":"model","effort":"high"})),
            (
                "thread/settings/updated",
                json!({"model":"model","effort":null,"serviceTier":null}),
            ),
        ] {
            let mut runtime = resumed_runtime(settings);
            runtime.thread_settings_source = Some(source.into());
            assert_eq!(
                Settings::before_write(&Value::Null, Some(&runtime)),
                Err(INCOMPLETE)
            );
        }
    }

    #[test]
    fn resumed_adapter_settings_distinguish_omitted_and_null_values() {
        // These are the manager's projected keys after mapping reasoningEffort to effort.
        let claude = resumed_runtime(json!({
            "model":"sonnet","modelProvider":"anthropic","effort":null,"serviceTier":null
        }));
        assert_eq!(
            Settings::before_write(&Value::Null, Some(&claude)),
            Ok(Settings {
                model: Some("sonnet".into()),
                ..Settings::default()
            })
        );
        for provider in ["dsh", "kimi", "antigravity"] {
            let mut runtime = resumed_runtime(json!({
                "model":"adapter-model","modelProvider":provider,"effort":"high"
            }));
            assert_eq!(
                Settings::before_write(&Value::Null, Some(&runtime)),
                Err(INCOMPLETE),
                "{provider}"
            );
            runtime.thread_settings_source = Some("thread/settings/updated".into());
            runtime.thread_settings_complete = true;
            assert_eq!(
                Settings::before_write(&Value::Null, Some(&runtime)),
                Ok(Settings {
                    model: Some("adapter-model".into()),
                    reasoning_effort: Some("high".into()),
                    service_tier: None,
                }),
                "{provider}"
            );
        }
    }

    #[test]
    fn member_settings_updates_model_and_effort_immediately_after_resume() {
        use crate::agent_management::{ManagedAgentRecord, ManagedAgentSpec, ProjectAuthority};
        use crate::profiles::{catalog_api, lifecycle, model, store};
        use crate::session::model::CutexSessionStore;

        let home = lifecycle::tests::TestHome::new();
        let cwd = home.root().display().to_string();
        let host = crate::platform::host::current_host_name();
        let repository = EventRepository::open(&home.root().join("events"), host.clone()).unwrap();
        let account = lifecycle::base_account("Fixture", model::CliKind::Codex, "manual");
        store::save_store(&model::AccountsStore {
            accounts: vec![account.clone()],
            ..Default::default()
        })
        .unwrap();
        let profile_dir = catalog_api::profile_dir(&account).unwrap();
        std::fs::create_dir_all(&profile_dir).unwrap();
        std::fs::write(
            profile_dir.join("config.toml"),
            "model_catalog_json = 'models.json'\n",
        )
        .unwrap();
        std::fs::write(
            profile_dir.join("models.json"),
            br#"{"models":[{"slug":"new-model"}]}"#,
        )
        .unwrap();

        let director = "cutex.director";
        let occurrence = "director-runtime";
        let mut sessions = CutexSessionStore::default();
        for (id, native_id) in [
            (director, "director-thread"),
            (RESUMED_MEMBER, RESUMED_THREAD),
        ] {
            let mut row = CutexSessionRecord::new(
                id.into(),
                Some(native_id.into()),
                host.clone(),
                cwd.clone(),
                Some(account.id.clone()),
            )
            .unwrap();
            row.current_runtime_agent_id = (id == director).then(|| occurrence.into());
            row.runtime_generation = RESUMED_GENERATION;
            sessions.sessions.insert(id.into(), row);
        }
        crate::session::store::save_cutex_session_store(&sessions).unwrap();
        let project = ProjectId::new("team").unwrap();
        let director_id = CutexSessionId::new(director).unwrap();
        let member_id = CutexSessionId::new(RESUMED_MEMBER).unwrap();
        AgentManagementStore::open_default()
            .unwrap()
            .with_state(true, |mut snapshot| {
                let at = crate::agent_management::now();
                snapshot.projects.insert(
                    project.clone(),
                    ProjectAuthority {
                        project_id: project.clone(),
                        authorized_director_session: director_id.clone(),
                        authority_epoch: 1,
                        updated_at: at.clone(),
                    },
                );
                snapshot.agents.insert(
                    member_id.clone(),
                    ManagedAgentRecord {
                        project_id: Some(project.clone()),
                        created_by_director_session: Some(director_id.clone()),
                        created_by_operator_session: None,
                        cutex_session_id: member_id,
                        native_session_id: RESUMED_THREAD.into(),
                        created_at: at,
                        retired_at: None,
                        spec: ManagedAgentSpec {
                            name: "Member".into(),
                            cwd: cwd.clone(),
                            profile: Some(account.id.clone()),
                            runtime_backend: "host".into(),
                            model: "old-model".into(),
                            reasoning: "medium".into(),
                            permissions: "default".into(),
                            approval_policy: "on-request".into(),
                            sandbox_mode: "workspace-write".into(),
                            memory_injection: true,
                            expose_to_im: false,
                            pin: false,
                            groups: Vec::new(),
                        },
                    },
                );
                Ok((snapshot, (), true))
            })
            .unwrap();

        let before = json!({
            "model": "old-model", "effort": "medium", "serviceTier": "priority",
            "cwd": cwd, "approvalPolicy": "on-request",
            "sandboxPolicy": {"type":"workspaceWrite"}
        });
        let mut partial = before.clone();
        partial.as_object_mut().unwrap().remove("serviceTier");
        RESUMED_RUNTIME.with(|runtime| {
            runtime.replace(Some(resumed_runtime(partial)))
        });
        let context = ManagementRequestContext {
            load_registry: || Ok(Default::default()),
            load_runtime_status: |id| {
                assert_eq!(id, RESUMED_MEMBER);
                Ok(RESUMED_RUNTIME.with(|runtime| runtime.borrow().clone()))
            },
            forward_native_request: |id, rpc| {
                assert_eq!(id, RESUMED_MEMBER);
                assert_eq!(rpc["_cutexMemberSettingsGeneration"], RESUMED_GENERATION);
                match rpc["method"].as_str() {
                    Some("model/list") => Ok(json!({"result":{"data":[{
                        "id":"new-model", "model":"new-model",
                        "supportedReasoningEfforts":[{"reasoningEffort":"high"}],
                        "availableServiceTiers":[{"id":"priority"}]
                    }]}})),
                    Some("thread/settings/update") => {
                        crate::platform::lock_accounting::check_slow_operation(
                            crate::platform::lock_accounting::SlowOperation::ThreadWait,
                        );
                        assert_eq!(
                            rpc["params"],
                            json!({
                                "threadId": RESUMED_THREAD, "model":"new-model", "effort":"high"
                            })
                        );
                        RESUMED_RUNTIME.with(|runtime| {
                            let mut runtime = runtime.borrow_mut();
                            let runtime = runtime.as_mut().unwrap();
                            let settings = runtime.thread_settings.as_mut().unwrap();
                            settings["model"] = rpc["params"]["model"].clone();
                            settings["effort"] = rpc["params"]["effort"].clone();
                            runtime.thread_settings_source = Some("thread/settings/updated".into());
                            runtime.thread_settings_observed_at =
                                Some("2026-12-02T00:00:01Z".into());
                            runtime.thread_settings_complete = true;
                        });
                        Ok(json!({"result":{}}))
                    }
                    _ => panic!("unexpected Native RPC: {rpc}"),
                }
            },
            ..super::super::server::personal_assistant_fixture_context()
        };
        let request = Forward {
            invocation: AgentManagementInvocation {
                caller_cutex_session: director_id,
                caller_runtime_agent_id: occurrence.into(),
            },
            args: serde_json::from_value(json!({
                "target": RESUMED_MEMBER, "action_id":"after-resume",
                "model":"new-model", "reasoning":"high"
            }))
            .unwrap(),
        };
        let reply = invoke(request.clone(), context, &repository).unwrap();
        assert_eq!(reply["code"], INCOMPLETE, "{reply}");
        assert!(reply["message"].as_str().unwrap().contains("conversation"));
        RESUMED_RUNTIME.with(|runtime| {
            runtime.borrow_mut().as_mut().unwrap().thread_settings = Some(before.clone())
        });

        let reply = invoke(request, context, &repository).unwrap();
        assert_eq!(reply["state"], "applied", "{reply}");
        assert_eq!(reply["effectiveWhen"], "nextTurn");
        let events = repository.page(Default::default()).unwrap().events;
        assert_eq!(events.len(), 1);
        let audit = events[0].cutex.as_ref().unwrap();
        assert_eq!(audit.method, EVENT);
        assert_eq!(
            audit.params["changes"],
            json!({
                "model":{"before":"old-model","after":"new-model"},
                "reasoningEffort":{"before":"medium","after":"high"}
            })
        );
        let mut expected = before;
        expected["model"] = json!("new-model");
        expected["effort"] = json!("high");
        let runtime = RESUMED_RUNTIME.with(|runtime| runtime.take().unwrap());
        assert_eq!(runtime.thread_settings.unwrap(), expected);
    }

    fn model_response() -> Value {
        json!({"result":{"data":[{"id":"model","serviceTiers":[
            {"id":"priority","name":"Fast","description":"Fast mode","extra":true},
            {"id":"ultrafast","name":"Ultrafast","description":"Ultrafast mode"},
            {"id":"flex","name":"Flex","description":"Flex mode"}
        ]}]}})
    }

    #[test]
    fn available_tiers_are_projected_from_runtime_policy() {
        let mut response = model_response();
        let features = json!({"data":[{"name":"fast_mode","enabled":false},
            {"name":"ultrafast_mode","enabled":true}]});
        let independent = json!({"supportsIndependentSpeedModes":true,"requirements":null});
        annotate_available_tiers(&mut response, Some(&independent), Some(&features), false);
        assert_eq!(
            response["result"]["data"][0]["availableServiceTiers"],
            json!([{"id":"ultrafast","name":"Ultrafast","description":"Ultrafast mode"}])
        );
        assert_eq!(
            response["result"]["data"][0]["serviceTiers"]
                .as_array()
                .unwrap()
                .len(),
            3
        );

        annotate_available_tiers(
            &mut response,
            Some(&json!({"requirements":null})),
            Some(&features),
            false,
        );
        assert_eq!(
            response["result"]["data"][0]["availableServiceTiers"],
            json!([])
        );
        let managed = json!({"supportsIndependentSpeedModes":true,
            "requirements":{"featureRequirements":{"ultrafast_mode":false}}});
        annotate_available_tiers(&mut response, Some(&managed), Some(&features), false);
        assert_eq!(
            response["result"]["data"][0]["availableServiceTiers"],
            json!([])
        );
    }

    #[test]
    fn old_catalog_preserves_fast_but_cannot_enable_ultrafast() {
        let mut response = model_response();
        annotate_available_tiers(&mut response, None, None, false);
        assert_eq!(
            response["result"]["data"][0]["availableServiceTiers"],
            json!([{"id":"priority","name":"Fast","description":"Fast mode"}])
        );
        let mut legacy = json!({"result":{"data":[{"additionalSpeedTiers":["fast"]}]}});
        annotate_available_tiers(&mut legacy, None, None, false);
        assert_eq!(
            legacy["result"]["data"][0]["availableServiceTiers"][0]["id"],
            "priority"
        );
    }

    fn offline() -> View {
        View {
            session: Value::Null,
            runtime: None,
            binding: None,
            profile: "Codex".into(),
            kind: crate::session::model::CutexSessionRuntimeBackend::Host,
            settings: Settings {
                model: Some("first".into()),
                reasoning_effort: Some("high".into()),
                service_tier: Some("priority".into()),
            },
        }
    }

    fn tier_fixture() -> (
        crate::profiles::lifecycle::tests::TestHome,
        View,
        ManagementRequestContext,
    ) {
        use crate::profiles::{catalog_api, lifecycle, model, store};
        let home = lifecycle::tests::TestHome::new();
        let account = lifecycle::base_account("Fixture", model::CliKind::Codex, "manual");
        store::save_store(&model::AccountsStore {
            accounts: vec![account.clone()],
            ..Default::default()
        })
        .unwrap();
        let dir = catalog_api::profile_dir(&account).unwrap();
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("config.toml"),
            "model_catalog_json = 'models.json'\n",
        )
        .unwrap();
        // An account display label is not a selectable model ID.
        std::fs::write(dir.join("models.json"),
            br#"{"models":[{"slug":"canonical","display_name":"live-alias"},{"slug":"account-only"}]}"#).unwrap();
        let mut view = offline();
        view.profile = account.id;
        view.settings.model = Some("live-alias".into());
        view.runtime = Some(resumed_runtime(json!({
            "model":"live-alias","effort":"high","serviceTier":"priority"
        })));
        let context = ManagementRequestContext {
            forward_native_request: |id, rpc| {
                assert_eq!(id, RESUMED_MEMBER);
                assert_eq!(rpc["_cutexMemberSettingsGeneration"], RESUMED_GENERATION);
                assert_eq!(rpc["method"], "model/list");
                Ok(json!({"result":{"data":[{
                    "id":"live-alias","model":"canonical",
                    "supportedReasoningEfforts":[{"reasoningEffort":"medium"}],
                    "availableServiceTiers":[{"id":"priority"}]
                }]}}))
            },
            ..super::super::server::personal_assistant_fixture_context()
        };
        (home, view, context)
    }

    fn tier_args(tier: &str) -> Args {
        serde_json::from_value(
            json!({"action_id":"tier-only","target":RESUMED_MEMBER,"serviceTier":tier}),
        )
        .unwrap()
    }

    #[test]
    fn tier_only_reset_does_not_reselect_the_current_model() {
        let (_home, view, mut context) = tier_fixture();
        context.forward_native_request =
            |_, _| panic!("ordinary reset needs no native model lookup");
        for tier in ["standard", "default"] {
            let result = selected(
                context,
                RESUMED_MEMBER,
                &view,
                &tier_args(tier),
                UltrafastPolicy::Never,
            );
            assert!(result.is_ok(), "{tier}: {result:?}");
            let (settings, _) = result.unwrap();
            assert_eq!(settings.service_tier.as_deref(), Some("default"));
            assert_eq!(settings.model, view.settings.model);
            assert_eq!(settings.reasoning_effort, view.settings.reasoning_effort);
            assert_eq!(view.settings.changes(&settings).len(), 1);
        }
    }

    #[test]
    fn tier_only_live_capabilities_do_not_require_account_model_membership() {
        use UltrafastPolicy::{DirectorOptional, Never};
        let (_home, view, context) = tier_fixture();
        let select = |args: &Args, policy| selected(context, RESUMED_MEMBER, &view, args, policy);
        let mut args = tier_args("priority");
        assert_eq!(select(&args, Never).unwrap().0, view.settings);
        args.reasoning = Some("medium".into());
        let after = select(&args, Never).unwrap().0;
        assert_eq!(after.model, view.settings.model);
        assert_eq!(after.reasoning_effort.as_deref(), Some("medium"));
        args.reasoning = Some("max".into());
        assert_eq!(select(&args, Never), Err("invalid_reasoning_effort"));
        assert_eq!(
            select(&tier_args("ultrafast"), Never),
            Err("director_ultrafast_disabled")
        );
        assert_eq!(
            select(&tier_args("ultrafast"), DirectorOptional),
            Err("service_tier_unavailable")
        );
        assert_eq!(
            select(&tier_args("bogus"), Never),
            Err("invalid_service_tier")
        );
    }

    #[test]
    fn reasoning_only_checks_effort_without_reselecting_model_or_tier() {
        let (_home, mut view, context) = tier_fixture();
        let mut args: Args = serde_json::from_value(json!({
            "action_id":"effort-only","target":RESUMED_MEMBER,"reasoning":"medium"
        }))
        .unwrap();
        assert!(args.model.is_none() && args.service_tier.is_none());
        for tier in [None, Some("default"), Some("priority"), Some("legacy-tier")] {
            view.settings.service_tier = tier.map(str::to_owned);
            let before = view.settings.clone();
            let (after, _) = selected(context, RESUMED_MEMBER, &view, &args, UltrafastPolicy::Never)
                .unwrap();
            assert_eq!(after.model, before.model);
            assert_eq!(after.service_tier, before.service_tier);
            assert_eq!(before.patch(&after, true), json!({"effort":"medium"}));
            args.reasoning = Some("max".into());
            assert_eq!(
                selected(context, RESUMED_MEMBER, &view, &args, UltrafastPolicy::Never),
                Err("invalid_reasoning_effort")
            );
            assert_eq!(view.settings, before);
            args.reasoning = Some("medium".into());
        }
        // A legacy tier may be carried forward but cannot be selected anew.
        args.service_tier = Some("legacy-tier".into());
        assert_eq!(
            selected(context, RESUMED_MEMBER, &view, &args, UltrafastPolicy::Never),
            Err("invalid_service_tier")
        );
    }

    #[test]
    fn tier_only_explicit_model_still_requires_both_catalogs() {
        let (_home, view, context) = tier_fixture();
        let mut args = tier_args("standard");
        for (model, error) in [
            ("live-alias", "invalid_model"),
            ("account-only", "runtime_lacks_model"),
        ] {
            args.model = Some(model.into());
            assert_eq!(
                selected(
                    context,
                    RESUMED_MEMBER,
                    &view,
                    &args,
                    UltrafastPolicy::Never
                ),
                Err(error)
            );
        }
        args.model = Some("canonical".into());
        assert_eq!(
            selected(
                context,
                RESUMED_MEMBER,
                &view,
                &args,
                UltrafastPolicy::Never
            )
            .unwrap()
            .0
            .model
            .as_deref(),
            Some("canonical")
        );
    }

    #[test]
    fn tier_only_requires_the_current_runtime_capability_and_honors_always() {
        use UltrafastPolicy::{Always, DirectorOptional, Never};
        let (_home, mut view, mut context) = tier_fixture();
        view.settings.service_tier = Some("default".into());
        let priority = tier_args("priority");
        let upgraded = selected(context, RESUMED_MEMBER, &view, &priority, Never)
            .unwrap()
            .0;
        assert_eq!(upgraded.service_tier.as_deref(), Some("priority"));
        assert_eq!(upgraded.model, view.settings.model);
        assert_eq!(upgraded.reasoning_effort, view.settings.reasoning_effort);
        context.forward_native_request = |_, _| {
            Ok(json!({"result":{"data":[
                {"id":"other","displayName":"live-alias","availableServiceTiers":[{"id":"priority"}]},
                {"id":"live-alias","availableServiceTiers":[{"id":"ultrafast"}]}
            ]}}))
        };
        assert_eq!(
            selected(context, RESUMED_MEMBER, &view, &priority, DirectorOptional),
            Err("service_tier_unavailable")
        );
        assert_eq!(
            selected(
                context,
                RESUMED_MEMBER,
                &view,
                &tier_args("standard"),
                Always
            ),
            Err("project_profile_ultrafast_required")
        );
        context.forward_native_request = |_, _| {
            Ok(json!({"result":{"data":[
                {"id":"other","displayName":"live-alias","availableServiceTiers":[{"id":"priority"}]}
            ]}}))
        };
        assert_eq!(
            selected(context, RESUMED_MEMBER, &view, &priority, Never),
            Err("catalog_unavailable")
        );
        view.runtime = None;
        assert_eq!(
            selected(context, RESUMED_MEMBER, &view, &priority, Never),
            Err("service_tier_unavailable")
        );
        let reset = selected(context, RESUMED_MEMBER, &view, &tier_args("default"), Never)
            .unwrap()
            .0;
        assert_eq!(reset, view.settings);
    }

    #[test]
    fn unlisted_effort_and_unknown_offline_tier_are_refused() {
        use crate::agent_management::profile_scope::UltrafastPolicy::{DirectorOptional, Never};
        let view = offline();
        let mut args: Args = serde_json::from_value(json!({"action_id":"demo","target":"member",
            "model":"second","reasoning":"max","serviceTier":"ultrafast"}))
        .unwrap();
        let row = json!({"supportedReasoningEfforts":["low"],"defaultReasoningEffort":"low"});
        assert_eq!(
            resolve_selection(&view, &args, Never, "second", &row, &Value::Null),
            Err("director_ultrafast_disabled")
        );
        assert_eq!(
            resolve_selection(&view, &args, DirectorOptional, "second", &row, &Value::Null),
            Err("invalid_reasoning_effort")
        );
        args.reasoning = Some("low".into());
        assert_eq!(
            resolve_selection(&view, &args, DirectorOptional, "second", &row, &Value::Null),
            Err("service_tier_unavailable")
        );
        args.reasoning = None;
        args.service_tier = None;
        let (settings, _) =
            resolve_selection(&view, &args, Never, "second", &row, &Value::Null).unwrap();
        assert_eq!(settings.model.as_deref(), Some("second"));
        assert_eq!(settings.reasoning_effort.as_deref(), Some("low"));
        assert_eq!(settings.service_tier.as_deref(), Some("default"));
    }

    #[test]
    fn project_ultrafast_forces_only_a_supported_live_model() {
        use crate::agent_management::profile_scope::UltrafastPolicy::{Always, Never};
        let mut view = offline();
        view.runtime = Some(resumed_runtime(Value::Null));
        let mut args: Args = serde_json::from_value(json!({"action_id":"demo","target":"member",
            "serviceTier":"default"})).unwrap();
        let supported = json!({"availableServiceTiers":[{"id":"ultrafast"}]});
        assert_eq!(resolve_selection(&view, &args, Always, "first", &Value::Null, &supported),
            Err("project_profile_ultrafast_required"));
        args.service_tier = None;
        let select = |policy, model: &Value| resolve_selection(&view, &args, policy, "first", &Value::Null, model).unwrap().0;
        assert_eq!(select(Always, &supported).service_tier.as_deref(), Some("ultrafast"));
        assert_eq!(select(Never, &supported).service_tier.as_deref(), Some("priority"));
        assert_eq!(select(Always, &Value::Null).service_tier.as_deref(), Some("priority"));
    }

    #[test]
    fn project_ultrafast_keeps_an_existing_tier_when_the_probe_is_incomplete() {
        use crate::agent_management::profile_scope::UltrafastPolicy::Always;
        let mut view = offline();
        view.runtime = Some(resumed_runtime(Value::Null));
        view.settings.service_tier = Some("ultrafast".into());
        let mut args: Args = serde_json::from_value(json!({"action_id":"demo","target":"member",
            "reasoning":"high","serviceTier":"default"})).unwrap();
        let incomplete = json!({"ultrafastAvailability":"unknown",
            "supportedReasoningEfforts":[{"reasoningEffort":"high"}]});
        assert_eq!(resolve_selection(&view, &args, Always, "first", &Value::Null, &incomplete),
            Err("project_profile_ultrafast_required"));
        args.service_tier = None;
        let (selection, _) = resolve_selection(&view, &args, Always, "first", &Value::Null, &incomplete).unwrap();
        assert_eq!(selection.service_tier.as_deref(), Some("ultrafast"));
    }

    #[test]
    fn project_ultrafast_member_settings_capability_and_receipt_matrix() {
        use crate::agent_management::profile_scope::{
            ResolvedUltrafastPolicy, UltrafastPolicy::Always, UltrafastPolicySource,
        };
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let repository = EventRepository::open(
            &std::env::temp_dir().join(format!("member-settings-{}", Uuid::new_v4())),
            crate::platform::host::current_host_name(),
        ).unwrap();
        let policy = ResolvedUltrafastPolicy {
            policy: Always,
            source: UltrafastPolicySource::Profile,
        };
        let requirements = json!({"supportsIndependentSpeedModes":true,"requirements":null});
        for (enabled, availability, unapplied_reason) in [
            (Some(true), "supported", Value::Null),
            (None, "unknown", json!("service_tier_unverified")),
            (Some(false), "unsupported", json!("service_tier_unavailable")),
        ] {
            let mut response = model_response();
            let features = enabled.map(|enabled| {
                json!({"data":[{"name":"ultrafast_mode","enabled":enabled}]})
            });
            annotate_available_tiers(&mut response, Some(&requirements), features.as_ref(), false);
            let row = &mut response["result"]["data"][0];
            row["supportedReasoningEfforts"] = json!([{"reasoningEffort":"low"}]);
            assert_eq!(row["ultrafastAvailability"], availability);
            for current in [Some("ultrafast"), Some("priority"), None] {
                let mut view = offline();
                view.runtime = Some(resumed_runtime(Value::Null));
                view.settings.service_tier = current.map(str::to_owned);
                for requested in [Some("default"), Some("fast"), None] {
                    let case = format!("{availability}, current={current:?}, requested={requested:?}");
                    let args: Args = serde_json::from_value(json!({
                        "action_id":"demo","target":"member","reasoning":"low","serviceTier":requested
                    })).unwrap();
                    let selection =
                        resolve_selection(&view, &args, Always, "first", &Value::Null, row);
                    let expected_tier = match (availability, current, requested) {
                        ("supported", _, Some(_)) | ("unknown", Some("ultrafast"), Some(_)) => {
                            assert_eq!(
                                selection,
                                Err("project_profile_ultrafast_required"),
                                "{case}",
                            );
                            continue;
                        }
                        ("supported", _, None) => Some("ultrafast"),
                        (_, _, Some("fast")) => Some("priority"),
                        (_, _, Some("default")) | ("unsupported", Some("ultrafast"), None) => {
                            Some("default")
                        }
                        _ => current,
                    };
                    let (after, ultrafast_unapplied_reason) = selection.expect(&case);
                    let mut patch = json!({"effort":"low"});
                    if expected_tier != current {
                        patch["serviceTier"] = json!(expected_tier);
                    }
                    assert_eq!(view.settings.patch(&after, true), patch, "{case}");

                    let mut receipt = uncertain_receipt(true);
                    receipt.ultrafast_policy = Some(policy);
                    receipt.ultrafast_unapplied_reason = ultrafast_unapplied_reason;
                    receipt.before = view.settings.clone();
                    receipt.expected = after.clone();
                    receipt.observed_after = Some(after);
                    let id = Uuid::new_v4();
                    let result = publish(id, receipt, &repository).unwrap();
                    let applied = expected_tier == Some("ultrafast");
                    let mut expected = json!({"policy":"always","source":"profile","applied":applied});
                    if !applied {
                        expected["reason"] = unapplied_reason.clone();
                    }
                    assert_eq!(result["ultrafastPolicy"], expected, "{case}");
                    let stored = read_receipt(id).unwrap().unwrap();
                    assert_eq!(result, publish(id, stored, &repository).unwrap(), "{case}");

                    if availability == "unknown" && current.is_none() && requested.is_none() {
                        let mut legacy: Value = serde_json::from_slice(
                            &std::fs::read(receipt_path(id).unwrap()).unwrap(),
                        ).unwrap();
                        assert!(
                            legacy.as_object_mut().unwrap().remove("ultrafastUnappliedReason").is_some()
                        );
                        let legacy_result =
                            publish(id, serde_json::from_value(legacy).unwrap(), &repository).unwrap();
                        assert_eq!(
                            legacy_result["ultrafastPolicy"]["reason"],
                            "service_tier_unavailable",
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn project_ultrafast_preserves_unset_tier_when_catalog_default_is_unverified() {
        use crate::agent_management::profile_scope::UltrafastPolicy::Always;
        let mut view = offline();
        view.runtime = Some(resumed_runtime(Value::Null));
        view.settings.service_tier = None;
        let mut response = model_response();
        let row = &mut response["result"]["data"][0];
        row["defaultServiceTier"] = json!("ultrafast");
        row["supportedReasoningEfforts"] = json!([{"reasoningEffort":"low"}]);
        annotate_available_tiers(&mut response, None, None, false);
        let row = &response["result"]["data"][0];
        let mut args: Args = serde_json::from_value(json!({
            "action_id":"demo","target":"member","reasoning":"low"
        })).unwrap();
        assert_eq!(row["ultrafastAvailability"], "unknown");
        let (after, reason) =
            resolve_selection(&view, &args, Always, "first", &Value::Null, row).unwrap();
        assert_eq!(after.service_tier, None);
        assert_eq!(view.settings.patch(&after, true), json!({"effort":"low"}));
        assert_eq!(reason, Some(UltrafastFailure::Unverified));
        args.service_tier = Some("ultrafast".into());
        assert_eq!(
            resolve_selection(&view, &args, Always, "first", &Value::Null, row),
            Err("service_tier_unverified"),
        );
    }

    #[test]
    fn stale_occurrence_or_former_director_cannot_change_members() {
        use crate::agent_management::ProjectAuthority;
        use crate::role_revision::Rfc3339;
        let director = CutexSessionId::new("cutex.director").unwrap();
        let project = ProjectId::new("team").unwrap();
        let mut snapshot = AgentManagementSnapshot::empty();
        snapshot.projects.insert(
            project.clone(),
            ProjectAuthority {
                project_id: project.clone(),
                authorized_director_session: director.clone(),
                authority_epoch: 1,
                updated_at: Rfc3339::new("2026-12-02T00:00:00Z").unwrap(),
            },
        );
        let mut caller = CutexSessionRecord::new(
            director.as_str().into(),
            None,
            crate::platform::host::current_host_name(),
            std::env::temp_dir().display().to_string(),
            None,
        )
        .unwrap();
        caller.current_runtime_agent_id = Some("current-runtime".into());
        let caller = std::sync::Arc::new(caller);
        let load = |_: &CutexSessionId| Ok(std::sync::Arc::clone(&caller));
        let mut request = Forward {
            invocation: AgentManagementInvocation {
                caller_cutex_session: director,
                caller_runtime_agent_id: "current-runtime".into(),
            },
            args: serde_json::from_value(
                json!({"action_id":"demo","target":"Worker","serviceTier":"priority"}),
            )
            .unwrap(),
        };
        assert_eq!(
            authorize_with(&snapshot, &request, load),
            Err("member_not_found")
        );
        request.invocation.caller_runtime_agent_id = "stale-runtime".into();
        assert_eq!(
            authorize_with(&snapshot, &request, load),
            Err("director_occurrence_changed")
        );
        request.invocation.caller_runtime_agent_id = "current-runtime".into();
        snapshot
            .projects
            .get_mut(&project)
            .unwrap()
            .authorized_director_session = CutexSessionId::new("cutex.new-director").unwrap();
        assert_eq!(
            authorize_with(&snapshot, &request, load),
            Err("director_required")
        );
    }

    fn uncertain_receipt(live: bool) -> Receipt {
        Receipt {
            request_sha: "test".into(),
            target_session_id: "cutex.member".into(),
            project_id: ProjectId::new("team").unwrap(),
            ultrafast_policy: None,
            ultrafast_unapplied_reason: None,
            actor: json!({"kind":"director","sessionId":"cutex.director"}),
            notice_actor: None,
            action_id: "test".into(),
            effective_when: if live { "nextTurn" } else { "nextStart" }.into(),
            before: Settings::default(),
            expected: Settings {
                service_tier: Some("priority".into()),
                ..Settings::default()
            },
            observed_after: None,
            on_generation: live.then_some(8),
            thread_id: live.then(|| "thread-member".to_string()),
            before_observed_at: live.then(|| "2026-12-02T00:00:00Z".to_string()),
            before_revision: Some(4),
            allow_reasoning_normalization: false,
            terminal_unknown: false,
            unknown_audit_published: false,
            acknowledged: false,
            changed_at: "2026-12-02T00:00:00Z".into(),
            reverts_event_id: None,
            published: false,
            refusal: None,
        }
    }

    #[test]
    fn confirmed_member_settings_receipt_reports_fast_from_an_unset_tier() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let id = Uuid::new_v4();
        let mut receipt = uncertain_receipt(true);
        receipt.actor = json!({"kind":"owner"});
        receipt.observed_after = Some(receipt.expected.clone());
        save_receipt(id, &receipt).unwrap();
        let stored: Value = serde_json::from_slice(&std::fs::read(receipt_path(id).unwrap()).unwrap()).unwrap();
        assert_eq!(stored["before"]["serviceTier"], Value::Null);
        assert_eq!(stored["operationNotice"]["settings_summary"], json!([
            {"field":"fast","before":"off","after":"on"}
        ]));
    }

    fn assert_uncertain_write_is_audited(live: bool) {
        let id = Uuid::new_v4();
        let root = std::env::temp_dir().join(format!("member-settings-{id}"));
        // Receipt paths use config_dir(), independent of EventRepository.
        // Keep settlement and replay on the same instance while peers change HOME.
        let _instance = crate::config::instance::scoped_test_selection(
            crate::config::instance::Selection::Custom(root.join("instance")),
        );
        let repo =
            EventRepository::open(&root, crate::platform::host::current_host_name()).unwrap();
        let receipt = uncertain_receipt(live);
        let applied = settle_observed(id, receipt, &repo, false, |r| {
            assert!(!r.acknowledged);
            Some((r.expected.clone(), true))
        })
        .unwrap();
        assert_eq!(applied["state"], "applied");
        assert_eq!(applied["auditEventId"], id.to_string());
        let replay = settle_observed(id, read_receipt(id).unwrap().unwrap(), &repo, false, |_| {
            panic!("settled receipts require no new observation")
        })
        .unwrap();
        assert_eq!(replay, applied);
        let events = repo.page(Default::default()).unwrap().events;
        assert_eq!(events.len(), 1);
        let audit = events[0].cutex.as_ref().unwrap();
        assert_eq!(audit.method, EVENT);
        assert_eq!(audit.params["changes"]["serviceTier"]["after"], "priority");
    }

    #[test]
    fn unacknowledged_native_timeout_recovers_a_confirmed_change() {
        assert_uncertain_write_is_audited(true);
    }

    #[test]
    fn unacknowledged_offline_write_recovers_a_confirmed_change() {
        assert_uncertain_write_is_audited(false);
    }

    #[test]
    fn stale_observation_produces_one_terminal_unknown_audit() {
        let id = Uuid::new_v4();
        let root = std::env::temp_dir().join(format!("member-settings-{id}"));
        // Receipt paths use config_dir(), independent of EventRepository.
        // Keep settlement and replay on the same instance while peers change HOME.
        let _instance = crate::config::instance::scoped_test_selection(
            crate::config::instance::Selection::Custom(root.join("instance")),
        );
        let repo =
            EventRepository::open(&root, crate::platform::host::current_host_name()).unwrap();
        let attempted = settle_observed(id, uncertain_receipt(true), &repo, false, |r| {
            Some((r.expected.clone(), false))
        })
        .unwrap();
        assert_eq!(attempted["code"], UNKNOWN);
        let replay = settle_observed(id, read_receipt(id).unwrap().unwrap(), &repo, false, |_| {
            panic!("terminal outcome cannot settle again")
        })
        .unwrap();
        assert_eq!(replay, attempted);
        let events = repo.page(Default::default()).unwrap().events;
        assert_eq!(events.len(), 1);
        let audit = events[0].cutex.as_ref().unwrap();
        assert_eq!(audit.method, UNKNOWN_EVENT);
        assert_eq!(audit.params["code"], UNKNOWN);
        assert_eq!(
            audit.params["requestedChanges"]["serviceTier"]["after"],
            "priority"
        );
        assert!(audit.params.get("changes").is_none());
    }

    #[test]
    fn audit_and_revert_registry_validate_strict_fields() {
        let event = json!({"method":EVENT,"params":{
            "actionId":"apply-1","projectId":"team","targetSessionId":"cutex.member",
            "actor":{"kind":"director","sessionId":"cutex.director"},
            "changedAt":"2026-12-02T00:00:00Z","effectiveWhen":"nextTurn",
            "changes":{"serviceTier":{"before":null,"after":"priority"}}
        }});
        assert!(super::super::contract_validation::validate_cutex_event_message(&event).is_ok());
        let mut forged = event;
        forged["params"]["changes"]["permissions"] = json!({"before":null,"after":"danger"});
        assert!(super::super::contract_validation::validate_cutex_event_message(&forged).is_err());
        let result = super::super::contract_validation::validate_cutex_request(&json!({
            "requestId":"rewind-1","method":REVERT,"params":{"eventId":Uuid::new_v4().to_string()}
        }));
        assert!(result.is_ok(), "{result:?}");
    }
}

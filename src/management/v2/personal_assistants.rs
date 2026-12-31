//! Typed owner endpoints for local Personal Assistants.
use crate::http::server::{write_json_response, SimpleHttpRequest};
use crate::management::{
    control_plane::HumanManagementPrincipal, server::ManagementRequestContext,
};
use crate::personal_assistants::{self as pa, host, Assistant, Config, Fault, Seat, Store, Update};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::net::TcpStream;
use std::collections::BTreeSet;

pub const PREFIX: &str = "/v2/personal-assistants";
pub(crate) const CALENDAR_IMPORT_MAX_BYTES: usize = 1024 * 1024;
pub(super) fn contacts_project(path: &str) -> Option<&str> {
    path.strip_prefix("/v2/projects/")?.strip_suffix("/assisting-personal-assistants")
        .filter(|id| !id.is_empty() && !id.contains('/'))
}
pub fn is_path(path: &str) -> bool {
    contacts_project(path).is_some() || path == PREFIX
        || path
            .strip_prefix(PREFIX)
            .is_some_and(|tail| tail.starts_with('/'))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Create {
    action_id: String,
    config: Config,
    #[serde(default)]
    permission_mode: Option<pa::runtime_policy::PermissionMode>,
    #[serde(default)]
    approval_rules: Option<pa::creation_rules::Choices>,
    #[serde(default)]
    project_creation: Option<pa::project_admin::ProjectCreationPolicyInput>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Edit {
    action_id: String,
    expected_revision: u64,
    change: Update,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Decision {
    action_id: String,
    expected_revision: u64,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CalendarSubscriptionInput {
    url: String,
    source_name: String,
    expected_revision: u64,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CalendarSubscriptionRevision {
    expected_revision: u64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CalendarSubscriptionSync {}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RequestFollowup {
    action_id: String,
    expected_revision: u64,
    followup: pa::request_results::Followup,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Confirm {
    action_id: String,
    expected_revision: u64,
    expected_assistant_revision: u64,
    director: Seat,
}
fn decode<T: serde::de::DeserializeOwned>(request: &SimpleHttpRequest) -> anyhow::Result<T> {
    decode_limited(request, 64 * 1024)
}
fn decode_limited<T: serde::de::DeserializeOwned>(
    request: &SimpleHttpRequest,
    maximum: usize,
) -> anyhow::Result<T> {
    if request.body.len() > maximum {
        return Err(Fault("body_too_large").into());
    }
    serde_json::from_slice(&request.body).map_err(|_| Fault("invalid_arguments").into())
}
fn page(path: &str) -> anyhow::Result<(String, usize)> {
    let cursor = crate::http::query::query_value(path, "cursor").unwrap_or_default();
    let limit = crate::http::query::query_value(path, "limit")
        .map(|v| v.parse::<usize>())
        .transpose()
        .map_err(|_| Fault("invalid_limit"))?
        .unwrap_or(50);
    if cursor.len() > 160 || !(1..=100).contains(&limit) {
        return Err(Fault("invalid_page").into());
    }
    Ok((cursor, limit))
}
fn numeric(cursor: &str, default: i64) -> anyhow::Result<i64> {
    if cursor.is_empty() {
        return Ok(default);
    }
    cursor
        .parse::<i64>()
        .ok()
        .filter(|n| *n >= 0)
        .ok_or_else(|| Fault("invalid_cursor").into())
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ListItem {
    #[serde(flatten)]
    assistant: Value,
    availability: &'static str,
    availability_reason: Option<&'static str>,
    active_profile: Option<String>,
    capability_details: Value,
    runtime: Value,
    lifecycle: pa::lifecycle::State,
    name_sync: Option<pa::naming_host::NameSync>,
}

fn list_item(store:&Store,row: Assistant, scopes: &pa::readiness::RemoteScopes) -> anyhow::Result<ListItem> {
    let record = row
        .session_id
        .as_deref()
        .map(crate::session::store::shared_session_row)
        .transpose()?
        .flatten();
    let (availability, availability_reason) =
        pa::readiness::availability_details(&row, record.as_deref());
    let mut assistant = serde_json::to_value(&row)?;
    assistant["config"]["chatBubble"] = json!(crate::chat_bubbles::assistant_selection(store, &row.id)?);
    Ok(ListItem {
        lifecycle:pa::lifecycle::status(store,&row.id)?,
        name_sync:pa::naming_host::status(store,&row.id)?,
        capability_details: pa::readiness::capability_details_with_scopes(&row, availability, scopes),
        runtime: pa::runtime_policy::view(&row, record.as_deref()),
        assistant,
        availability,
        availability_reason,
        active_profile: record.and_then(|r| r.profile.clone()),
    })
}
fn view(store: &Store, row: Assistant) -> anyhow::Result<Value> {
    let mut overlaps = store.overlap(&row)?;
    let more = overlaps.len() > 100;
    overlaps.truncate(100);
    let scopes = pa::readiness::remote_scopes(std::slice::from_ref(&row));
    let item = list_item(store,row,&scopes)?;
    Ok(
        json!({"assistant":item.assistant,"overlaps":overlaps,"moreOverlaps":more,"availability":item.availability,
        "availabilityReason":item.availability_reason,"activeProfile":item.active_profile,
        "capabilities":pa::capabilities(), "capabilityDetails":item.capability_details,"runtime":item.runtime,"lifecycle":item.lifecycle,"nameSync":item.name_sync}),
    )
}

fn creation_view(store:&Store,row:Assistant)->anyhow::Result<Value> {
    let rules=row.session_id.as_deref().map(|session| {
        crate::approvals::ApprovalStore::open_default()?.subject_rule_view(session)
    }).transpose()?;
    let mut result=view(store,row)?;
    result["approvalRules"]=json!(rules);
    Ok(result)
}

fn request_list(
    store: &Store,
    assistant: Option<&str>,
    path: &str,
    cursor: &str,
    limit: usize,
) -> anyhow::Result<Value> {
    let query = |key| crate::http::query::query_value(path, key);
    let project = match (query("instanceId"), query("projectId")) {
        (Some(instance_id), Some(project_id)) => Some(pa::ProjectRef {
            instance_id,
            project_id,
        }),
        (None, None) => None,
        _ => return Err(Fault("invalid_project_ref").into()),
    };
    let state = query("state")
        .map(|v| serde_json::from_value(json!(v)))
        .transpose()
        .map_err(|_| Fault("invalid_request_state"))?;
    let epoch = query("directorEpoch")
        .map(|v| v.parse::<i64>())
        .transpose()
        .map_err(|_| Fault("invalid_director_seat"))?;
    let filter = pa::owner_views::RequestFilter {
        assistant,
        project,
        director: query("directorSessionId"),
        epoch,
        state,
    };
    store.owner_requests(filter, numeric(cursor, i64::MAX)?, limit)
}
fn dispatch(
    request: &SimpleHttpRequest,
    principal: &HumanManagementPrincipal,
    context: &ManagementRequestContext,
) -> anyhow::Result<(u16, Value)> {
    let clean = request.path.split('?').next().unwrap_or("");
    if let Some(project) = contacts_project(clean) {
        pa::require(request.method == "GET", "route_not_found")?;
        return pa::host::read_directory(|roster| {
            pa::host::seat(roster, project)?;
            let state = crate::asks::store::AskStore::open_default()?.overview(crate::asks::overview::Scope::Controls)?;
            Ok((200, json!({"items":pa::project_contacts::list(project, &state)?})))
        });
    }
    let tail = clean.strip_prefix(PREFIX).ok_or(Fault("route_not_found"))?;
    let parts: Vec<_> = tail
        .strip_prefix('/')
        .map(|s| s.split('/').collect())
        .unwrap_or_default();
    let (cursor, limit) = page(&request.path)?;
    if request.method == "GET" && parts.as_slice() == ["overview"] {
        let query = |key| crate::http::query::query_value(&request.path, key);
        let overview = pa::overview::read(pa::overview::Query {
            assistant_id: query("assistantId"),
            date: query("date"),
            timezone: query("timezone"),
            awaiting_owner_cursor: query("awaitingOwnerCursor"),
            in_progress_cursor: query("inProgressCursor"),
            agenda_cursor: query("agendaCursor"),
            brief_cursor: query("briefCursor"),
            limit,
        })?;
        let mut value=serde_json::to_value(overview)?;
        if Store::present()? {
            use pa::crosshost_outbox::{page_filtered,Section};
            let db=Store::open_default()?;
            let assistant=query("assistantId");
            for (section,cursor_key,field) in [
                (Section::AwaitingOwner,"remoteOwnerCursor","remoteAwaitingOwner"),
                (Section::InProgress,"remoteInProgressCursor","remoteInProgress"),
            ] {
                let after=query(cursor_key).map(|v|v.parse::<i64>().map_err(|_|Fault("invalid_cursor"))).transpose()?.unwrap_or_default();
                let (items,next)=page_filtered(&db,assistant.as_deref(),after,limit,None,section)?;
                if !items.is_empty() || next.is_some() {value[field]=json!({"items":items,"nextCursor":next});}
            }
        }
        return Ok((200, value));
    }
    let store = Store::open_default()?;
    if let [id, "communications"] | [id, "communications", _] = parts.as_slice() {
        pa::require(crate::management::users::caller_is_explicit_owner(), "owner_required")?;
        let query = |key| crate::http::query::query_value(&request.path, key);
        return match (request.method.as_str(), parts.as_slice()) {
            ("GET", [_, "communications"]) => Ok((200, pa::communications::page(
                &store, id, &cursor, &query("mentionWakeCursor").unwrap_or_default(), limit,
            )?)),
            ("PATCH", [_, "communications"]) => Ok((200, pa::communications::patch(&store, id, &decode(request)?)?)),
            ("GET", [_, "communications", "preview"]) => {
                let reference = pa::communications::AssistantRef {
                    instance_id: query("targetInstanceId").ok_or(Fault("invalid_arguments"))?,
                    assistant_id: query("targetAssistantId").ok_or(Fault("invalid_arguments"))?,
                };
                let operation = query("operation").ok_or(Fault("invalid_arguments"))?;
                Ok((200, pa::communications::preview(&store, id, reference, &operation)?))
            }
            ("GET", [_, "communications", "recent"]) => {
                let limit = if query("limit").is_some() { limit } else { 10 };
                Ok((200, pa::communications::recent(&store, id, limit)?))
            }
            _ => Err(Fault("route_not_found").into()),
        };
    }
    // The previews and coverage explanation use a committed read snapshot and
    // never run the ordinary GET refresh that materializes project scopes.
    if let ("GET", [id, "project-rules", "migration", "rollback", "preview"]) =
        (request.method.as_str(), parts.as_slice())
    {
        pa::require(crate::management::users::caller_is_owner(), "owner_required")?;
        return Ok((200, store.preview_legacy_project_rules_restore(id)?));
    }
    if let [id, "project-rules", "resolution"] = parts.as_slice() {
        if request.method == "GET" {
            pa::require(crate::management::users::caller_is_owner(), "owner_required")?;
            let query = |key| crate::http::query::query_value(&request.path, key);
            let reference = match (query("instanceId"), query("projectId")) {
                (Some(instance_id), Some(project_id)) => Some(pa::ProjectRef { instance_id, project_id }),
                (None, None) => None,
                _ => return Err(Fault("invalid_project_ref").into()),
            };
            let compare = match query("compare").as_deref() {
                Some("legacy") => true, None => false,
                _ => return Err(Fault("invalid_project_rules_compare").into()),
            };
            return Ok((200, store.project_rules_resolution(id, reference, &cursor, limit, compare)?));
        }
    }
    if request.method == "POST" {
        if let [id, "project-rules", "preview"] = parts.as_slice() {
            pa::require(crate::management::users::caller_is_owner(), "owner_required")?;
            #[derive(Deserialize)] #[serde(deny_unknown_fields)]
            struct Input { rules: Option<Vec<pa::project_rules::Rule>> }
            let input: Input = decode_limited(request, 2*1024*1024)?;
            return Ok((200, store.preview_project_rules(id, input.rules.as_deref())?));
        }
        if parts.as_slice() == ["project-folders", "preview"] {
            pa::require(crate::management::users::caller_is_owner(), "owner_required")?;
            #[derive(Deserialize)] #[serde(rename_all="camelCase",deny_unknown_fields)]
            struct Input {expected_revision: u64, folders: Vec<pa::project_scope::Folder>}
            let input: Input = decode_limited(request, 2*1024*1024)?;
            return Ok((200, store.preview_project_folder_change(input.expected_revision, &input.folders)?));
        }
    }
    if parts.as_slice() == ["cross-host", "project-rule-edit"] && request.method == "GET" {
        let query = |key| crate::http::query::query_value(&request.path, key).ok_or(Fault("invalid_arguments"));
        return Ok((200, pa::owner_rule_edits::receipt(&query("homeInstanceId")?, &query("assistantId")?,
            &query("epoch")?, &query("actionId")?)?));
    }
    if parts.as_slice() == ["cross-host","project-rules"] && request.method == "POST" {
        return Ok((200, pa::owner_rule_edits::owner_forward(decode_limited(request, 2*1024*1024)?)?));
    }
    if parts.as_slice() == ["cross-host","request-decision"] && request.method == "POST" {
        return Ok((200, pa::crosshost_requests::decide(&store,decode(request)?)?));
    }
    if parts.as_slice() == ["cross-host","expired-decision"] && request.method == "POST" {
        return Ok((200,pa::crosshost_outbox::renew(&store,decode(request)?)?));
    }
    if parts.as_slice() == ["owner-settings"] {
        pa::require(crate::management::users::caller_is_owner(), "owner_required")?;
        return match request.method.as_str() {
            "GET" => Ok((200,json!(pa::owner_settings::read(&store)?))),
            "PATCH" => Ok((200,json!(pa::owner_settings::patch_as_owner(&store,principal,&decode(request)?)?))),
            _ => Err(Fault("route_not_found").into()),
        };
    }
    let scope_refresh_pending=if request.method=="GET" {
        !pa::project_scope::refresh_read(&store).unwrap_or(false)
    } else {pa::project_scope::refresh(&store)?;false};
    let actor = "owner";
    let result:anyhow::Result<(u16,Value)>=match (request.method.as_str(), parts.as_slice()) {
        ("GET", []) => {
            let items = store.list(&cursor, limit)?;
            let scopes = pa::readiness::remote_scopes(&items);
            let next = items.last().map(|r| r.id.clone());
            let items = items
                .into_iter()
                .map(|row|list_item(&store,row,&scopes))
                .collect::<anyhow::Result<Vec<_>>>()?;
            Ok((
                200,
                json!({"items":items,"nextCursor":next,"homeInstanceId":crate::management::instance::instance_id()}),
            ))
        }
        ("POST", []) => {
            let a: Create = decode(request)?;
            let project_creation = a.project_creation.map(|policy| policy.prepare());
            let row = host::with_directory(|dir| {
                store.begin_agent_with_creation_options(actor, &a.action_id, a.config, a.permission_mode, a.approval_rules, project_creation, |cfg| {
                    host::preflight_registry_name(cfg)?;
                    host::validate_scope(cfg, dir)?;
                    pa::readiness::validate_profile(&cfg.profile)
                })
            })?;
            match host::provision(&store, &row.id, principal, context) {
                Ok(ready) => Ok((201, creation_view(&store, ready)?)),
                Err(e)
                    if e.downcast_ref::<Fault>()
                        .is_some_and(|e| e.0 == "provisioning_in_progress") =>
                {
                    Ok((202, creation_view(&store, store.get(&row.id)?)?))
                }
                Err(e) => Err(e),
            }
        }
        ("GET", ["create-options"]) => Ok((200, pa::readiness::create_options()?)),
        ("GET", ["requests"]) => Ok((
            200,
            request_list(&store, None, &request.path, &cursor, limit)?,
        )),
        ("GET", ["project-folders"]) => Ok((200,json!(store.project_folders()?))),
        ("GET", [id,"project-rules"]) => {
            pa::require(crate::management::users::caller_is_owner(), "owner_required")?;
            if !scope_refresh_pending && store.get(id)?.project_rules.is_none() {
                host::with_directory(|snapshot| {
                    store.reconcile_project_catalog(snapshot)?;
                    store.auto_migrate_project_rules(id)
                })?;
            }
            Ok((200, store.project_rules_view(id)?))
        }
        ("PUT", [id,"project-rules"]) | ("POST", [id,"project-rules","migration","confirm"]) => {
            pa::require(crate::management::users::caller_is_owner(), "owner_required")?;
            let input: pa::project_rules::WriteRules = decode_limited(request, 2*1024*1024)?;
            Ok((200, host::with_directory(|snapshot| {
                store.reconcile_project_catalog(snapshot)?;
                store.save_project_rules(id, &input)
            })?))
        }
        ("POST", [id,"project-rules","migration","rollback"]) => {
            pa::require(crate::management::users::caller_is_owner(), "owner_required")?;
            let input: pa::project_rules::RestoreLegacy = decode(request)?;
            Ok((200, host::with_directory(|snapshot| {
                store.reconcile_project_catalog(snapshot)?;
                store.restore_legacy_project_rules(id, &input)
            })?))
        }
        ("PUT", ["project-folders"]) => {
            #[derive(Deserialize)] #[serde(rename_all="camelCase",deny_unknown_fields)]
            struct Input { action_id:String, expected_revision:u64, folders:Vec<pa::project_scope::Folder> }
            let a:Input=decode_limited(request,2*1024*1024)?;
            Ok((200,json!(store.save_project_folders(&a.action_id,a.expected_revision,&a.folders)?)))
        }
        ("GET", [id,"remote-projects"]) => {
            store.get(id)?.require_active()?;
            let instance=crate::http::query::query_value(&request.path,"instanceId").ok_or(Fault("invalid_project_ref"))?;
            let v=crate::peers::pa_scope::source_projects(id,&instance,&cursor,limit).map_err(|e|match e.code.as_str(){
                "invalid_cursor"=>Fault("invalid_cursor"), "catalog_changed"=>Fault("revision_conflict"),
                "owner_pair_mismatch"|"peer_not_found"|"outside_scope"=>Fault("project_outside_scope"),
                _=>Fault("assistant_unavailable"),
            })?;
            Ok((200,v))
        }
        ("GET", [id,"project-scope"]) => Ok((200,store.project_scope_view(id,&cursor,limit)?)),
        ("GET", [id,"project-scope","effective"]) => {
            let v=store.project_scope_view(id,&cursor,limit)?;
            Ok((200,json!({"items":v["effective"],"nextCursor":v["nextCursor"],"revision":v["revision"],"ready":v["ready"],"reason":v["reason"]})))
        }
        ("PUT", [id,"project-scope"]) => {
            #[derive(Deserialize)] #[serde(rename_all="camelCase",deny_unknown_fields)]
            struct Input {action_id:String,expected_revision:u64,rules:Vec<pa::project_scope::Rule>,include:BTreeSet<pa::ProjectRef>,exclude:BTreeSet<pa::ProjectRef>}
            let a:Input=decode_limited(request,2*1024*1024)?;
            Ok((200,store.save_project_scope(id,&a.action_id,a.expected_revision,&a.rules,&a.include,&a.exclude)?))
        }
        ("GET", [id]) => Ok((200, view(&store, store.get(id)?)?)),
        ("GET", [id,"project-actions"]) => Ok((200,
            crate::agent_management::AgentManagementProvider::open_default()?
                .personal_assistant_project_actions(&store,id,&cursor,limit)?)),
        ("GET", [id,"self-actions"]) => {
            pa::require(crate::management::users::caller_is_owner(),"owner_required")?;
            Ok((200,pa::self_actions::owner_page(&store,id,numeric(&cursor,i64::MAX)?,limit)?))
        },
        ("POST", [id,"self-actions","settle"]) => {
            pa::require(crate::management::users::caller_is_owner(),"owner_required")?;
            #[derive(Deserialize)] #[serde(rename_all="camelCase",deny_unknown_fields)]
            struct Input {action_id:String,settlement:pa::self_settlement::SettlementRequest}
            let input:Input=decode(request)?;
            Ok((200,(context.settle_pa_self_action)(principal,id,&input.action_id,&input.settlement,context)?))
        },
        ("POST", [id,operation]) if matches!(*operation,"archive"|"restore") => {
            let a:Decision=decode(request)?;
            let input=pa::lifecycle::Request{action_id:a.action_id,expected_revision:a.expected_revision,
                operation:if *operation=="archive" {pa::lifecycle::Operation::Archive}else{pa::lifecycle::Operation::Restore}};
            let receipt=pa::lifecycle_host::run(&store,id,&input,principal,context)?;
            Ok((200,json!(receipt)))
        }
        ("PATCH", [id]) => {
            let a: Edit = decode(request)?;
            if matches!(&a.change, Update::ChatBubble { .. }) {
                pa::require(crate::management::users::caller_is_explicit_owner(), "owner_required")?;
                let row = store.configure(actor, id, &a.action_id, a.expected_revision, &a.change, |_| Ok(()))
                    .map_err(crate::chat_bubbles::storage_error)?;
                return Ok((200, view(&store, row)?));
            }
            if matches!(&a.change, Update::ProjectCreation { .. } | Update::ProjectRoles { .. }
                | Update::StandaloneAgents { .. } | Update::ProfileAccess { .. } | Update::Parity { .. } | Update::ProfileAccessAll { .. }) {
                pa::require(crate::management::users::caller_is_explicit_owner(), "owner_required")?;
            }
            let _provision=store.provisioning_lock(id)?;
            let desired=match &a.change {Update::Name{name}|Update::Settings{name,..}|Update::ScopedSettings{name,..}=>Some(name.as_str()),_=>None};
            let intent=if let Some(name)=desired {pa::naming_host::prepare_locked(&store,id,name,&a.action_id)?}else{None};
            if intent.is_none() {pa::naming_host::reconcile_locked(&store,id,principal,context)?;}
            let row = if matches!(
                a.change,
                Update::Settings { .. } | Update::ScopedSettings { .. }
            ) {
                host::with_directory(|dir| {
                    store.configure_named(
                        actor,
                        id,
                        &a.action_id,
                        a.expected_revision,
                        &a.change,
                        intent.as_ref(),
                        |cfg| host::validate_scope(cfg, dir),
                    )
                })?
            } else {
                store.configure_named(
                    actor,
                    id,
                    &a.action_id,
                    a.expected_revision,
                    &a.change,
                    intent.as_ref(),
                    |_| Ok(()),
                )?
            };
            pa::naming_host::reconcile_locked(&store,id,principal,context)?;
            Ok((200, view(&store, row)?))
        }
        ("GET", [id,"scope-rules"]) => Ok((200,pa::phase1::scope_view(&store.get(id)?))),
        ("PUT", [id,"scope-rules"]) => {
            #[derive(Deserialize)] #[serde(rename_all="camelCase",deny_unknown_fields)]
            struct Input {action_id:String,expected_revision:u64,rules:Vec<pa::phase1::Rule>}
            let a:Input=decode(request)?;
            Ok((200,store.save_scope_rules(id,&a.action_id,a.expected_revision,&a.rules)?))
        }
        ("GET", [id,"brief"]) => Ok((200,store.brief_status(id)?)),
        ("PUT", [id,"brief"]) => {
            #[derive(Deserialize)] #[serde(rename_all="camelCase",deny_unknown_fields)]
            struct Input {action_id:String,expected_revision:u64,times:Vec<String>,timezone:Option<String>}
            let a:Input=decode(request)?;
            Ok((200,store.save_brief_schedule(id,&a.action_id,a.expected_revision,&a.times,a.timezone.as_deref(),chrono::Utc::now())?))
        }
        ("POST", [id,"reminders"]) => {
            #[derive(Deserialize)] #[serde(rename_all="camelCase",deny_unknown_fields)]
            struct Input {action_id:String,at:String,message:String}
            let a:Input=decode(request)?;
            Ok((201,store.create_reminder(id,&a.action_id,&a.at,&a.message)?))
        }
        ("GET", [id, "agenda"]) => {
            let row = store.get(id)?;
            let day = crate::http::query::query_value(&request.path, "date");
            let display_timezone = crate::http::query::query_value(&request.path, "displayTimezone");
            let reminders = crate::http::query::query_value(&request.path, "reminderCursor");
            let schedules = crate::http::query::query_value(&request.path, "scheduleCursor");
            let project = crate::http::query::query_value(&request.path, "projectCursor");
            let due = crate::http::query::query_value(&request.path, "dueCursor");
            let calendar = crate::http::query::query_value(&request.path, "calendarCursor");
            Ok((
                200,
                pa::agenda::for_day_in_zone(
                    &store,
                    &row,
                    day.as_deref(),
                    display_timezone.as_deref(),
                    numeric(&cursor, 0)?,
                    pa::agenda::Cursors {
                        reminder: reminders.as_deref(),
                        schedule: schedules.as_deref(),
                        project: project.as_deref(),
                        due: due.as_deref(),
                        calendar: calendar.as_deref(),
                    },
                    limit,
                )?,
            ))
        }
        ("POST", [id, "templates"]) => Ok((
            201,
            json!({"schedule":pa::recurring::confirm(&store,id,None,decode(request)?)?}),
        )),
        ("PUT", [id, "templates", key]) => Ok((
            200,
            json!({"schedule":pa::recurring::confirm(&store,id,Some(key),decode(request)?)?}),
        )),
        ("GET", [id, "templates"]) => {
            store.get(id)?;
            let page = crate::schedules::Store::open_default()?.templates(id, &cursor, limit)?;
            Ok((
                200,
                json!({"items":page.data,"nextCursor":page.next_cursor}),
            ))
        }
        ("GET", [id, "templates", key]) => Ok((
            200,
            json!({"schedule":crate::schedules::Store::open_default()?.template(id,key)?}),
        )),
        ("POST", [id, "templates", key, action @ ("pause" | "cancel")]) => {
            let result = crate::schedules::Store::open_default()?.stop(
                key,
                decode(request)?,
                chrono::Utc::now(),
                Some(id),
                *action == "cancel",
            )?;
            Ok((200, json!({"schedule":result})))
        }
        ("GET", [id, "templates", key, "runs"]) => {
            let schedules = crate::schedules::Store::open_default()?;
            schedules.template(id, key)?;
            let before = if cursor.is_empty() {
                None
            } else {
                Some(numeric(&cursor, 0)? as u64)
            };
            let mut page = schedules.runs(key, before, limit)?;
            for run in &mut page.data {
                run.lease_token = None;
            }
            Ok((
                200,
                json!({"items":page.data,"nextCursor":page.next_cursor}),
            ))
        }
        ("GET", [id, "templates", key, "audit"]) => {
            let events = crate::schedules::Store::open_default()?.template_history(
                id,
                key,
                numeric(&cursor, i64::MAX)?,
                limit,
            )?;
            let next = events.last().and_then(|r| r["seq"].as_i64());
            Ok((200, json!({"items":events,"nextCursor":next})))
        }
        ("GET", [id, "calendar"]) => Ok((200, store.calendar_info(id)?)),
        ("GET", [id, "calendar", "subscription"]) => {
            pa::require(crate::management::users::caller_is_owner(), "owner_required")?;
            Ok((200, pa::calendar_subscription::status(&store, id)?))
        }
        ("PUT", [id, "calendar", "subscription"]) => {
            pa::require(crate::management::users::caller_is_owner(), "owner_required")?;
            let input: CalendarSubscriptionInput = decode_limited(request, 8 * 1024)?;
            Ok((200, pa::calendar_subscription::configure(&store, id, input.expected_revision,
                Some((&input.url, &input.source_name)))?))
        }
        ("DELETE", [id, "calendar", "subscription"]) => {
            pa::require(crate::management::users::caller_is_owner(), "owner_required")?;
            let input: CalendarSubscriptionRevision = decode_limited(request, 1024)?;
            Ok((200, pa::calendar_subscription::configure(&store, id, input.expected_revision, None)?))
        }
        ("POST", [id, "calendar", "subscription", "sync"]) => {
            pa::require(crate::management::users::caller_is_owner(), "owner_required")?;
            let _: CalendarSubscriptionSync = decode_limited(request, 1024)?;
            Ok((202, pa::calendar_subscription::request_sync(&store, id)?))
        }
        ("PUT", [id, "calendar"]) => {
            let a: pa::calendar::Import = decode_limited(request, CALENDAR_IMPORT_MAX_BYTES)?;
            Ok((
                200,
                store.replace_calendar(id, &a.action_id, a.expected_revision, Some(&a.snapshot))?,
            ))
        }
        ("DELETE", [id, "calendar"]) => {
            let a: Decision = decode(request)?;
            Ok((
                200,
                store.replace_calendar(id, &a.action_id, a.expected_revision, None)?,
            ))
        }
        ("GET", [id, "audit"]) => {
            store.get(id)?;
            let rows = store.audit(id, numeric(&cursor, i64::MAX)?, limit)?;
            let next = rows.last().and_then(|r| r["seq"].as_i64());
            Ok((200, json!({"items":rows,"nextCursor":next})))
        }
        ("GET", [id, "notes"]) => {
            let query = crate::http::query::query_value(&request.path, "q").unwrap_or_default();
            Ok((200, store.owner_notes(id, &query, &cursor, limit)?))
        }
        ("GET", [id, "requests"]) => Ok((
            200,
            request_list(&store, Some(id), &request.path, &cursor, limit)?,
        )),
        ("GET", [id, "requests", request_id]) => {
            let r = store.request(request_id)?;
            if r.assistant_id != *id {
                return Err(Fault("request_not_found").into());
            }
            let current = host::read_directory(|dir| host::seat(dir, &r.project_id));
            let (seat, issue) = match current {
                Ok(s) => (Some(s), None),
                Err(e) if e.is::<Fault>() => (None, Some(e.to_string())),
                Err(e) => return Err(e),
            };
            let row = store.get(id)?;
            let seat_changed = seat.as_ref() != Some(&r.director);
            let stale = match r.state {
                pa::RequestState::AwaitingOwner | pa::RequestState::Queued => {
                    seat_changed
                        || !row.enabled
                        || !pa::project_rules::HomeWriteScope::current_for_review(&store, &row, &r).unwrap_or(false)
                        || !row.request_revision_current(&r)
                }
                pa::RequestState::Accepted | pa::RequestState::Clarification => seat_changed,
                _ => false,
            };
            Ok((
                200,
                json!({"request":r,"currentDirector":seat,"currentAssistantRevision":row.revision,"projectIssue":issue,"needsReview":stale}),
            ))
        }
        ("POST", [id, "requests", request_id, "confirm"]) => {
            let a: Confirm = decode(request)?;
            let r = store.request(request_id)?;
            if r.assistant_id != *id {
                return Err(Fault("request_not_found").into());
            }
            let scope = pa::project_rules::HomeWriteScope::for_request(&store, &r)?;
            let confirmed = host::with_directory(|dir| {
                let current = host::seat(dir, &r.project_id)?;
                store.confirm_with_scope(
                    actor,
                    id,
                    request_id,
                    &a.action_id,
                    a.expected_revision,
                    a.expected_assistant_revision,
                    &a.director,
                    &current,
                    scope.as_ref(),
                )
            })?;
            Ok((200, json!({"request":confirmed})))
        }
        ("POST", [id, "requests", request_id, "cancel"]) => {
            let a: Decision = decode(request)?;
            Ok((
                200,
                json!({"request":store.cancel(actor,id,request_id,&a.action_id,a.expected_revision)?}),
            ))
        }
        ("POST", [id, "requests", request_id, "followup"]) => {
            let a:RequestFollowup=decode(request)?;
            Ok((200,json!({"request":store.set_request_followup(actor,id,request_id,&a.action_id,a.expected_revision,&a.followup)?})))
        }
        _ => Err(Fault("route_not_found").into()),
    };
    let (status,mut body)=result?;
    if scope_refresh_pending {
        if let Some(object)=body.as_object_mut() {
            object.insert("scopeRefreshPending".into(),json!(true));
        }
    }
    Ok((status,body))
}
pub fn handle(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    principal: &HumanManagementPrincipal,
    context: &ManagementRequestContext,
) -> anyhow::Result<()> {
    match dispatch(request, principal, context) {
        Ok((status, body)) => write_json_response(
            stream,
            status,
            match status {
                201 => "Created",
                202 => "Accepted",
                _ => "OK",
            },
            &body,
        ),
        Err(e) => {
            if let Some((status, code)) = pa::communications::peer::display_error(&e) {
                return super::server::write_v2_error(
                    stream, status, super::server::http_reason_for(status), code, code,
                    status == 429 || status >= 500, json!({}),
                );
            }
            if let Some(error)=e.downcast_ref::<crate::agent_management::AgentManagementError>() {
                return super::server::write_agent_management_control_error(stream,error.clone());
            }
            let (status, code) = pa::error_status(&e);
            super::server::write_v2_error(
                stream,
                status,
                match status {
                    400 => "Bad Request",
                    403 => "Forbidden",
                    404 => "Not Found",
                    409 => "Conflict",
                    507 => "Insufficient Storage",
                    _ => "Service Unavailable",
                },
                code,
                pa::error_message(code),
                status == 503,
                e.downcast_ref::<crate::agent_names::NameError>().map(|e|e.details.clone()).unwrap_or_else(||json!({})),
            )
        }
    }
}

#[cfg(test)]
mod creation_rule_contract_tests {
    use super::*;

    #[test]
    fn create_rejects_unknown_rule_kinds_and_read_only_rule_options() {
        let body=json!({"actionId":"create-contract","config":{
            "name":"PA","profile":"fixture","homeInstanceId":"fixture","projectIds":[]}});
        let check=|body:&Value|->anyhow::Result<()> {
            let request=SimpleHttpRequest {method:"POST".into(),path:PREFIX.into(),headers:Default::default(),body:serde_json::to_vec(body)?};
            let input:Create=decode(&request)?;
            pa::creation_rules::resolved(input.approval_rules.as_ref())?;
            Ok(())
        };
        check(&body).unwrap();
        let mut good=body.clone();good["approvalRules"]=json!({"managed_service":false});check(&good).unwrap();
        for kind in ["future_eighth_kind","agent_profile","personal_assistant_self_expansion"] {
            let mut bad=body.clone(); bad["approvalRules"]=json!({(kind):true});
            assert_eq!(pa::error_status(&check(&bad).unwrap_err()),(400,"invalid_arguments"));
        }
        for (key,value) in [("expiry",json!({"mode":"hour"})),("onlyCurrentProject",json!(true)),("includeHighRiskVariants",json!(true))] {
            let mut bad=body.clone();bad[key]=value.clone();
            assert_eq!(pa::error_status(&check(&bad).unwrap_err()),(400,"invalid_arguments"));
            bad=body.clone();bad["approvalRules"]=json!({(key):value});
            assert_eq!(pa::error_status(&check(&bad).unwrap_err()),(400,"invalid_arguments"));
        }
    }
}

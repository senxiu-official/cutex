//! Ordinary schedules within the verified PA's local target scope.
use super::{
    conversation_tools::{object, variant},
    fault,
    own_schedule::ScheduleMutation,
    padelete::{self, DeleteApproval},
    parity,
    project_admin::{self, VerifiedCaller},
    require, tool_arguments, Store,
};
use crate::{
    agent_management::{
        agent_execution_blocked_in, current_project_id, project_entry, AgentActionId,
        AgentManagementError, AgentManagementSnapshot, AgentManagementStore, ProjectId, ProjectLifecycle,
    },
    role_revision::{CutexSessionId, MAX_JSON_SAFE_INTEGER},
    schedules::{self, Rule},
    session::store::shared_session_row,
};
use anyhow::Result;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[cfg(test)]
mod tests;

const TOOL: &str = "pa_schedules";
const READ: &str = "scheduleRead";
const WRITE: &str = "scheduleWrite";
const RECEIPT: &str = "cutex.personal-assistant-schedule-action.v1";

pub(super) fn definitions() -> Vec<Value> {
    let id = json!({"type":"string","minLength":1,"maxLength":160});
    let cursor = json!({"type":"string","minLength":1,"maxLength":160});
    let limit = json!({"type":"integer","minimum":1,"maximum":100,"default":50});
    let action = json!({"type":"string","pattern":"^[A-Za-z0-9._:/@-]{1,256}$"});
    let revision = json!({"type":"integer","minimum":1,"maximum":MAX_JSON_SAFE_INTEGER});
    let time = json!({"type":"string","pattern":"^([01][0-9]|2[0-3]):[0-5][0-9]$"});
    let rule = json!({"type":"object","oneOf":[
        variant("daily", json!({"time":time}), &["time"]),
        variant("weekly", json!({"weekday":{"type":"integer","minimum":1,"maximum":7},"time":time}), &["weekday","time"]),
        variant("interval", json!({"hours":{"type":"integer","minimum":1,"maximum":u32::MAX}}), &["hours"]),
    ]});
    let message = json!({"type":"string","minLength":1,"maxLength":65408});
    let control = json!({"id":id,"actionId":action,"expectedRevision":revision});
    let control_fields = ["id", "actionId", "expectedRevision"];
    let operation = json!({"type":"object","oneOf":[
        variant("list", json!({"cursor":cursor,"limit":limit}), &[]),
        variant("read", json!({"id":id}), &["id"]),
        variant("history", json!({"id":id,"cursor":cursor,"limit":limit}), &["id"]),
        variant("create", json!({"actionId":action,"message":message,"rule":rule,"enabled":{"type":"boolean","default":true}}), &["actionId","message","rule"]),
        variant("update", json!({"id":id,"actionId":action,"expectedRevision":revision,"message":message,"rule":rule,"enabled":{"type":"boolean"}}), &["id","actionId","expectedRevision","message","rule","enabled"]),
        variant("pause", control.clone(), &control_fields),
        variant("resume", control.clone(), &control_fields),
        variant("delete", control, &control_fields),
    ]});
    vec![json!({
        "name":TOOL,
        "description":"List, read, and inspect run history for ordinary schedules for one target. Omit targetSessionId for your own session. For another target, use the exact session ID of an ordinary member in a selected local project. Create, update, pause, and resume with scheduleWrite enabled and a writable project role. Delete requires owner confirmation. Use the current revision and reuse the same actionId and arguments after an uncertain result. Use nextCursor as cursor for the next page. Daily and weekly rules use host local time, with Monday as weekday 1. An automatic run is a scheduler message.",
        "inputSchema":object(json!({
            "operation":operation,
            "targetSessionId":{"type":"string","minLength":1,"maxLength":160}
        }), &["operation"]),
    })]
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Args {
    operation: Operation,
    target_session_id: Option<CutexSessionId>,
}

#[derive(Deserialize, Serialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
enum Operation {
    List {
        cursor: Option<String>,
        limit: Option<usize>,
    },
    Read {
        id: String,
    },
    History {
        id: String,
        cursor: Option<String>,
        limit: Option<usize>,
    },
    Create {
        action_id: AgentActionId,
        message: String,
        rule: Rule,
        #[serde(default = "enabled_default")]
        enabled: bool,
    },
    Update {
        id: String,
        action_id: AgentActionId,
        expected_revision: u64,
        message: String,
        rule: Rule,
        enabled: bool,
    },
    Pause {
        id: String,
        action_id: AgentActionId,
        expected_revision: u64,
    },
    Resume {
        id: String,
        action_id: AgentActionId,
        expected_revision: u64,
    },
    Delete {
        id: String,
        action_id: AgentActionId,
        expected_revision: u64,
    },
}

fn enabled_default() -> bool {
    true
}

fn validate_id(id: &str, path: &str) -> Result<()> {
    if id.len() <= 160
        && id
            .strip_prefix("schedule-")
            .is_some_and(|suffix| uuid::Uuid::parse_str(suffix).is_ok())
    {
        Ok(())
    } else {
        Err(tool_arguments::invalid(path, "invalid schedule ID"))
    }
}

fn validate_revision(id: &str, revision: u64) -> Result<()> {
    validate_id(id, "operation.id")?;
    if (1..=MAX_JSON_SAFE_INTEGER).contains(&revision) {
        Ok(())
    } else {
        Err(tool_arguments::invalid("operation.expectedRevision", "invalid revision"))
    }
}

fn page_limit(limit: Option<usize>) -> Result<usize> {
    let limit = limit.unwrap_or(50);
    if (1..=100).contains(&limit) {
        Ok(limit)
    } else {
        Err(tool_arguments::invalid("operation.limit", "limit must be 1 to 100"))
    }
}

fn before_sequence(cursor: &str) -> Result<u64> {
    cursor
        .parse::<u64>()
        .ok()
        .filter(|n| (1..=i64::MAX as u64).contains(n) && n.to_string() == cursor)
        .ok_or_else(|| tool_arguments::invalid("operation.cursor", "invalid history cursor"))
}

#[derive(PartialEq, Eq)]
struct Target {
    session_id: CutexSessionId,
    project_id: Option<ProjectId>,
}

fn authorize_target(
    grant: super::store::GrantSnapshot<'_>,
    caller: &VerifiedCaller,
    session_id: &CutexSessionId,
    capability: &'static str,
    directory: Option<&AgentManagementSnapshot>,
) -> Result<Target> {
    let row = grant.require(caller, capability)?;
    let conn = grant.conn;
    let project_id = if session_id == caller.session_id() {
        None
    } else {
        require(
            row.config.home_instance_id == crate::management::instance::instance_id(),
            "destination_scope_required",
        )?;
        let directory = directory.ok_or_else(|| fault("agent_directory_unavailable"))?;
        let (member, record) = project_admin::ordinary_target(
            conn, caller, directory, session_id, shared_session_row,
        )?;
        require(
            record.is_active()
                && !agent_execution_blocked_in(directory, &record)
                && crate::runtime::lifecycle::cutex_session_host_is_local(
                    &record.host_id,
                    &crate::platform::host::current_host_name(),
                ),
            "assistant_project_admin_protected_target",
        )?;
        let project_id = current_project_id(directory, member)
            .ok_or_else(|| fault("project_outside_scope"))?;
        require(
            project_entry(directory, &project_id)
                .is_some_and(|(_, state)| state.lifecycle == ProjectLifecycle::Active),
            "project_outside_scope",
        )?;
        let reference = row.config.project_ref(project_id.as_str());
        if capability == WRITE {
            require(row.grants.tier != super::Tier::Inbox, "assistant_outside_scope")?;
            project_admin::authorize_local_scope(conn, &row, &reference)?;
        } else {
            project_admin::require_public_project(conn, &reference)?;
            require(
                super::project_scope::projection(conn, &row)?.projects.contains(&reference),
                "project_outside_scope",
            )?;
        }
        Some(project_id)
    };
    Ok(Target { session_id: session_id.clone(), project_id })
}

fn resolve_target(
    store: &Store,
    caller: &VerifiedCaller,
    session_id: &CutexSessionId,
    capability: &'static str,
) -> Result<Target> {
    let directory = (session_id != caller.session_id())
        .then(AgentManagementStore::committed_snapshot_readonly)
        .transpose()?;
    store.read_grant(|grant| authorize_target(grant, caller, session_id, capability, directory.as_deref()))
}

fn action_key(
    caller: &VerifiedCaller,
    target: &Target,
    action_id: &AgentActionId,
    operation: &Operation,
) -> (String, String) {
    let key = crate::approvals::request_digest(&json!([
        caller.assistant_id(), caller.session_id().as_str(), action_id
    ]));
    let digest = if let Some(project_id) = &target.project_id {
        crate::approvals::request_digest(&json!([
            RECEIPT, target.session_id, project_id, operation
        ]))
    } else {
        crate::approvals::request_digest(&json!([RECEIPT, operation]))
    };
    (format!("pa-schedule-{key}"), digest)
}

fn project_write_busy() -> anyhow::Error {
    AgentManagementError::HostBusy("schedule or project authority is busy; retry the same action".into()).into()
}

fn with_write_authority<T>(
    store: &Store,
    target: &Target,
    effect: impl FnOnce(&super::store::ScheduleGrants, Option<&AgentManagementSnapshot>) -> Result<T>,
) -> Result<T> {
    let conn = store.schedule_grants(target.project_id.is_some())?;
    if target.project_id.is_none() {
        return effect(&conn, None);
    }

    // Keep the existing roster -> schedules -> PA order. The subordinate
    // writer reservations must give up immediately while holding authority.
    let roster = AgentManagementStore::open_default()?;
    roster.prepare_authority_directory()?;
    let _guard = roster.try_lock_delivery_mutations()?.ok_or_else(project_write_busy)?;
    let directory = roster.try_authority_directory()?.ok_or_else(project_write_busy)?;
    match effect(&conn, Some(&directory)) {
        Err(error) if crate::store::sqlite_contention::describe(&error).is_some() => {
            Err(project_write_busy())
        }
        result => result,
    }
}

fn with_current_target<T>(
    conn: &super::store::ScheduleGrants,
    caller: &VerifiedCaller,
    target: &Target,
    directory: Option<&AgentManagementSnapshot>,
    effect: impl FnOnce() -> Result<T>,
) -> Result<T> {
    conn.reserve(|grant| {
        let current = authorize_target(grant, caller, &target.session_id, WRITE, directory)?;
        require(current == *target, "project_outside_scope")?;
        if target.project_id.is_none() {
            schedules::runtime::validate_target(target.session_id.as_str())?;
        }
        effect()
    })
}

fn write(
    store: &Store,
    caller: &VerifiedCaller,
    target: &Target,
    action_id: &AgentActionId,
    operation: &Operation,
    mutation: ScheduleMutation<'_>,
) -> Result<Value> {
    let schedules = schedules::Store::open_default()?;
    let mut writer = schedules.prepare_pa_own_writer(target.project_id.is_some())?;
    let session_id = target.session_id.as_str();
    let (key, digest) = action_key(caller, target, action_id, operation);
    let committed = with_write_authority(store, target, |conn, directory| {
        let committed = schedules::Store::mutate_pa_own_on(
            &mut writer,
            &key,
            &digest,
            session_id,
            mutation,
            None,
            json!({
                "schema":RECEIPT,
                "actionId":action_id,
                "actor":{
                    "assistantId":caller.assistant_id(),
                    "cutexSessionId":caller.session_id(),
                    "runtimeGeneration":caller.generation(),
                },
                "projectId":target.project_id,
                "origin":"personalAssistant",
            }),
            Utc::now(),
            |commit| with_current_target(conn, caller, target, directory, commit),
        )?;
        if committed.replayed() {
            with_current_target(conn, caller, target, directory, || Ok(()))?;
        }
        Ok(committed)
    })?;
    drop(writer);
    #[cfg(test)]
    if !committed.replayed() {
        tests::before_schedule_publish();
    }
    Ok(schedules.finish_pa_own_mutation(committed))
}

pub(super) fn delete_confirmed(
    store: &Store,
    caller: &VerifiedCaller,
    action_id: &str,
    target_session_id: &str,
    project_id: Option<&str>,
    id: &str,
    expected_revision: u64,
    approval: &DeleteApproval,
) -> Result<Value> {
    parity::require_enabled(store, caller, WRITE)?;
    let session = CutexSessionId::new(target_session_id).map_err(|_| fault("invalid_arguments"))?;
    let target = resolve_target(store, caller, &session, WRITE)?;
    require(
        target.project_id.as_ref().map(ProjectId::as_str) == project_id,
        "project_outside_scope",
    )?;
    validate_revision(id, expected_revision)?;
    let action_id = AgentActionId::new(action_id)?;
    let operation = Operation::Delete {
        id: id.to_owned(),
        action_id: action_id.clone(),
        expected_revision,
    };
    if approval.replay_only() {
        let (key, digest) = action_key(caller, &target, &action_id, &operation);
        let receipt = schedules::Store::lookup_pa_own_default(&key, &digest)?
            .ok_or_else(|| fault("schedule_receipt_missing"))?;
        return with_write_authority(store, &target, |conn, directory| {
            with_current_target(conn, caller, &target, directory, || Ok(receipt))
        });
    }
    write(
        store,
        caller,
        &target,
        &action_id,
        &operation,
        ScheduleMutation::Stop {
            id,
            expected_revision,
            delete: true,
        },
    )
}

pub(super) fn call(
    store: &Store,
    caller: &VerifiedCaller,
    name: &str,
    args: &Value,
) -> Result<Value> {
    require(name == TOOL, "unknown_tool")?;
    let Args { operation, target_session_id } = tool_arguments::parse(args, "")?;
    use Operation::*;
    let capability = if matches!(&operation, List { .. } | Read { .. } | History { .. }) {
        READ
    } else {
        WRITE
    };
    parity::require_enabled(store, caller, capability)?;
    let session_id = target_session_id.as_ref().unwrap_or_else(|| caller.session_id());
    let target = resolve_target(store, caller, session_id, capability)?;
    let return_read = |reply| -> Result<Value> {
        if target.project_id.is_some() {
            require(
                resolve_target(store, caller, session_id, READ)? == target,
                "project_outside_scope",
            )?;
        }
        Ok(reply)
    };
    let session = session_id.as_str();
    let (action_id, mutation) = match &operation {
        List { cursor, limit } => {
            if let Some(cursor) = cursor {
                validate_id(cursor, "operation.cursor")?;
            }
            let page = schedules::Store::list_pa_own(session, cursor.as_deref(), page_limit(*limit)?)?;
            return return_read(serde_json::to_value(page)?);
        }
        Read { id } => {
            validate_id(id, "operation.id")?;
            return return_read(json!({"schedule":schedules::Store::read_pa_own(session, id)?}));
        }
        History { id, cursor, limit } => {
            validate_id(id, "operation.id")?;
            let before = cursor.as_deref().map(before_sequence).transpose()?;
            let page = schedules::Store::history_pa_own(session, id, before, page_limit(*limit)?)?;
            return return_read(serde_json::to_value(page)?);
        }
        Create { action_id, message, rule, enabled } => {
            (action_id, ScheduleMutation::Create { message, rule, enabled: *enabled })
        }
        Update { id, action_id, expected_revision, message, rule, enabled } => {
            validate_revision(id, *expected_revision)?;
            (action_id, ScheduleMutation::Update {
                id,
                expected_revision: *expected_revision,
                message,
                rule,
                enabled: *enabled,
            })
        }
        Pause { id, action_id, expected_revision } => {
            validate_revision(id, *expected_revision)?;
            (action_id, ScheduleMutation::Stop { id, expected_revision: *expected_revision, delete: false })
        }
        Resume { id, action_id, expected_revision } => {
            validate_revision(id, *expected_revision)?;
            (action_id, ScheduleMutation::Resume { id, expected_revision: *expected_revision })
        }
        Delete {
            id,
            action_id,
            expected_revision,
        } => {
            validate_revision(id, *expected_revision)?;
            return padelete::request_schedule(
                store,
                caller,
                action_id.as_str(),
                session,
                target.project_id.as_ref().map(ProjectId::as_str),
                id,
                *expected_revision,
                || {
                    require(
                        resolve_target(store, caller, session_id, WRITE)? == target,
                        "project_outside_scope",
                    )?;
                    let current = schedules::Store::read_pa_own(session, id)?;
                    if current.revision != *expected_revision {
                        return Err(schedules::store::revision_mismatch(current.revision));
                    }
                    Ok(padelete::Preview::schedule(&current.message))
                },
            );
        }
    };
    write(store, caller, &target, action_id, &operation, mutation)
}

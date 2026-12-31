use super::*;
use crate::agent_management::{
    AgentManagementSnapshot, AgentManagementStore, ProjectId, ProjectLifecycle,
};
use crate::management::{control_plane::*, server::ManagementRequestContext};
use anyhow::Result;
use serde_json::{json, Value};

pub fn seat(roster: &AgentManagementSnapshot, project: &str) -> Result<Seat> {
    let id = ProjectId::new(project)?;
    let (authority, state) = crate::agent_management::project_entry(roster, &id)
        .ok_or_else(|| fault("project_not_found"))?;
    require(
        state.lifecycle == ProjectLifecycle::Active,
        "project_inactive",
    )?;
    Ok(Seat {
        session_id: authority.map(|a| a.authorized_director_session.as_str().to_owned()),
        epoch: authority
            .map(|a| a.authority_epoch)
            .or(state.last_director_epoch)
            .unwrap_or(0),
    })
}

#[track_caller]
pub fn with_directory<T>(read: impl FnOnce(&AgentManagementSnapshot) -> Result<T>) -> Result<T> {
    let directory = AgentManagementStore::open_default()?;
    let _seat_guard = directory.lock_mutations()?;
    let snapshot = directory.directory_snapshot_shared()?;
    read(&snapshot)
}

/// Owner views use a coherent committed snapshot; admissions use the fenced
/// variant above and recheck the current seat while committing their action.
pub fn read_directory<T>(read:impl FnOnce(&AgentManagementSnapshot)->Result<T>)->Result<T> {
    let directory=AgentManagementStore::open_default()?;
    let snapshot=directory.directory_snapshot_shared()?;
    read(&snapshot)
}

pub fn validate_scope(config: &Config, roster: &AgentManagementSnapshot) -> Result<()> {
    require(
        config.home_instance_id == crate::management::instance::instance_id(),
        "home_instance_mismatch",
    )?;
    for project in &config.project_ids {
        seat(roster, project)?;
    }
    Ok(())
}

pub(super) fn project_view(roster: &AgentManagementSnapshot, project: &str) -> Result<Value> {
    let director = seat(roster, project)?;
    let id = ProjectId::new(project)?;
    let (_, state) = crate::agent_management::project_entry(roster, &id)
        .ok_or_else(|| fault("project_not_found"))?;
    Ok(json!({"projectId":project,"director":director,"revision":state.revision,"lifecycle":state.lifecycle}))
}

pub(super) fn directory_project_view(roster:&AgentManagementSnapshot,project:&str)->Result<Value> {
    let mut base=project_view(roster,project)?;
    let id=ProjectId::new(project)?;
    let (_,state)=crate::agent_management::project_entry(roster,&id).ok_or_else(||fault("project_not_found"))?;
    let record = base["director"]["sessionId"].as_str().map(crate::session::store::shared_session_row).transpose()?.flatten();
    let mut director_view = base["director"].clone();
    director_view["name"] = json!(record.as_ref().and_then(|s| s.formal_agent_name.as_ref()));
    director_view["cwd"] = json!(record.as_ref().map(|s| &s.cwd));
    let display_name = roster.project_presentations.get(&id).map_or(project, |p| p.display_name.as_str());
    base["displayName"]=json!(display_name);
    base["workspaceRoot"]=json!(state.workspace_root);
    base["cwd"]=json!(state.workspace_root);
    base["director"]=director_view;
    base["operatorGrantRevision"] = json!(roster.operator_grant_revisions.get(&id).copied().unwrap_or(0));
    base["operatorSessionIds"] = json!(roster.operator_grants.get(&id)
        .into_iter().flat_map(|grants| grants.keys()).collect::<Vec<_>>());
    Ok(base)
}

fn creation_id(row: &Assistant) -> String {
    format!("personal-assistant-{}", row.id)
}

/// New-registry preflight runs only for a fresh creation action. The final
/// creator still checks the ordinary ledger, including late collisions.
pub fn preflight_registry_name(config:&Config)->Result<()> {
    super::naming::derive_names(&config.name,|candidate| {
        super::naming::check_new_name_profile_collision(candidate)?;
        let catalog=crate::session::store::session_catalog(false)?;
        let normalized=crate::agent_names::normalized_name(candidate);
        let holders:Vec<_>=catalog.sessions.values().filter(|r|r.is_active()
            && r.formal_agent_name.as_deref().is_some_and(|n|crate::agent_names::normalized_name(n)==normalized)).collect();
        if !holders.is_empty() {
            let mut error=crate::agent_names::NameError::new("assistant_name_collision","An existing agent already holds this Personal Assistant name.");
            error.details=json!({"name":candidate,"holders":holders.iter().map(|r|json!({"cutexSessionId":r.cutex_session_id,"name":r.formal_agent_name})).collect::<Vec<_>>(),"holderSessionIds":holders.iter().map(|r|&r.cutex_session_id).collect::<Vec<_>>()});
            return Err(error.into());
        }
        Ok(())
    })?;
    Ok(())
}

pub fn provision(
    store: &Store,
    id: &str,
    principal: &HumanManagementPrincipal,
    context: &ManagementRequestContext,
) -> Result<Assistant> {
    let _lock = store.provisioning_lock(id)?;
    let row = store.get(id)?;
    require(row.enabled, "assistant_disabled")?;
    if row.session_id.is_some() {
        return Ok(row);
    }
    // A retry must recover the original creation, even if its profile was
    // subsequently removed/changed or was a selector accepted by r298.
    // Revalidate only before the first project/session effect; never replace
    // an existing action-correlated session with a newly selected runtime.
    let project = ProjectId::new(row.coordination_project_id.as_str())?;
    let project_exists =
        with_directory(|dir| Ok(crate::agent_management::project_entry(dir, &project).is_some()))?;
    let action = creation_id(&row);
    let bound_action = format!("human-agent:{action}");
    let active = crate::session::store::session_catalog(false)?;
    let retired = crate::session::store::session_catalog(true)?;
    let bound = crate::session::creation_identity::bound_record(
        active.sessions.values().chain(retired.sessions.values()),
        &bound_action,
    )?;
    let names=if bound.is_none() {Some(super::naming_host::preflight_create_locked(&row)?)}else{None};
    if !project_exists && bound.is_none() {
        if row.runtime_policy.is_some() {super::readiness::validate_profile(&row.config.profile)?;}
        else{super::readiness::validate_legacy_profile(&row.config.profile)?;}
    }
    let workspace = crate::config::paths::config_dir()?
        .join("personal-assistant-workspaces")
        .join(&row.id);
    crate::management::client_tokens::ensure_private_dir(&workspace)?;
    if row.runtime_policy.is_some() {
        use std::io::Write;
        match std::fs::OpenOptions::new().write(true).create_new(true).open(workspace.join("TODO.md")) {
            Ok(mut file)=>file.write_all(b"# Long-term todo\n\n")?,
            Err(e) if e.kind()==std::io::ErrorKind::AlreadyExists=>{},
            Err(e)=>return Err(e.into()),
        }
    }
    let workspace = workspace.to_string_lossy().into_owned();
    let req = HumanManagementProjectMutationRequest {
        schema: HumanManagementProjectMutationSchema::V1,
        action_id: crate::agent_management::AgentActionId::new(format!("{}-project", row.id))?,
        project_id: project,
        expected_authority_epoch: None,
        expected_project_revision: None,
        operation: HumanManagementProjectMutationKind::CreateProject {
            presentation: crate::agent_management::ProjectPresentationInput {
                display_name: row.config.name.clone(),
                badge_label: "PA".into(),
                color: crate::agent_management::ProjectPaletteColor::Blue,
                icon: None,
            },
            workspace_root: Some(workspace.clone()),
            create_workspace_root: false,
            director_cutex_session_id: None,
        },
    };
    if !project_exists {(context.execute_management_project_mutation)(principal, &req)?;}
    let session = if let Some(record) = bound {
        require(
            record.is_active() && record.retired_at.is_none(),
            "creation_binding_inactive",
        )?;
        record.cutex_session_id.clone()
    } else {
        let req = crate::management::v2::human_agents::HumanCreateAgentRequest {
            request_id: action,
            name: names.as_ref().expect("unbound creation preflight").session_name.clone(),
            project_id: Some(row.coordination_project_id.clone()),
            cwd: Some(workspace),
            worktree: None,
            profile: Some(row.config.profile.clone()),
            variant_id: None,
            start: false,
            memory_injection: row.runtime_policy.is_some(),
            avatar_mode: None,
            launch: row.runtime_policy.as_ref().map(|policy| {
                let claude = crate::profiles::store::account_by_key(&row.config.profile)
                    .ok().flatten().is_some_and(|p|p.cli_kind == crate::profiles::model::CliKind::Claude);
                policy.launch(claude)
            }),
        };
        req.validate()
            .map_err(|e| anyhow::anyhow!("{}: {}", e.code, e.message))?;
        match (context.create_human_agent)(principal, &req) {
            Ok(id)=>id,
            Err(e)=>{
                if !e.outcome_unknown && matches!(e.code.as_str(),"human_agent_validation"|"agent_name_conflict"|"agent_name_reserved"|"name_is_profile") {
                    super::naming_host::preflight_create_locked(&row)?;
                }
                return Err(anyhow::anyhow!("{}: {}",e.code,e.message));
            }
        }
    };
    let record = crate::session::store::shared_session_row(&session)?
        .ok_or_else(|| fault("creation_binding_incomplete"))?;
    require(
        record.creation_action.as_deref() == Some(bound_action.as_str())
            && record.is_active()
            && record.retired_at.is_none(),
        "creation_binding_incomplete",
    )?;
    // A crash can leave the uniquely correlated agent unassigned. Repair only
    // that incomplete join. An explicit subsequent detach belongs to its owner.
    let sid = crate::role_revision::CutexSessionId::new(session.clone())
        .map_err(|_| fault("creation_binding_incomplete"))?;
    let incomplete = with_directory(|dir| {
        Ok(dir.agents.contains_key(&sid)
            && !dir.current_project_memberships.contains_key(&sid)
            && crate::memory::project_for_session(dir, &session).is_none())
    })?;
    if incomplete {
        let join = HumanManagementProjectMutationRequest {
            schema: HumanManagementProjectMutationSchema::V1,
            action_id: crate::agent_management::AgentActionId::new(format!("{}-join", row.id))?,
            project_id: ProjectId::new(row.coordination_project_id.as_str())?,
            expected_authority_epoch: Some(0),
            expected_project_revision: Some(1),
            operation: HumanManagementProjectMutationKind::AddMember {
                cutex_session_id: sid,
            },
        };
        (context.execute_management_project_mutation)(principal, &join)?;
    }
    super::creation_rules::apply(store,&row.id,&session,principal)?;
    // A creation receipt is evidence only after project membership and the
    // owner's initial approval rules are durable.
    with_directory(|directory| {
        require(
            crate::memory::project_for_session(directory, &session)
                .as_ref()
                .map(ProjectId::as_str)
                == Some(row.coordination_project_id.as_str()),
            "creation_binding_incomplete",
        )?;
        store.bind(&row.id, &session)
    })
}

pub fn dedicated_session(record: &crate::session::model::CutexSessionRecord) -> bool {
    record
        .creation_action
        .as_deref()
        .is_some_and(|a| a.starts_with("human-agent:personal-assistant-pa-"))
}

pub(crate) fn assistant_identity(
    session: &str,
    record: Option<&crate::session::model::CutexSessionRecord>,
) -> Option<bool> {
    if record.is_some_and(dedicated_session) {
        return Some(true);
    }
    // An ordinary canonical session remains usable during an optional registry
    // outage. Without either source, its role cannot be established.
    super::bindings::registered(session).or_else(|| record.map(|_| false))
}

pub fn assistant_session(
    session: &str,
    record: Option<&crate::session::model::CutexSessionRecord>,
) -> bool {
    assistant_identity(session, record) == Some(true)
}

pub fn is_assistant(record: &crate::session::model::CutexSessionRecord) -> bool {
    assistant_session(&record.cutex_session_id, Some(record))
}

/// The scheduler may acquire the alarm lock between disable and outbox cleanup.
/// Read the committed assistant state under that lock before handing off a due
/// self-reminder. This read never takes the assistant write lock.
pub(crate) fn self_reminders_disabled(session: &str) -> Result<bool> {
    let record = crate::session::store::shared_session_row(session)
        .ok()
        .flatten();
    if !assistant_session(session, record.as_deref()) {
        return Ok(false);
    }
    Store::reminders_disabled(session)
}

/// Profile defaults cannot enable execution tools on a coordinator. Older
/// runtime pins remain readable and are refused at launch.
pub fn check_start(record: &crate::session::model::CutexSessionRecord) -> Result<()> {
    require(!super::lifecycle::holds_session(&record.cutex_session_id)?, "assistant_lifecycle_locked")?;
    if !is_assistant(record) {
        return Ok(());
    }
    let row = super::runtime_policy::for_record(record)?;
    if row.runtime_policy.is_some() {
        super::runtime_policy::validate_record(&row,record)
    } else {
        row.require_active()?;
        require(runtime_supported(record), "assistant_runtime_unsupported")
    }
}

pub fn runtime_supported(record: &crate::session::model::CutexSessionRecord) -> bool {
    record.claude_session.as_ref().is_some_and(|session| {
        record.runtime_backend
            == crate::session::model::CutexSessionRuntimeBackend::ClaudeSubscription
            && crate::runtime::claude::adapter_features(&session.deployment.adapter_source)
                ["personalAssistantTools"]
                == true
    })
}

pub(crate) const NOTICE_OWNER: &str = "personal-assistants";
pub(crate) const MISSING_NOTICE_ATTEMPTS: u64 = 8;

/// Storage errors and an uninitialized catalog leave the notice retryable.
/// Existing offline or archived sessions also retain their pending notices.
pub(crate) fn notice_recipient_gone(recipient: &str, attempts: u64) -> bool {
    if attempts < MISSING_NOTICE_ATTEMPTS {
        return false;
    }
    let found = crate::session::store::cutex_sessions_path()
        .and_then(|path| crate::session::store::session_exists_in_catalog_at(&path, recipient));
    matches!(found, Ok(Some(false)))
}

pub fn deliver_pending_notices(cached: &mut Option<Store>) {
    let result = (|| -> Result<()> {
        let store = match cached {
            Some(store) => store,
            None if Store::present()? => cached.insert(Store::open_default()?),
            None => return Ok(()),
        };
        if let Err(e) = store.retry_reminder_cancellations() {
            eprintln!("Personal Assistant reminder cleanup deferred: {e:#}");
        }
        if let Err(e) = super::message_body::tick(store) {
            eprintln!("Personal Assistant correspondence delivery deferred: {e:#}");
        }
        store.deliver_notices_with_data(|id, to, text, data| {
            crate::agent_bus::alarms::set_system_notice_with_data(NOTICE_OWNER, id, to, text, data)?;
            Ok(())
        })
    })();
    if let Err(e) = result {
        *cached = None;
        eprintln!("Personal Assistant notification delivery: {e:#}");
    }
}

use super::*;
use crate::agent_management::{
    project_entry, project_exists, AgentManagementSnapshot, AgentManagementStore, ProjectId,
    ProjectLifecycle,
};
use std::collections::BTreeMap;

pub(crate) const NAME: &str = "agenda";

pub(crate) fn rights(session: &str) -> Result<BTreeMap<String, Role>> {
    scoped_roles(&Store::for_host()?, session, |authority, _| {
        authority.role()
    })
}

/// A seat transfer, fresh deputy mandate, or switch change starts a new
/// context even if the same recipient later serves the same project again.
pub(crate) fn context_scopes(session: &str) -> Result<BTreeMap<String, (i64, u64, Option<u64>)>> {
    context_scopes_from(&Store::for_host()?, session)
}

pub(super) fn context_scopes_from(
    store: &Store,
    session: &str,
) -> Result<BTreeMap<String, (i64, u64, Option<u64>)>> {
    Ok(
        scoped_roles(store, session, |authority, revision| match authority {
            Authority::Director { seat_epoch } => Some((revision, seat_epoch, None)),
            Authority::Deputy {
                seat_epoch,
                grant_revision,
            } => Some((revision, seat_epoch, Some(grant_revision))),
            _ => None,
        })?
        .into_iter()
        .filter_map(|(key, value)| Some((key, value?)))
        .collect(),
    )
}

fn scoped_roles<T>(
    store: &Store,
    session: &str,
    project_role: impl Fn(Authority, i64) -> T,
) -> Result<BTreeMap<String, T>> {
    let Some(db) = store.reader()? else {
        return Ok(Default::default());
    };
    let ids = db
        .prepare(
            "SELECT project,revision FROM agenda_settings WHERE choice='on' OR (choice='inherit' AND ?1)",
        )?
        .query_map([DEFAULT_ENABLED], |r| Ok((r.get::<_,String>(0)?, r.get::<_,i64>(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if ids.is_empty() {
        return Ok(Default::default());
    }
    let roster = AgentManagementStore::open_default()?.snapshot_shared()?;
    let record = crate::session::store::shared_session_row(session)?;
    let pa = match crate::personal_assistants::host::assistant_identity(session, record.as_deref())
    {
        None => return Ok(Default::default()),
        Some(true) => Some(crate::personal_assistants::resource_access::agenda_roles(
            session,
        )),
        Some(false) => None,
    };
    let mut result = BTreeMap::new();
    for (key, revision) in ids {
        let p = ProjectId::new(key.clone())?;
        if !project_exists(&roster, &p) {
            continue;
        }
        let seat_epoch = roster.projects.get(&p).map_or(0, |p| p.authority_epoch);
        let authority = match &pa {
            Some(roles) => roles.get(&key).copied(),
            None => match management_role(&roster, &p, session) {
                Some(Role::Director) => Some(Authority::Director { seat_epoch }),
                Some(Role::Deputy) => roster.operator_grants.get(&p).and_then(|grants| {
                    grants
                        .iter()
                        .find(|(id, _)| id.as_str() == session)
                        .map(|(_, g)| Authority::Deputy {
                            seat_epoch,
                            grant_revision: g.grant_revision,
                        })
                }),
                _ => None,
            },
        };
        if let Some(authority) = authority {
            result.insert(key, project_role(authority, revision));
        }
    }
    Ok(result)
}

pub(super) fn management_role(
    roster: &AgentManagementSnapshot,
    p: &ProjectId,
    session: &str,
) -> Option<Role> {
    if crate::agent_management::pending_forget::contains(session)
        || roster
            .agents
            .values()
            .any(|a| a.cutex_session_id.as_str() == session && a.retired_at.is_some())
    {
        return None;
    }
    if roster
        .projects
        .get(p)
        .is_some_and(|a| a.authorized_director_session.as_str() == session)
    {
        return Some(Role::Director);
    }
    let caller = crate::role_revision::CutexSessionId::new(session).ok()?;
    crate::agent_management::current_operator_grant(roster, p, &caller).map(|_| Role::Deputy)
}

#[derive(Clone, Copy, Serialize, Deserialize)]
pub(crate) struct Surface {
    pub select: bool,
    pub manage: bool,
    pub approve: bool,
    #[serde(default)]
    pub artifact_only: bool,
}

pub(crate) fn surface(session: &str) -> Option<Surface> {
    let roles = rights(session).ok()?;
    if roles.is_empty() && !artifact_refs::member_has_agendas(session).ok()? { return None; }
    Some(Surface {
        select: roles.values().any(|r| *r != Role::Observer),
        manage: roles
            .values()
            .any(|r| matches!(r, Role::Director | Role::Deputy)),
        approve: roles.values().any(|r| *r == Role::Director),
        artifact_only: roles.is_empty(),
    })
}

pub(crate) fn project_listing(list: &mut Value, scope: Surface) {
    let Some(tools) = list.get_mut("tools").and_then(Value::as_array_mut) else {
        return;
    };
    let mut ops = if scope.artifact_only { vec!["attach", "detach"] } else { vec!["list", "get"] };
    if scope.select {
        ops.push("refs");
        ops.extend(["attach", "detach", "undo"]);
    }
    if scope.manage {
        ops.extend(["create", "update", "setState"]);
    }
    let mut properties = json!({"op":{"type":"string","enum":ops},"projectId":{"type":"string"},"agendaId":{"type":"string"},
        "state":{"type":"string","enum":["open","paused","closed","all"]},"cursor":{"type":"string"}});
    if scope.select || scope.artifact_only {
        properties["artifactId"] = json!({"type":"string","description":"For attach/detach, a local project artifact ID. Bare ID follows latest on attach and detaches all versions on detach; append @<version> for a specific version. Do not include askRef."});
        properties["action_id"] = json!({"type":"string"});
        properties["expectedRevision"] = json!({"type":"integer","minimum":0});
    }
    if scope.select { properties["audience"] = json!({"type":"string","enum":["owner","team"],"description":"Filter artifact references on a refs read."}); }
    if scope.select {
        properties["askRef"] = json!({"type":"object","required":["hostId","askId"],"additionalProperties":false,
            "properties":{"hostId":{"type":"string"},"askId":{"type":"string","description":"Delegation ID. A unique visible short prefix or suffix is accepted."}}});
        for key in ["action_id", "undoActionId"] {
            properties[key] = json!({"type":"string"});
        }
        properties["expectedBindingRevision"] = json!({"type":"integer","minimum":0});
    }
    if scope.manage {
        for key in ["title", "goal"] {
            properties[key] = json!({"type":"string"});
        }
        for key in ["statusLine", "notes"] {
            properties[key] = json!({"type":["string","null"]});
        }
        properties["expectedRevision"] = json!({"type":"integer","minimum":0});
        properties["change"] = json!({"type":"object","required":["type"],"additionalProperties":false,
            "properties":{"type":{"type":"string","enum":["add","edit","remove","reorder"]},
            "refId":{"type":"string"},"refIds":{"type":"array","items":{"type":"string"}},
            "label":{"type":"string"},"kind":{"type":"string","enum":["file","artifact","service","delegation","url"]},
            "target":{"type":"object","description":"Typed locator. Local resources require hostId, artifacts also require version."}}});
    }
    for t in tools.iter_mut() {
        let name = t["name"].as_str().unwrap_or("");
        if scope.select && name == "agent_delegate" {
            t["inputSchema"]["properties"]["agenda"] = json!({"type":"string","description":"Agenda ID or name, or none to clear. If omitted, an independent root stays unassigned. A follow_up inherits from the previous delegation. Otherwise a child inherits through its verified parent in the same host and project."});
        } else if scope.approve && name == "delegation_routing" {
            t["inputSchema"]["properties"]["agenda"] =
                json!({"type":"string","description":"Agenda ID, name, or none. Omit to inherit."});
            t["inputSchema"]["properties"]["expectedBindingRevision"] =
                json!({"type":"integer","minimum":0});
        }
    }
    let description = if scope.artifact_only { "Attach or detach an artifact you published in your current project. Use the agendaId in your delegation or publish receipt. Append @N to artifactId to pin or detach a specific version." }
        else { "Read project agendas and their references. Attach or detach a project artifact with agendaId and artifactId. For other writes give an action ID and the current revision." };
    tools.push(json!({"name":NAME,"description":description,
        "inputSchema":{"type":"object","required":["op"],"additionalProperties":false,"properties":properties}}));
}

pub(crate) fn project_for(session: &str, hint: Option<&str>) -> Result<(String, Role)> {
    let (project, authority) = project_authority(session, hint)?;
    Ok((project, authority.role()))
}

pub(super) fn project_authority(session: &str, hint: Option<&str>) -> Result<(String, Authority)> {
    let roles = scoped_roles(&Store::for_host()?, session, |authority, _| authority)?;
    if let Some(p) = hint {
        return roles
            .get(p)
            .map(|r| (p.to_owned(), *r))
            .ok_or_else(|| anyhow::anyhow!("forbidden"));
    }
    ensure!(!roles.is_empty(), "forbidden");
    ensure!(roles.len() == 1, "project_required");
    Ok(roles.into_iter().next().expect("one project"))
}

pub(crate) fn call(session: &str, mut args: Value, action_id: &str) -> Result<Value> {
    let hint = args.as_object_mut().and_then(|o| o.remove("projectId"));
    if args.get("artifactId").is_some() {
        return artifact_refs::call_agent(session, hint.as_ref()
            .map(|v| v.as_str().ok_or_else(|| anyhow::anyhow!("invalid_request"))).transpose()?, action_id, args);
    }
    let (project, authority) = project_authority(
        session,
        hint.as_ref()
            .map(|v| v.as_str().ok_or_else(|| anyhow::anyhow!("invalid_request")))
            .transpose()?,
    )?;
    if let Some(id) = args["agendaId"].as_str() {
        super::actions::valid_id(id)?;
    }
    let role = authority.role();
    let host = crate::platform::host::current_host_name();
    let store = Store::for_host()?;
    let op = args["op"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("invalid_request"))?;
    if op == "list" {
        if role == Role::Observer {
            return store.list(
                &host,
                &project,
                args["state"].as_str().unwrap_or("open"),
                args["cursor"].as_str(),
                25,
                false,
            );
        }
        return store.list_for(
            &host,
            &project,
            args["state"].as_str().unwrap_or("open"),
            args["cursor"].as_str(),
            25,
            false,
            Some(session),
        );
    }
    if op == "get" || (op == "refs" && args.get("change").is_none()) {
        if role == Role::Observer {
            let id = args["agendaId"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("invalid_request"))?;
            return store.detail(&project, id, false, op == "refs");
        }
        let id = args["agendaId"].as_str().ok_or_else(|| anyhow::anyhow!("invalid_request"))?;
        if op == "refs" {
            let audience = args.get("audience").map(|v| v.as_str().ok_or_else(|| anyhow::anyhow!("invalid_request"))).transpose()?;
            return store.refs(&project, id, false, Some(session), audience);
        }
        return store.detail_for(
            &project,
            id,
            false,
            Some(session),
            op == "refs",
        );
    }
    let mut action: Action =
        serde_json::from_value(args).map_err(|_| anyhow::anyhow!("invalid_request"))?;
    let actor = Actor { id: session, authority };
    let preflight = match &mut action {
        Action::Attach { ask_ref, .. } | Action::Detach { ask_ref, .. } => Some(ask_ref),
        _ => None,
    };
    let source = if let Some(reference) = preflight {
        let source = store.attachment_source(&project, &host, reference, &actor)?;
        reference.ask_id.clone_from(&source.ask.ask_id);
        Some(source)
    } else {
        None
    };
    let roster = AgentManagementStore::open_default()?;
    let _guard = roster.lock_mutations()?;
    let (_, current) = project_authority(session, Some(&project))?;
    ensure!(current == authority, "agenda_authority_changed");
    let snapshot = roster.snapshot_shared()?;
    let pid = ProjectId::new(project.clone())?;
    ensure!(
        project_entry(&snapshot, &pid)
            .is_some_and(|(_, s)| s.lifecycle == ProjectLifecycle::Active),
        "project_archived"
    );
    if let Some(s) = &source {
        store.observe_source(
            &project,
            &host,
            &s.ask,
            s.answer.as_ref(),
            s.lineage.as_ref(),
        )?;
    }
    let receipt = store.action(
        &project,
        &actor,
        action_id,
        &action,
    )?;
    drop(_guard);
    crate::management::v2::project_agendas::invalidate(&project, &receipt)?;
    Ok(receipt)
}

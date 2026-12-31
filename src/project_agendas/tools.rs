use super::*;
use crate::agent_management::{
    project_entry, project_exists, AgentManagementSnapshot, AgentManagementStore, ProjectId,
    ProjectLifecycle,
};
use std::collections::BTreeMap;

pub(crate) const NAME: &str = "agenda";

pub(crate) fn rights(session: &str) -> Result<BTreeMap<String, Role>> {
    scoped_roles(&Store::for_host()?, session, |authority, _, _| authority.role())
}

pub(super) fn selection_rights(session: &str) -> Result<BTreeMap<String, Role>> {
    Ok(scoped_roles(&Store::for_host()?, session, |authority, _, _| {
        let actor = Actor { id: session, authority };
        actor.may_bind().then(|| authority.role())
    })?
    .into_iter()
    .filter_map(|(project, role)| Some((project, role?)))
    .collect())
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
        scoped_roles(store, session, |authority, _, revision| match authority {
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
    project_role: impl Fn(Authority, bool, i64) -> T,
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
        Some(true) => {
            if !record.as_deref().is_some_and(|record| {
                record.is_active()
                    && record.agent_enabled
                    && crate::personal_assistants::host::dedicated_session(record)
                    && !crate::agent_management::agent_execution_blocked_in(&roster, record)
            }) {
                return Ok(Default::default());
            }
            Some(crate::personal_assistants::resource_access::agenda_roles(session))
        }
        Some(false) => None,
    };
    let mut result = BTreeMap::new();
    for (key, revision) in ids {
        let p = ProjectId::new(key.clone())?;
        if !project_exists(&roster, &p) {
            continue;
        }
        let seat_epoch = roster.projects.get(&p).map_or(0, |p| p.authority_epoch);
        let (authority, read) = match &pa {
            Some(roles) => {
                let access = roles.get(&key);
                (access.map(|access| access.authority), access.is_some_and(|access| access.read))
            }
            None => (match management_role(&roster, &p, session) {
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
            }, true),
        };
        if let Some(authority) = authority {
            result.insert(key, project_role(authority, read, revision));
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
    #[serde(default, skip_serializing_if = "super::is_false")]
    pub read_disabled: bool,
    #[serde(default, skip_serializing_if = "super::is_false")]
    pub read_refs: bool,
}

pub(crate) fn surface(session: &str) -> Option<Surface> {
    let roles = scoped_roles(&Store::for_host().ok()?, session, |authority, read, _| (authority, read)).ok()?;
    if roles.is_empty()
        && (pa_session(session).ok()? || !artifact_refs::member_has_agendas(session).ok()?)
    {
        return None;
    }
    let select = roles.values().any(|(authority, _)| Actor { id: session, authority: *authority }.may_bind());
    Some(Surface {
        select,
        manage: roles.values().any(|(authority, _)| Actor { id: session, authority: *authority }.may_edit_agendas()),
        approve: roles.values().any(|(authority, _)| authority.role() == Role::Director),
        artifact_only: roles.is_empty(),
        read_disabled: !roles.is_empty() && !roles.values().any(|(_, read)| *read),
        read_refs: !select && roles.values().any(|(authority, read)| *read && authority.role() != Role::Observer),
    })
}

pub(crate) fn project_listing(list: &mut Value, scope: Surface) {
    let Some(tools) = list.get_mut("tools").and_then(Value::as_array_mut) else {
        return;
    };
    let mut ops = if scope.artifact_only { vec!["attach", "detach"] }
        else if scope.read_disabled { vec![] } else { vec!["list", "get"] };
    if scope.read_refs || (scope.select && (!scope.read_disabled || scope.manage)) {
        ops.push("refs");
    }
    if scope.select {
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
    if (scope.select && !scope.read_disabled) || scope.read_refs { properties["audience"] = json!({"type":"string","enum":["owner","team"],"description":"Filter artifact references on a refs read."}); }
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

pub(super) fn pa_session(session: &str) -> Result<bool> {
    let record = crate::session::store::shared_session_row(session)?;
    crate::personal_assistants::host::assistant_identity(session, record.as_deref())
        .ok_or_else(|| anyhow::anyhow!("forbidden"))
}

pub(crate) fn project_for(session: &str, hint: Option<&str>) -> Result<(String, Role)> {
    let (project, authority) = project_authority(session, hint)?;
    Ok((project, authority.role()))
}

pub(super) fn project_authority(session: &str, hint: Option<&str>) -> Result<(String, Authority)> {
    authority_for(session, hint, true)
}

fn authority_for(session: &str, hint: Option<&str>, write: bool) -> Result<(String, Authority)> {
    let roles = scoped_roles(&Store::for_host()?, session, |authority, read, _| {
        let allowed = if write { (Actor { id: session, authority }).may_edit_agendas() } else { read };
        allowed.then_some(authority)
    })?;
    if let Some(p) = hint {
        return roles.get(p).and_then(|r| *r)
            .map(|r| (p.to_owned(), r))
            .ok_or_else(|| anyhow::anyhow!("forbidden"));
    }
    let mut roles = roles.into_iter().filter_map(|(key, authority)| Some((key, authority?)));
    let project = roles.next().ok_or_else(|| anyhow::anyhow!("forbidden"))?;
    ensure!(roles.next().is_none(), "project_required");
    Ok(project)
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "camelCase", rename_all_fields = "camelCase", deny_unknown_fields)]
pub(crate) enum ReadRequest {
    List { state: Option<String>, cursor: Option<String> },
    Get { agenda_id: String },
    Refs { agenda_id: String, audience: Option<String> },
    Lookup { ask_refs: Vec<AskRef> },
}

pub(crate) enum Request {
    Read(ReadRequest),
    Write(Action),
    Artifact(artifact_refs::ArtifactAction),
}

impl Request {
    pub(crate) fn parse(args: Value) -> Result<Self> {
        let invalid = |_| anyhow::anyhow!("invalid_request");
        if args.get("artifactId").is_some() {
            return Ok(Self::Artifact(serde_json::from_value(args).map_err(invalid)?));
        }
        let reads = match args["op"].as_str() {
            Some("list" | "get" | "lookup") => true,
            Some("refs") => args.get("change").is_none(),
            _ => false,
        };
        if reads {
            return Ok(Self::Read(serde_json::from_value(args).map_err(invalid)?));
        }
        Ok(Self::Write(serde_json::from_value(args).map_err(invalid)?))
    }
}

pub(crate) fn call(session: &str, mut args: Value, action_id: &str) -> Result<Value> {
    let hint = args.as_object_mut().and_then(|o| o.remove("projectId"));
    let hint = hint.as_ref()
        .map(|v| v.as_str().ok_or_else(|| anyhow::anyhow!("invalid_request")))
        .transpose()?;
    execute(session, hint, Request::parse(args)?, action_id, |_| Ok(()))
}

pub(crate) fn execute(
    session: &str,
    hint: Option<&str>,
    request: Request,
    action_id: &str,
    revalidate: impl FnOnce(&AgentManagementSnapshot) -> Result<()>,
) -> Result<Value> {
    match request {
        Request::Read(read) => {
            let (project, authority) = authority_for(session, hint, false)?;
            let visible_session = (authority.role() != Role::Observer).then_some(session);
            let store = Store::for_host()?;
            match read {
                ReadRequest::List { state, cursor } => {
                    let host = crate::platform::host::current_host_name();
                    let state = state.as_deref().unwrap_or("open");
                    if visible_session.is_none() {
                        return store.list(&host, &project, state, cursor.as_deref(), 25, false);
                    }
                    store.list_for(&host, &project, state, cursor.as_deref(), 25, false, visible_session)
                }
                ReadRequest::Get { agenda_id } => {
                    super::actions::valid_id(&agenda_id)?;
                    if visible_session.is_none() {
                        return store.detail(&project, &agenda_id, false, false);
                    }
                    store.detail_for(&project, &agenda_id, false, visible_session, false)
                }
                ReadRequest::Refs { agenda_id, audience } => {
                    ensure!(visible_session.is_some(), "forbidden");
                    store.refs(&project, &agenda_id, false, visible_session, audience.as_deref())
                }
                ReadRequest::Lookup { ask_refs } => store.lookup_for(&project, &ask_refs, false, visible_session),
            }
        }
        Request::Artifact(action) => artifact_refs::call_agent(session, hint, action_id, action, revalidate),
        Request::Write(action) => write_action(session, hint, action_id, action, revalidate),
    }
}

#[cfg(test)]
thread_local! {
    static NEXT_COMPETING_WRITER: std::cell::RefCell<Option<rusqlite::Connection>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn compete_with_next_assistant_agenda_write(conn: rusqlite::Connection) {
    NEXT_COMPETING_WRITER.with(|slot| {
        assert!(slot.replace(Some(conn)).is_none());
    });
}

pub(super) fn write_for_assistant<T>(
    session: &str,
    project: &str,
    authority: Authority,
    revalidate: impl FnOnce(&AgentManagementSnapshot) -> Result<()>,
    effect: impl FnOnce() -> Result<T>,
) -> Result<T> {
    use crate::asks::pause_admission::{self, Admission};
    let pid = ProjectId::new(project.to_owned())?;
    let mut conn = crate::personal_assistants::resource_access::prepare_agenda_write()?;
    #[cfg(test)]
    let _competing_writer = NEXT_COMPETING_WRITER.with(std::cell::RefCell::take).map(|db| {
        db.execute_batch("BEGIN IMMEDIATE").unwrap();
        db
    });
    let result = pause_admission::try_with_authority(|snapshot| {
        revalidate(snapshot)?;
        ensure!(!crate::agent_management::pending_forget::contains(session), "forbidden");
        ensure!(
            project_entry(snapshot, &pid)
                .is_some_and(|(_, state)| state.lifecycle == ProjectLifecycle::Active),
            "project_archived",
        );
        crate::personal_assistants::resource_access::with_prepared_agenda_write(
            &mut conn, session, project, authority, snapshot, effect,
        )
    });
    match result {
        Ok(Admission::Ready(value)) => Ok(value),
        Ok(Admission::Deferred) => anyhow::bail!("agenda_busy"),
        Err(error) if crate::store::sqlite_contention::describe(&error).is_some() => {
            anyhow::bail!("agenda_busy")
        }
        Err(error) => Err(error),
    }
}

fn write_action(
    session: &str,
    hint: Option<&str>,
    action_id: &str,
    mut action: Action,
    revalidate: impl FnOnce(&AgentManagementSnapshot) -> Result<()>,
) -> Result<Value> {
    let (project, authority) = project_authority(session, hint)?;
    let host = crate::platform::host::current_host_name();
    let store = Store::for_host()?;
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
    if matches!(authority, Authority::Assistant { .. }) {
        let mut db = store.prepare_writer()?;
        let receipt = write_for_assistant(session, &project, authority, revalidate, || {
            if let Some(source) = &source {
                Store::observe_source_on(
                    &mut db, &project, &host, &source.ask, source.answer.as_ref(), source.lineage.as_ref(),
                )?;
            }
            store.action_with_writer(&project, &actor, action_id, &action, Some(&mut db))
        })?;
        drop(db);
        crate::management::v2::project_agendas::invalidate(&project, &receipt)?;
        return Ok(receipt);
    }
    let roster = AgentManagementStore::open_default()?;
    let guard = roster.lock_mutations()?;
    let (_, current) = project_authority(session, Some(&project))?;
    ensure!(current == authority, "agenda_authority_changed");
    let snapshot = roster.snapshot_shared()?;
    revalidate(&snapshot)?;
    let pid = ProjectId::new(project.clone())?;
    ensure!(
        project_entry(&snapshot, &pid)
            .is_some_and(|(_, s)| s.lifecycle == ProjectLifecycle::Active),
        "project_archived"
    );
    let receipt = crate::personal_assistants::resource_access::with_agenda_write(
        session, &project, authority, || {
            if let Some(s) = &source {
                store.observe_source(&project, &host, &s.ask, s.answer.as_ref(), s.lineage.as_ref())?;
            }
            store.action(&project, &actor, action_id, &action)
        }
    )?;
    drop(guard);
    crate::management::v2::project_agendas::invalidate(&project, &receipt)?;
    Ok(receipt)
}

use crate::agent_management::{
    project_entry, project_exists, AgentManagementStore, ProjectId, ProjectLifecycle,
};
use crate::http::server::{write_json_response, SimpleHttpRequest};
use crate::project_agendas::{
    Action, Actor, AskRef, Authority, Choice, Settings, Store, DEFAULT_ENABLED,
};
use anyhow::{ensure, Result};
use serde::Deserialize;
use serde_json::{json, Value};
use std::net::TcpStream;

pub(super) const CHANGED: &str = "cutex/projectAgenda/changed";

pub(super) struct Route {
    pub project: ProjectId,
    resource: Resource,
}
enum Resource {
    Settings,
    List,
    Actions,
    Lookup,
    Agenda(String),
    Refs(String),
    Events(String),
}

pub(super) fn parse(path: &str) -> Option<Route> {
    let (project, tail) = path.strip_prefix("/v2/projects/")?.split_once('/')?;
    let project = ProjectId::new(super::attachments::percent_decode(project)?).ok()?;
    let resource = match tail {
        "agenda-settings" => Resource::Settings,
        "agendas" => Resource::List,
        "agendas/actions" => Resource::Actions,
        "agendas/lookup" => Resource::Lookup,
        _ => {
            let rest = tail.strip_prefix("agendas/")?;
            let (id, suffix) = rest.split_once('/').unwrap_or((rest, ""));
            let id = super::attachments::percent_decode(id)?;
            if id.is_empty()
                || id.len() > 160
                || id.contains('/')
                || id.chars().any(char::is_control)
            {
                return None;
            }
            match suffix {
                "" => Resource::Agenda(id),
                "refs" => Resource::Refs(id),
                "events" => Resource::Events(id),
                _ => return None,
            }
        }
    };
    Some(Route { project, resource })
}

pub(super) fn is_lookup(path: &str) -> bool {
    parse(path).is_some_and(|r| matches!(r.resource, Resource::Lookup))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SetChoice {
    action_id: String,
    expected_revision: i64,
    choice: Choice,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Lookup {
    ask_refs: Vec<AskRef>,
}

fn settings_view(host: &str, project: &str, s: Settings, editable: bool) -> Value {
    json!({"hostId":host,"projectId":project,"choice":s.choice,"revision":s.revision,
        "effectiveEnabled":s.enabled(DEFAULT_ENABLED),"defaultEnabled":DEFAULT_ENABLED,
        "allowedActions":if editable{vec!["setChoice"]}else{vec![]}})
}

pub(crate) fn invalidate(project: &str, receipt: &Value) -> Result<()> {
    let revision = receipt
        .get("bindingRevision")
        .or(receipt.get("orderRevision"))
        .unwrap_or(&receipt["revision"]);
    let mut params = json!({"projectId":project,"revision":revision});
    if let Some(id) = receipt["agendaId"].as_str() {
        params["agendaId"] = json!(id);
    }
    super::server::append_cutex_event(
        super::repository::management_v2_repository()?,
        super::services::HOST_EVENT_SESSION_ID,
        Default::default(),
        CHANGED,
        params,
    )?;
    Ok(())
}

pub(super) fn handle(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    route: Route,
) -> Result<()> {
    match dispatch(request, route) {
        Ok(v) => write_json_response(stream, 200, "OK", &v),
        Err(e) => {
            let details = e
                .downcast_ref::<crate::project_agendas::BindingConflict>()
                .map(|c| json!({"agendaId":c.agenda_id,"bindingRevision":c.revision}))
                .unwrap_or_else(|| json!({}));
            let message = e.to_string();
            let (status, code) = match message.as_str() {
                "invalid_request" => (400, "invalid_request"),
                "agenda_notes_too_large" => (400, "agenda_notes_too_large"),
                "agenda_ref_label_too_long" => (400, "agenda_ref_label_too_long"),
                "agenda_ref_target_too_long" => (400, "agenda_ref_target_too_long"),
                "agenda_ref_limit" => (409, "agenda_ref_limit"),
                "agenda_authority_changed" => (409, "agenda_authority_changed"),
                "invalid_method" => (405, "invalid_method"),
                "forbidden" => (403, "forbidden"),
                "owner_reopen_required" => (403, "owner_reopen_required"),
                "project_archived" => (409, "project_archived"),
                "not_found" => (404, "not_found"),
                "agenda_not_found" => (404, "agenda_not_found"),
                "agenda_delegation_unavailable" => (404, "agenda_delegation_unavailable"),
                "agenda_artifact_unavailable" => (404, "agenda_artifact_unavailable"),
                "agenda_delegation_project_unknown" => (409, "agenda_delegation_project_unknown"),
                "agenda_disabled" => (409, "agenda_disabled"),
                "revision_conflict" => (409, "revision_conflict"),
                "action_id_conflict" => (409, "action_id_conflict"),
                _ => (503, "agenda_unavailable"),
            };
            super::server::write_v2_error(
                stream,
                status,
                super::server::http_reason_for(status),
                code,
                crate::project_agendas::error_message(code),
                status == 503,
                details,
            )
        }
    }
}

fn edit_project<T>(project: &ProjectId, write: impl FnOnce() -> Result<T>) -> Result<T> {
    ensure!(
        crate::management::users::caller_is_owner() && super::profile_link::owner_full(),
        "forbidden"
    );
    let store = AgentManagementStore::open_default()?;
    let _fence = store.lock_mutations()?;
    let snapshot = store.snapshot_shared()?;
    ensure!(project_exists(&snapshot, project), "not_found");
    let (_, state) =
        project_entry(&snapshot, project).ok_or_else(|| anyhow::anyhow!("not_found"))?;
    ensure!(
        state.lifecycle == ProjectLifecycle::Active,
        "project_archived"
    );
    write()
}

fn dispatch(request: &SimpleHttpRequest, route: Route) -> Result<Value> {
    let method = request.method.as_str();
    let owner = crate::management::users::caller_is_owner();
    let full = super::profile_link::owner_full();
    let roster = AgentManagementStore::open_default()?.snapshot_shared()?;
    ensure!(project_exists(&roster, &route.project), "not_found");
    let (_, entry) =
        project_entry(&roster, &route.project).ok_or_else(|| anyhow::anyhow!("not_found"))?;
    let active = entry.lifecycle == ProjectLifecycle::Active;
    let project = route.project.as_str();
    let host = crate::platform::host::current_host_name();
    let store = Store::for_host()?;
    let editable = active && full;
    let params = super::workspace::query_params(request);
    let cursor = params
        .get("cursor")
        .map(String::as_str)
        .filter(|v| !v.is_empty());
    let limit = || {
        params
            .get("limit")
            .map(|n| n.parse::<usize>())
            .transpose()
            .map(|n| n.unwrap_or(25))
            .map_err(|_| anyhow::anyhow!("invalid_request"))
    };
    let write = || -> Result<()> {
        ensure!(full && owner, "forbidden");
        ensure!(active, "project_archived");
        Ok(())
    };
    let invalid = |_: serde_json::Error| anyhow::anyhow!("invalid_request");
    let mut value = match (method, route.resource) {
        ("GET", Resource::Settings) => {
            settings_view(&host, project, store.settings(project)?, editable)
        }
        ("PATCH", Resource::Settings) => {
            write()?;
            let p: SetChoice = serde_json::from_slice(&request.body).map_err(invalid)?;
            let view = settings_view(
                &host,
                project,
                edit_project(&route.project, || {
                    store.set_choice(project, &p.action_id, p.expected_revision, p.choice)
                })?,
                true,
            );
            invalidate(project, &view)?;
            if view["effectiveEnabled"] == true {
                crate::project_agendas::start_if_enabled()?;
            }
            view
        }
        ("GET", Resource::List) => store.list(
            &host,
            project,
            params.get("state").map(String::as_str).unwrap_or("open"),
            cursor,
            limit()?,
            owner,
        )?,
        ("GET", Resource::Agenda(id)) => store.detail(project, &id, owner, false)?,
        ("GET", Resource::Refs(id)) => store.refs(project, &id, owner, None, params.get("audience").map(String::as_str))?,
        ("GET", Resource::Events(id)) => store.events(
            project,
            &id,
            cursor
                .map(str::parse)
                .transpose()
                .map_err(|_| anyhow::anyhow!("invalid_request"))?,
            limit()?,
            owner,
        )?,
        ("POST", Resource::Lookup) => {
            let p: Lookup = serde_json::from_slice(&request.body).map_err(invalid)?;
            store.lookup(project, &p.ask_refs, owner)?
        }
        ("POST", Resource::Actions) => {
            write()?;
            ensure!(
                store.settings(project)?.enabled(DEFAULT_ENABLED),
                "agenda_disabled"
            );
            let mut body: Value = serde_json::from_slice(&request.body).map_err(invalid)?;
            let id = body
                .as_object_mut()
                .and_then(|o| o.remove("actionId"))
                .ok_or_else(|| anyhow::anyhow!("invalid_request"))?;
            let id = id
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("invalid_request"))?;
            if body.get("artifactId").is_some() {
                let action = serde_json::from_value(body).map_err(invalid)?;
                let result = crate::project_agendas::artifact_refs::apply_action(project, None, id, action)?;
                invalidate(project, &result)?;
                return Ok(result);
            }
            let actor = Actor { id: "owner", authority: Authority::Owner };
            let mut action: Action = serde_json::from_value(body).map_err(invalid)?;
            let source = if let Action::Attach { ask_ref, .. } = &mut action {
                let source = store.attachment_source(project, &host, ask_ref, &actor)?;
                ask_ref.ask_id.clone_from(&source.ask.ask_id);
                Some(source)
            } else { None };
            let view = edit_project(&route.project, || {
                if let Some(s) = &source {
                    store.observe_source(project, &host, &s.ask, s.answer.as_ref(), s.lineage.as_ref())?;
                }
                store.action(
                    project,
                    &actor,
                    id,
                    &action,
                )
            })?;
            invalidate(project, &view)?;
            view
        }
        _ => anyhow::bail!("invalid_method"),
    };
    if !editable {
        if value.get("allowedActions").is_some() {
            value["allowedActions"] = json!([]);
        }
        if let Some(rows) = value.get_mut("items").and_then(Value::as_array_mut) {
            for row in rows {
                if row.get("allowedActions").is_some() {
                    row["allowedActions"] = json!([]);
                }
            }
        }
        if let Some(detail) = value.get_mut("agenda").filter(|row| row.get("allowedActions").is_some()) {
            detail["allowedActions"] = json!([]);
        }
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn lookup_is_read_and_mutations_require_full_owner() {
        use crate::management::v2::access::{classify, scope_need, Class, ScopeNeed, Scoped};
        let lookup = "/v2/projects/p/agendas/lookup";
        let actions = "/v2/projects/p/agendas/actions";
        let settings = "/v2/projects/p/agenda-settings";
        assert!(matches!(
            classify("GET", settings),
            Some(Class::Scoped(Scoped::ProjectAgenda))
        ));
        assert!(matches!(
            classify("POST", lookup),
            Some(Class::Scoped(Scoped::ProjectAgenda))
        ));
        assert!(matches!(
            scope_need("POST", lookup, &Value::Null, None, |_, _| None),
            ScopeNeed::Read
        ));
        for (method, path) in [("POST", actions), ("PATCH", settings)] {
            assert!(matches!(classify(method, path), Some(Class::OwnerOnly)));
            assert!(matches!(
                scope_need(method, path, &Value::Null, None, |_, _| None),
                ScopeNeed::Full
            ));
        }
        assert!(parse("/v2/projects/p/agendas/ag%2Fbad/refs").is_none());
    }
}

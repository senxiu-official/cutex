use super::project_admin::VerifiedCaller;
use super::{fault, require, Store};
use crate::project_agendas::{selection, tools::{self, Request}};
use anyhow::Result;
use serde_json::{json, Value};

pub(super) const NAME: &str = "pa_project_agenda";
const READ: &str = "agendaRead";
const WRITE: &str = "agendaWrite";

pub(super) fn definitions() -> Vec<Value> {
    let ask_ref = json!({"type":"object","required":["hostId","askId"],"additionalProperties":false,
        "properties":{"hostId":{"type":"string"},"askId":{"type":"string"}}});
    let change = json!({"type":"object","required":["type"],"additionalProperties":false,
        "properties":{"type":{"type":"string","enum":["add","edit","remove","reorder"]},
            "refId":{"type":"string"},"refIds":{"type":"array","maxItems":64,"items":{"type":"string"}},
            "label":{"type":"string"},"kind":{"type":"string","enum":["file","artifact","service","delegation","url"]},
            "target":{"type":"object","description":"The typed locator for this kind. File, service, artifact and delegation locators require hostId."}
        }
    });
    let mut properties = json!({
        "projectId":{"type":"string"},
        "op":{"type":"string","enum":["list","get","refs","lookup","create","update","setState","attach","detach","undo","setPinOrder"]},
        "agendaId":{"type":"string"},
        "state":{"type":"string","enum":["open","paused","closed","all"]},
        "cursor":{"type":"string"},
        "audience":{"type":"string","enum":["owner","team"]},
        "askRefs":{"type":"array","maxItems":100,"items":ask_ref},
        "askRef":ask_ref,
        "artifactId":{"type":"string"},
    });
    properties["actionId"] = json!({"type":"string","minLength":1,"maxLength":128});
    properties["undoActionId"] = json!({"type":"string"});
    properties["expectedRevision"] = json!({"type":"integer","minimum":0});
    properties["expectedBindingRevision"] = json!({"type":"integer","minimum":0});
    properties["expectedOrderRevision"] = json!({"type":"integer","minimum":0});
    properties["agendaIds"] = json!({"type":"array","items":{"type":"string"}});
    properties["title"] = json!({"type":"string"});
    properties["goal"] = json!({"type":"string"});
    properties["statusLine"] = json!({"type":["string","null"]});
    properties["notes"] = json!({"type":["string","null"]});
    properties["change"] = change;
    vec![json!({
        "name": NAME,
        "description": "Read or manage agendas in a selected project on this host, subject to current agenda permissions. Writes require an actionId and the current revision for the item, binding or pin order being changed. Use refs with a change to edit references, or attach and detach with either askRef or artifactId.",
        "inputSchema": {
            "type":"object","required":["projectId","op"],"additionalProperties":false,
            "properties":properties
        }
    })]
}

pub(super) fn require_day_read(store: &Store, caller: &VerifiedCaller) -> Result<()> {
    super::parity::require_enabled(store, caller, READ)?;
    Ok(())
}

pub(super) fn call(
    store: &Store,
    caller: &VerifiedCaller,
    name: &str,
    args: &Value,
) -> Result<Value> {
    require(name == NAME, "invalid_arguments")?;
    let (project, request, action_id) = parse(args)?;
    let key = if matches!(request, Request::Read(_)) { READ } else { WRITE };
    super::parity::require_enabled(store, caller, key)?;
    tools::execute(caller.session_id().as_str(), Some(&project), request, &action_id, |snapshot| {
        caller.revalidate_in(snapshot)
    })
    .map_err(|error| {
        if error.is::<super::Fault>() {
            error
        } else {
            AgendaError(selection::error(error)).into()
        }
    })
}

fn parse(args: &Value) -> Result<(String, Request, String)> {
    let mut payload = args.as_object().cloned().ok_or_else(|| fault("invalid_arguments"))?;
    let project = payload.remove("projectId")
        .and_then(|id| id.as_str().map(str::to_owned))
        .filter(|id| crate::agent_management::ProjectId::new(id.clone()).is_ok())
        .ok_or_else(|| fault("invalid_arguments"))?;
    let action_id = payload.remove("actionId");
    for field in ["expectedRevision", "expectedBindingRevision", "expectedOrderRevision"] {
        require(payload.get(field).is_none_or(|v| v.as_i64().is_some_and(|n| n >= 0)), "invalid_arguments")?;
    }
    if payload.get("artifactId").is_some() {
        require(payload.contains_key("expectedRevision"), "invalid_arguments")?;
    }
    let request = Request::parse(Value::Object(payload)).map_err(|_| fault("invalid_arguments"))?;
    let action_id = if matches!(request, Request::Read(_)) {
        require(action_id.is_none(), "invalid_arguments")?;
        String::new()
    } else {
        action_id.as_ref().and_then(Value::as_str)
            .filter(|id| (1..=128).contains(&id.len()) && id.bytes().all(|c|
                c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b':' | b'-')))
            .ok_or_else(|| fault("invalid_arguments"))?.to_owned()
    };
    Ok((project, request, action_id))
}

#[derive(Debug)]
struct AgendaError(crate::asks::store::AskError);

impl std::fmt::Display for AgendaError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0.code)
    }
}

impl std::error::Error for AgendaError {}

pub(super) fn error_response(error: &anyhow::Error) -> Option<(u16, Value)> {
    let error = &error.downcast_ref::<AgendaError>()?.0;
    let status = match error.code {
        "agenda_forbidden" | "owner_reopen_required" => 403,
        "agenda_not_found" | "agenda_delegation_unavailable" | "agenda_artifact_unavailable" => 404,
        "invalid_arguments" | "project_required" | "agenda_notes_too_large"
        | "agenda_ref_label_too_long" | "agenda_ref_target_too_long" => 400,
        "agenda_unavailable" | "agenda_busy" => 503,
        _ => 409,
    };
    let mut body = json!({"error":{"code":error.code,"message":error.detail}});
    if let Some(extra) = error.extra.as_object() {
        body["error"]["details"] = json!(extra);
    }
    Some((status, body))
}

#[cfg(test)]
mod tests;

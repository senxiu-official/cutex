use super::store::{self, Error, NoticeEffect, Result};
use super::{Definition, DeletedDefinition, Entry, Scope, State, Value};
use crate::http::server::{write_json_response, SimpleHttpRequest};
use chrono::{DateTime, Utc};
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::json;
use std::net::TcpStream;

const PATH: &str = "/v2/owner-variables";
pub(crate) const NOTICE_EVENT: &str = "cutex/ownerVariable/notice";

pub(crate) fn owner_event_visible(event: &crate::management::v2::model::EventEnvelope) -> bool {
    !event
        .cutex
        .as_ref()
        .is_some_and(|message| message.method == NOTICE_EVENT)
        || (crate::management::listeners::current_client_token().is_none_or(|t| t.scope.is_full())
            && crate::management::users::current_principal().is_none_or(|p| p.is_owner()))
}

fn definition_target(suffix: &str) -> Option<(&str, bool)> {
    let target = suffix.strip_prefix("/definitions/")?;
    let (key, restore) = target
        .strip_suffix("/restore")
        .map_or((target, false), |key| (key, true));
    super::valid_key(key).then_some((key, restore))
}

fn endpoint(path: &str) -> Option<(&str, &'static [&'static str])> {
    let suffix = path.split('?').next()?.strip_prefix(PATH)?;
    let methods: &[_] = match suffix {
        "" | "/history" | "/notices" => &["GET"],
        "/definitions" => &["POST"],
        "/settings" => &["PATCH"],
        "/values" => &["PUT"],
        _ => {
            if definition_target(suffix)?.1 {
                &["POST"]
            } else {
                &["PATCH", "DELETE"]
            }
        }
    };
    Some((suffix, methods))
}

pub(crate) fn is_path(path: &str) -> bool {
    endpoint(path).is_some()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Settings {
    expected_revision: u64,
    enabled: bool,
    project_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Create {
    expected_revision: u64,
    key: String,
    name: String,
    description: String,
    #[serde(rename = "type")]
    kind: super::Kind,
    #[serde(default)]
    options: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct UpdateDefinition {
    expected_revision: u64,
    name: Option<String>,
    description: Option<String>,
    options: Option<Vec<String>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DeleteDefinition {
    expected_revision: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RestoreDefinition {
    expected_revision: u64,
    deleted_revision: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
enum Action {
    Set,
    Clear,
    Inherit,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Write {
    expected_revision: u64,
    key: String,
    scope: Scope,
    action: Action,
    value: Option<Value>,
    expires_at: Option<DateTime<Utc>>,
    #[serde(default)]
    notify: bool,
}

fn parse<T: DeserializeOwned>(request: &SimpleHttpRequest) -> Result<T> {
    if request.body.len() > 8192 {
        return Err(Error::Invalid("Request body exceeds 8192 bytes."));
    }
    serde_json::from_slice(&request.body).map_err(|_| Error::Invalid("Invalid request body."))
}

fn check_project(
    roster: &crate::agent_management::AgentManagementSnapshot,
    id: &str,
) -> Result<()> {
    let project = crate::agent_management::ProjectId::new(id)
        .map_err(|_| Error::Invalid("Invalid project ID."))?;
    if !crate::memory::project_is_known(roster, &project) {
        return Err(Error::NotFound);
    }
    Ok(())
}

fn check_scope(
    roster: &crate::agent_management::AgentManagementSnapshot,
    sessions: &crate::session::model::CutexSessionStore,
    scope: &Scope,
) -> Result<()> {
    match scope {
        Scope::Global => Ok(()),
        Scope::Project { project_id } => check_project(roster, project_id),
        Scope::Agent {
            session_id,
            project_id,
        } => {
            if !sessions
                .sessions
                .get(session_id)
                .is_some_and(super::is_agent)
            {
                return Err(Error::NotFound);
            }
            if &super::project_for(roster, session_id) != project_id {
                return Err(Error::Invalid(
                    "Agent's current project differs from scope.",
                ));
            }
            Ok(())
        }
    }
}

fn update_definition(
    state: &mut State,
    key: &str,
    args: UpdateDefinition,
) -> Result<(Value, Value)> {
    let definition = state.definitions.get_mut(key).ok_or(Error::NotFound)?;
    if args.name.is_none() && args.description.is_none() && args.options.is_none() {
        return Err(Error::Invalid("Supply a name, description or options."));
    }
    let mut updated = definition.clone();
    if let Some(name) = args.name {
        updated.name = name;
    }
    if let Some(description) = args.description {
        updated.description = description;
    }
    if let Some(options) = args.options {
        if matches!(updated.kind, super::Kind::Boolean) {
            return Err(Error::Invalid("Only enum variables accept options."));
        }
        updated.options = options;
    }
    if !updated.valid() {
        return Err(Error::Invalid("Invalid name, description or options."));
    }
    let mut uses = state.values.iter().filter(|entry| {
        entry.key == key && !entry.value.is_null() && !updated.accepts(&entry.value)
    });
    let conflicts: Vec<_> = uses
        .by_ref()
        .take(32)
        .map(|entry| json!({"option":entry.value,"scope":entry.scope}))
        .collect();
    if !conflicts.is_empty() {
        return Err(Error::OptionInUse {
            uses: conflicts,
            truncated: uses.next().is_some(),
        });
    }
    let before = serde_json::to_value(&*definition)?;
    let after = serde_json::to_value(&updated)?;
    *definition = updated;
    Ok((before, after))
}

fn mutate_definition(
    path: &std::path::Path,
    request: &SimpleHttpRequest,
    key: &str,
    restore: bool,
) -> Result<State> {
    if restore {
        let args: RestoreDefinition = parse(request)?;
        return store::edit(path, args.expected_revision, |state, at| {
            let deleted = state
                .deleted_definitions
                .remove(key)
                .ok_or(Error::NotFound)?;
            if deleted.deleted_revision != args.deleted_revision {
                return Err(Error::Conflict(state.revision - 1));
            }
            let mut values = deleted.values;
            for entry in &mut values {
                entry.updated_at = at;
                entry.revision = state.revision;
            }
            let after = json!({"definition":deleted.definition,"values":values});
            state.definitions.insert(key.into(), deleted.definition);
            state.values.extend(values);
            Ok(("restoreDefinition", Value::Null, after, NoticeEffect::None))
        });
    }
    if request.method == "PATCH" {
        let args: UpdateDefinition = parse(request)?;
        return store::edit(path, args.expected_revision, |state, _| {
            let (before, after) = update_definition(state, key, args)?;
            Ok(("editDefinition", before, after, NoticeEffect::None))
        });
    }
    let args: DeleteDefinition = parse(request)?;
    store::edit(path, args.expected_revision, |state, _| {
        let definition = state.definitions.remove(key).ok_or(Error::NotFound)?;
        let values = state
            .values
            .extract_if(.., |entry| entry.key == key)
            .collect();
        let deleted = DeletedDefinition {
            definition,
            values,
            deleted_revision: state.revision,
        };
        let before = serde_json::to_value(&deleted)?;
        state.deleted_definitions.insert(key.into(), deleted);
        Ok((
            "deleteDefinition",
            before,
            Value::Null,
            NoticeEffect::SuppressKey(key.into()),
        ))
    })
}

fn execute(request: &SimpleHttpRequest, suffix: &str) -> Result<Value> {
    if suffix.is_empty() {
        return Ok(store::read()?.owner_view());
    }
    if suffix == "/history" {
        let before = crate::http::query::query_value(&request.path, "beforeRevision")
            .map(|value| {
                value
                    .parse::<i64>()
                    .ok()
                    .filter(|value| *value > 0)
                    .ok_or(Error::Invalid("Invalid history cursor."))
            })
            .transpose()?;
        let (items, cursor) = store::history(before)?;
        return Ok(json!({"items":items,"nextBeforeRevision":cursor}));
    }
    if suffix == "/notices" {
        let session = crate::http::query::query_value(&request.path, "sessionId")
            .filter(|session| crate::agent_bus::routing::is_full_durable_cutex_session_id(session))
            .ok_or(Error::Invalid("A full session ID is required."))?;
        let before = crate::http::query::query_value(&request.path, "before")
            .map(|value| {
                value
                    .parse::<i64>()
                    .ok()
                    .filter(|value| *value > 0)
                    .ok_or(Error::Invalid("Invalid notice cursor."))
            })
            .transpose()?;
        let (items, cursor) = store::timeline(&session, before)?;
        return Ok(json!({"items":items,"nextBefore":cursor.map(|cursor| cursor.to_string())}));
    }
    let path = store::path()?;
    let state = match suffix {
        "/settings" => {
            let args: Settings = parse(request)?;
            if let Some(id) = &args.project_id {
                check_project(super::roster()?.as_ref(), id)?;
            }
            store::edit(&path, args.expected_revision, |state, _| {
                let before = if let Some(id) = &args.project_id {
                    if args.enabled {
                        !state.enabled_project_ids.insert(id.clone())
                    } else {
                        state.enabled_project_ids.remove(id)
                    }
                } else {
                    std::mem::replace(&mut state.enabled, args.enabled)
                };
                let row = |enabled| json!({"projectId":args.project_id,"enabled":enabled});
                Ok((
                    "settings",
                    row(before),
                    row(args.enabled),
                    NoticeEffect::None,
                ))
            })?
        }
        "/definitions" => {
            let args: Create = parse(request)?;
            let definition = Definition {
                key: args.key,
                name: args.name,
                description: args.description,
                kind: args.kind,
                options: args.options,
            };
            if !definition.valid() {
                return Err(Error::Invalid("Invalid key, name, description or options."));
            }
            store::edit(&path, args.expected_revision, |state, _| {
                if state.definitions.contains_key(&definition.key)
                    || state.deleted_definitions.contains_key(&definition.key)
                {
                    return Err(Error::Invalid(
                        "This variable key already exists or is held for restoration.",
                    ));
                }
                let after = serde_json::to_value(&definition)?;
                state.definitions.insert(definition.key.clone(), definition);
                Ok(("create", Value::Null, after, NoticeEffect::None))
            })?
        }
        "/values" => {
            let args: Write = parse(request)?;
            let roster = super::roster()?;
            let sessions = crate::session::store::shared_cutex_session_store()?;
            let mut timeline = Vec::new();
            let state = store::edit(&path, args.expected_revision, |state, at| {
                let definition = state.definitions.get(&args.key).ok_or(Error::NotFound)?;
                let position = state
                    .values
                    .iter()
                    .position(|row| row.key == args.key && row.scope == args.scope);
                if matches!(args.action, Action::Set) || position.is_none() {
                    check_scope(&roster, &sessions, &args.scope)?;
                }
                let value = match args.action {
                    Action::Set => {
                        let value = args
                            .value
                            .filter(|value| definition.accepts(value))
                            .ok_or(Error::Invalid("Value does not match the variable type."))?;
                        if args.expires_at.is_some_and(|expiry| expiry <= at) {
                            return Err(Error::Invalid("Expiry must be in the future."));
                        }
                        value
                    }
                    Action::Clear | Action::Inherit => {
                        if args.value.is_some() || args.expires_at.is_some() || args.notify {
                            return Err(Error::Invalid(
                                "Only set accepts value, expiry or notification.",
                            ));
                        }
                        Value::Null
                    }
                };
                let before = position.map(|position| state.values.remove(position));
                let (action, after) = match args.action {
                    Action::Inherit => ("inherit", None),
                    Action::Set | Action::Clear => {
                        let entry = Entry {
                            key: args.key,
                            scope: args.scope,
                            value,
                            expires_at: args.expires_at,
                            updated_at: at,
                            revision: state.revision,
                        };
                        state.values.push(entry.clone());
                        (
                            if matches!(args.action, Action::Set) {
                                "set"
                            } else {
                                "clear"
                            },
                            Some(entry),
                        )
                    }
                };
                let notices = if args.notify {
                    super::notices::recipients(
                        state,
                        after.as_ref().expect("set entry"),
                        &roster,
                        &sessions,
                    )
                } else {
                    vec![]
                };
                timeline = notices
                    .iter()
                    .map(super::notices::Notice::timeline)
                    .collect();
                Ok((
                    action,
                    serde_json::to_value(before)?,
                    serde_json::to_value(after)?,
                    NoticeEffect::Queue(notices),
                ))
            })?;
            for item in timeline {
                crate::management::v2::documents::publish_host_event(NOTICE_EVENT, item);
            }
            state
        }
        _ => {
            let (key, restore) =
                definition_target(suffix).expect("validated owner variable definition endpoint");
            mutate_definition(&path, request, key, restore)?
        }
    };
    Ok(state.owner_view())
}

pub(crate) fn handle(stream: &mut TcpStream, request: &SimpleHttpRequest) -> anyhow::Result<()> {
    use crate::management::v2::server::write_v2_error;
    let (suffix, methods) = endpoint(&request.path).expect("recognized owner variables endpoint");
    if !methods.contains(&request.method.as_str()) {
        return write_v2_error(
            stream,
            405,
            "Method Not Allowed",
            "method_not_allowed",
            &methods.join(", "),
            false,
            json!({}),
        );
    }
    match execute(request, suffix) {
        Ok(result) => write_json_response(stream, 200, "OK", &result),
        Err(error) => {
            let (status, reason, code, detail, data) = match error {
                Error::Invalid(detail) => (
                    400,
                    "Bad Request",
                    "invalid_owner_variable",
                    detail,
                    json!({}),
                ),
                Error::NotFound => (
                    404,
                    "Not Found",
                    "owner_variable_not_found",
                    "Variable or scope was not found.",
                    json!({}),
                ),
                Error::Conflict(revision) => (
                    409,
                    "Conflict",
                    "owner_variable_revision_conflict",
                    "Owner variables changed. Read the latest revision.",
                    json!({"currentRevision":revision}),
                ),
                Error::OptionInUse { uses, truncated } => (
                    409,
                    "Conflict",
                    "owner_variable_option_in_use",
                    "One or more removed options are still used by saved values.",
                    json!({"uses":uses,"truncated":truncated}),
                ),
                Error::Storage(error) => {
                    eprintln!("Owner variables storage: {error:#}");
                    (
                        500,
                        "Internal Server Error",
                        "owner_variables_unavailable",
                        "Owner variables are unavailable.",
                        json!({}),
                    )
                }
            };
            write_v2_error(stream, status, reason, code, detail, status == 500, data)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(method: &str, suffix: &str, body: Value) -> SimpleHttpRequest {
        SimpleHttpRequest {
            method: method.into(),
            path: format!("{PATH}{suffix}"),
            headers: Default::default(),
            body: serde_json::to_vec(&body).unwrap(),
        }
    }

    #[test]
    fn definition_input_enforces_the_immutable_key_and_type_contract() {
        let body = json!({"expectedRevision":0,"key":"extra_checks","name":"Extra checks","description":"Check compatibility","type":"boolean"});
        let input: Create = serde_json::from_value(body.clone()).unwrap();
        assert_eq!(input.expected_revision, 0);
        assert_eq!(input.key, "extra_checks");
        let mut invalid = body;
        invalid["sessionId"] = json!("some-agent");
        assert!(serde_json::from_value::<Create>(invalid).is_err());
    }

    #[test]
    fn edits_and_undo_preserve_scoped_values_and_original_expiry() {
        let root = crate::owner_pins::test_root("owner-variables-definitions");
        let path = root.join("variables.sqlite3");
        let suffix = "/definitions/report_format";
        let expiry = Utc::now() - chrono::TimeDelta::days(1);
        let notice = |key| {
            serde_json::from_value(json!({
            "id": key, "session_id":"session-a", "key":key, "scope":{"kind":"global"}, "at":Utc::now()
        })).unwrap()
        };
        store::edit(&path, 0, |state, at| {
            let key = "report_format".to_string();
            state.definitions.insert(
                key.clone(),
                Definition {
                    key: key.clone(),
                    name: "Format".into(),
                    description: "Report format".into(),
                    kind: super::super::Kind::Enum,
                    options: vec!["brief".into(), "detailed".into(), "table".into()],
                },
            );
            state.values = vec![
                Entry {
                    key: key.clone(),
                    scope: Scope::Global,
                    value: json!("brief"),
                    expires_at: None,
                    updated_at: at,
                    revision: 1,
                },
                Entry {
                    key,
                    scope: Scope::Project {
                        project_id: "project-a".into(),
                    },
                    value: json!("detailed"),
                    expires_at: Some(expiry),
                    updated_at: at,
                    revision: 1,
                },
            ];
            Ok((
                "fixture",
                Value::Null,
                Value::Null,
                NoticeEffect::Queue(vec![notice("report_format"), notice("other_key")]),
            ))
        })
        .unwrap();

        let (key, restore) = definition_target(suffix).unwrap();
        assert!(!restore);
        let bad_edit = request(
            "PATCH",
            suffix,
            json!({"expectedRevision":1,"options":["brief","table"]}),
        );
        let error = mutate_definition(&path, &bad_edit, key, false)
            .err()
            .expect("expired options still block removal");
        let Error::OptionInUse { uses, truncated } = error else {
            panic!("unexpected error {error:?}");
        };
        assert!(!truncated);
        assert_eq!(
            uses,
            vec![json!({"option":"detailed","scope":{"kind":"project","projectId":"project-a"}})]
        );

        let edit = request(
            "PATCH",
            suffix,
            json!({"expectedRevision":1,"name":"New name","options":["brief","detailed"]}),
        );
        let updated = mutate_definition(&path, &edit, key, false).unwrap();
        assert_eq!(updated.owner_view()["definitions"][0]["name"], "New name");
        assert_eq!(updated.values.len(), 2);

        let delete = request("DELETE", suffix, json!({"expectedRevision":2}));
        let deleted = mutate_definition(&path, &delete, key, false).unwrap();
        assert!(deleted.definitions.is_empty() && deleted.values.is_empty());
        assert_eq!(
            deleted.item(
                key,
                deleted.resolved(key, "session-a", Some("project-a")),
                Utc::now()
            )["status"],
            "unset"
        );

        let restore_path = "/definitions/report_format/restore";
        assert_eq!(definition_target(restore_path), Some((key, true)));
        let stale = request(
            "POST",
            restore_path,
            json!({"expectedRevision":3,"deletedRevision":2}),
        );
        assert!(matches!(
            mutate_definition(&path, &stale, key, true),
            Err(Error::Conflict(3))
        ));
        let undo = request(
            "POST",
            restore_path,
            json!({"expectedRevision":3,"deletedRevision":3}),
        );
        let restored = mutate_definition(&path, &undo, key, true).unwrap();
        let effective = restored
            .resolved(key, "session-a", Some("project-a"))
            .unwrap();
        assert_eq!(effective.revision, 4);
        assert_eq!(effective.expires_at, Some(expiry));
        assert_eq!(
            restored.item(key, Some(effective), Utc::now())["status"],
            "expired"
        );
        assert_eq!(
            restored.item(key, restored.resolved(key, "session-a", None), Utc::now())["value"],
            "brief"
        );
        let conn = rusqlite::Connection::open(&path).unwrap();
        let notice_state = |id: &str| {
            conn.query_row("SELECT state FROM notices WHERE id = ?1", [id], |row| {
                row.get::<_, String>(0)
            })
            .unwrap()
        };
        assert_eq!(notice_state("report_format"), "suppressed");
        assert_eq!(notice_state("other_key"), "waiting");
        drop(conn);
        std::fs::remove_dir_all(root).unwrap();
    }
}

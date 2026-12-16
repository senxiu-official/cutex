//! Owner-managed, host-local variables. Cutex supplies the reader's identity.
pub(crate) mod api;
pub(crate) mod notices;
mod store;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) const TOOL: &str = "owner_variable";
const PAGE: usize = 32;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
enum Scope {
    Global,
    Project {
        project_id: String,
    },
    Agent {
        session_id: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        project_id: Option<String>,
    },
}

impl Scope {
    fn matches(&self, session: &str, project: Option<&str>) -> bool {
        match self {
            Self::Global => true,
            Self::Project { project_id } => project == Some(project_id),
            Self::Agent {
                session_id,
                project_id,
            } => session == session_id && project == project_id.as_deref(),
        }
    }

    fn priority(&self) -> u8 {
        match self {
            Self::Global => 0,
            Self::Project { .. } => 1,
            Self::Agent { .. } => 2,
        }
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Definition {
    key: String,
    name: String,
    description: String,
    #[serde(rename = "type")]
    kind: Kind,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    options: Vec<String>,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
enum Kind {
    Boolean,
    Enum,
}

impl Definition {
    fn accepts(&self, value: &Value) -> bool {
        match self.kind {
            Kind::Boolean => value.is_boolean(),
            Kind::Enum => value
                .as_str()
                .is_some_and(|choice| self.options.iter().any(|option| option == choice)),
        }
    }

    fn valid(&self) -> bool {
        let valid_text = |text: &str, limit| {
            !text.trim().is_empty() && text.len() <= limit && !text.contains(char::is_control)
        };
        valid_key(&self.key)
            && valid_text(&self.name, 160)
            && valid_text(&self.description, 800)
            && match self.kind {
                Kind::Boolean => self.options.is_empty(),
                Kind::Enum => {
                    (1..=24).contains(&self.options.len())
                        && self.options.iter().all(|option| valid_text(option, 100))
                        && self.options.iter().collect::<BTreeSet<_>>().len() == self.options.len()
                }
            }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Entry {
    key: String,
    scope: Scope,
    value: Value,
    expires_at: Option<DateTime<Utc>>,
    updated_at: DateTime<Utc>,
    revision: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeletedDefinition {
    definition: Definition,
    values: Vec<Entry>,
    deleted_revision: u64,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct State {
    revision: u64,
    enabled: bool,
    enabled_project_ids: BTreeSet<String>,
    definitions: BTreeMap<String, Definition>,
    values: Vec<Entry>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    deleted_definitions: BTreeMap<String, DeletedDefinition>,
}

impl State {
    fn enabled_for(&self, project: Option<&str>) -> bool {
        self.enabled || project.is_some_and(|project| self.enabled_project_ids.contains(project))
    }

    fn resolved(&self, key: &str, session: &str, project: Option<&str>) -> Option<&Entry> {
        self.values
            .iter()
            .filter(|entry| entry.key == key && entry.scope.matches(session, project))
            .max_by_key(|entry| entry.scope.priority())
    }

    fn item(&self, key: &str, entry: Option<&Entry>, at: DateTime<Utc>) -> Value {
        let Some((entry, definition)) = entry.zip(self.definitions.get(key)) else {
            return json!({"key":key,"status":"unset"});
        };
        let status = if entry.expires_at.is_some_and(|expiry| expiry <= at) {
            "expired"
        } else if entry.value.is_null() {
            "unset"
        } else {
            "set"
        };
        let mut row = json!({
            "key": key, "status": status, "name": definition.name, "description": definition.description,
            "type": definition.kind, "scope": entry.scope, "revision": entry.revision, "expiresAt": entry.expires_at
        });
        if status == "set" {
            row["value"] = entry.value.clone();
        }
        row
    }

    fn owner_view(&self) -> Value {
        json!({
            "revision": self.revision, "enabled": self.enabled, "enabledProjectIds": self.enabled_project_ids,
            "definitions": self.definitions.values().collect::<Vec<_>>(), "values": self.values
        })
    }
}

fn valid_key(key: &str) -> bool {
    let mut bytes = key.bytes();
    key.len() <= 48
        && bytes.next().is_some_and(|b| b.is_ascii_lowercase())
        && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

fn is_agent(record: &crate::session::model::CutexSessionRecord) -> bool {
    record.agent_enabled
        && !record.is_owned_session()
        && !record.is_retired()
        && record.retired_at.is_none()
        && crate::runtime::lifecycle::cutex_session_host_is_local(
            &record.host_id,
            &crate::platform::host::current_host_name(),
        )
}

fn roster() -> anyhow::Result<std::sync::Arc<crate::agent_management::AgentManagementSnapshot>> {
    crate::asks::directory::Directory::director_snapshot_shared()
        .map_err(|e| anyhow::anyhow!("{}", e.detail))
}

fn project_for(
    roster: &crate::agent_management::AgentManagementSnapshot,
    session: &str,
) -> Option<String> {
    crate::memory::project_for_session(roster, session).map(|id| id.as_str().to_owned())
}

fn agent_project(session: &str) -> anyhow::Result<Option<Option<String>>> {
    if !crate::session::store::shared_session_row(session)?.is_some_and(|record| is_agent(&record))
    {
        return Ok(None);
    }
    let roster = roster()?;
    Ok(Some(project_for(&roster, session)))
}

pub(crate) fn enabled(session: &str) -> bool {
    (|| -> anyhow::Result<bool> {
        let (global, projects) = store::switches()?;
        if !global && projects.is_empty() {
            return Ok(false);
        }
        Ok(agent_project(session)?.is_some_and(|project| {
            global || project.as_ref().is_some_and(|id| projects.contains(id))
        }))
    })()
    .unwrap_or(false)
}

pub(crate) fn tool_definition() -> Value {
    json!({
        "name": TOOL,
        "description": "Read current owner variables for your scope. Check before relying on a variable. Unset, expired or unavailable values do not imply consent. Existing permissions still apply. Omit keys to list configured variables.",
        "inputSchema": {
            "type":"object","additionalProperties":false,
            "properties":{
                "keys":{"type":"array","minItems":1,"maxItems":PAGE,"items":{"type":"string","maxLength":48}},
                "cursor":{"type":"string","maxLength":48,"description":"Use nextCursor from a previous list."}
            }
        }
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ToolArgs {
    keys: Option<Vec<String>>,
    cursor: Option<String>,
}

pub(crate) fn call(session: &str, arguments: Value) -> Value {
    fn error(code: &str, detail: &str) -> Value {
        json!({"ok":false,"code":code,"detail":detail})
    }
    let disabled = || {
        error(
            "owner_variables_disabled",
            "Owner variables are disabled for this agent.",
        )
    };
    let unavailable = || {
        error(
            "owner_variables_unavailable",
            "Could not read owner variables.",
        )
    };
    let Ok(state) = store::read() else {
        return unavailable();
    };
    if (!state.enabled && state.enabled_project_ids.is_empty())
        || !crate::agent_bus::tool_policy::owner_variables_allowed(session)
    {
        return disabled();
    }
    let project = match agent_project(session) {
        Ok(Some(project)) if state.enabled_for(project.as_deref()) => project,
        Ok(_) => return disabled(),
        Err(_) => return unavailable(),
    };
    let arguments = if arguments.is_null() {
        json!({})
    } else {
        arguments
    };
    let Ok(args) = serde_json::from_value::<ToolArgs>(arguments) else {
        return error("invalid_arguments", "Expected keys or a list cursor.");
    };
    if args.keys.as_ref().is_some_and(|keys| {
        args.cursor.is_some()
            || keys.is_empty()
            || keys.len() > PAGE
            || keys.iter().any(|key| !valid_key(key))
    }) || args.cursor.as_deref().is_some_and(|key| !valid_key(key))
    {
        return error("invalid_arguments", "Provide 1–32 keys or a list cursor.");
    }
    let at = Utc::now();
    let resolve = |key: &str| state.resolved(key, session, project.as_deref());
    let (items, cursor): (Vec<_>, Option<&str>) = match args.keys {
        Some(keys) => (
            keys.iter()
                .map(|key| state.item(key, resolve(key), at))
                .collect(),
            None,
        ),
        None => {
            let mut rows = state
                .definitions
                .keys()
                .filter(|key| args.cursor.as_ref().is_none_or(|cursor| *key > cursor))
                .filter_map(|key| resolve(key).map(|entry| (key, entry)));
            let page: Vec<_> = rows.by_ref().take(PAGE).collect();
            let cursor = rows
                .next()
                .and_then(|_| page.last())
                .map(|(key, _)| key.as_str());
            (
                page.iter()
                    .map(|(key, entry)| state.item(key, Some(entry), at))
                    .collect(),
                cursor,
            )
        }
    };
    json!({"items":items,"readAt":at,"nextCursor":cursor})
}

#[cfg(test)]
mod tests;

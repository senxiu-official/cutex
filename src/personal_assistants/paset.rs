use std::sync::Arc;

use anyhow::Result;
use serde::{Deserialize, Deserializer};
use serde_json::{Value, json};

use super::{ProjectRef, Store, fault, host, parity, project_admin, require, tool_arguments};
use crate::agent_management::{AgentActionId, AgentManagementProvider, AgentManagementSnapshot, ProjectId, member_scope};
use crate::agent_names::{MAX_FORMAL_NAME_CHARS, RenameRequest};
use crate::management::{server::ManagementRequestContext, v2::member_settings};
use crate::role_revision::CutexSessionId;
use crate::session::model::CutexSessionRecord;

use project_admin::VerifiedCaller;

pub(super) const SETTINGS: &str = "pa_member_settings";
pub(super) const RENAME: &str = "pa_member_rename";
pub(crate) const SETTINGS_CAPABILITY: &str = "memberSettings";
pub(crate) const RENAME_CAPABILITY: &str = "memberRename";

pub(super) fn definitions() -> Vec<Value> {
    let project = json!({
        "type":"object", "required":["instanceId","projectId"], "additionalProperties":false,
        "description":"Exact local projectRef returned by pa_project_read.",
        "properties":{"instanceId":{"type":"string"}, "projectId":{"type":"string"}}
    });
    let target = json!({"type":"string","description":"Full Cutex session ID of the current ordinary member."});
    let action = json!({"type":"string", "minLength":1, "maxLength":256,
        "description":"Stable action ID. Retry only with the same ID and arguments."});
    let mut settings = member_settings::tool()["inputSchema"].clone();
    settings["required"] = json!(["projectRef", "target", "actionId"]);
    let properties = settings["properties"].as_object_mut().expect("member settings properties");
    properties.remove("project_id");
    properties.remove("action_id");
    properties.insert("projectRef".into(), project.clone());
    properties.insert("target".into(), target.clone());
    properties.insert("actionId".into(), action.clone());
    let rename = json!({
        "type":"object", "additionalProperties":false,
        "required":["op","projectRef","target"],
        "properties":{
            "op":{"type":"string","enum":["read","rename"]},
            "projectRef":project,"target":target,"actionId":action,
            "expectedRevision":{"type":"integer","minimum":1},
            "name":{"type":"string","minLength":1,"maxLength":MAX_FORMAL_NAME_CHARS}
        },
        "oneOf":[
            {"properties":{"op":{"type":"string","const":"read"}},
             "not":{"anyOf":[{"required":["actionId"]},{"required":["expectedRevision"]},{"required":["name"]}]}},
            {"properties":{"op":{"type":"string","const":"rename"}},
             "required":["actionId","expectedRevision","name"]}
        ]
    });
    vec![
        json!({
            "name":SETTINGS,
            "description":"Set a current member's role summary, model, reasoning effort or speed in a selected local project. The existing account, runtime catalog and project speed policy constrain model settings.",
            "inputSchema":settings
        }),
        json!({
            "name":RENAME,
            "description":"Read the current formal name and revision or rename a current ordinary member in a selected local project. Use the revision from read for rename.",
            "inputSchema":rename
        })
    ]
}

fn non_null_string<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    String::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SettingsArgs {
    project_ref: ProjectRef,
    target: CutexSessionId,
    action_id: AgentActionId,
    #[serde(default, deserialize_with = "member_scope::deserialize_update")]
    scope: Option<Option<String>>,
    #[serde(default, deserialize_with = "non_null_string")]
    model: Option<String>,
    #[serde(default, deserialize_with = "non_null_string")]
    reasoning: Option<String>,
    #[serde(default, deserialize_with = "non_null_string")]
    service_tier: Option<String>,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "camelCase", rename_all_fields = "camelCase", deny_unknown_fields)]
enum RenameArgs {
    Read {
        project_ref: ProjectRef,
        target: CutexSessionId,
    },
    Rename {
        project_ref: ProjectRef,
        target: CutexSessionId,
        action_id: AgentActionId,
        expected_revision: u64,
        name: String,
    },
}

/// A local target supplied to an existing business operation. Every operation
/// reauthorizes this binding, including on a retry returning an old receipt.
pub(crate) struct MemberAccess<'a> {
    store: &'a Store,
    caller: &'a VerifiedCaller,
    project_ref: ProjectRef,
    project: ProjectId,
    target: CutexSessionId,
}

impl<'a> MemberAccess<'a> {
    fn new(store: &'a Store, caller: &'a VerifiedCaller, project_ref: ProjectRef, target: CutexSessionId) -> Result<Self> {
        let project = ProjectId::new(project_ref.local_project()?)?;
        require(target.as_str().starts_with("cutex."), "invalid_arguments")?;
        Ok(Self { store, caller, project_ref, project, target })
    }

    pub(crate) fn caller(&self) -> &VerifiedCaller {
        self.caller
    }

    pub(crate) fn project(&self) -> &ProjectId {
        &self.project
    }

    pub(crate) fn target(&self) -> &CutexSessionId {
        &self.target
    }

    pub(crate) fn check(
        &self, snapshot: &AgentManagementSnapshot, capability: &str,
    ) -> Result<Arc<CutexSessionRecord>> {
        self.store.inspect_grant(|grant| self.check_in(grant, snapshot, capability))
    }

    fn check_in(
        &self,
        grant: super::store::GrantSnapshot<'_>,
        snapshot: &AgentManagementSnapshot,
        capability: &str,
    ) -> Result<Arc<CutexSessionRecord>> {
        self.caller.revalidate_in(snapshot)?;
        let row = grant.require(self.caller, capability)?;
        project_admin::local_ordinary_member(
            grant.conn, &row, self.caller, snapshot, &self.project_ref, &self.target,
        )
    }

    fn require_unpaused(&self, snapshot: &AgentManagementSnapshot) -> Result<()> {
        let asks = crate::asks::store::AskStore::open_default()?;
        let paused = asks.inspect(|state| {
            use crate::asks::pause_admission::is_paused_in;
            is_paused_in(state, snapshot, self.target.as_str())
                || is_paused_in(state, snapshot, self.caller.session_id().as_str())
                || state.project_control.projects.get(self.project.as_str())
                    .is_some_and(|project| project.pause_id.is_some())
        })?;
        require(!paused, "member_or_project_paused")
    }

    /// The caller holds the roster fence. The PA writer reservation orders
    /// owner revocation against the durable admission or the local write.
    /// Callbacks must not wait for a runtime.
    pub(crate) fn with_write<T>(
        &self,
        snapshot: &AgentManagementSnapshot,
        capability: &str,
        effect: impl FnOnce(&CutexSessionRecord) -> Result<T>,
    ) -> Result<T> {
        self.require_unpaused(snapshot)?;
        self.store.commit_grant(|grant| {
            let row = self.check_in(grant, snapshot, capability)?;
            effect(&row)
        })
    }
}

pub(super) fn settings_with_context(
    store: &Store, caller: &VerifiedCaller, args: &Value, context: ManagementRequestContext,
) -> Result<Value> {
    parity::require_enabled(store, caller, SETTINGS_CAPABILITY)?;
    let args: SettingsArgs = tool_arguments::parse(args, "")?;
    let access = MemberAccess::new(store, caller, args.project_ref, args.target)?;
    let settings = member_settings::Args {
        action_id: args.action_id,
        project_id: Some(access.project().clone()),
        target: access.target().as_str().into(),
        scope: args.scope,
        model: args.model,
        reasoning: args.reasoning,
        service_tier: args.service_tier,
    };
    member_settings::invoke_pa(&access, settings, context)
}

pub(super) fn call(store: &Store, caller: &VerifiedCaller, name: &str, args: &Value) -> Result<Value> {
    require(name == RENAME, "unknown_tool")?;
    parity::require_enabled(store, caller, RENAME_CAPABILITY)?;
    match tool_arguments::parse(args, "")? {
        RenameArgs::Read { project_ref, target } => {
            let access = MemberAccess::new(store, caller, project_ref, target)?;
            host::with_directory(|snapshot| {
                let record = access.check(snapshot, RENAME_CAPABILITY)?;
                Ok(json!({"targetSessionId":access.target(), "name":record.formal_agent_name,
                    "revision":record.durable_revision()}))
            })
        }
        RenameArgs::Rename { project_ref, target, action_id, expected_revision, name } => {
            let access = MemberAccess::new(store, caller, project_ref, target)?;
            let request = RenameRequest {
                request_id: format!("pa-member-rename:{}", project_admin::receipt_key(caller, action_id.as_str())),
                expected_revision,
                name,
            };
            let committed = AgentManagementProvider::open_default()?
                .rename_personal_assistant_member(&access, &request)?;
            Ok(json!({"actionId":action_id, "targetSessionId":access.target(),
                "event":committed.event, "replayed":committed.replayed}))
        }
    }
}

#[cfg(test)]
mod tests;

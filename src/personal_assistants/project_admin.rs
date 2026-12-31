//! Admission for local project administration by a Personal Assistant.

use std::{
    collections::BTreeSet,
    path::{Component, Path},
    sync::Arc,
};

use anyhow::Result;
use rusqlite::{Connection, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};

use super::{bounded, fault, require, Assistant, ProjectRef, Store, Tier};
use crate::agent_bus::model::AgentRegistrationClass;
use crate::agent_management::{
    agent_archive_disposition, agent_execution_blocked, agent_execution_blocked_in,
    current_project_id, effective_authority_epoch, project_entry, AgentArchiveKind,
    AgentManagementInvocation, AgentManagementSnapshot, ManagedAgentRecord, ManagedAgentSpec,
    ProjectId, ProjectLifecycle, ProjectPresentationInput,
};
use crate::role_revision::{CutexSessionId, MAX_JSON_SAFE_INTEGER};
use crate::session::{model::CutexSessionRecord, store::shared_session_row};

mod workspace;
pub(crate) mod creation;
pub(crate) mod roles;
pub(crate) mod roles_peer;

pub const FEATURE: &str = "personal-assistants-project-admin-v1";
pub const CREATION_FEATURE: &str = "personal-assistants-project-creation-v1";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Request {
    pub action_id: String,
    pub expected_assistant_revision: u64,
    pub project_ref: ProjectRef,
    pub expected_project_revision: u64,
    pub expected_authority_epoch: u64,
    pub operation: Operation,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum Operation {
    CreateProject {
        presentation: ProjectPresentationInput,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        setup: Option<ProjectSetup>,
    },
    Presentation {
        expected_presentation_revision: u64,
        presentation: ProjectPresentationInput,
    },
    Archive,
    Restore,
    AddMember {
        cutex_session_id: CutexSessionId,
    },
    DetachMember {
        cutex_session_id: CutexSessionId,
    },
    CreateHelper {
        spec: ManagedAgentSpec,
    },
    ArchiveHelper {
        cutex_session_id: CutexSessionId,
        expected_session_revision: u64,
        expected_runtime_generation: u64,
    },
    RestoreHelper {
        cutex_session_id: CutexSessionId,
        expected_session_revision: u64,
        expected_runtime_generation: u64,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProjectSetup {
    pub workspace: ProjectWorkspace,
    #[serde(default)]
    pub director: ProjectDirectorOptions,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub no_director: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_task: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", rename_all_fields = "camelCase", deny_unknown_fields)]
pub enum ProjectWorkspace {
    Existing { path: String },
    New { directory_name: String },
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProjectDirectorOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<String>,
}

pub type ProjectDirectorPlanner = fn(
    profile: &str,
    options: &ProjectDirectorOptions,
    formal_name: &str,
    workspace: &Path,
) -> Result<ManagedAgentSpec>;

pub struct ProjectDirectorPreparation<'a> {
    pub spec: &'a ManagedAgentSpec,
    pub creation_action: &'a str,
    pub requester: &'a CutexSessionId,
    pub owner_approved_workspace: bool,
    pub started_at: &'a crate::role_revision::Rfc3339,
    pub fresh: bool,
    pub native_session_id: Option<&'a str>,
}

pub type ProjectDirectorPreparer = fn(
    ProjectDirectorPreparation<'_>,
    &mut dyn FnMut(&str) -> Result<()>,
) -> Result<CutexSessionId>;

/// Advance a published project's Director start and first-task handoff from
/// the Agent Bus process, using a live observation from the runtime's host.
pub fn advance_project_creation_delivery(
    start: impl FnOnce(super::director_runtime::Authorization) -> Result<serde_json::Value>,
    observe: impl FnOnce(&CutexSessionId) -> Result<Option<super::runtime_policy::RuntimeObservation>>,
) -> Result<()> {
    if !Store::present()? {
        return Ok(());
    }
    creation::advance_project_creation_delivery(&Store::open_default()?, start, observe)
}

/// Owner-managed sources for workspace choices and consent to create projects.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProjectCreationPolicyInput {
    #[serde(default)]
    pub auto_confirm: bool,
    #[serde(default)]
    pub allowed_workspace_roots: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_project_root: Option<String>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProjectCreationPolicy {
    pub auto_confirm: bool,
    allowed_workspace_roots: Vec<workspace::DirectoryAnchor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    default_project_root: Option<workspace::DirectoryAnchor>,
}

pub(crate) struct PreparedCreationPolicy {
    pub input: ProjectCreationPolicyInput,
    pub policy: Result<ProjectCreationPolicy>,
}

impl ProjectCreationPolicyInput {
    pub(crate) fn prepare(self) -> PreparedCreationPolicy {
        let policy = self.canonicalized();
        PreparedCreationPolicy { input: self, policy }
    }

    pub(super) fn canonicalized(&self) -> Result<ProjectCreationPolicy> {
        use crate::agent_management::canonical_workspace_root;
        let capture = |root: &str| workspace::DirectoryAnchor::capture(canonical_workspace_root(root)?);

        Ok(ProjectCreationPolicy {
            auto_confirm: self.auto_confirm,
            allowed_workspace_roots: self
                .allowed_workspace_roots
                .iter()
                .map(|root| capture(root))
                .collect::<Result<_>>()?,
            default_project_root: self
                .default_project_root
                .as_deref()
                .map(capture)
                .transpose()?,
        })
    }
}

impl ProjectSetup {
    fn validate(&self) -> Result<()> {
        self.workspace.validate()?;
        self.director.validate()?;
        if self.no_director == Some(true) {
            require(self.director == ProjectDirectorOptions::default() && self.first_task.is_none(), "invalid_arguments")?;
        }
        if let Some(task) = &self.first_task {
            bounded(task, super::inbox::MAX_OUTCOME_BYTES)?;
        }
        Ok(())
    }
}

impl ProjectDirectorOptions {
    fn validate(&self) -> Result<()> {
        if let Some(name) = &self.name {
            crate::agent_names::validate_new_name(name)
                .map_err(|reason| crate::agent_names::NameError::new("agent_name_invalid", reason))?;
        }
        for value in [
            &self.profile,
            &self.model,
            &self.reasoning,
        ]
        .into_iter()
        .flatten()
        {
            bounded(value, 256)?;
            require(
                value == value.trim() && !value.chars().any(char::is_control),
                "invalid_text",
            )?;
        }
        if let Some(profile) = &self.profile {
            crate::management::v2::feature_profiles::require_agent_id(profile)?;
        }
        Ok(())
    }
}

impl ProjectWorkspace {
    fn validate(&self) -> Result<()> {
        match self {
            Self::Existing { path } => {
                let absolute = Path::new(path);
                require(
                    path == path.trim()
                        && path.chars().count() <= 4096
                        && !path.chars().any(char::is_control)
                        && absolute.is_absolute()
                        && !absolute.components().any(|part| {
                            matches!(part, Component::CurDir | Component::ParentDir)
                        }),
                    "invalid_workspace_root",
                )
            }
            Self::New { directory_name } => {
                let name = directory_name.as_str();
                require(
                    !name.is_empty()
                        && name == name.trim()
                        && !name.ends_with('.')
                        && !name.contains(['/', '\\', ':', '*', '?', '"', '<', '>', '|'])
                        && !name.chars().any(char::is_control)
                        && matches!(Path::new(name).components().next(), Some(Component::Normal(_))),
                    "invalid_workspace_root",
                )?;
                #[cfg(windows)]
                {
                    let stem = name.split('.').next().unwrap_or(name).trim_end().to_ascii_uppercase();
                    let device = matches!(stem.as_str(), "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$")
                        || stem.strip_prefix("COM").or_else(|| stem.strip_prefix("LPT"))
                            .is_some_and(|number| matches!(number, "1"|"2"|"3"|"4"|"5"|"6"|"7"|"8"|"9"|"¹"|"²"|"³"));
                    require(!device, "invalid_workspace_root")?;
                }
                Ok(())
            }
        }
    }
}

impl Operation {
    pub fn is_helper(&self) -> bool {
        matches!(
            self,
            Self::CreateHelper { .. } | Self::ArchiveHelper { .. } | Self::RestoreHelper { .. }
        )
    }
}

impl Request {
    pub fn validate(&self) -> Result<()> {
        bounded(&self.action_id, 160)?;
        require(
            !self.action_id.chars().any(char::is_control),
            "invalid_action_id",
        )?;
        self.project_ref.local_project()?;
        ProjectId::new(self.project_ref.project_id.as_str())?;
        let (target_revision, target_generation) = match &self.operation {
            Operation::CreateProject { presentation, setup } => {
                creation::effective_presentation(presentation, &self.project_ref.project_id).validate()?;
                if let Some(setup) = setup {
                    setup.validate()?;
                }
                require(
                    self.expected_project_revision == 0 && self.expected_authority_epoch == 0,
                    "invalid_project_mutation_cas",
                )?;
                (0, 0)
            }
            Operation::Presentation {
                expected_presentation_revision,
                presentation,
            } => {
                presentation.validate()?;
                (*expected_presentation_revision, 0)
            }
            Operation::CreateHelper { spec } => {
                spec.validate()?;
                crate::agent_names::validate_new_name(&spec.name)
                    .map_err(|_| fault("invalid_agent_name"))?;
                (0, 0)
            }
            Operation::ArchiveHelper {
                expected_session_revision,
                expected_runtime_generation,
                ..
            }
            | Operation::RestoreHelper {
                expected_session_revision,
                expected_runtime_generation,
                ..
            } => (*expected_session_revision, *expected_runtime_generation),
            _ => (0, 0),
        };
        require(
            [
                self.expected_assistant_revision,
                self.expected_project_revision,
                self.expected_authority_epoch,
                target_revision,
                target_generation,
            ]
            .into_iter()
            .all(|value| value <= MAX_JSON_SAFE_INTEGER),
            "invalid_project_mutation_cas",
        )
    }
}

/// A current Agent Bus occurrence. The constructor consumes the invocation,
/// generation, and thread from the same successful MCP caller-fence check.
#[derive(Clone, Debug)]
pub struct VerifiedCaller {
    invocation: AgentManagementInvocation,
    generation: u64,
    thread: String,
    assistant_id: String,
    confirming_turn: Option<String>,
}

impl VerifiedCaller {
    pub(crate) fn verify(
        invocation: AgentManagementInvocation,
        expected_generation: u64,
        expected_thread: &str,
    ) -> Result<Self> {
        let record = shared_session_row(invocation.caller_cutex_session.as_str())?
            .ok_or_else(|| fault("current_agent_required"))?;
        let caller = Self::from_record(invocation, expected_generation, expected_thread, &record)?;
        require(!agent_execution_blocked(&record), "current_agent_required")?;
        Ok(caller)
    }

    fn from_record(
        invocation: AgentManagementInvocation,
        generation: u64,
        thread: &str,
        record: &CutexSessionRecord,
    ) -> Result<Self> {
        let assistant_id = creation_assistant_id(record)
            .ok_or_else(|| fault("assistant_required"))?
            .to_owned();
        let caller = Self {
            invocation,
            generation,
            thread: thread.to_owned(),
            assistant_id,
            confirming_turn: None,
        };
        caller.check_record(record)?;
        Ok(caller)
    }

    pub fn session_id(&self) -> &CutexSessionId {
        &self.invocation.caller_cutex_session
    }

    pub fn assistant_id(&self) -> &str {
        &self.assistant_id
    }

    pub(crate) fn invocation(&self) -> &AgentManagementInvocation {
        &self.invocation
    }

    pub fn runtime_agent_id(&self) -> &str {
        &self.invocation.caller_runtime_agent_id
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn thread(&self) -> &str {
        &self.thread
    }

    /// Only a host runtime-status observation may populate this call context.
    pub(crate) fn with_confirmation_turn(
        &self,
        generation: u64,
        thread: &str,
        connected: bool,
        active_turn: Option<&str>,
    ) -> Result<Self> {
        self.revalidate()?;
        require(generation == self.generation && thread == self.thread && connected,
            "owner_source_turn_changed")?;
        let turn = active_turn.filter(|turn| !turn.is_empty())
            .ok_or_else(|| fault("owner_source_turn_changed"))?;
        let mut caller = self.clone();
        caller.confirming_turn = Some(turn.into());
        Ok(caller)
    }

    pub(super) fn confirming_turn(&self) -> Option<&str> {
        self.confirming_turn.as_deref()
    }

    /// A terminal receipt read checks the current caller but does not take a
    /// new PA grant. The provider separately checks the receipt's owner.
    pub fn revalidate(&self) -> Result<()> {
        let record = self.current_record()?;
        require(!agent_execution_blocked(&record), "current_agent_required")
    }

    pub(super) fn revalidate_in(&self, snapshot: &AgentManagementSnapshot) -> Result<()> {
        let record = self.current_record()?;
        require(!agent_execution_blocked_in(snapshot, &record), "current_agent_required")
    }

    fn current_record(&self) -> Result<Arc<CutexSessionRecord>> {
        let record = shared_session_row(self.session_id().as_str())?
            .ok_or_else(|| fault("current_agent_required"))?;
        self.check_record(&record)?;
        Ok(record)
    }

    fn check_record(&self, record: &CutexSessionRecord) -> Result<()> {
        require(
            record.cutex_session_id == self.session_id().as_str()
                && creation_assistant_id(record) == Some(self.assistant_id.as_str())
                && record.is_active()
                && record.retired_at.is_none()
                && record.agent_enabled
                && record.registration_class == AgentRegistrationClass::Persistent
                && !self.invocation.caller_runtime_agent_id.is_empty()
                && record.current_runtime_agent_id.as_deref()
                    == Some(self.invocation.caller_runtime_agent_id.as_str())
                && self.generation != 0
                && record.runtime_generation == self.generation
                && !self.thread.is_empty()
                && record.app_server_thread_id() == Some(self.thread.as_str())
                && !(record.explicit_launch.is_some()
                    && record.app_server_launch_claim_id.is_some()),
            "current_agent_required",
        )
    }
}

fn creation_assistant_id(record: &CutexSessionRecord) -> Option<&str> {
    record
        .creation_action
        .as_deref()?
        .strip_prefix("human-agent:personal-assistant-")
        .filter(|id| id.starts_with("pa-") && id.len() > 3)
}

/// Evidence for this target, borrowed only during the fenced effect.
#[derive(Debug)]
pub struct Grant {
    assistant_id: String,
    assistant_revision: u64,
    actor_session: CutexSessionId,
    scope_since: u64,
    project_ref: ProjectRef,
}

impl Grant {
    pub fn assistant_id(&self) -> &str {
        &self.assistant_id
    }

    pub fn assistant_revision(&self) -> u64 {
        self.assistant_revision
    }

    pub fn actor_session(&self) -> &CutexSessionId {
        &self.actor_session
    }

    pub fn scope_since(&self) -> u64 {
        self.scope_since
    }

    pub fn project_ref(&self) -> &ProjectRef {
        &self.project_ref
    }
}

pub fn receipt_key(caller: &VerifiedCaller, action: &str) -> String {
    receipt_key_for(caller.assistant_id(), caller.session_id(), action)
}

pub(crate) fn receipt_key_for(assistant: &str, session: &CutexSessionId, action: &str) -> String {
    let digest = crate::approvals::request_digest(&serde_json::json!([
        assistant,
        session,
        action
    ]));
    format!("{}{digest}", receipt_prefix(assistant))
}

pub fn receipt_prefix(assistant_id: &str) -> String {
    format!("pa-project-admin:{assistant_id}:")
}

pub fn request_digest(request: &Request) -> Result<String> {
    Ok(crate::approvals::request_digest(&serde_json::to_value(
        request,
    )?))
}

/// The provider must hold its execution and roster mutation fences before
/// entering. The callback may commit bounded roster data. Runtime I/O and
/// roster reacquisition belong outside this PA write transaction.
pub fn with_grant<T>(
    store: &Store,
    caller: &VerifiedCaller,
    directory: &AgentManagementSnapshot,
    request: &Request,
    effect: impl FnOnce(&Grant) -> Result<T>,
) -> Result<T> {
    with_grant_inner(
        store,
        caller,
        directory,
        request,
        false,
        shared_session_row,
        |grant, _tx, _row| effect(grant),
    )
}

/// Reauthorize the original helper action after its initial target CAS.
/// The provider must match its frozen action and recheck the target occurrence
/// under its own fence. The effect is still limited to a bounded DB commit.
pub(crate) fn with_helper_archive_recheck<T>(
    store: &Store,
    caller: &VerifiedCaller,
    directory: &AgentManagementSnapshot,
    request: &Request,
    effect: impl FnOnce(&Grant) -> Result<T>,
) -> Result<T> {
    require(
        matches!(
            &request.operation,
            Operation::ArchiveHelper { .. } | Operation::RestoreHelper { .. }
        ),
        "invalid_arguments",
    )?;
    with_grant_inner(
        store,
        caller,
        directory,
        request,
        true,
        shared_session_row,
        |grant, _tx, _row| effect(grant),
    )
}

pub(crate) fn with_creation_grant<T>(
    store: &Store,
    caller: &VerifiedCaller,
    directory: &AgentManagementSnapshot,
    request: &Request,
    effect: impl FnOnce(&Transaction<'_>, &Assistant) -> Result<T>,
) -> Result<T> {
    require(matches!(request.operation, Operation::CreateProject { .. }), "invalid_arguments")?;
    require(
        matches!(request.operation, Operation::CreateProject { setup: Some(_), .. }),
        crate::agent_management::PROJECT_WORKSPACE_ROOT_REQUIRED,
    )?;
    with_grant_inner(store, caller, directory, request, false, shared_session_row, |_, tx, row| {
        let result = effect(&tx, row)?;
        tx.commit()?;
        Ok(result)
    })
}

fn with_grant_inner<T>(
    store: &Store,
    caller: &VerifiedCaller,
    directory: &AgentManagementSnapshot,
    request: &Request,
    recheck_archive: bool,
    load: impl Fn(&str) -> Result<Option<Arc<CutexSessionRecord>>>,
    effect: impl FnOnce(&Grant, rusqlite::Transaction<'_>, &Assistant) -> Result<T>,
) -> Result<T> {
    request.validate()?;
    let mut db = store.connection()?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let record =
        load(caller.session_id().as_str())?.ok_or_else(|| fault("current_agent_required"))?;
    caller.check_record(&record)?;
    require(
        !agent_execution_blocked_in(directory, &record),
        "current_agent_required",
    )?;

    let row = Store::by_session(&tx, caller.session_id().as_str())?;
    authorize_assistant(&tx, caller.assistant_id(), caller.session_id(), directory, request, &row,
        Some(request.expected_assistant_revision))?;
    if !matches!(request.operation, Operation::CreateProject { .. }) {
        require(
            creation::by_action(&tx, &row.id, caller.session_id(), &request.action_id)?.is_none(),
            "action_conflict",
        )?;
    }
    let project_id = ProjectId::new(request.project_ref.project_id.as_str())?;
    authorize_project(directory, &project_id, request)?;
    match &request.operation {
        Operation::AddMember { cutex_session_id } => {
            authorize_member(
                &tx,
                caller,
                directory,
                &project_id,
                cutex_session_id,
                true,
                &load,
            )?;
        }
        Operation::DetachMember { cutex_session_id } => {
            authorize_member(
                &tx,
                caller,
                directory,
                &project_id,
                cutex_session_id,
                false,
                &load,
            )?;
        }
        Operation::ArchiveHelper {
            cutex_session_id,
            expected_session_revision,
            expected_runtime_generation,
        }
        | Operation::RestoreHelper {
            cutex_session_id,
            expected_session_revision,
            expected_runtime_generation,
        } => {
            let (member, target) =
                ordinary_target(&tx, caller, directory, cutex_session_id, &load)?;
            require(
                current_project_id(directory, member).as_ref() == Some(&project_id),
                "project_outside_scope",
            )?;
            let disposition = agent_archive_disposition(directory, &target)?;
            require(
                if recheck_archive {
                    disposition.archive_kind != AgentArchiveKind::Permanent
                } else if matches!(request.operation, Operation::RestoreHelper { .. }) {
                    disposition.restorable
                } else {
                    disposition.archive_kind == AgentArchiveKind::Active
                        && target.retired_at.is_none()
                },
                "assistant_project_admin_protected_target",
            )?;
            if !recheck_archive {
                require(
                    target.durable_revision() == *expected_session_revision,
                    "stale_session_revision",
                )?;
                require(
                    target.runtime_generation == *expected_runtime_generation,
                    "stale_runtime_generation",
                )?;
            }
        }
        _ => {}
    }
    let grant = Grant {
        scope_since: row.scope_since(project_id.as_str()),
        assistant_id: row.id.clone(),
        assistant_revision: row.revision,
        actor_session: caller.session_id().clone(),
        project_ref: request.project_ref.clone(),
    };
    effect(&grant, tx, &row)
}

fn authorize_assistant(
    tx: &Connection,
    assistant_id: &str,
    session_id: &CutexSessionId,
    directory: &AgentManagementSnapshot,
    request: &Request,
    row: &Assistant,
    expected_revision: Option<u64>,
) -> Result<()> {
    authorize_bound_assistant(tx, assistant_id, session_id, directory,
        &request.project_ref.instance_id, row, expected_revision)?;
    authorize_local_scope(tx, row, &request.project_ref)
}

fn authorize_bound_assistant(
    tx: &Connection,
    assistant_id: &str,
    session_id: &CutexSessionId,
    directory: &AgentManagementSnapshot,
    home_instance_id: &str,
    row: &Assistant,
    expected_revision: Option<u64>,
) -> Result<()> {
    row.require_active()?;
    super::lifecycle::ensure_configurable(tx, &row.id)?;
    require(
        row.runtime_transition.is_none(),
        "assistant_runtime_migration_pending",
    )?;
    require(
        row.id == assistant_id
            && row.session_id.as_deref() == Some(session_id.as_str())
            && row.config.home_instance_id == home_instance_id,
        "assistant_required",
    )?;
    let coordination_project = ProjectId::new(row.coordination_project_id.as_str())?;
    let member = directory
        .agents
        .get(session_id)
        .ok_or_else(|| fault("binding_conflict"))?;
    require(
        &member.cutex_session_id == session_id
            && member.retired_at.is_none()
            && current_project_id(directory, member).as_ref() == Some(&coordination_project)
            && project_entry(directory, &coordination_project)
                .is_some_and(|(_, state)| state.lifecycle == ProjectLifecycle::Active),
        "binding_conflict",
    )?;
    require(
        row.grants.full_owner || matches!(row.grants.tier, Tier::ProjectAdmin | Tier::Operational),
        "assistant_project_admin_required",
    )?;
    if let Some(expected_revision) = expected_revision {
        require(row.revision == expected_revision, "revision_conflict")?;
    }
    Ok(())
}

pub(super) fn require_public_project(tx: &Connection, project_ref: &ProjectRef) -> Result<()> {
    let internal: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM pa_assistants WHERE json_extract(body,'$.coordinationProjectId')=?1)",
        [&project_ref.project_id],
        |row| row.get(0),
    )?;
    require(!internal, "project_outside_scope")
}

pub(super) fn authorize_local_scope(
    tx: &Connection,
    row: &Assistant,
    project_ref: &ProjectRef,
) -> Result<()> {
    require_public_project(tx, project_ref)?;
    require(
        super::project_rules::candidate_role(tx, row, project_ref)?
            .is_some_and(|role| role != super::phase1::Role::Observe),
        "project_outside_scope",
    )
}

/// The ordinary member surface shares the target protections of PA project
/// administration. Its separate operation grant is checked by the caller.
pub(super) fn local_ordinary_member(
    tx: &Connection,
    row: &Assistant,
    caller: &VerifiedCaller,
    directory: &AgentManagementSnapshot,
    project_ref: &ProjectRef,
    target: &CutexSessionId,
) -> Result<Arc<CutexSessionRecord>> {
    let project = ProjectId::new(project_ref.local_project()?)?;
    caller.revalidate_in(directory)?;
    require(
        project_entry(directory, &project).is_some_and(|(_, state)| {
            state.lifecycle == ProjectLifecycle::Active
                && crate::agent_management::project_exists(directory, &project)
        }),
        "project_outside_scope",
    )?;

    let current = Store::by_session(tx, caller.session_id().as_str())?;
    require(
        current.id == row.id
            && current.id == caller.assistant_id()
            && current.session_id.as_deref() == Some(caller.session_id().as_str())
            && current.revision == row.revision
            && current.config.home_instance_id == project_ref.instance_id,
        "revision_conflict",
    )?;
    current.require_active()?;
    require(current.grants.tier != Tier::Inbox, "project_observe_only")?;
    authorize_local_scope(tx, &current, project_ref)?;

    let (member, record) = ordinary_target(tx, caller, directory, target, shared_session_row)?;
    require(
        current_project_id(directory, member).as_ref() == Some(&project),
        "project_outside_scope",
    )?;
    require(
        record.agent_enabled
            && record.is_active()
            && record.retired_at.is_none()
            && record.registration_class == AgentRegistrationClass::Persistent
            && crate::runtime::lifecycle::cutex_session_host_is_local(
                &record.host_id, &crate::platform::host::current_host_name(),
            )
            && !agent_execution_blocked_in(directory, &record)
            && directory.reversible_archive_projection.get(target) != Some(&true),
        "assistant_project_admin_protected_target",
    )?;
    Ok(record)
}

fn authorize_project(
    directory: &AgentManagementSnapshot,
    project_id: &ProjectId,
    request: &Request,
) -> Result<()> {
    if matches!(request.operation, Operation::CreateProject { .. }) {
        return require(
            !directory.projects.contains_key(project_id)
                && !directory.project_states.contains_key(project_id)
                && !directory.project_tombstones.contains_key(project_id),
            "project_id_already_used",
        );
    }
    let (authority, state) =
        project_entry(directory, project_id).ok_or_else(|| fault("project_not_found"))?;
    let expected_lifecycle = if matches!(request.operation, Operation::Restore) {
        ProjectLifecycle::Archived
    } else {
        ProjectLifecycle::Active
    };
    require(
        state.lifecycle == expected_lifecycle,
        "project_lifecycle_conflict",
    )?;
    require(
        state.revision == request.expected_project_revision,
        "project_revision_conflict",
    )?;
    require(
        effective_authority_epoch(directory, project_id, authority)
            == request.expected_authority_epoch,
        "stale_project_authority",
    )?;
    if let Operation::Presentation {
        expected_presentation_revision,
        ..
    } = &request.operation
    {
        let revision = directory
            .project_presentations
            .get(project_id)
            .map_or(0, |p| p.revision);
        require(
            revision == *expected_presentation_revision,
            "project_presentation_revision_conflict",
        )?;
    }
    if let Operation::CreateHelper { spec } = &request.operation {
        let root = state
            .workspace_root
            .as_deref()
            .ok_or_else(|| fault("workspace_root_required"))?;
        require(cwd_in_workspace(&spec.cwd, root), "project_outside_scope")?;
    }
    Ok(())
}

/// Compare declared paths only. The executor checks actual canonical paths
/// before creating the native thread, outside the PA transaction.
fn cwd_in_workspace(cwd: &str, root: &str) -> bool {
    let normalize = |value: &str| {
        let normalized = crate::session::metadata::session_cwd_identity(value);
        if cfg!(windows) {
            normalized.to_lowercase()
        } else {
            normalized
        }
    };
    let cwd = normalize(cwd);
    let root = normalize(root);
    let cwd = Path::new(&cwd);
    let root = Path::new(&root);
    root.is_absolute()
        && cwd.is_absolute()
        && !cwd
            .components()
            .chain(root.components())
            .any(|part| part == Component::ParentDir)
        && cwd.starts_with(root)
}

fn authorize_member(
    tx: &Connection,
    caller: &VerifiedCaller,
    directory: &AgentManagementSnapshot,
    project_id: &ProjectId,
    target: &CutexSessionId,
    adding: bool,
    load: impl Fn(&str) -> Result<Option<Arc<CutexSessionRecord>>>,
) -> Result<()> {
    let (member, record) = ordinary_target(tx, caller, directory, target, load)?;
    require(
        !agent_execution_blocked_in(directory, &record) && record.retired_at.is_none(),
        "assistant_project_admin_protected_target",
    )?;
    let current = current_project_id(directory, member);
    require(
        if adding {
            current.is_none() && member.project_id.as_ref() == Some(project_id)
        } else {
            current.as_ref() == Some(project_id)
        },
        "project_outside_scope",
    )
}

pub(super) fn ordinary_target<'a>(
    tx: &Connection,
    caller: &VerifiedCaller,
    directory: &'a AgentManagementSnapshot,
    target: &CutexSessionId,
    load: impl Fn(&str) -> Result<Option<Arc<CutexSessionRecord>>>,
) -> Result<(&'a ManagedAgentRecord, Arc<CutexSessionRecord>)> {
    let registered: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM pa_assistants WHERE session=?1)",
        [target.as_str()],
        |row| row.get(0),
    )?;
    require(
        !registered
            && target != caller.session_id()
            && !directory
                .projects
                .values()
                .any(|p| &p.authorized_director_session == target)
            && !directory
                .operator_grants
                .values()
                .any(|operators| operators.contains_key(target)),
        "assistant_project_admin_protected_target",
    )?;
    let record = load(target.as_str())?.ok_or_else(|| fault("agent_not_found"))?;
    let member = directory
        .agents
        .get(target)
        .ok_or_else(|| fault("agent_not_found"))?;
    require(
        record.cutex_session_id == target.as_str()
            && &member.cutex_session_id == target
            && !super::host::dedicated_session(&record)
            && member.retired_at.is_none(),
        "assistant_project_admin_protected_target",
    )?;
    Ok((member, record))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_management::{
        CurrentProjectMembership, ManagedAgentRecord, ManagedAgentSpec, ProjectPaletteColor,
        ProjectStateRecord,
    };
    use crate::personal_assistants::{phase1, project_scope, Config, Fault, Grants, Update};
    use crate::role_revision::Rfc3339;
    use std::{collections::BTreeMap, path::PathBuf};

    struct Fixture {
        root: PathBuf,
        store: Store,
        actor: VerifiedCaller,
        row: Assistant,
        directory: AgentManagementSnapshot,
        sessions: BTreeMap<String, Arc<CutexSessionRecord>>,
    }

    impl Fixture {
        fn new() -> Self {
            let root = std::env::temp_dir().join(format!("pad-{}", uuid::Uuid::new_v4().simple()));
            let store = Store::open(&root).unwrap();
            let row = store
                .begin(
                    "owner",
                    "create",
                    Config {
                        name: "助理".into(),
                        profile: "fixture".into(),
                        home_instance_id: crate::management::instance::instance_id(),
                        project_ids: ["work".into()].into(),
                    },
                    |_| Ok(()),
                )
                .unwrap();
            let session = CutexSessionId::new("cutex.project-admin").unwrap();
            let row = store.bind(&row.id, session.as_str()).unwrap();
            let row = store
                .configure(
                    "owner",
                    &row.id,
                    "grant",
                    row.revision,
                    &Update::Grants {
                        grants: Grants {
                            tier: Tier::ProjectAdmin,
                            ..Grants::default()
                        },
                    },
                    |_| Ok(()),
                )
                .unwrap();
            let mut record = session_record(&session);
            record.creation_action = Some(format!("human-agent:personal-assistant-{}", row.id));
            let actor = VerifiedCaller::from_record(
                AgentManagementInvocation {
                    caller_cutex_session: session.clone(),
                    caller_runtime_agent_id: "runtime-test".into(),
                },
                3,
                "fixture-thread",
                &record,
            )
            .unwrap();
            let mut directory = AgentManagementSnapshot::empty();
            let coordination = ProjectId::new(row.coordination_project_id.as_str()).unwrap();
            insert_project(&mut directory, &coordination, ProjectLifecycle::Active);
            insert_project(&mut directory, &work(), ProjectLifecycle::Active);
            directory
                .agents
                .insert(session.clone(), member(&session, &coordination));
            Self {
                root,
                store,
                actor,
                row,
                directory,
                sessions: [(session.as_str().into(), Arc::new(record))].into(),
            }
        }

        fn request(&self, project_id: &str, operation: Operation) -> Request {
            Request {
                action_id: "first".into(),
                expected_assistant_revision: self.row.revision,
                project_ref: self.row.config.project_ref(project_id),
                expected_project_revision: if matches!(operation, Operation::CreateProject { .. }) {
                    0
                } else {
                    1
                },
                expected_authority_epoch: 0,
                operation,
            }
        }

        fn call<T>(
            &self,
            request: &Request,
            effect: impl FnOnce(&Grant) -> Result<T>,
        ) -> Result<T> {
            with_grant_inner(
                &self.store,
                &self.actor,
                &self.directory,
                request,
                false,
                |session| Ok(self.sessions.get(session).cloned()),
                |grant, _tx, _row| effect(grant),
            )
        }

        fn edit(&mut self, edit: impl FnOnce(&mut Assistant)) {
            let mut db = self.store.connection().unwrap();
            let tx = db.transaction().unwrap();
            edit(&mut self.row);
            self.row.revision += 1;
            Store::save(&tx, &self.row).unwrap();
            tx.commit().unwrap();
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    fn session_record(session: &CutexSessionId) -> CutexSessionRecord {
        let mut record = CutexSessionRecord::new(
            session.as_str().into(),
            Some("fixture-thread".into()),
            "fixture".into(),
            ".".into(),
            None,
        )
        .unwrap();
        record.runtime_generation = 3;
        record.current_runtime_agent_id = Some("runtime-test".into());
        record.agent_enabled = true;
        record.registration_class = AgentRegistrationClass::Persistent;
        record
    }

    fn work() -> ProjectId {
        ProjectId::new("work").unwrap()
    }

    fn insert_project(
        directory: &mut AgentManagementSnapshot,
        id: &ProjectId,
        lifecycle: ProjectLifecycle,
    ) {
        let now = Rfc3339::new("2026-11-28T00:00:00Z").unwrap();
        directory.project_states.insert(
            id.clone(),
            ProjectStateRecord {
                project_id: id.clone(),
                lifecycle,
                revision: 1,
                created_at: now.clone(),
                updated_at: now.clone(),
                archived_at: (lifecycle == ProjectLifecycle::Archived).then_some(now),
                workspace_root: None,
                allow_director_ultrafast: false,
                last_director_epoch: None,
            },
        );
    }

    fn member(session: &CutexSessionId, origin: &ProjectId) -> ManagedAgentRecord {
        ManagedAgentRecord {
            project_id: Some(origin.clone()),
            created_by_director_session: None,
            created_by_operator_session: None,
            cutex_session_id: session.clone(),
            native_session_id: "fixture-thread".into(),
            spec: ManagedAgentSpec {
                name: "fixture".into(),
                cwd: ".".into(),
                profile: None,
                runtime_backend: "app_server".into(),
                model: "fixture".into(),
                reasoning: "medium".into(),
                permissions: "default".into(),
                approval_policy: "never".into(),
                sandbox_mode: "workspace-write".into(),
                groups: vec![],
                expose_to_im: false,
                pin: false,
                memory_injection: false,
            },
            created_at: Rfc3339::new("2026-11-28T00:00:00Z").unwrap(),
            retired_at: None,
        }
    }

    fn create() -> Operation {
        Operation::CreateProject {
            presentation: ProjectPresentationInput {
                display_name: "新项目".into(),
                badge_label: "P".into(),
                color: ProjectPaletteColor::Blue,
                icon: None,
            },
            setup: None,
        }
    }

    #[test]
    fn create_project_setup_preserves_name_only_wire_and_checks_directory_leaf() {
        let mut wire = serde_json::to_value(create()).unwrap();
        assert!(wire.get("setup").is_none());
        assert_eq!(
            serde_json::from_value::<Operation>(wire.clone()).unwrap(),
            create()
        );

        wire["setup"] = serde_json::json!({
            "workspace": { "kind": "new", "directoryName": "研究资料" },
            "director": {},
            "firstTask": "Review the project brief.\nList the open questions."
        });
        let Operation::CreateProject { setup: Some(setup), .. } =
            serde_json::from_value::<Operation>(wire).unwrap()
        else {
            panic!("extended create-project request must contain its setup");
        };
        setup.validate().unwrap();
        for directory_name in ["", ".", "..", "a/b", "a\\b", "a:stream", "foo."] {
            let workspace = ProjectWorkspace::New {
                directory_name: directory_name.into(),
            };
            assert!(workspace.validate().is_err(), "{directory_name:?}");
        }
    }

    #[test]
    fn name_only_project_proposes_workspace_and_director_from_current_defaults() {
        let mut fixture = Fixture::new();
        let _instance = crate::config::instance::scoped_test_selection(
            crate::config::instance::Selection::Custom(fixture.root.join("instance")),
        );
        let root = crate::agent_management::canonical_workspace_root(fixture.root.to_str().unwrap()).unwrap();
        fixture.row.project_creation = Some(ProjectCreationPolicy {
            default_project_root: Some(workspace::DirectoryAnchor::capture(root).unwrap()),
            ..Default::default()
        });
        let wire = serde_json::to_value(fixture.request("name-only", create())).unwrap();
        assert!(wire["operation"].get("setup").is_none());
        let mut request: Request = serde_json::from_value(wire).unwrap();
        request.validate().unwrap();

        let plan = |request: &Request| creation::CreationPlan::propose(&fixture.row, request, |profile, _, name, cwd| {
            let mut spec = member(&CutexSessionId::new("cutex.fixture").unwrap(), &work()).spec;
            spec.name = name.into();
            spec.cwd = cwd.to_str().unwrap().into();
            spec.profile = Some(profile.into());
            spec.groups = crate::agent_bus::identity::normalize_launch_agent_groups(&[]);
            Ok(spec)
        }).unwrap();
        let proposal = plan(&request);
        assert_eq!(proposal, plan(&request));
        let director = proposal.director.as_ref().unwrap();
        assert_eq!(director.profile.as_deref(), Some(fixture.row.config.profile.as_str()));
        assert_eq!(director.name, "新项目 Director");
        assert!(proposal.first_task.is_none());
        let destination = proposal.workspace.path();
        assert!(destination.file_name().unwrap().to_string_lossy().starts_with("project-name-only-"));
        assert!(!destination.exists(), "proposing a project must not create its directory");

        let Operation::CreateProject { setup, .. } = &mut request.operation else { unreachable!() };
        *setup = Some(ProjectSetup {
            workspace: ProjectWorkspace::New { directory_name: "research".into() },
            director: ProjectDirectorOptions { name: Some("研究主管".into()), ..Default::default() },
            no_director: None,
            first_task: None,
        });
        request.validate().unwrap();
        let default_plan = plan(&request);
        assert_eq!(default_plan.director.unwrap().name, "研究主管");
        assert!(default_plan.first_task.is_none());

        let Operation::CreateProject { setup: Some(setup), .. } = &mut request.operation else { unreachable!() };
        setup.no_director = Some(true);
        assert!(request.validate().is_err());
        let Operation::CreateProject { setup: Some(setup), .. } = &mut request.operation else { unreachable!() };
        setup.director = ProjectDirectorOptions::default();
        request.validate().unwrap();
        let directory_only = creation::CreationPlan::propose(&fixture.row, &request, |_, _, _, _| {
            panic!("no Director must not resolve a Profile")
        }).unwrap();
        assert!(directory_only.director.is_none());
        assert!(directory_only.first_task.is_none());
        assert!(directory_only.workspace.path().ends_with("research"));

        request.operation = create();
        let Operation::CreateProject { presentation, .. } = &mut request.operation else { unreachable!() };
        presentation.display_name.clear();
        request.validate().unwrap();
        let fallback = plan(&request);
        assert_eq!(fallback.presentation.display_name, "name-only");
        assert_eq!(fallback.director.unwrap().name, "name-only Director");
    }

    #[test]
    fn owner_project_creation_policy_is_local_to_assistant_and_replays_exactly() {
        let f = Fixture::new();
        let sibling = f
            .store
            .begin(
                "owner",
                "create-sibling",
                Config { name: "Sibling".into(), ..f.row.config.clone() },
                |_| Ok(()),
            )
            .unwrap();
        assert!(f.row.project_creation.is_none());
        let root = f.root.to_str().unwrap().to_owned();
        let update = Update::ProjectCreation {
            policy: ProjectCreationPolicyInput {
                auto_confirm: true,
                allowed_workspace_roots: [root.clone()].into(),
                default_project_root: Some(root),
            },
        };
        let configure = || {
            f.store.configure(
                "owner", &f.row.id, "project-creation-policy", f.row.revision, &update, |_| Ok(())
            ).unwrap()
        };
        let adjusted = configure();
        assert_eq!(configure(), adjusted);
        assert_eq!(adjusted.revision, f.row.revision + 1);
        assert_eq!(adjusted.grants, f.row.grants);
        let policy = adjusted.project_creation.unwrap();
        assert!(policy.auto_confirm);
        assert!(policy.allowed_workspace_roots.contains(policy.default_project_root.as_ref().unwrap()));
        assert!(f.store.get(&sibling.id).unwrap().project_creation.is_none());
    }

    #[test]
    fn existing_workspace_reopens_only_the_authorized_directory() {
        let f = Fixture::new();
        let root = f.root.join("allowed");
        let target = root.join("project");
        std::fs::create_dir_all(&target).unwrap();
        let policy = ProjectCreationPolicyInput {
            allowed_workspace_roots: [root.to_str().unwrap().to_owned()].into(),
            ..Default::default()
        }.canonicalized().unwrap();
        let path = crate::agent_management::canonical_workspace_root(target.to_str().unwrap()).unwrap();
        assert!(workspace::DirectoryAnchor::existing(&policy, f.root.to_str().unwrap()).is_err());
        let snapshot = workspace::DirectoryAnchor::existing(&policy, &path).unwrap();
        assert_eq!(snapshot.path(), path);
        drop(snapshot.reopen().unwrap());
        std::fs::rename(&target, root.join("original")).unwrap();
        std::fs::create_dir(&target).unwrap();
        assert!(snapshot.reopen().is_err());
        std::fs::rename(&root, f.root.join("original-root")).unwrap();
        std::fs::create_dir_all(&target).unwrap();
        assert!(workspace::DirectoryAnchor::existing(&policy, &path).is_err());
    }

    #[test]
    fn staged_workspace_replays_after_publish_and_refuses_a_late_collision() {
        let f = Fixture::new();
        let root = f.root.join("project-root");
        std::fs::create_dir(&root).unwrap();
        let policy = ProjectCreationPolicyInput {
            default_project_root: Some(root.to_str().unwrap().into()),
            ..Default::default()
        }.canonicalized().unwrap();
        let plan = |name: &str| creation::WorkspacePlan::resolve(&policy,
            &ProjectWorkspace::New { directory_name: name.into() }).unwrap();

        let first = plan("project").stage(&policy).unwrap();
        assert!(!root.join("project").exists());
        let published = first.publish().unwrap();
        let reopened: creation::PreparedWorkspace = serde_json::from_value(serde_json::to_value(first).unwrap()).unwrap();
        assert_eq!(reopened.publish().unwrap(), published);
        assert!(root.join("project").is_dir());

        let displaced = root.join("displaced-project");
        std::fs::rename(root.join("project"), &displaced).unwrap();
        std::fs::create_dir(root.join("project")).unwrap();
        assert!(reopened.publish().is_err());

        let second = plan("occupied").stage(&policy).unwrap();
        let occupied = root.join("occupied");
        std::fs::create_dir(&occupied).unwrap();
        std::fs::write(occupied.join("owner.txt"), "keep").unwrap();
        assert!(second.publish().is_err());
        assert_eq!(std::fs::read_to_string(occupied.join("owner.txt")).unwrap(), "keep");
    }

    #[test]
    fn pa_created_with_policy_prefers_explicit_then_pa_root_and_preserves_existing_path() {
        use crate::config::{instance::{scoped_test_selection, Selection}, project_workspace_root};
        let _home = crate::config::paths::test_home_env_lock();
        let f = Fixture::new();
        let _selection = scoped_test_selection(Selection::Custom(f.root.join("instance")));
        let host_root = f.root.join("host-projects");
        let pa_root = f.root.join("assistant-projects");
        let existing = f.root.join("existing-project");
        for path in [&pa_root, &existing] { std::fs::create_dir(path).unwrap(); }
        let host_setting = project_workspace_root::set(Some(host_root.to_str().unwrap().into())).unwrap();
        let policy_input = ProjectCreationPolicyInput {
            allowed_workspace_roots: [existing.to_str().unwrap().into()].into(),
            default_project_root: Some(pa_root.to_str().unwrap().into()),
            ..Default::default()
        };
        let create = || f.store.begin_agent_with_creation_options(
            "owner", "pa-policy-at-create", Config { name: "Policy at create".into(), ..f.row.config.clone() },
            None, None, Some(policy_input.clone().prepare()), |_| Ok(()),
        ).unwrap();
        let assistant = create();
        assert_eq!(create(), assistant);
        let policy = assistant.project_creation.unwrap();
        let resolve = |policy, choice| creation::WorkspacePlan::resolve(policy, choice).unwrap();
        let new = ProjectWorkspace::New { directory_name: "next".into() };
        let explicit = ProjectWorkspace::Existing { path: existing.to_str().unwrap().into() };
        let existing_canonical = crate::agent_management::canonical_workspace_root(existing.to_str().unwrap()).unwrap();
        let pa_canonical = crate::agent_management::canonical_workspace_root(pa_root.to_str().unwrap()).unwrap();
        assert_eq!(resolve(&policy, &explicit).path(), PathBuf::from(existing_canonical.clone()));
        assert_eq!(resolve(&policy, &new).path(), Path::new(&pa_canonical).join("next"));
        let host_policy = ProjectCreationPolicy::default();
        let plan = resolve(&host_policy, &new);
        // A pending proposal must decode on r320 using its existing New
        // variant and anchored parent. Only the host setting exists so far.
        let parent = workspace::DirectoryAnchor::capture(host_setting.root.clone()).unwrap();
        assert_eq!(serde_json::to_value(&plan).unwrap(), serde_json::json!({
            "kind": "new", "parent": parent, "directoryName": "next",
        }));
        assert!(!host_root.join("next").exists());
        let published = plan.stage(&host_policy).unwrap().publish().unwrap();
        assert_eq!(Path::new(published.path()), Path::new(&host_setting.root).join("next"));
        let artifact = Path::new(published.path()).join("result.md");
        std::fs::write(&artifact, b"project output").unwrap();
        assert!(crate::artifacts::paths::forbidden_reason_with_workspace(&artifact, None).is_none());
        project_workspace_root::set(Some(f.root.join("other-projects").to_str().unwrap().into())).unwrap();
        assert!(plan.revalidate_choice(&host_policy).is_err());
        assert_eq!(resolve(&policy, &explicit).path(), PathBuf::from(existing_canonical));
        assert!(Path::new(published.path()).is_dir());
    }

    #[test]
    fn approval_preserves_frozen_groups_until_the_owner_moves_the_workspace() {
        let f = Fixture::new();
        let mut original = member(f.actor.session_id(), &work()).spec;
        original.cwd = f.root.to_string_lossy().into_owned();
        original.groups = vec!["project:legacy".into()];
        let mut resolved = original.clone();
        resolved.groups = vec!["project:replanned".into()];
        assert_eq!(
            creation::approved_director(&original, resolved.clone(), false).unwrap().groups,
            original.groups
        );
        resolved.cwd = f.root.join("moved").to_string_lossy().into_owned();
        assert_eq!(
            creation::approved_director(&original, resolved.clone(), false).unwrap().groups,
            resolved.groups
        );
        resolved.model = "different-model".into();
        assert!(creation::approved_director(&original, resolved, false).is_err());
    }

    #[test]
    fn project_creation_card_binds_one_action_and_persists_the_owner_edit() {
        use crate::approvals::{ApprovalDecider, ApprovalState, ApprovalStore, DecideError};

        let f = Fixture::new();
        let request = f.request("work", create());
        let Operation::CreateProject { presentation, .. } = &request.operation else {
            unreachable!();
        };
        let canonical = crate::agent_management::canonical_workspace_root(f.root.to_str().unwrap()).unwrap();
        let mut spec = member(f.actor.session_id(), &work()).spec;
        spec.cwd.clone_from(&canonical);
        spec.profile = Some("fixture".into());
        spec.groups = crate::agent_bus::identity::normalize_launch_agent_groups(&[]);
        let proposed = creation::CreationPlan {
            presentation: presentation.clone(),
            workspace: creation::WorkspacePlan::Existing {
                directory: workspace::DirectoryAnchor::capture(canonical).unwrap(),
            },
            director: Some(spec),
            first_task: Some("Original brief".into()),
        };
        let mut db = f.store.connection().unwrap();
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate).unwrap();
        let reserve = |request: &Request| creation::reserve(&tx, &f.row.id, f.actor.session_id(), request, false,
            || Ok(proposed.clone()));
        let proposal = reserve(&request).unwrap();
        assert_eq!(reserve(&request).unwrap(), proposal);
        let mut changed = request.clone();
        changed.project_ref.project_id = "different".into();
        assert!(reserve(&changed).is_err());
        let mut changed_name = serde_json::to_value(&request).unwrap();
        changed_name["operation"]["setup"] = serde_json::json!({
            "workspace": { "kind": "new", "directoryName": "work" },
            "director": { "name": "Archive Lead" },
            "firstTask": "Original brief"
        });
        let changed_name = serde_json::from_value(changed_name).unwrap();
        assert!(reserve(&changed_name).is_err());
        tx.commit().unwrap();

        let now = chrono::Utc::now();
        let approvals = ApprovalStore::at(f.root.join("project-approvals.json"));
        let (pending, created) = approvals.ensure_pa_project_creation_card(&proposal, now).unwrap();
        assert!(created);
        assert_eq!(approvals.ensure_pa_project_creation_card(&proposal, now).unwrap(), (pending.clone(), false));
        assert_eq!(approvals.decide(&proposal.approval_id, true, None, now),
            Err(DecideError::ProjectCreationDecisionRequired));

        let mut choice = creation::OwnerSelection {
            expected_proposal_digest: proposal.card_digest().unwrap(),
            project_name: Some("Owner changed name".into()),
            workspace: None,
            director: Some(ProjectDirectorOptions { reasoning: Some("high".into()), ..Default::default() }),
            no_director: None,
            first_task: Some("Revised brief".into()),
        };
        let approved = proposal.apply_owner_selection(
            &choice,
            |_, workspace| Ok(workspace.clone()),
            |edits, director, _| {
                let mut director = director.clone();
                director.reasoning = edits.unwrap().reasoning.clone().unwrap();
                Ok(director)
            },
        ).unwrap();
        assert_eq!(approved.presentation.display_name, "Owner changed name");
        assert_eq!(approved.director.as_ref().unwrap().reasoning, "high");
        assert_eq!(approved.first_task.as_deref(), Some("Revised brief"));
        for (edit, expected) in [(None, Some("Original brief")), (Some(String::new()), None)] {
            let mut choice = choice.clone();
            choice.first_task = edit;
            let plan = proposal.apply_owner_selection(
                &choice, |_, workspace| Ok(workspace.clone()), |_, director, _| Ok(director.clone()),
            ).unwrap();
            assert_eq!(plan.first_task.as_deref(), expected);
        }
        let removed = proposal.apply_owner_selection(
            &creation::OwnerSelection { no_director: Some(true), director: None, first_task: None, ..choice.clone() },
            |_, workspace| Ok(workspace.clone()),
            |_, _, _| panic!("owner removed the Director"),
        ).unwrap();
        assert!(removed.director.is_none() && removed.first_task.is_none());
        choice.expected_proposal_digest = "a".repeat(64);
        assert!(proposal.apply_owner_selection(&choice, |_, _| unreachable!(), |_, _, _| unreachable!()).is_err());
        let owner = ApprovalDecider { by: "owner".into(), connection: None, peer: None, client: BTreeMap::new() };
        let decide = |plan: &creation::CreationPlan| approvals.decide_pa_project_creation(
            &proposal, Some(plan), None, None, owner.clone(), now);
        let record = decide(&approved).unwrap();
        assert_eq!(record.state, ApprovalState::Approved);
        assert_eq!(record.details["proposal"], pending.details["proposal"]);
        assert_eq!(record.details["approvedPlan"], serde_json::to_value(&approved).unwrap());
        assert_eq!(decide(&approved).unwrap(), record);
        assert_eq!(decide(&proposed), Err(DecideError::ProjectCreationProposalChanged));

        let future = now + chrono::Duration::days(365);
        assert!(approvals.get(&proposal.approval_id, future).unwrap().is_none());
        let resumed = ApprovalStore::at(f.root.join("project-approvals.json"));
        let deliveries = resumed.claim_pa_project_creation_decisions().unwrap();
        assert_eq!(deliveries.len(), 1);
        let (delivery_id, delivered) = &deliveries[0];
        assert_eq!(delivered, &record);
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate).unwrap();
        let settled = creation::settle_from_card(&tx, delivered).unwrap();
        assert_eq!(creation::settle_from_card(&tx, delivered).unwrap(), settled);
        tx.commit().unwrap();
        resumed.finish_pa_project_creation_decision(*delivery_id, true).unwrap();
        assert!(resumed.claim_pa_project_creation_decisions().unwrap().is_empty());
        drop(db);
        let db = f.store.connection().unwrap();
        let reopened = creation::by_approval(&db, &proposal.approval_id).unwrap().unwrap();
        assert_eq!(reopened.proposed_plan, proposed);
        assert_eq!(reopened.decision.unwrap().approved_plan.unwrap(), approved);
        drop(db);

        let mut auto_request = request.clone();
        auto_request.action_id = "automatic-project".into();
        let mut db = f.store.connection().unwrap();
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate).unwrap();
        let automatic = creation::reserve(&tx, &f.row.id, f.actor.session_id(), &auto_request,
            true, || Ok(proposed.clone())).unwrap();
        tx.commit().unwrap();
        let response = automatic.reply(None);
        assert_eq!(response["state"], "approved");
        assert_eq!(response["decisionSource"], "ownerSetting");
        assert!(response.get("approvalId").is_none());
        assert!(resumed.get(&automatic.approval_id, now).unwrap().is_none());
    }

    fn refused(f: &Fixture, request: &Request, code: &str) {
        let err = f
            .call(request, |_| -> Result<()> {
                panic!("refusal must precede the effect")
            })
            .unwrap_err();
        assert_eq!(err.downcast_ref::<Fault>().unwrap().0, code);
    }

    #[test]
    fn typed_requests_reject_privileged_fields_and_unsafe_revisions() {
        let f = Fixture::new();
        let mut request = f.request("new", create());
        request.validate().unwrap();
        let mut wire = serde_json::to_value(&request).unwrap();
        assert_eq!(wire["operation"]["kind"], "createProject");
        wire["operation"]["workspaceRoot"] = serde_json::json!("D:/other");
        assert!(serde_json::from_value::<Request>(wire).is_err());
        request.expected_assistant_revision = MAX_JSON_SAFE_INTEGER + 1;
        assert!(request.validate().is_err());
        request.expected_assistant_revision = f.row.revision;
        request.project_ref.instance_id.push_str("-remote");
        assert!(request.validate().is_err());
    }

    #[test]
    fn current_runtime_occurrence_is_rechecked_and_receipt_identity_is_stable() {
        let mut f = Fixture::new();
        let request = f.request("work", Operation::Archive);
        let key = receipt_key(&f.actor, &request.action_id);
        assert!(key.starts_with(&receipt_prefix(&f.row.id)));
        let digest = request_digest(&request).unwrap();
        let mut different = request.clone();
        different.operation = Operation::Restore;
        assert_eq!(receipt_key(&f.actor, &different.action_id), key);
        assert_ne!(request_digest(&different).unwrap(), digest);
        let record = Arc::make_mut(f.sessions.get_mut(f.actor.session_id().as_str()).unwrap());
        record.runtime_generation += 1;
        assert!(VerifiedCaller::from_record(
            f.actor.invocation.clone(),
            3,
            "fixture-thread",
            record
        )
        .is_err());
        assert!(
            VerifiedCaller::from_record(f.actor.invocation.clone(), 4, "stale-thread", record)
                .is_err()
        );
        let next =
            VerifiedCaller::from_record(f.actor.invocation.clone(), 4, "fixture-thread", record)
                .unwrap();
        assert_eq!(receipt_key(&next, &request.action_id), key);
        refused(&f, &request, "current_agent_required");
    }

    #[test]
    fn create_and_restore_evaluate_live_candidates_and_scope_specificity() {
        let mut f = Fixture::new();
        let folder = project_scope::Folder {
            id: "blocked".into(),
            name: "Blocked".into(),
            members: [f.row.config.project_ref("blocked")].into(),
        };
        f.store
            .save_project_folders("folders", 0, &[folder])
            .unwrap();
        f.edit(|row| {
            row.config.project_ids.clear();
            row.project_scope = Some(project_scope::Selection {
                rules: vec![
                    project_scope::Rule {
                        id: "all".into(),
                        scope: project_scope::Scope::All,
                        effect: project_scope::Effect::Include,
                    },
                    project_scope::Rule {
                        id: "exclude".into(),
                        scope: project_scope::Scope::Group {
                            group_id: "blocked".into(),
                            name: None,
                        },
                        effect: project_scope::Effect::Exclude,
                    },
                ],
                ..Default::default()
            });
        });
        let new = f.request("new", create());
        f.call(&new, |grant| {
            assert_eq!(grant.project_ref(), &new.project_ref);
            assert_eq!(grant.assistant_revision(), f.row.revision);
            assert_eq!(grant.actor_session(), f.actor.session_id());
            assert_eq!(grant.assistant_id(), f.row.id);
            Ok(())
        })
        .unwrap();
        refused(&f, &f.request("blocked", create()), "project_outside_scope");
        refused(
            &f,
            &f.request(&f.row.coordination_project_id, create()),
            "project_outside_scope",
        );
        insert_project(&mut f.directory, &work(), ProjectLifecycle::Archived);
        f.call(&f.request("work", Operation::Restore), |_| Ok(()))
            .unwrap();
        refused(
            &f,
            &f.request("work", Operation::Archive),
            "project_lifecycle_conflict",
        );
        f.store
            .save_project_folders("remove-folder", 1, &[])
            .unwrap();
        let error = f
            .call(&new, |_| -> Result<()> { panic!("unresolved scope") })
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<Fault>().unwrap().0,
            "revision_conflict"
        );
        f.row = f.store.get(&f.row.id).unwrap();
        refused(
            &f,
            &f.request("new", create()),
            "project_scope_folder_unknown",
        );
    }

    #[test]
    fn revocation_and_scope_versions_are_fenced_through_effect() {
        let mut f = Fixture::new();
        let request = f.request("work", Operation::Archive);
        f.call(&request, |_| {
            let concurrent = f.store.connection()?;
            concurrent.busy_timeout(std::time::Duration::ZERO)?;
            let err = concurrent
                .execute(
                    "UPDATE pa_assistants SET body=body WHERE id=?1",
                    [&f.row.id],
                )
                .unwrap_err();
            assert_eq!(
                err.sqlite_error_code(),
                Some(rusqlite::ErrorCode::DatabaseBusy)
            );
            Ok(())
        })
        .unwrap();
        f.edit(|row| row.brief = Some(phase1::BriefState::default()));
        refused(&f, &request, "revision_conflict");
        f.edit(|row| row.grants.tier = Tier::Coordinator);
        refused(
            &f,
            &f.request("work", Operation::Archive),
            "assistant_project_admin_required",
        );
    }

    #[test]
    fn observe_and_agent_provenance_limit_project_admin_effects() {
        let mut f = Fixture::new();
        f.edit(|row| {
            row.scope_rules = Some(phase1::RuleSet {
                revision: 1,
                rules: vec![phase1::Rule {
                    id: "read-only".into(),
                    scope: phase1::Scope::Project {
                        r#ref: row.config.project_ref("work"),
                    },
                    role: phase1::Role::Observe,
                    note: None,
                }],
            });
        });
        refused(
            &f,
            &f.request("work", Operation::Archive),
            "project_outside_scope",
        );
        f.edit(|row| row.scope_rules = None);
        let target = CutexSessionId::new("cutex.member").unwrap();
        f.sessions
            .insert(target.as_str().into(), Arc::new(session_record(&target)));
        f.directory
            .agents
            .insert(target.clone(), member(&target, &work()));
        let detach = f.request(
            "work",
            Operation::DetachMember {
                cutex_session_id: target.clone(),
            },
        );
        f.call(&detach, |_| Ok(())).unwrap();
        let add = f.request(
            "work",
            Operation::AddMember {
                cutex_session_id: target.clone(),
            },
        );
        refused(&f, &add, "project_outside_scope");
        f.directory.current_project_memberships.insert(
            target.clone(),
            CurrentProjectMembership {
                cutex_session_id: target.clone(),
                project_id: None,
                revision: 1,
                updated_at: Rfc3339::new("2026-11-28T00:00:00Z").unwrap(),
            },
        );
        f.call(&add, |_| Ok(())).unwrap();
        f.directory.agents.insert(
            target.clone(),
            member(&target, &ProjectId::new("another").unwrap()),
        );
        refused(&f, &add, "project_outside_scope");
        let own = f.request(
            "work",
            Operation::AddMember {
                cutex_session_id: f.actor.session_id().clone(),
            },
        );
        refused(&f, &own, "assistant_project_admin_protected_target");
    }

    #[test]
    fn helper_restore_accepts_a_soft_archive_and_fences_the_target() {
        use crate::session::model::CutexSessionArchiveState;
        let mut f = Fixture::new();
        let target = CutexSessionId::new("cutex.helper").unwrap();
        let mut record = session_record(&target);
        record.archive_state = CutexSessionArchiveState::Retired;
        record.retired_at = Some("2026-11-28T00:00:00Z".into());
        let revision = record.durable_revision();
        let generation = record.runtime_generation;
        let restore =
            |expected_session_revision, expected_runtime_generation| Operation::RestoreHelper {
                cutex_session_id: target.clone(),
                expected_session_revision,
                expected_runtime_generation,
            };
        f.sessions.insert(target.as_str().into(), Arc::new(record));
        f.directory
            .agents
            .insert(target.clone(), member(&target, &work()));
        let allowed = f.request("work", restore(revision, generation));
        assert!(allowed.operation.is_helper());
        let wire = serde_json::to_value(&allowed).unwrap();
        assert_eq!(wire["operation"]["kind"], "restoreHelper");
        assert_eq!(wire["operation"]["expectedSessionRevision"], revision);
        f.call(&allowed, |_| Ok(())).unwrap();
        refused(
            &f,
            &f.request("work", restore(revision + 1, generation)),
            "stale_session_revision",
        );
        refused(
            &f,
            &f.request("work", restore(revision, generation + 1)),
            "stale_runtime_generation",
        );
        let archive = f.request(
            "work",
            Operation::ArchiveHelper {
                cutex_session_id: target.clone(),
                expected_session_revision: revision,
                expected_runtime_generation: generation,
            },
        );
        refused(&f, &archive, "assistant_project_admin_protected_target");
        let recheck = |f: &Fixture, request: &Request| {
            with_grant_inner(
                &f.store,
                &f.actor,
                &f.directory,
                request,
                true,
                |session| Ok(f.sessions.get(session).cloned()),
                |_, _, _| Ok(()),
            )
        };
        recheck(&f, &archive).unwrap();
        let record = Arc::make_mut(f.sessions.get_mut(target.as_str()).unwrap());
        record.runtime_generation += 1;
        refused(&f, &allowed, "stale_runtime_generation");
        recheck(&f, &allowed).unwrap();
        let record = Arc::make_mut(f.sessions.get_mut(target.as_str()).unwrap());
        record.creation_action = Some("human-agent:personal-assistant-pa-other".into());
        refused(&f, &allowed, "assistant_project_admin_protected_target");
        let error = recheck(&f, &allowed).unwrap_err();
        assert_eq!(
            error.downcast_ref::<Fault>().unwrap().0,
            "assistant_project_admin_protected_target"
        );
    }

    #[test]
    fn helper_create_workspace_comparison_does_not_follow_paths() {
        let root = if cfg!(windows) {
            "D:/project"
        } else {
            "/project"
        };
        assert!(cwd_in_workspace(root, root));
        assert!(cwd_in_workspace(&format!("{root}/helpers"), root));
        assert!(!cwd_in_workspace(&format!("{root}-other"), root));
        assert!(!cwd_in_workspace(&format!("{root}/../outside"), root));
        assert!(!cwd_in_workspace("relative", root));
    }
}

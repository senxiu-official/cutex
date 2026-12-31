//! Durable proposed and owner-approved parameters for a local project creation.

use anyhow::Result;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::path::{Path, PathBuf};

use super::{
    fault, request_digest, require, workspace, Operation, ProjectCreationPolicy,
    ProjectDirectorOptions, ProjectWorkspace, Request,
};

use crate::personal_assistants::{Assistant, Store};
use crate::{
    agent_management::{ManagedAgentSpec, ProjectPresentationInput},
    agent_names::{NameError, NameScope, MAX_FORMAL_NAME_CHARS},
    approvals::{ApprovalDecider, ApprovalKind, ApprovalRecord, ApprovalState},
    role_revision::CutexSessionId,
};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct CreationPlan {
    pub presentation: ProjectPresentationInput,
    pub workspace: WorkspacePlan,
    pub director: Option<ManagedAgentSpec>,
    pub first_task: Option<String>,
}

impl CreationPlan {
    pub(crate) fn propose(
        assistant: &Assistant,
        request: &Request,
        planner: super::ProjectDirectorPlanner,
    ) -> Result<Self> {
        let Operation::CreateProject {
            presentation,
            setup,
        } = &request.operation
        else {
            return Err(fault("invalid_arguments"));
        };
        let project = &request.project_ref.project_id;
        let digest = crate::approvals::request_digest(&serde_json::to_value(&request.project_ref)?);
        let short = &digest[..12];
        let leaf = project
            .chars()
            .take(80)
            .map(|ch| if ch == ':' { '-' } else { ch })
            .collect::<String>();
        let legacy_workspace = ProjectWorkspace::New {
            directory_name: format!("project-{leaf}-{short}"),
        };
        let choice = setup
            .as_ref()
            .map_or(&legacy_workspace, |setup| &setup.workspace);
        let empty = ProjectDirectorOptions::default();
        let options = setup.as_ref().map_or(&empty, |setup| &setup.director);
        let policy = assistant.project_creation.clone().unwrap_or_default();
        let workspace = WorkspacePlan::resolve(&policy, choice)?;
        let director = if setup.as_ref().is_some_and(|setup| setup.no_director == Some(true)) {
            None
        } else {
            let profile = options.profile.as_deref().unwrap_or(&assistant.config.profile);
            let default_name = default_director_name(&presentation.display_name, project);
            let formal_name = available_director_name(
                project,
                options.name.as_deref().unwrap_or(&default_name),
            )?;
            let director = planner(profile, options, &formal_name, &workspace.path())?;
            director.validate()?;
            Some(director)
        };
        Ok(Self {
            presentation: effective_presentation(presentation, project),
            workspace,
            director,
            first_task: setup.as_ref().and_then(|setup| setup.first_task.clone()),
        })
    }
}

pub(crate) fn effective_presentation(
    presentation: &ProjectPresentationInput,
    project: &str,
) -> ProjectPresentationInput {
    let mut presentation = presentation.clone();
    if presentation.display_name.trim().is_empty() {
        presentation.display_name = project.chars().take(80).collect();
    }
    presentation
}

fn default_director_name(display_name: &str, project: &str) -> String {
    let label = display_name.trim();
    let label = if label.is_empty() { project } else { label };
    // An at-sign or a leading cutex. would make the name look like an address.
    let label = label.replace('@', "＠");
    let label: String = label.chars().take(MAX_FORMAL_NAME_CHARS - " Director".len()).collect();
    if label.get(..6).is_some_and(|prefix| prefix.eq_ignore_ascii_case("cutex.")) {
        format!("Director {}", label.trim_end())
    } else {
        format!("{} Director", label.trim_end())
    }
}

fn available_director_name(project: &str, base: &str) -> Result<String> {
    use crate::session::store::{assert_formal_name_available_at, cutex_sessions_path, select_session_rows_at};

    let path = cutex_sessions_path()?;
    let sessions = select_session_rows_at(&path, |record| record.formal_agent_name.is_some())?;
    let scope = NameScope::for_project(Some(project));
    select_director_name(base, |candidate| {
        // The Director is staged outside the roster before it is seated in the project.
        super::super::naming::check_session_name_available(
            &path,
            &NameScope::Unassigned,
            None,
            sessions.iter().map(|(_, record)| record.as_ref()),
            candidate,
        )?;
        assert_formal_name_available_at(&path, &scope, candidate, None)
    })
}

fn select_director_name(base: &str, mut check: impl FnMut(&str) -> Result<()>) -> Result<String> {
    let mut candidate = base.to_owned();
    let mut number = 2usize;
    loop {
        match check(&candidate) {
            Ok(()) => return Ok(candidate),
            Err(error) if error.downcast_ref::<NameError>().is_some_and(|error| {
                matches!(error.code, "assistant_name_collision" | "agent_name_reserved" | "name_is_profile")
            }) => {}
            Err(error) => return Err(error),
        }
        let suffix = format!(" {number}");
        let stem: String = base.chars().take(MAX_FORMAL_NAME_CHARS - suffix.len()).collect();
        candidate = format!("{}{suffix}", stem.trim_end());
        number += 1;
    }
}

#[cfg(test)]
mod director_name_tests {
    use super::*;

    #[test]
    fn uses_display_name_and_falls_back_to_project_id() {
        assert_eq!(default_director_name("  档案  ", "archive"), "档案 Director");
        assert_eq!(default_director_name(" ", "archive"), "archive Director");
        for label in ["Team @ Home", "cutex.demo"] {
            crate::agent_names::validate_new_name(&default_director_name(label, "archive")).unwrap();
        }
    }

    #[test]
    fn uses_the_first_free_suffix_and_preserves_the_name_limit() {
        assert_eq!(select_director_name("Research", |_| Ok(())).unwrap(), "Research");
        let name = select_director_name("Research", |candidate| match candidate {
            "Research" => Err(NameError::new("assistant_name_collision", "active agent").into()),
            "Research 2" => Err(NameError::new("agent_name_reserved", "old agent name").into()),
            "Research 3" => Err(NameError::new("name_is_profile", "profile name").into()),
            _ => Ok(()),
        }).unwrap();
        assert_eq!(name, "Research 4");

        let long = "名".repeat(MAX_FORMAL_NAME_CHARS);
        let name = select_director_name(&long, |candidate| {
            if candidate == long {
                return Err(NameError::new("assistant_name_collision", "active agent").into());
            }
            Ok(())
        }).unwrap();
        assert_eq!(name.chars().count(), MAX_FORMAL_NAME_CHARS);
        assert!(name.ends_with(" 2"));

        let failure = select_director_name("Research", |_| Err(fault("persistence_unavailable"))).unwrap_err();
        assert!(failure.downcast_ref::<NameError>().is_none());
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub(crate) enum WorkspacePlan {
    Existing {
        directory: workspace::DirectoryAnchor,
    },
    New {
        parent: workspace::DirectoryAnchor,
        directory_name: String,
    },
    ManagedRootNew {
        host_home: workspace::DirectoryAnchor,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        existing_root: Option<workspace::DirectoryAnchor>,
        directory_name: String,
    },
}

impl WorkspacePlan {
    pub(crate) fn resolve(
        policy: &ProjectCreationPolicy,
        choice: &ProjectWorkspace,
    ) -> Result<Self> {
        choice.validate()?;
        match choice {
            ProjectWorkspace::Existing { path } => Ok(Self::Existing {
                directory: workspace::DirectoryAnchor::existing(policy, path)?,
            }),
            ProjectWorkspace::New { directory_name } => match &policy.default_project_root {
                Some(parent) => {
                    parent.reopen()?;
                    Ok(Self::New {
                        parent: parent.clone(),
                        directory_name: directory_name.clone(),
                    })
                }
                None => {
                    // The root is the owner-selected host setting. Create only
                    // that parent here so approval bodies keep r320's anchored
                    // "new" format. The project's directory still needs approval.
                    let root = crate::config::project_workspace_root::creation_root()?;
                    crate::config::project_workspace_root::materialize(&root)?;
                    Ok(Self::New {
                        parent: workspace::DirectoryAnchor::capture(root)?,
                        directory_name: directory_name.clone(),
                    })
                }
            },
        }
    }

    pub(crate) fn path(&self) -> PathBuf {
        match self {
            Self::Existing { directory } => PathBuf::from(directory.path()),
            Self::New {
                parent,
                directory_name,
            } => Path::new(parent.path()).join(directory_name),
            Self::ManagedRootNew {
                host_home,
                directory_name,
                ..
            } => Path::new(host_home.path())
                .join("project-workspaces")
                .join(directory_name),
        }
    }

    pub(crate) fn revalidate_choice(&self, policy: &ProjectCreationPolicy) -> Result<()> {
        if let (Self::New { parent, .. }, None) = (self, &policy.default_project_root) {
            let current = crate::config::project_workspace_root::creation_root()
                .map_err(|_| fault("project_workspace_changed"))?;
            require(parent.path() == current, "project_workspace_changed")?;
            parent.reopen()?;
            return Ok(());
        }
        // The previous implicit Cutex-home root needs a fresh proposal.
        if matches!(self, Self::ManagedRootNew { .. }) {
            return Err(fault("project_workspace_changed"));
        }
        let choice = match self {
            Self::Existing { directory } => ProjectWorkspace::Existing {
                path: directory.path().into(),
            },
            Self::New { directory_name, .. } | Self::ManagedRootNew { directory_name, .. } => {
                ProjectWorkspace::New {
                    directory_name: directory_name.clone(),
                }
            }
        };
        let actual = Self::resolve(policy, &choice)?;
        require(self == &actual, "project_workspace_changed")
    }

    pub(crate) fn stage(&self, policy: &ProjectCreationPolicy) -> Result<PreparedWorkspace> {
        self.revalidate_choice(policy)?;
        match self {
            Self::Existing { directory } => Ok(PreparedWorkspace::Existing {
                directory: directory.clone(),
            }),
            Self::New {
                parent,
                directory_name,
            } => Ok(PreparedWorkspace::Staged {
                receipt: workspace::StagedWorkspace::prepare(parent, directory_name)?,
            }),
            // A pending proposal at the old implicit root must be reviewed again.
            Self::ManagedRootNew { .. } => Err(fault("project_workspace_changed")),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub(crate) enum PreparedWorkspace {
    Existing {
        directory: workspace::DirectoryAnchor,
    },
    Staged {
        receipt: workspace::StagedWorkspace,
    },
}

impl PreparedWorkspace {
    pub(crate) fn publish(&self) -> Result<workspace::DirectoryAnchor> {
        match self {
            Self::Existing { directory } => {
                directory.reopen()?;
                Ok(directory.clone())
            }
            Self::Staged { receipt } => receipt.publish(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct OwnerDecision {
    pub approved_plan: Option<CreationPlan>,
    pub decided_by: ApprovalDecider,
    pub decided_at: String,
}

/// Auto-confirm follows the existing grant envelope and Profile approval
/// policy. If the effective launch cannot be authorized by this setting,
/// the same project-creation card is still available to the owner.
pub(crate) fn can_auto_confirm(assistant: &Assistant, spec: Option<&ManagedAgentSpec>) -> Result<bool> {
    use crate::agent_management::envelope::{
        clamp_or_refuse, effective_tool_permissions, requested_from_spec, PermissionEnvelope,
    };

    if !assistant
        .project_creation
        .as_ref()
        .is_some_and(|policy| policy.auto_confirm)
    {
        return Ok(false);
    }
    let Some(session) = assistant.session_id.as_deref() else {
        return Ok(false);
    };
    let Some(caller) = crate::session::store::shared_session_row(session)? else {
        return Ok(false);
    };
    let Some(spec) = spec else { return Ok(true); };
    let Ok(envelope) = PermissionEnvelope::from_record(&caller) else {
        return Ok(false);
    };
    if clamp_or_refuse(&envelope, &requested_from_spec(spec)).is_err() {
        return Ok(false);
    }
    let Some(profile) = spec.profile.as_deref() else {
        return Ok(false);
    };
    let Some(account) = crate::profiles::store::account_by_key(profile)? else {
        return Ok(false);
    };
    if crate::profiles::settings_api::agent_use_requires_approval(&account) {
        return Ok(false);
    }
    let Ok((caller_write, caller_exec)) = effective_tool_permissions(&caller) else {
        return Ok(false);
    };
    let target_claude = account.cli_kind == crate::profiles::model::CliKind::Claude;
    let target_write = !target_claude || account.options.claude.write();
    let target_exec = !target_claude || account.options.claude.exec();
    Ok((!target_write || caller_write) && (!target_exec || caller_exec))
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct OwnerSelection {
    pub expected_proposal_digest: String,
    pub project_name: Option<String>,
    pub workspace: Option<ProjectWorkspace>,
    pub director: Option<ProjectDirectorOptions>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub no_director: Option<bool>,
    #[serde(default, deserialize_with = "first_task_edit")]
    pub first_task: Option<String>,
}

// Omission retains the proposal and its existing audit encoding (null).
// An explicit null or empty string records a removal as the empty string.
fn first_task_edit<'de, D: serde::Deserializer<'de>>(value: D) -> std::result::Result<Option<String>, D::Error> {
    Option::<String>::deserialize(value).map(|task| Some(task.unwrap_or_default()))
}

impl OwnerSelection {
    pub fn validate(&self) -> Result<()> {
        require(
            self.expected_proposal_digest.len() == 64
                && self
                    .expected_proposal_digest
                    .bytes()
                    .all(|ch| ch.is_ascii_hexdigit()),
            "invalid_arguments",
        )?;
        if let Some(workspace) = &self.workspace {
            workspace.validate()?;
        }
        if let Some(director) = &self.director {
            director.validate()?;
        }
        if let Some(task) = self.first_task.as_ref().filter(|task| !task.is_empty()) {
            super::bounded(task, crate::personal_assistants::inbox::MAX_OUTCOME_BYTES)?;
        }
        if self.no_director == Some(true) {
            require(self.director.is_none() && self.first_task.as_deref().is_none_or(str::is_empty), "invalid_arguments")?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Proposal {
    assistant_id: String,
    session_id: CutexSessionId,
    pub request: Request,
    pub proposed_plan: CreationPlan,
    pub approval_id: String,
    pub reserved_at: chrono::DateTime<chrono::Utc>,
    pub decision: Option<OwnerDecision>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    workspace_progress: Option<WorkspaceProgress>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    director_progress: Option<DirectorProgress>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    execution_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    execution_error_at: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct WorkspaceProgress {
    prepared: PreparedWorkspace,
    published: Option<workspace::DirectoryAnchor>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DirectorProgress {
    started_at: crate::role_revision::Rfc3339,
    native_session_id: Option<String>,
    cutex_session_id: Option<CutexSessionId>,
}

impl Proposal {
    pub(crate) fn assistant_id(&self) -> &str {
        &self.assistant_id
    }

    pub(crate) fn verify_published_actor(&self, store: &Store) -> Result<()> {
        let db = store.connection()?;
        self.published_actor_in(&db).map(|_| ())
    }

    pub(crate) fn published_actor_in(&self, db: &Connection) -> Result<Assistant> {
        let row = Store::by_session(db, self.session_id.as_str())?;
        row.require_active()?;
        crate::personal_assistants::lifecycle::ensure_configurable(db, &row.id)?;
        require(
            row.id == self.assistant_id
                && row.config.home_instance_id == self.request.project_ref.instance_id,
            "assistant_required",
        )?;
        let decision = self
            .decision
            .as_ref()
            .ok_or_else(|| fault("project_creation_approval_pending"))?;
        let plan = decision
            .approved_plan
            .as_ref()
            .ok_or_else(|| fault("project_creation_approval_pending"))?;
        require(
            crate::personal_assistants::project_rules::candidate_role(
                db,
                &row,
                &self.request.project_ref,
            )?
            .is_some_and(|role| role != crate::personal_assistants::phase1::Role::Observe),
            "project_outside_scope",
        )?;
        if decision.decided_by.by == "owner-setting" {
            require(
                can_auto_confirm(&row, plan.director.as_ref())?,
                "project_creation_approval_changed",
            )?;
        }
        Ok(row)
    }

    pub(crate) fn prepare_workspace_publication(&self, store: &Store) -> Result<WorkspacePublication> {
        let db = store.connection()?;
        let durable = by_approval(&db, &self.approval_id)?
            .ok_or_else(|| fault("project_creation_approval_changed"))?;
        let assistant = Store::by_session(&db, self.session_id.as_str())?;
        let policy = assistant.project_creation.unwrap_or_default();
        let plan = self.decision.as_ref().and_then(|value| value.approved_plan.as_ref())
            .ok_or_else(|| fault("project_creation_approval_pending"))?;
        let anchor = durable.workspace_progress.as_ref().and_then(|progress| progress.published.as_ref())
            .ok_or_else(|| fault("project_workspace_changed"))?;
        require(Path::new(anchor.path()) == plan.workspace.path(), "project_workspace_changed")?;
        plan.workspace.revalidate_choice(&policy)?;
        let handle = anchor.reopen()?;
        Ok(WorkspacePublication { policy, anchor: anchor.clone(), handle })
    }

    pub(crate) fn with_current_approval<T>(
        &self,
        store: &Store,
        directory: &crate::agent_management::AgentManagementSnapshot,
        director_id: Option<&CutexSessionId>,
        workspace: &WorkspacePublication,
        apply: impl FnOnce(&Assistant, &CreationPlan, &workspace::DirectoryAnchor) -> Result<T>,
    ) -> Result<T> {
        let plan = self
            .decision
            .as_ref()
            .and_then(|value| value.approved_plan.as_ref())
            .ok_or_else(|| fault("project_creation_approval_pending"))?;
        let mut db = store.connection()?;
        // The recovery worker retries this intent. Never wait for a PA
        // transaction while holding host lifecycle authority.
        db.busy_timeout(std::time::Duration::ZERO)?;
        let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let durable = by_approval(&tx, &self.approval_id)?
            .ok_or_else(|| fault("project_creation_approval_changed"))?;
        require(
            durable.decision == self.decision && durable.card_digest()? == self.card_digest()?,
            "project_creation_approval_changed",
        )?;
        require(
            plan.director.is_some() == director_id.is_some() && durable
                .director_progress
                .as_ref()
                .and_then(|progress| progress.cutex_session_id.as_ref())
                == director_id,
            "project_creation_director_changed",
        )?;
        let assistant = Store::by_session(&tx, self.session_id.as_str())?;
        super::authorize_assistant(
            &tx,
            &self.assistant_id,
            &self.session_id,
            directory,
            &self.request,
            &assistant,
            None,
        )?;
        let project =
            crate::agent_management::ProjectId::new(&self.request.project_ref.project_id)?;
        super::authorize_project(directory, &project, &self.request)?;
        let published = durable
            .workspace_progress
            .as_ref()
            .and_then(|progress| progress.published.as_ref())
            .ok_or_else(|| fault("project_workspace_changed"))?;
        require(
            published == &workspace.anchor
                && assistant.project_creation.clone().unwrap_or_default() == workspace.policy,
            "project_workspace_changed",
        )?;
        published.check_current_identity(&workspace.handle)?;
        apply(&assistant, plan, published)
    }

    pub(crate) fn roster_action_id(&self) -> Result<crate::agent_management::AgentActionId> {
        let digest = crate::approvals::request_digest(&json!([
            self.assistant_id,
            self.session_id,
            self.request.action_id
        ]));
        Ok(crate::agent_management::AgentActionId::new(format!(
            "pa-project-create-{digest}"
        ))?)
    }

    pub(crate) fn director_creation_action(&self) -> Result<String> {
        Ok(format!(
            "pa-project-director:{}",
            self.roster_action_id()?.as_str()
        ))
    }

    /// Recheck live authority independently of the revision at proposal time.
    /// The owner decision binds the frozen plan, not unrelated future edits.
    fn current_assistant(&self, store: &Store, expected_revision: Option<u64>) -> Result<Assistant> {
        crate::personal_assistants::host::with_directory(|directory| {
            let db = store.connection()?;
            let row = Store::by_session(&db, self.session_id.as_str())?;
            super::authorize_assistant(
                &db,
                &self.assistant_id,
                &self.session_id,
                directory,
                &self.request,
                &row,
                expected_revision,
            )?;
            let project =
                crate::agent_management::ProjectId::new(&self.request.project_ref.project_id)?;
            super::authorize_project(directory, &project, &self.request)?;
            Ok(row)
        })
    }

    pub(crate) fn plan_owner_decision(
        &self,
        store: &Store,
        selection: &OwnerSelection,
        planner: super::ProjectDirectorPlanner,
    ) -> Result<CreationPlan> {
        let assistant = self.current_assistant(store, Some(self.request.expected_assistant_revision))?;
        let policy = assistant.project_creation.unwrap_or_default();
        self.apply_owner_selection(
            selection,
            |choice, original| match choice {
                Some(choice) => WorkspacePlan::resolve(&policy, choice),
                None => {
                    original.revalidate_choice(&policy)?;
                    Ok(original.clone())
                }
            },
            |choice, original, workspace| {
                let prior_profile = original
                    .profile
                    .as_deref()
                    .ok_or_else(|| fault("profile_unavailable"))?;
                let options = match choice {
                    Some(choice) if choice.profile.is_some() || choice.model.is_some() => {
                        choice.clone()
                    }
                    Some(choice) => super::ProjectDirectorOptions {
                        model: Some(original.model.clone()),
                        reasoning: choice
                            .reasoning
                            .clone()
                            .or_else(|| fixed_effort(&original.reasoning)),
                        profile: None,
                        name: choice.name.clone(),
                    },
                    None => super::ProjectDirectorOptions {
                        model: Some(original.model.clone()),
                        reasoning: fixed_effort(&original.reasoning),
                        profile: None,
                        name: None,
                    },
                };
                let profile = options.profile.as_deref().unwrap_or(prior_profile);
                let name = match options.name.as_deref() {
                    Some(name) if name != original.name => {
                        available_director_name(&self.request.project_ref.project_id, name)?
                    }
                    _ => original.name.clone(),
                };
                let resolved = planner(profile, &options, &name, &workspace.path())?;
                approved_director(original, resolved, choice.is_some())
            },
        )
    }

    pub fn apply_owner_selection(
        &self,
        choice: &OwnerSelection,
        resolve_workspace: impl FnOnce(
            Option<&ProjectWorkspace>,
            &WorkspacePlan,
        ) -> Result<WorkspacePlan>,
        resolve_director: impl FnOnce(
            Option<&ProjectDirectorOptions>,
            &ManagedAgentSpec,
            &WorkspacePlan,
        ) -> Result<ManagedAgentSpec>,
    ) -> Result<CreationPlan> {
        choice.validate()?;
        require(
            choice.expected_proposal_digest == self.card_digest()?,
            "project_creation_approval_changed",
        )?;
        let mut plan = self.proposed_plan.clone();
        if let Some(name) = &choice.project_name {
            plan.presentation.display_name.clone_from(name);
        }
        plan.presentation.validate()?;
        plan.workspace = resolve_workspace(choice.workspace.as_ref(), &plan.workspace)?;
        if let Some(task) = &choice.first_task {
            plan.first_task = (!task.is_empty()).then(|| task.clone());
        }
        if choice.no_director == Some(true) {
            plan.director = None;
            plan.first_task = None;
        } else if let Some(original) = &plan.director {
            let director = resolve_director(choice.director.as_ref(), original, &plan.workspace)?;
            director.validate()?;
            plan.director = Some(director);
        } else {
            require(choice.director.is_none() && plan.first_task.is_none(), "invalid_arguments")?;
        }
        Ok(plan)
    }

    pub fn session_id(&self) -> &CutexSessionId {
        &self.session_id
    }

    pub fn card_digest(&self) -> Result<String> {
        let payload = serde_json::to_value((
            ApprovalKind::PersonalAssistantProjectCreation,
            &self.approval_id,
            &self.assistant_id,
            &self.session_id,
            &self.request,
            &self.proposed_plan,
        ))?;
        Ok(crate::approvals::request_digest(&payload))
    }

    pub fn approval_details(&self) -> Result<serde_json::Value> {
        Ok(json!({
            "assistantId": self.assistant_id,
            "actionId": self.request.action_id,
            "projectRef": self.request.project_ref,
            "workspacePath": self.proposed_plan.workspace.path(),
            "createsDirectory": !matches!(self.proposed_plan.workspace, WorkspacePlan::Existing { .. }),
            "proposal": self.proposed_plan,
        }))
    }

    fn owner_decision(&self, approval: &ApprovalRecord) -> Result<OwnerDecision> {
        require(
            approval.kind == ApprovalKind::PersonalAssistantProjectCreation
                && approval.approval_id == self.approval_id
                && approval.requester_cutex_session_id == self.session_id.as_str()
                && approval.request_sha256 == self.card_digest()?
                && !approval.auto_decision,
            "project_creation_approval_changed",
        )?;
        let decided_by = approval
            .decided_by
            .clone()
            .filter(|actor| actor.by == "owner")
            .ok_or_else(|| fault("owner_required"))?;
        let decided_at = approval
            .decided_at
            .clone()
            .ok_or_else(|| fault("project_creation_approval_changed"))?;
        let approved_plan = match approval.state {
            ApprovalState::Approved | ApprovalState::Consumed => Some(serde_json::from_value(
                approval
                    .details
                    .get("approvedPlan")
                    .cloned()
                    .ok_or_else(|| fault("project_creation_approval_changed"))?,
            )?),
            ApprovalState::Denied => None,
            _ => return Err(fault("project_creation_approval_pending")),
        };
        Ok(OwnerDecision {
            approved_plan,
            decided_by,
            decided_at,
        })
    }
}

pub(crate) struct WorkspacePublication {
    policy: ProjectCreationPolicy,
    anchor: workspace::DirectoryAnchor,
    handle: std::fs::File,
}

pub(super) fn approved_director(
    original: &ManagedAgentSpec,
    mut resolved: ManagedAgentSpec,
    edited_director: bool,
) -> Result<ManagedAgentSpec> {
    // Keep the group reviewed for this workspace, including on older cards.
    // When the owner moves the workspace, use its newly planned default.
    if crate::session::metadata::same_session_cwd(&original.cwd, &resolved.cwd) {
        resolved.groups.clone_from(&original.groups);
    }
    if !edited_director {
        let mut expected = original.clone();
        expected.cwd.clone_from(&resolved.cwd);
        expected.groups.clone_from(&resolved.groups);
        require(expected == resolved, "project_creation_director_changed")?;
    }
    Ok(resolved)
}

fn fixed_effort(reasoning: &str) -> Option<String> {
    (!crate::profiles::reasoning::is_default(reasoning)).then(|| reasoning.to_owned())
}

pub(in crate::personal_assistants) fn install_schema(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS pa_project_creation (
            assistant TEXT NOT NULL,
            session TEXT NOT NULL,
            action TEXT NOT NULL,
            approval TEXT UNIQUE NOT NULL,
            body TEXT NOT NULL,
            PRIMARY KEY (assistant, session, action)
        );
        CREATE INDEX IF NOT EXISTS pa_project_creation_owner_page ON pa_project_creation(assistant,approval);
        CREATE TABLE IF NOT EXISTS pa_project_creation_ready (
            approval TEXT PRIMARY KEY NOT NULL,
            retry_ms INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS pa_project_creation_due ON pa_project_creation_ready(retry_ms,approval);
        CREATE TABLE IF NOT EXISTS pa_project_creation_delivery (
            approval TEXT PRIMARY KEY NOT NULL,
            retry_ms INTEGER NOT NULL,
            attempt INTEGER NOT NULL DEFAULT 0
        );
        CREATE INDEX IF NOT EXISTS pa_project_creation_delivery_due ON pa_project_creation_delivery(retry_ms,approval);",
    )?;
    Ok(())
}

pub(crate) fn by_action(
    conn: &Connection,
    assistant: &str,
    session: &CutexSessionId,
    action: &str,
) -> Result<Option<Proposal>> {
    conn.query_row(
        "SELECT body FROM pa_project_creation WHERE assistant=?1 AND session=?2 AND action=?3",
        params![assistant, session.as_str(), action],
        |row| row.get::<_, String>(0),
    )
    .optional()?
    .map(|raw| serde_json::from_str(&raw).map_err(Into::into))
    .transpose()
}

pub(crate) fn read_action(
    store: &Store,
    assistant: &str,
    session: &CutexSessionId,
    action: &str,
) -> Result<Option<Proposal>> {
    by_action(&store.connection()?, assistant, session, action)
}

impl Proposal {
    pub(crate) fn ensure_exact_request(&self, retry: &Request) -> Result<()> {
        require(
            request_digest(&self.request)? == request_digest(retry)?,
            "action_conflict",
        )
    }

    pub(crate) fn reply(&self, card: Option<&ApprovalRecord>) -> serde_json::Value {
        let state = match (self.decision.as_ref(), card.map(|card| card.state)) {
            (Some(decision), _) if decision.approved_plan.is_some() => "approved",
            (Some(_), _) | (_, Some(ApprovalState::Denied)) => "denied",
            (_, Some(ApprovalState::Approved | ApprovalState::Consumed)) => "approved",
            (_, Some(ApprovalState::Expired)) => "expired",
            _ => "approvalRequired",
        };
        let mut reply = json!({"schema":"cutex.personal-assistant-project-action.v1", "actionId":self.request.action_id,
            "assistantId":self.assistant_id, "projectRef":self.request.project_ref,
            "state":state});
        if self
            .decision
            .as_ref()
            .is_some_and(|decision| decision.decided_by.by == "owner-setting")
        {
            reply["decisionSource"] = json!("ownerSetting");
        } else {
            reply["approvalId"] = json!(self.approval_id);
        }
        if let Some(code) = &self.execution_error {
            reply["execution"] = json!({"state":"blocked","code":code});
        }
        reply
    }
}

pub(crate) fn by_approval(conn: &Connection, approval_id: &str) -> Result<Option<Proposal>> {
    conn.query_row(
        "SELECT body FROM pa_project_creation WHERE approval=?1",
        [approval_id],
        |row| row.get::<_, String>(0),
    )
    .optional()?
    .map(|raw| serde_json::from_str(&raw).map_err(Into::into))
    .transpose()
}

pub(crate) fn find_for_approval(store: &Store, approval_id: &str) -> Result<Proposal> {
    by_approval(&store.connection()?, approval_id)?
        .ok_or_else(|| fault("project_creation_approval_changed"))
}

const CREATION_RETRY_SECONDS: i64 = 30;

pub(crate) struct OwnerBlockedAction {
    pub approval_id: String,
    pub receipt_key: String,
    pub reply: serde_json::Value,
}

pub(crate) fn owner_blocked_page(
    store: &Store, assistant: &str, after: &str, limit: usize,
) -> Result<Vec<OwnerBlockedAction>> {
    let db = store.connection()?;
    let mut query = db.prepare(
        "SELECT creation.body, ready.retry_ms
         FROM pa_project_creation AS creation
         JOIN pa_project_creation_ready AS ready USING (approval)
         WHERE creation.assistant=?1 AND creation.approval>?2
           AND json_extract(creation.body,'$.executionError') IS NOT NULL
         ORDER BY creation.approval LIMIT ?3",
    )?;
    let mut rows = query.query(params![assistant, after, i64::try_from(limit)?])?;
    let mut page = Vec::new();
    while let Some(row) = rows.next()? {
        let proposal: Proposal = serde_json::from_str(&row.get::<_, String>(0)?)?;
        let retry_ms: i64 = row.get(1)?;
        let updated_at = proposal.execution_error_at.or_else(|| {
            // Older pending rows recorded the retry deadline with each block.
            chrono::DateTime::from_timestamp_millis(retry_ms.saturating_sub(CREATION_RETRY_SECONDS * 1_000))
        }).unwrap_or(proposal.reserved_at);
        let mut reply = proposal.reply(None);
        reply["state"] = json!("blocked");
        reply["reason"] = json!(proposal.execution_error);
        reply["updatedAt"] = json!(updated_at);
        page.push(OwnerBlockedAction {
            receipt_key: super::receipt_key_for(assistant, &proposal.session_id, &proposal.request.action_id),
            approval_id: proposal.approval_id,
            reply,
        });
    }
    Ok(page)
}

pub(crate) fn reserve(
    tx: &Transaction<'_>,
    assistant: &str,
    session: &CutexSessionId,
    request: &Request,
    auto_confirm: bool,
    resolve: impl FnOnce() -> Result<CreationPlan>,
) -> Result<Proposal> {
    require(
        matches!(request.operation, Operation::CreateProject { .. }),
        "invalid_arguments",
    )?;
    if let Some(prior) = by_action(tx, assistant, session, &request.action_id)? {
        require(
            request_digest(&prior.request)? == request_digest(request)?,
            "action_conflict",
        )?;
        return Ok(prior);
    }
    let proposed_plan = resolve()?;
    let now = chrono::Utc::now();
    let decision = auto_confirm.then(|| OwnerDecision {
        approved_plan: Some(proposed_plan.clone()),
        decided_by: ApprovalDecider {
            by: "owner-setting".into(),
            connection: None,
            peer: None,
            client: Default::default(),
        },
        decided_at: now.to_rfc3339(),
    });
    let proposal = Proposal {
        assistant_id: assistant.into(),
        session_id: session.clone(),
        request: request.clone(),
        proposed_plan,
        approval_id: format!("apr-{}", uuid::Uuid::new_v4().simple()),
        reserved_at: now,
        decision,
        workspace_progress: None,
        director_progress: None,
        execution_error: None,
        execution_error_at: None,
    };
    tx.execute(
        "INSERT INTO pa_project_creation(assistant,session,action,approval,body) VALUES(?1,?2,?3,?4,?5)",
        params![assistant, session.as_str(), request.action_id, proposal.approval_id, serde_json::to_string(&proposal)?],
    )?;
    if auto_confirm {
        record_decision_audit(tx, &proposal, "system", None)?;
        queue_approved(tx, &proposal)?;
    }
    Ok(proposal)
}

/// Prepare an approved workspace and journal the temporary directory before
/// publishing. The roster can only bind the returned verified directory.
pub(crate) fn materialize_workspace(
    store: &Store,
    approval_id: &str,
) -> Result<workspace::DirectoryAnchor> {
    let initial = find_for_approval(store, approval_id)?;
    let _lock = store.provisioning_lock(&initial.assistant_id)?;
    let proposal = find_for_approval(store, approval_id)?;
    let plan = proposal
        .decision
        .as_ref()
        .and_then(|decision| decision.approved_plan.as_ref())
        .ok_or_else(|| fault("project_creation_approval_pending"))?;
    let assistant = proposal.current_assistant(store, None)?;
    if proposal
        .decision
        .as_ref()
        .is_some_and(|decision| decision.decided_by.by == "owner-setting")
    {
        require(
            can_auto_confirm(&assistant, plan.director.as_ref())?,
            "project_creation_approval_changed",
        )?;
    }
    let policy = assistant.project_creation.unwrap_or_default();
    if matches!(&plan.workspace, WorkspacePlan::ManagedRootNew { .. }) {
        if let Some(published) = proposal.workspace_progress.as_ref().and_then(|progress| progress.published.as_ref()) {
            require(Path::new(published.path()) == plan.workspace.path(), "project_workspace_changed")?;
            published.reopen()?;
            return Ok(published.clone());
        }
    }
    plan.workspace.revalidate_choice(&policy)?;

    let mut progress = match proposal.workspace_progress.clone() {
        Some(progress) => progress,
        None => {
            let value = WorkspaceProgress {
                prepared: plan.workspace.stage(&policy)?,
                published: None,
            };
            set_workspace_progress(store, approval_id, None, &value)?;
            value
        }
    };
    if let Some(published) = &progress.published {
        published.reopen()?;
        return Ok(published.clone());
    }

    let current = proposal.current_assistant(store, None)?;
    if proposal.decision.as_ref().is_some_and(|decision| decision.decided_by.by == "owner-setting") {
        require(
            can_auto_confirm(&current, plan.director.as_ref())?,
            "project_creation_approval_changed",
        )?;
    }
    plan.workspace.revalidate_choice(&current.project_creation.unwrap_or_default())?;
    let published = progress.prepared.publish()?;
    let prior = progress.clone();
    progress.published = Some(published.clone());
    set_workspace_progress(store, approval_id, Some(&prior), &progress)?;
    Ok(published)
}

fn set_workspace_progress(
    store: &Store,
    approval_id: &str,
    previous: Option<&WorkspaceProgress>,
    updated: &WorkspaceProgress,
) -> Result<()> {
    let mut db = store.connection()?;
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let mut proposal =
        by_approval(&tx, approval_id)?.ok_or_else(|| fault("project_creation_approval_changed"))?;
    require(
        proposal.workspace_progress.as_ref() == previous,
        "project_workspace_changed",
    )?;
    proposal.workspace_progress = Some(updated.clone());
    tx.execute(
        "UPDATE pa_project_creation SET body=?2 WHERE approval=?1",
        params![approval_id, serde_json::to_string(&proposal)?],
    )?;
    tx.commit()?;
    Ok(())
}

pub(crate) fn prepare_offline_director(
    store: &Store,
    approval_id: &str,
    preparer: super::ProjectDirectorPreparer,
) -> Result<Option<CutexSessionId>> {
    let initial = find_for_approval(store, approval_id)?;
    let _lock = store.provisioning_lock(&initial.assistant_id)?;
    let proposal = find_for_approval(store, approval_id)?;
    let assistant = proposal.current_assistant(store, None)?;
    let decision = proposal
        .decision
        .as_ref()
        .ok_or_else(|| fault("project_creation_approval_pending"))?;
    let plan = decision
        .approved_plan
        .as_ref()
        .ok_or_else(|| fault("project_creation_approval_pending"))?;
    if decision.decided_by.by == "owner-setting" {
        require(
            can_auto_confirm(&assistant, plan.director.as_ref())?,
            "project_creation_approval_changed",
        )?;
    }
    let Some(spec) = &plan.director else { return Ok(None); };
    let workspace = proposal
        .workspace_progress
        .as_ref()
        .and_then(|value| value.published.as_ref())
        .ok_or_else(|| fault("project_workspace_changed"))?;
    plan.workspace.revalidate_choice(&assistant.project_creation.unwrap_or_default())?;
    let _workspace_guard = workspace.reopen()?;
    let fresh = proposal.director_progress.is_none();
    let mut progress = match proposal.director_progress.clone() {
        Some(progress) => progress,
        None => {
            let value = DirectorProgress {
                started_at: crate::role_revision::Rfc3339::new(
                    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
                )
                .map_err(|error| anyhow::anyhow!("{error}"))?,
                native_session_id: None,
                cutex_session_id: None,
            };
            set_director_progress(store, approval_id, None, &value)?;
            value
        }
    };
    if let Some(session) = &progress.cutex_session_id {
        return Ok(Some(session.clone()));
    }
    let prior = progress.clone();
    let action = proposal.director_creation_action()?;
    let session = preparer(
        super::ProjectDirectorPreparation {
            spec,
            creation_action: &action,
            requester: proposal.session_id(),
            owner_approved_workspace: decision.decided_by.by == "owner",
            started_at: &prior.started_at,
            fresh,
            native_session_id: prior.native_session_id.as_deref(),
        },
        &mut |native| {
            super::bounded(native, 256)?;
            if let Some(existing) = progress.native_session_id.as_deref() {
                return require(existing == native, "project_creation_director_changed");
            }
            let mut captured = progress.clone();
            captured.native_session_id = Some(native.into());
            set_director_progress(store, approval_id, Some(&progress), &captured)?;
            progress = captured;
            Ok(())
        },
    )?;
    require(
        progress.native_session_id.is_some(),
        "project_creation_director_changed",
    )?;
    let mut finished = progress.clone();
    finished.cutex_session_id = Some(session.clone());
    set_director_progress(store, approval_id, Some(&progress), &finished)?;
    Ok(Some(session))
}

fn set_director_progress(
    store: &Store,
    approval_id: &str,
    previous: Option<&DirectorProgress>,
    updated: &DirectorProgress,
) -> Result<()> {
    let mut db = store.connection()?;
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let mut proposal =
        by_approval(&tx, approval_id)?.ok_or_else(|| fault("project_creation_approval_changed"))?;
    require(
        proposal.director_progress.as_ref() == previous,
        "project_creation_director_changed",
    )?;
    proposal.director_progress = Some(updated.clone());
    tx.execute(
        "UPDATE pa_project_creation SET body=?2 WHERE approval=?1",
        params![approval_id, serde_json::to_string(&proposal)?],
    )?;
    tx.commit()?;
    Ok(())
}

pub(crate) fn settle_from_card(
    tx: &Transaction<'_>,
    approval: &ApprovalRecord,
) -> Result<Proposal> {
    let mut proposal = by_approval(tx, &approval.approval_id)?
        .ok_or_else(|| fault("project_creation_approval_changed"))?;
    let decision = proposal.owner_decision(approval)?;
    if let Some(prior) = &proposal.decision {
        require(prior == &decision, "project_creation_approval_changed")?;
        return Ok(proposal);
    }
    proposal.decision = Some(decision);
    tx.execute(
        "UPDATE pa_project_creation SET body=?2 WHERE approval=?1",
        params![approval.approval_id, serde_json::to_string(&proposal)?],
    )?;
    record_decision_audit(tx, &proposal, "owner", Some(&approval.approval_id))?;
    queue_approved(tx, &proposal)?;
    Ok(proposal)
}

fn queue_approved(tx: &Transaction<'_>, proposal: &Proposal) -> Result<()> {
    if proposal
        .decision
        .as_ref()
        .is_some_and(|decision| decision.approved_plan.is_some())
    {
        tx.execute(
            "INSERT INTO pa_project_creation_ready(approval,retry_ms) VALUES(?1,?2)",
            params![proposal.approval_id, chrono::Utc::now().timestamp_millis()],
        )?;
    }
    Ok(())
}

pub(crate) fn advance_approved_creation(
    store: &Store,
    preparer: super::ProjectDirectorPreparer,
) -> Result<()> {
    let now = chrono::Utc::now();
    let mut db = store.connection()?;
    let approval_id = db.query_row(
        "SELECT approval FROM pa_project_creation_ready WHERE retry_ms<=?1 ORDER BY retry_ms,approval LIMIT 1",
        [now.timestamp_millis()], |row| row.get::<_,String>(0),
    ).optional()?;
    let Some(approval_id) = approval_id else {
        return Ok(());
    };
    let proposal = find_for_approval(store, &approval_id)?;
    let provider = crate::agent_management::AgentManagementProvider::open_default()?;
    let process = || -> Result<()> {
        if provider.approved_project_receipt(&proposal)?.is_some() {
            return Ok(());
        }
        materialize_workspace(store, &approval_id)?;
        let director = prepare_offline_director(store, &approval_id, preparer)?;
        provider.publish_approved_project(store, &proposal, director.as_ref())?;
        Ok(())
    };
    let result = process();
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let changed = match result {
        Ok(()) => {
            tx.execute("INSERT OR IGNORE INTO pa_project_creation_delivery(approval,retry_ms) VALUES(?1,?2)",
                params![approval_id, chrono::Utc::now().timestamp_millis()])?;
            tx.execute(
                "DELETE FROM pa_project_creation_ready WHERE approval=?1",
                [&approval_id],
            )?;
            true
        }
        Err(error) => {
            let (_, code) = crate::personal_assistants::error_status(&error);
            let mut current = by_approval(&tx, &approval_id)?
                .ok_or_else(|| fault("project_creation_approval_changed"))?;
            let changed = current.execution_error.as_deref() != Some(code) || current.execution_error_at.is_none();
            if changed {
                eprintln!("Personal Assistant project creation {approval_id} deferred: {error:#}");
                current.execution_error = Some(code.into());
                current.execution_error_at = Some(chrono::Utc::now());
                tx.execute(
                    "UPDATE pa_project_creation SET body=?2 WHERE approval=?1",
                    params![approval_id, serde_json::to_string(&current)?],
                )?;
            }
            tx.execute(
                "UPDATE pa_project_creation_ready SET retry_ms=?2 WHERE approval=?1",
                params![
                    approval_id,
                    (chrono::Utc::now() + chrono::Duration::seconds(CREATION_RETRY_SECONDS)).timestamp_millis()
                ],
            )?;
            changed
        }
    };
    tx.commit()?;
    if changed && store.publish_events() {
        crate::management::v2::documents::publish_host_event(
            crate::personal_assistants::CHANGED_EVENT,
            json!({"assistantId":proposal.assistant_id,"actionId":proposal.request.action_id,
                "areas":["projectActions","audit","agenda"]}),
        );
    }
    Ok(())
}

enum DispatchOutcome {
    Queued(Option<String>),
    Blocked { code: String, retry_start: bool },
}

fn dispatch_first_task(
    store: &Store,
    proposal: &Proposal,
    outbox: &crate::agent_management::CreationOutbox,
    attempt: u64,
    start: impl FnOnce(
        crate::personal_assistants::director_runtime::Authorization,
    ) -> Result<serde_json::Value>,
    observe: impl FnOnce(&CutexSessionId) -> Result<Option<crate::personal_assistants::runtime_policy::RuntimeObservation>>,
) -> Result<DispatchOutcome> {
    use crate::personal_assistants::director_runtime::Authorization;

    let task_action = format!("{}:first-task", outbox.action_id.as_str());
    let saved: Option<String> = store
        .connection()?
        .query_row(
            "SELECT reply FROM pa_actions WHERE actor=?1 AND action=?2",
            params![proposal.session_id().as_str(), task_action],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(saved) = saved {
        let task: crate::personal_assistants::DirectorRequest = serde_json::from_str(&saved)?;
        require(
            task.assistant_id == proposal.assistant_id
                && task.project_id == outbox.project_id.as_str()
                && task.director.session_id.as_deref() == Some(outbox.director_session.as_str())
                && task.director.epoch == outbox.director_epoch
                && Some(&task.outcome) == outbox.first_task.as_ref(),
            "project_creation_approval_changed",
        )?;
        return Ok(DispatchOutcome::Queued(Some(task.id)));
    }
    let authority = Authorization::from_project_creation(proposal, outbox.clone(), attempt)?;
    let workspace = proposal
        .workspace_progress
        .as_ref()
        .and_then(|progress| progress.published.as_ref())
        .ok_or_else(|| fault("project_workspace_changed"))?;
    let _workspace_guard = workspace.reopen()?;
    let result = start(authority)?;
    let status = result
        .pointer("/outcome/status")
        .and_then(serde_json::Value::as_str);
    let code = result
        .pointer("/outcome/code")
        .or_else(|| result.pointer("/outcome/failure/code"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("director_runtime_unavailable");
    if !matches!(status, Some("complete" | "owner_action_required")) {
        return Ok(DispatchOutcome::Blocked {
            code: code.into(),
            retry_start: false,
        });
    }
    // The observer may be in Management after restart. Read it before taking
    // the project authority lock, then match the exact binding under that lock.
    let observation = observe(&outbox.director_session)?;
    crate::personal_assistants::host::with_directory(|snapshot| {
        let authority = Authorization::from_project_creation(proposal, outbox.clone(), attempt)?;
        authority.check(snapshot)?;
        let _workspace_guard = workspace.reopen()?;
        let current = crate::session::store::shared_session_row(outbox.director_session.as_str())?;
        let ready = observation.as_ref().zip(current.as_deref()).is_some_and(|(observed, row)| {
            observed.connected && observed.cutex_session_id == outbox.director_session.as_str()
                && row.runtime_generation == observed.runtime_generation
                && row.app_server_thread_id() == Some(observed.thread_id.as_str())
                && row.current_runtime_agent_id.is_some()
        });
        if !ready {
            let complete = status == Some("complete");
            return Ok(DispatchOutcome::Blocked {
                code: if complete { "director_runtime_not_ready" } else { code }.into(),
                retry_start: complete,
            });
        }
        let request = outbox
            .first_task
            .as_deref()
            .map(|task| store.queue_created_project_task(proposal, outbox, &task_action, task))
            .transpose()?;
        Ok(DispatchOutcome::Queued(request.map(|request| request.id)))
    })
}

pub(crate) fn advance_project_creation_delivery(
    store: &Store,
    start: impl FnOnce(
        crate::personal_assistants::director_runtime::Authorization,
    ) -> Result<serde_json::Value>,
    observe: impl FnOnce(&CutexSessionId) -> Result<Option<crate::personal_assistants::runtime_policy::RuntimeObservation>>,
) -> Result<()> {
    let db = store.connection()?;
    let due = db.query_row(
        "SELECT approval,attempt FROM pa_project_creation_delivery WHERE retry_ms<=?1 ORDER BY retry_ms,approval LIMIT 1",
        [chrono::Utc::now().timestamp_millis()], |row| Ok((row.get::<_,String>(0)?,row.get::<_,i64>(1)?)),
    ).optional()?;
    let Some((approval, attempt)) = due else {
        return Ok(());
    };
    let proposal = find_for_approval(store, &approval)?;
    let provider = crate::agent_management::AgentManagementProvider::open_default()?;
    let Some(outbox) = provider.project_creation_outbox(&proposal.roster_action_id()?)? else {
        db.execute(
            "DELETE FROM pa_project_creation_delivery WHERE approval=?1",
            [&approval],
        )?;
        return Ok(());
    };
    let outcome = match dispatch_first_task(
        store,
        &proposal,
        &outbox,
        u64::try_from(attempt)?,
        start,
        observe,
    ) {
        Ok(outcome) => outcome,
        Err(error) => {
            let (_, code) = crate::personal_assistants::error_status(&error);
            DispatchOutcome::Blocked {
                code: code.into(),
                retry_start: false,
            }
        }
    };
    match outcome {
        DispatchOutcome::Queued(id) => {
            provider.update_project_creation_delivery(&proposal, &outbox, None, id.as_deref())?;
            db.execute(
                "DELETE FROM pa_project_creation_delivery WHERE approval=?1",
                [&approval],
            )?;
        }
        DispatchOutcome::Blocked { code, retry_start } => {
            provider.update_project_creation_delivery(&proposal, &outbox, Some(&code), None)?;
            db.execute("UPDATE pa_project_creation_delivery SET retry_ms=?2,attempt=?3 WHERE approval=?1 AND attempt=?4",
                params![approval, (chrono::Utc::now()+chrono::Duration::seconds(15)).timestamp_millis(),
                    attempt.saturating_add(i64::from(retry_start)),attempt])?;
        }
    }
    Ok(())
}

fn record_decision_audit(
    tx: &Transaction<'_>,
    proposal: &Proposal,
    actor: &str,
    approval_id: Option<&str>,
) -> Result<()> {
    let audit = json!({"approvalId":approval_id,"projectRef":proposal.request.project_ref,
        "proposal":proposal.proposed_plan,"decision":proposal.decision});
    let owner_action = tx.query_row(
        "INSERT INTO pa_audit(assistant,actor,action,verb,at,detail)
         VALUES(?1,?2,?3,'projectCreationDecision',?4,?5) RETURNING owner_action",
        params![
            proposal.assistant_id,
            actor,
            proposal.request.action_id,
            crate::management::instance::now_utc(),
            serde_json::to_string(&audit)?
        ],
        |row| row.get(0),
    )?;
    crate::personal_assistants::store::trim_history(tx, &proposal.assistant_id, owner_action)?;
    Ok(())
}

/// Copy the decision into the assistant journal before acknowledging its
/// delivery. A crash after the local commit can safely repeat this copy.
pub(crate) fn reconcile_decisions(
    store: &Store,
    approvals: &crate::approvals::ApprovalStore,
) -> Result<()> {
    for (outbox_id, card) in approvals.claim_pa_project_creation_decisions()? {
        let copied = (|| -> Result<Proposal> {
            let mut db = store.connection()?;
            let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let proposal = settle_from_card(&tx, &card)?;
            tx.commit()?;
            Ok(proposal)
        })();
        approvals.finish_pa_project_creation_decision(outbox_id, copied.is_ok())?;
        match copied {
            Ok(proposal) if store.publish_events() => {
                crate::management::v2::documents::publish_host_event(
                    crate::personal_assistants::CHANGED_EVENT,
                    json!({"assistantId":proposal.assistant_id,"actionId":proposal.request.action_id,
                        "areas":["projectActions","audit"]}),
                );
            }
            Ok(_) => {}
            Err(error) => eprintln!(
                "Personal Assistant project approval {} deferred: {error:#}",
                card.approval_id
            ),
        }
    }
    Ok(())
}

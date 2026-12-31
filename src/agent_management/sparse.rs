//! Sparse `agent_create` / `member_replace` arguments (agent-create usability
//! P2, docs/research/agent-create-usability-20261011.md §4 in cutex-desktop).
//!
//! An agent names the new agent (and optionally its first task); everything
//! else defaults from the caller and the project. A task is delivered as a
//! delegation from the caller (`task_mode` [`TaskMode::Delegation`], the
//! default since `agent-create-task-delegation`): the agent starts idle
//! (bootstrap only) and the Agent Bus then delegates the task to it, so its
//! result returns to the caller like any `agent_delegate` result
//! ([`delegated_task`]). `task_mode: "message"` keeps the plain start
//! message. Defaults:
//! - profile: the caller's profile; model: that profile's new-session default;
//!   reasoning: `default` (the profile's effort, resolved at create);
//! - sandbox / approval policy: the caller's own envelope (Claude profiles:
//!   full access / never, the only Claude launch shape);
//! - runtime backend from the profile, permission alias from the sandbox;
//! - cwd: the project's `workspace_root`, else the caller's cwd;
//! - groups: the caller's Agent Bus groups.
//!
//! The Agent Bus resolves a sparse request into the full [`AgentManagementRequest`]
//! before the launch policy (`agent_launch_policy_refusal`) and the provider,
//! which therefore stay unchanged. The resolution is stored per action
//! ([`SparseRequestRecord`]) and bound to the digest of the sparse request as
//! given, so an exact retry replays the same full request even after a
//! default changed; the reply's `request_sha256` is the sparse digest.

use serde::{Deserialize, Serialize};

use super::envelope::{ApprovalStrictness, PermissionEnvelope, SandboxLevel};
use super::{
    AgentActionId, AgentManagementError, AgentManagementRequest, AgentManagementSchema,
    AgentOperation, AgentReplacePolicy, AgentStartMode, ManagedAgentSpec, ProjectId,
};
use crate::role_revision::{CutexSessionId, Rfc3339, Sha256};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum SparseSchema {
    #[serde(rename = "cutex/agent-management-sparse/v1")]
    V1,
}

pub const SPARSE_SCHEMA: &str = "cutex/agent-management-sparse/v1";

/// The agent a sparse create / replace asks for; every field but `name` is
/// optional and defaults as described in the module docs.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SparseAgentSpec {
    /// Project-memory prompt injection and idle reminders at the next launch (default true).
    #[serde(default = "crate::session::model::default_memory_injection", rename = "memoryInjection", alias = "memory_injection", skip_serializing_if = "crate::session::model::is_memory_injection_default")]
    pub memory_injection: bool,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "super::member_scope::deserialize_update")]
    pub scope: Option<Option<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_policy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// Retired (`im-exposure-retired`): still accepted from older callers
    /// and kept in the request digest for exact replays, but ignored; every
    /// managed agent is listed for the owner.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub expose_to_im: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pin: bool,
    /// r265 (additive): a runtime variant of the profile (e.g. `dsh` on a
    /// DeepSeek API-key profile). Default: the profile's default variant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
    /// r274.1 (additive): accept a model the profile's model list does not
    /// show (`profiles::model_check`). Absent from the wire when false.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub allow_unlisted: bool,
}

impl Default for SparseAgentSpec {
    fn default() -> Self {
        Self {
            memory_injection: true,
            name: String::new(), scope: None, profile: None, model: None, reasoning: None,
            sandbox: None, approval_policy: None, cwd: None,
            expose_to_im: false, pin: false, variant: None, allow_unlisted: false,
        }
    }
}

/// How a sparse create / replace hands over its `task`.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskMode {
    /// A delegation from the caller to the new agent (its result returns to
    /// the caller). The default; absent from the wire (and the digest).
    #[default]
    Delegation,
    /// The plain start message ("first message") of before
    /// `agent-create-task-delegation`: no tracked result.
    Message,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
pub enum SparseOperation {
    Create {
        agent: SparseAgentSpec,
        /// Present: the brief (delegated, or the first message with
        /// `task_mode: message`); absent: the agent starts idle.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        task: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        title: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        task_mode: Option<TaskMode>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bootstrap_intent: Option<AgentActionId>,
    },
    Replace {
        predecessor_cutex_session_id: CutexSessionId,
        policy: AgentReplacePolicy,
        successor: SparseAgentSpec,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        task: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        task_mode: Option<TaskMode>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bootstrap_intent: Option<AgentActionId>,
    },
}

impl SparseOperation {
    pub fn agent(&self) -> &SparseAgentSpec {
        match self {
            Self::Create { agent, .. } => agent,
            Self::Replace { successor, .. } => successor,
        }
    }

    pub(crate) fn delegation_title(&self) -> Option<&str> {
        match self {
            Self::Create { title, .. } => title.as_deref(),
            Self::Replace { .. } => None,
        }
    }

    fn bootstrap_intent(&self) -> Option<&AgentActionId> {
        match self {
            Self::Create {
                bootstrap_intent, ..
            }
            | Self::Replace {
                bootstrap_intent, ..
            } => bootstrap_intent.as_ref(),
        }
    }

    fn task(&self) -> (&Option<String>, TaskMode) {
        match self {
            Self::Create { task, task_mode, .. } | Self::Replace { task, task_mode, .. } => {
                (task, task_mode.unwrap_or_default())
            }
        }
    }
}

/// The task to delegate from the caller to the agent a sparse request
/// creates (`agent-create-task-delegation`): a non-empty task in
/// [`TaskMode::Delegation`] whose resolved request starts the agent without
/// a start message. `None` for `task_mode: message`, for a Human-reviewed
/// intent (its reviewed start message is kept) and for a resolution stored
/// before this release (an exact retry replays its start message).
pub fn delegated_task<'a>(
    sparse: &'a SparseAgentManagementRequest,
    resolved: &AgentManagementRequest,
) -> Option<&'a str> {
    let (task, mode) = sparse.operation.task();
    let task = task.as_deref().filter(|task| !task.trim().is_empty())?;
    let bootstrap_only = match &resolved.operation {
        AgentOperation::Create { start_mode, .. } | AgentOperation::Replace { start_mode, .. } => {
            *start_mode == AgentStartMode::BootstrapOnly
        }
        _ => false,
    };
    (mode == TaskMode::Delegation && sparse.operation.bootstrap_intent().is_none() && bootstrap_only)
        .then_some(task)
}

/// Wire request of the sparse Agent Management contract. The digest of its
/// canonical serialization is the request digest the caller sees.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct SparseAgentManagementRequest {
    pub schema: SparseSchema,
    pub action_id: AgentActionId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<ProjectId>,
    #[serde(flatten)]
    pub operation: SparseOperation,
}

#[derive(Deserialize)]
struct SparseWire {
    schema: SparseSchema,
    action_id: AgentActionId,
    #[serde(default)]
    project_id: Option<ProjectId>,
    #[serde(flatten)]
    operation: SparseOperation,
}

impl<'de> Deserialize<'de> for SparseAgentManagementRequest {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = serde_json::Value::deserialize(deserializer)?;
        let object = value
            .as_object()
            .ok_or_else(|| serde::de::Error::custom("sparse request must be an object"))?;
        let fields: &[&str] = match object.get("operation").and_then(serde_json::Value::as_str) {
            Some("create") => &["agent", "task", "title", "task_mode", "bootstrap_intent"],
            Some("replace") => &[
                "predecessor_cutex_session_id",
                "policy",
                "successor",
                "task",
                "task_mode",
                "bootstrap_intent",
            ],
            _ => return Err(serde::de::Error::custom("unknown sparse operation")),
        };
        if let Some(field) = object.keys().find(|field| {
            !matches!(
                field.as_str(),
                "schema" | "action_id" | "project_id" | "operation"
            ) && !fields.contains(&field.as_str())
        }) {
            return Err(serde::de::Error::custom(format!(
                "unknown sparse request field `{field}`"
            )));
        }
        let wire: SparseWire = serde_json::from_value(value).map_err(serde::de::Error::custom)?;
        Ok(Self {
            schema: wire.schema,
            action_id: wire.action_id,
            project_id: wire.project_id,
            operation: wire.operation,
        })
    }
}

impl SparseAgentManagementRequest {
    pub fn digest(&self) -> Result<Sha256, AgentManagementError> {
        super::store::request_sha256(self)
    }
}

/// Whether a request body is a sparse request (by its `schema`).
pub fn is_sparse_body(body: &[u8]) -> bool {
    serde_json::from_slice::<serde_json::Value>(body)
        .ok()
        .is_some_and(|value| value["schema"] == SPARSE_SCHEMA)
}

/// The full request a sparse action resolved to, bound to the sparse digest
/// and the caller. Stored in the Agent Management store
/// (`sparse_requests`) before the provider sees the full request.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SparseRequestRecord {
    pub sparse_sha256: Sha256,
    pub caller_cutex_session: CutexSessionId,
    pub request: AgentManagementRequest,
    pub recorded_at: Rfc3339,
}

/// A model-facing refusal (no write): stable code plus an actionable detail.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SparseRefusal {
    pub code: &'static str,
    pub detail: String,
}

fn refuse(code: &'static str, detail: impl Into<String>) -> SparseRefusal {
    SparseRefusal {
        code,
        detail: detail.into(),
    }
}

/// What a sparse request defaults from: the caller and its project.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct CallerDefaults {
    pub profile: Option<String>,
    pub cwd: String,
    pub groups: Vec<String>,
    /// The caller's envelope (`None`: no explicit permissions, so a child
    /// without explicit sandbox / approval cannot be derived).
    pub sandbox: Option<SandboxLevel>,
    pub approval: Option<ApprovalStrictness>,
    pub envelope_error: Option<String>,
    pub workspace_root: Option<String>,
}

/// One profile as a sparse request needs it.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ProfileFacts {
    /// Canonical profile name (requests may name a profile by id).
    pub name: String,
    pub claude: bool,
    /// r265: the resolved variant runs on DSH (runtime backend `dsh`).
    pub dsh: bool,
    /// r266: the resolved variant runs on Kimi Code (runtime backend `kimi`).
    pub kimi: bool,
    /// DSH / Kimi: the variant's default effort (off / low / high / max), if any.
    pub default_reasoning: Option<String>,
    pub default_model: Option<String>,
    /// Codex profiles on the native list: that list, or why it is unreadable
    /// (None: not checked here; see `profiles::model_check`).
    pub models: Option<Result<crate::profiles::model_check::ModelList, String>>,
}

fn given(value: &Option<String>) -> Option<&str> {
    value.as_deref().map(str::trim).filter(|value| !value.is_empty())
}

const SANDBOXES: &str = "read-only, workspace-write, danger-full-access";
const APPROVALS: &str = "untrusted, on-request, never";

/// Resolve one sparse agent into the full spec. Pure: every fact comes from
/// `caller` and `profile`.
pub fn resolve_spec(
    agent: &SparseAgentSpec,
    caller: &CallerDefaults,
    profile: impl FnOnce(&str) -> Result<ProfileFacts, SparseRefusal>,
) -> Result<ManagedAgentSpec, SparseRefusal> {
    let requested_profile = given(&agent.profile)
        .or(caller.profile.as_deref())
        .ok_or_else(|| {
            refuse(
                "profile_required",
                "You have no account to inherit. Set `profile` to a provider account available to you. Use agent_list to see the accounts of your project's agents.",
            )
        })?;
    let facts = profile(requested_profile)?;
    let explicit_model = given(&agent.model).filter(|model| *model != "default");
    let mut model = match explicit_model {
        Some(model) => model.to_string(),
        None => facts.default_model.clone().ok_or_else(|| {
            refuse(
                "model_required",
                format!(
                    "Account '{}' has no default model. Pass model.",
                    facts.name
                ),
            )
        })?,
    };
    let reasoning = if facts.kimi {
        // Kimi efforts are off / low / medium / high / max; "default" is the model's.
        match given(&agent.reasoning).filter(|effort| *effort != crate::profiles::reasoning::DEFAULT) {
            Some(effort) if crate::profiles::kimi::EFFORTS.contains(&effort) => effort.to_string(),
            Some(effort) => {
                return Err(refuse(
                    "invalid_reasoning",
                    format!("Kimi reasoning '{effort}' is not one of: {}. Omit it for the model's default.", crate::profiles::kimi::EFFORTS.join(", ")),
                ))
            }
            None => facts.default_reasoning.clone().unwrap_or_default(),
        }
    } else if facts.dsh {
        // DSH efforts are off / low / high / max; "default" is the variant's.
        match given(&agent.reasoning).filter(|effort| *effort != crate::profiles::reasoning::DEFAULT) {
            Some(effort) if crate::profiles::dsh::EFFORTS.contains(&effort) => effort.to_string(),
            Some(effort) => {
                return Err(refuse(
                    "invalid_reasoning",
                    format!("DSH reasoning '{effort}' is not one of: {}. Omit it for the account's default.", crate::profiles::dsh::EFFORTS.join(", ")),
                ))
            }
            None => facts.default_reasoning.clone().unwrap_or_default(),
        }
    } else {
        given(&agent.reasoning)
            .unwrap_or(crate::profiles::reasoning::DEFAULT)
            .to_string()
    };
    if facts.kimi {
        crate::profiles::kimi::validate_model(&model).map_err(|error| refuse("invalid_model", error.to_string()))?;
    }
    if facts.dsh {
        crate::profiles::dsh::validate_catalog_model(&model).map_err(|error| refuse("invalid_model", error.to_string()))?;
    }
    if let Some(list) = facts.models.clone() {
        use crate::profiles::model_check;
        // A unique short form of a listed model (e.g. "astra" for
        // gpt-6-astra) is used and reported; several matches are refused.
        if let (Ok(models), Some(requested), false) = (&list, explicit_model, agent.allow_unlisted) {
            if !models.contains(requested) {
                match model_check::alias(models, requested) {
                    model_check::Alias::One(resolved) => {
                        model_check::note_resolved(requested, &resolved);
                        model = resolved;
                    }
                    model_check::Alias::Many(candidates) => {
                        return Err(refuse("invalid_model", model_check::ambiguous(&facts.name, requested, &candidates)));
                    }
                    model_check::Alias::None => {}
                }
            }
        }
        model_check::decide(&facts.name, &model, &model_check::check_with(list, &model), agent.allow_unlisted)
            .map_err(|error| refuse("invalid_model", error))?;
    }
    let sandbox = match given(&agent.sandbox) {
        Some(value) => SandboxLevel::parse(value).ok_or_else(|| {
            refuse(
                "invalid_sandbox_mode",
                format!("sandbox '{value}' is not one of: {SANDBOXES}. Omit it to inherit yours."),
            )
        })?,
        None if facts.claude => SandboxLevel::FullAccess,
        None => caller.sandbox.ok_or_else(|| {
            refuse(
                "creator_permissions_unknown",
                caller
                    .envelope_error
                    .clone()
                    .unwrap_or_else(|| "your own sandbox is unknown; pass sandbox".into()),
            )
        })?,
    };
    let approval = match given(&agent.approval_policy) {
        Some(value) => ApprovalStrictness::parse(value).ok_or_else(|| {
            refuse(
                "invalid_approval_policy",
                format!(
                    "approval_policy '{value}' is not one of: {APPROVALS}. Omit it to inherit yours."
                ),
            )
        })?,
        None if facts.claude => ApprovalStrictness::Never,
        None => caller.approval.ok_or_else(|| {
            refuse(
                "creator_permissions_unknown",
                caller
                    .envelope_error
                    .clone()
                    .unwrap_or_else(|| "your own approval policy is unknown; pass approval_policy".into()),
            )
        })?,
    };
    let cwd = given(&agent.cwd)
        .map(str::to_string)
        .or_else(|| caller.workspace_root.clone())
        .unwrap_or_else(|| caller.cwd.clone());
    let cwd = crate::session::metadata::normalize_session_cwd(&cwd);
    let mut groups = crate::agent_bus::identity::normalize_agent_groups(caller.groups.clone());
    if groups.is_empty() {
        let hash = crate::agent_bus::identity::fnv1a_hex(&cwd);
        groups.push(format!("project:{}", &hash[..8.min(hash.len())]));
    }
    Ok(ManagedAgentSpec {
        memory_injection: agent.memory_injection,
        name: agent.name.clone(),
        cwd,
        profile: Some(facts.name),
        runtime_backend: if facts.claude {
            "claude_subscription"
        } else if facts.dsh {
            "dsh"
        } else if facts.kimi {
            "kimi"
        } else {
            "host"
        }
        .into(),
        model,
        reasoning,
        permissions: sandbox.as_str().into(),
        approval_policy: approval.as_str().into(),
        sandbox_mode: sandbox.as_str().into(),
        groups,
        expose_to_im: agent.expose_to_im,
        pin: agent.pin,
    })
}

fn start(task: &Option<String>) -> (AgentStartMode, Option<String>) {
    match task.as_deref().filter(|task| !task.trim().is_empty()) {
        Some(task) => (AgentStartMode::CustomMessage, Some(task.to_string())),
        None => (AgentStartMode::BootstrapOnly, None),
    }
}

/// The start of a freshly resolved request: a delegated task is no start
/// message (the agent starts idle; [`delegated_task`] delegates it).
/// A Human-reviewed intent keeps its reviewed start message.
fn start_for(
    task: &Option<String>,
    mode: Option<TaskMode>,
    reviewed: bool,
) -> (AgentStartMode, Option<String>) {
    match mode.unwrap_or_default() {
        TaskMode::Delegation if !reviewed => (AgentStartMode::BootstrapOnly, None),
        _ => start(task),
    }
}

/// Resolve a whole sparse request (pure; see [`resolve_spec`]).
pub fn resolve_request(
    sparse: &SparseAgentManagementRequest,
    caller: &CallerDefaults,
    profile: impl FnOnce(&str) -> Result<ProfileFacts, SparseRefusal>,
) -> Result<AgentManagementRequest, SparseRefusal> {
    let spec = resolve_spec(sparse.operation.agent(), caller, profile)?;
    let operation = match &sparse.operation {
        SparseOperation::Create {
            task,
            task_mode,
            bootstrap_intent,
            ..
        } => {
            let (start_mode, frozen_message) =
                start_for(task, *task_mode, bootstrap_intent.is_some());
            AgentOperation::Create {
                spec,
                bootstrap_intent: bootstrap_intent.clone(),
                start_mode,
                frozen_message,
            }
        }
        SparseOperation::Replace {
            predecessor_cutex_session_id,
            policy,
            task,
            task_mode,
            bootstrap_intent,
            ..
        } => {
            let (start_mode, frozen_message) =
                start_for(task, *task_mode, bootstrap_intent.is_some());
            AgentOperation::Replace {
                bootstrap_intent: bootstrap_intent.clone(),
                predecessor_cutex_session_id: predecessor_cutex_session_id.clone(),
                policy: *policy,
                successor: spec,
                start_mode,
                frozen_message,
            }
        }
    };
    Ok(AgentManagementRequest {
        schema: AgentManagementSchema::V1,
        action_id: sparse.action_id.clone(),
        project_id: sparse.project_id.clone(),
        operation,
    })
}

/// The reviewed request a sparse call referencing a Human-reviewed intent
/// stands for: the operation, project, Replace predecessor / policy, every
/// field the call gives and its task must match the review; omitted fields
/// take the reviewed values. Any difference is `bootstrap_intent_conflict`
/// (no write). Pure apart from canonicalizing a given profile name.
fn reviewed_request(
    sparse: &SparseAgentManagementRequest,
    reviewed: &AgentManagementRequest,
    profile: impl FnOnce(&str) -> Result<ProfileFacts, SparseRefusal>,
) -> Result<AgentManagementRequest, SparseRefusal> {
    let conflict = |what: &str| {
        refuse(
            "bootstrap_intent_conflict",
            format!(
                "the Human-reviewed intent '{}' has another {what}; omit it or pass the reviewed value. Nothing was created.",
                sparse.action_id.as_str()
            ),
        )
    };
    if sparse
        .project_id
        .as_ref()
        .is_some_and(|project| reviewed.project_id.as_ref() != Some(project))
    {
        return Err(conflict("project_id"));
    }
    let (spec, start_mode, frozen_message, task) = match (&sparse.operation, &reviewed.operation) {
        (
            SparseOperation::Create { task, .. },
            AgentOperation::Create {
                spec,
                start_mode,
                frozen_message,
                ..
            },
        ) => (spec, start_mode, frozen_message, task),
        (
            SparseOperation::Replace {
                predecessor_cutex_session_id,
                policy,
                task,
                ..
            },
            AgentOperation::Replace {
                predecessor_cutex_session_id: reviewed_predecessor,
                policy: reviewed_policy,
                successor,
                start_mode,
                frozen_message,
                ..
            },
        ) => {
            if predecessor_cutex_session_id != reviewed_predecessor {
                return Err(conflict("predecessor_cutex_session_id"));
            }
            if policy != reviewed_policy {
                return Err(conflict("policy"));
            }
            (successor, start_mode, frozen_message, task)
        }
        _ => return Err(conflict("operation")),
    };
    let agent = sparse.operation.agent();
    if agent.memory_injection != spec.memory_injection {
        return Err(conflict("memoryInjection"));
    }
    if agent.name != spec.name {
        return Err(conflict("name"));
    }
    if let Some(given) = given(&agent.profile) {
        let reviewed_profile = spec.profile.as_deref().unwrap_or_default();
        if given != reviewed_profile && profile(given)?.name != reviewed_profile {
            return Err(conflict("account"));
        }
    }
    if given(&agent.model).is_some_and(|model| model != "default" && model != spec.model) {
        return Err(conflict("model"));
    }
    if given(&agent.reasoning).is_some_and(|reasoning| reasoning != spec.reasoning) {
        return Err(conflict("reasoning"));
    }
    if let Some(value) = given(&agent.sandbox) {
        if SandboxLevel::parse(value).is_none() || SandboxLevel::parse(value) != SandboxLevel::parse(&spec.sandbox_mode) {
            return Err(conflict("sandbox"));
        }
    }
    if let Some(value) = given(&agent.approval_policy) {
        if ApprovalStrictness::parse(value).is_none()
            || ApprovalStrictness::parse(value) != ApprovalStrictness::parse(&spec.approval_policy)
        {
            return Err(conflict("approval_policy"));
        }
    }
    if given(&agent.cwd)
        .is_some_and(|cwd| !crate::session::metadata::same_session_cwd(cwd, &spec.cwd))
    {
        return Err(conflict("cwd"));
    }
    // `expose_to_im` is retired (`im-exposure-retired`): accepted, ignored.
    if agent.pin && !spec.pin {
        return Err(conflict("pin"));
    }
    if let (AgentStartMode::CustomMessage, Some(task)) = start(task) {
        if *start_mode != AgentStartMode::CustomMessage
            || frozen_message.as_deref() != Some(task.as_str())
        {
            return Err(conflict("task"));
        }
    }
    Ok(reviewed.clone())
}

/// A sparse request bound to its full resolution.
#[derive(Clone, Debug)]
pub struct ResolvedSparse {
    initial_scope: Option<Option<String>>,
    pub request: AgentManagementRequest,
    pub sparse_sha256: Sha256,
    /// False when an earlier call of the same action already stored it.
    pub new: bool,
}

/// A sparse request admitted for its caller: the frozen full request bound
/// to the action id, and the sparse digest the reply carries.
#[derive(Clone, Debug)]
pub struct AdmittedSparse {
    pub request: AgentManagementRequest,
    pub sparse_sha256: Sha256,
}

/// Bus side, before the launch policy (approval gate) and the provider:
/// resolve `sparse` for `caller` from the live stores (an earlier identical
/// call's stored resolution is replayed), then authorize the caller and bind
/// action id + caller + resolution in one store transaction. The policy and
/// the provider therefore only ever see the frozen first resolution: an
/// approval asked for it is found again by the exact retry, whatever the
/// defaults became meanwhile (R4), and a refused caller binds nothing (R2).
pub fn admit(
    caller: &CutexSessionId,
    sparse: &SparseAgentManagementRequest,
) -> Result<AdmittedSparse, SparseRefusal> {
    let store = super::AgentManagementStore::open_default().map_err(|_| unavailable())?;
    let snapshot = store.snapshot_shared().map_err(|_| unavailable())?;
    // Design 041: "auto:<provider>" picks the profile when the request is
    // first resolved; the stored resolution (and so every retry) carries the
    // picked name, the explanation is kept beside it.
    let agent = sparse.operation.agent();
    let variant = agent.variant.as_deref().map(str::trim).filter(|variant| !variant.is_empty());
    let spend = crate::management::v2::profile_auto_pick::Spend::new(
        agent.model.as_deref(),
        agent.reasoning.as_deref(),
    );
    let mut pick = None;
    let admitted = admit_with(
        &store,
        caller,
        sparse,
        || {
            crate::session::store::shared_session_row(caller.as_str())
                .map_err(|_| unavailable())?.as_deref().cloned().ok_or_else(|| {
                refuse("stale_runtime_identity", "the calling agent has no durable session")
            })
        },
        |requested| {
            let policy = project_profile_policy(&snapshot, caller, sparse.project_id.as_ref())?;
            if policy.restricted() {
                let concrete = crate::profiles::identity::id_for_reference(requested).is_some()
                    || crate::management::v2::profile_auto_pick::requested(requested) == crate::management::v2::profile_auto_pick::Requested::Profile;
                if concrete && !policy.allows_current(Some(requested)) {
                    return Err(refuse(super::profile_scope::OUTSIDE, policy.current_refusal()));
                }
            }
            let resolve = |requested: &str| {
                crate::management::v2::profile_auto_pick::resolve_live_scoped_for_agent(requested, &spend, true, &policy)
            };
            auto_profile_facts(requested, resolve, &mut pick, |name| live_profile_facts_variant(name, variant))
        },
    )?;
    // A concurrent identical call that stored first decided the profile.
    let stored_profile = match &admitted.request.operation {
        AgentOperation::Create { spec, .. } | AgentOperation::Replace { successor: spec, .. } => {
            spec.profile.as_deref()
        }
        _ => None,
    };
    if let Some(pick) = pick.filter(|pick| stored_profile == Some(pick.picked.as_str())) {
        crate::management::v2::profile_auto_pick::record(sparse.action_id.as_str(), &pick);
    }
    Ok(admitted)
}

fn project_profile_policy(state: &super::AgentManagementSnapshot, caller: &CutexSessionId, selector: Option<&super::ProjectId>) -> Result<super::profile_scope::Policy, SparseRefusal> {
    super::provider::managed_project_for(state, caller, selector)
        .map(|project| super::profile_scope::read(state, &project)).transpose()
        .map(|policy| policy.unwrap_or_default()).map_err(|_| unavailable())
}

/// `profile` facts of `requested`, picking the profile first when it is
/// `auto:<provider>` (`pick` receives the explanation).
fn auto_profile_facts(
    requested: &str,
    resolve: impl FnOnce(
        &str,
    ) -> Result<
        crate::management::v2::profile_auto_pick::Resolution,
        crate::management::v2::profile_auto_pick::PickRefusal,
    >,
    pick: &mut Option<crate::management::v2::profile_auto_pick::ProfilePick>,
    facts: impl FnOnce(&str) -> Result<ProfileFacts, SparseRefusal>,
) -> Result<ProfileFacts, SparseRefusal> {
    use crate::management::v2::profile_auto_pick::Resolution;
    match resolve(requested) {
        Ok(Resolution::Profile) => facts(requested),
        Ok(Resolution::Picked(picked)) => {
            let resolved = facts(&picked.picked)?;
            *pick = Some(picked);
            Ok(resolved)
        }
        Err(refused) => Err(refuse(refused.code, refused.detail)),
    }
}

fn admit_with(
    store: &super::AgentManagementStore,
    caller: &CutexSessionId,
    sparse: &SparseAgentManagementRequest,
    caller_record: impl FnOnce() -> Result<crate::session::model::CutexSessionRecord, SparseRefusal>,
    profile: impl FnMut(&str) -> Result<ProfileFacts, SparseRefusal>,
) -> Result<AdmittedSparse, SparseRefusal> {
    let resolved = resolve_with(store, caller, sparse, caller_record, profile)?;
    let sparse_sha256 = resolved.sparse_sha256.clone();
    let request = record_with(store, caller, resolved)?;
    Ok(AdmittedSparse {
        request,
        sparse_sha256,
    })
}

fn resolve_with(
    store: &super::AgentManagementStore,
    caller: &CutexSessionId,
    sparse: &SparseAgentManagementRequest,
    caller_record: impl FnOnce() -> Result<crate::session::model::CutexSessionRecord, SparseRefusal>,
    profile: impl FnMut(&str) -> Result<ProfileFacts, SparseRefusal>,
) -> Result<ResolvedSparse, SparseRefusal> {
    let sparse_sha256 = sparse
        .digest()
        .map_err(|_| refuse("invalid_arguments", "request not serializable"))?;
    let snapshot = store.snapshot().map_err(|_| unavailable())?;
    if let Some(stored) = snapshot.sparse_requests.get(&sparse.action_id) {
        return if &stored.caller_cutex_session == caller && stored.sparse_sha256 == sparse_sha256 {
            Ok(ResolvedSparse {
                request: stored.request.clone(),
                initial_scope: None,
                sparse_sha256,
                new: false,
            })
        } else {
            Err(payload_conflict(&sparse.action_id))
        };
    }
    if snapshot.actions.contains_key(&sparse.action_id) {
        return Err(payload_conflict(&sparse.action_id));
    }
    let initial_scope = sparse.operation.agent().scope.as_ref().map(|scope| {
        super::member_scope::clean(scope.as_deref()).map_err(|_| refuse("invalid_scope", "Scope must be a single line of at most 80 characters."))
    }).transpose()?;
    if sparse.operation.delegation_title().is_some()
        && (sparse.operation.task().0.as_deref().is_none_or(|task| task.trim().is_empty())
            || sparse.operation.task().1 != TaskMode::Delegation || sparse.operation.bootstrap_intent().is_some())
    {
        return Err(refuse("title_requires_delegation", "Title requires a non-empty delegated task."));
    }
    // A Human-reviewed intent fixes the exact request: what the call gives
    // must match it, omitted fields take the reviewed values (R1).
    if let Some(intent_id) = sparse.operation.bootstrap_intent() {
        if intent_id != &sparse.action_id {
            return Err(refuse(
                "bootstrap_intent_requires_exact_action",
                "bootstrap_intent must equal action_id (the reviewed intent's id); nothing was created",
            ));
        }
        let Some(intent) = snapshot.bootstrap_intents.get(intent_id) else {
            return Err(refuse(
                "bootstrap_intent_missing",
                "no Human-reviewed intent has this id; nothing was created",
            ));
        };
        let request = reviewed_request(sparse, &intent.request, profile)?;
        return Ok(ResolvedSparse {
            request,
            initial_scope,
            sparse_sha256,
            new: true,
        });
    }
    let record = caller_record()?;
    let record = &record;
    let (sandbox, approval, envelope_error) = match PermissionEnvelope::from_record(record) {
        Ok(envelope) => (Some(envelope.sandbox), Some(envelope.approval), None),
        Err(error) => (None, None, Some(error)),
    };
    let project = super::provider::managed_project_for(&snapshot, caller, sparse.project_id.as_ref());
    let inherited = record.profile.clone().filter(|profile| !profile.trim().is_empty());
    let agent = sparse.operation.agent();
    let mut defaults = CallerDefaults {
        profile: inherited,
        cwd: crate::session::metadata::cutex_session_launch_cwd(record).to_string(),
        groups: record.agent_groups.clone(),
        sandbox,
        approval,
        envelope_error,
        workspace_root: project
            .and_then(|project| snapshot.project_states.get(&project))
            .and_then(|state| state.workspace_root.clone()),
    };
    let policy = if given(&agent.profile).is_none() {
        project_profile_policy(&snapshot, caller, sparse.project_id.as_ref())?
    } else {
        super::profile_scope::Policy::default()
    };
    let request = if policy.restricted() || policy.default_profile_id.is_some() {
        let (reference, facts) = project_profile_facts(
            &policy, defaults.profile.as_deref(), given(&agent.variant).is_some(), profile,
        )?;
        defaults.profile = Some(reference);
        resolve_request(sparse, &defaults, |_| Ok(facts))?
    } else {
        resolve_request(sparse, &defaults, profile)?
    };
    Ok(ResolvedSparse {
        request,
        initial_scope,
        sparse_sha256,
        new: true,
    })
}

fn project_profile_facts(
    policy: &super::profile_scope::Policy,
    inherited: Option<&str>,
    explicit_variant: bool,
    mut profile: impl FnMut(&str) -> Result<ProfileFacts, SparseRefusal>,
) -> Result<(String, ProfileFacts), SparseRefusal> {
    let inherited = inherited.filter(|reference| policy.allows_current(Some(reference)));
    for reference in policy.current_default().into_iter().chain(inherited) {
        match profile(reference) {
            Ok(facts) => return Ok((reference.to_owned(), facts)),
            Err(error) if matches!(
                error.code,
                "antigravity_owner_only" | "unknown_profile"
                    | crate::management::v2::feature_profiles::AGENT_REFUSAL_CODE
            ) => continue,
            Err(error) if error.code == "variant_runtime_unavailable" && !explicit_variant => continue,
            Err(error) => return Err(error),
        }
    }
    Err(refuse(
        "project_profile_selection_required",
        "Neither the project default nor your account is available to you. Choose an account you can use in this project.",
    ))
}

/// Bind a new resolution to its action id (after authorizing the caller, in
/// the same transaction). A concurrent identical call that stored first wins
/// (its full request is returned and used).
fn record_with(
    store: &super::AgentManagementStore,
    caller: &CutexSessionId,
    resolved: ResolvedSparse,
) -> Result<AgentManagementRequest, SparseRefusal> {
    if !resolved.new {
        return Ok(resolved.request);
    }
    let action_id = resolved.request.action_id.clone();
    // Same order as the provider: mutation fence, then the store lock.
    let _mutation = store.lock_mutations().map_err(|_| unavailable())?;
    store
        .with_state(true, |mut state| {
            if let Some(stored) = state.sparse_requests.get(&action_id) {
                let request = (stored.caller_cutex_session == *caller
                    && stored.sparse_sha256 == resolved.sparse_sha256)
                    .then(|| stored.request.clone())
                    .ok_or_else(|| payload_conflict(&action_id));
                return Ok((state, request, false));
            }
            if state.actions.contains_key(&action_id) {
                return Ok((state, Err(payload_conflict(&action_id)), false));
            }
            // R2: authorize before binding, in the same transaction, so a
            // caller the provider would refuse never takes the action id.
            if let Err(error) =
                super::provider::authorize_sparse_binding(&state, caller, &resolved.request)
            {
                return Ok((state, Err(authorization_refusal(&error)), false));
            }
            let project = super::provider::managed_project_for(&state, caller, resolved.request.project_id.as_ref());
            if let Some((project, spec)) = project.as_ref().zip(resolved.request.operation.bootstrap_spec()) {
                if let Some(reason) = super::profile_scope::check_assignment(&state, project, spec.profile.as_deref())? {
                    return Ok((state, Err(refuse(super::profile_scope::OUTSIDE, reason)), false));
                }
            }
            if let Some(scope) = &resolved.initial_scope {
                if !project.is_some_and(|project| super::member_scope::is_director(&state, &project, caller.as_str())) {
                    return Ok((state, Err(refuse("director_required", "Only the current Director can set a member's scope.")), false));
                }
                super::member_scope::remember_initial(&mut state, &action_id, scope.as_deref());
            }
            state.sparse_requests.insert(
                action_id.clone(),
                SparseRequestRecord {
                    sparse_sha256: resolved.sparse_sha256.clone(),
                    caller_cutex_session: caller.clone(),
                    request: resolved.request.clone(),
                    recorded_at: super::store::now(),
                },
            );
            Ok((state, Ok(resolved.request.clone()), true))
        })
        .map_err(|_| unavailable())?
}

/// A provider authorization error as a sparse refusal (specific reason
/// token as the code, as the provider's no-write answer would carry it).
fn authorization_refusal(error: &AgentManagementError) -> SparseRefusal {
    let code = match error {
        AgentManagementError::Conflict(reason) => reason,
        other => other.code(),
    };
    let (_, detail) = error.wire();
    refuse(code, format!("{detail}; nothing was created"))
}

/// The full request's digest as the provider records it (the reply carries
/// the sparse digest instead).
pub fn full_sha256(request: &AgentManagementRequest) -> Option<Sha256> {
    super::store::request_sha256(request).ok()
}

fn unavailable() -> SparseRefusal {
    refuse(
        "persistence_unavailable",
        "Agent Management state is unavailable; nothing was created",
    )
}

fn payload_conflict(action_id: &AgentActionId) -> SparseRefusal {
    refuse(
        "action_id_payload_conflict",
        format!(
            "action_id '{}' was already used with other arguments; nothing was created. Omit action_id (or use a new one) for a different request.",
            action_id.as_str()
        ),
    )
}

/// The confusion hint for an agent `name` that is also a profile or a model
/// on this host (case-insensitive; a model also by a short form, see
/// `model_check::Alias`), e.g. an agent "astra" meant as model gpt-6-astra.
/// `models`: (profile, model slug) pairs.
pub fn name_hint(name: &str, profiles: &[String], models: &[(String, String)]) -> Option<String> {
    let name = name.trim();
    if name.is_empty() {
        return None;
    }
    if let Some(profile) = profiles.iter().find(|profile| profile.eq_ignore_ascii_case(name)) {
        return Some(format!("the name '{name}' is also an account ({profile}). Did you mean to use '{profile}' in the `profile` field?"));
    }
    let mut matched: Vec<&(String, String)> = models.iter().filter(|(_, slug)| slug.eq_ignore_ascii_case(name)).collect();
    if matched.is_empty() {
        matched = models
            .iter()
            .filter(|(_, slug)| crate::profiles::model_check::names_model(slug, name))
            .collect();
    }
    let mut slugs: Vec<&str> = Vec::new();
    for (_, slug) in &matched {
        if !slugs.contains(&slug.as_str()) {
            slugs.push(slug);
        }
    }
    let on = match slugs.as_slice() {
        [] => return None,
        [slug] => {
            let mut profiles: Vec<&str> = Vec::new();
            for (profile, _) in &matched {
                if !profiles.contains(&profile.as_str()) {
                    profiles.push(profile);
                }
            }
            return Some(format!(
                "the name '{name}' is also a model on this host ({slug}, account {}). Did you mean model '{slug}'?",
                profiles.join(", ")
            ));
        }
        several => several.iter().take(5).copied().collect::<Vec<_>>().join(", "),
    };
    Some(format!("the name '{name}' is also a model on this host ({on}). Did you mean model '{name}'?"))
}

/// The profile names and the native-list models of this host for [`name_hint`].
fn host_names() -> (Vec<String>, Vec<(String, String)>) {
    let Ok(store) = crate::profiles::settings_api::load_store() else {
        return (Vec::new(), Vec::new());
    };
    let profiles = crate::profiles::identity::available_profile_names(&store);
    let mut models = Vec::new();
    for account in &store.accounts {
        if !crate::profiles::model_check::applies(account) {
            continue;
        }
        if let Ok(list) = crate::profiles::model_check::list_for(account) {
            models.extend(list.slugs.into_iter().map(|slug| (account.name.clone(), slug)));
        }
    }
    (profiles, models)
}

/// agent_create / member_replace reply: when the new agent's `name` is also a
/// profile or model here, a completed reply carries `name_warning` and an
/// `active_agent_name_taken` refusal ends with the same hint.
pub fn attach_name_hint(response: &mut serde_json::Value, name: &str) {
    attach_name_hint_with(response, name, host_names)
}

fn attach_name_hint_with(
    response: &mut serde_json::Value,
    name: &str,
    names: impl FnOnce() -> (Vec<String>, Vec<(String, String)>),
) {
    let outcome = &response["outcome"];
    let complete = outcome["status"] == "complete" && outcome.pointer("/receipt/result").is_some_and(|result| result.is_object());
    let taken = outcome["status"] == "no_write" && outcome["code"] == "active_agent_name_taken";
    if !complete && !taken {
        return;
    }
    let (profiles, models) = names();
    let Some(hint) = name_hint(name, &profiles, &models) else { return };
    if complete {
        response["outcome"]["receipt"]["result"]["name_warning"] = serde_json::Value::String(hint);
    } else if let Some(detail) = response.pointer_mut("/outcome/detail") {
        let text = format!("{} Note: {hint}", detail.as_str().unwrap_or_default());
        *detail = serde_json::Value::String(text);
    }
}

#[cfg(test)]
fn live_profile_facts(requested: &str) -> Result<ProfileFacts, SparseRefusal> {
    live_profile_facts_variant(requested, None)
}

/// Profile facts from the live profile store and new-session defaults, for
/// `variant` (None: the profile's default variant). r265: a DSH variant
/// (a DSH profile, or `dsh` on a DeepSeek API-key profile) launches on DSH;
/// a variant whose runtime is not available here is refused by name.
fn live_profile_facts_variant(requested: &str, variant: Option<&str>) -> Result<ProfileFacts, SparseRefusal> {
    use crate::management::v2::feature_profiles::{require_agent_id, AGENT_REFUSAL_CODE};
    require_agent_id(requested).map_err(|error| refuse(AGENT_REFUSAL_CODE, error.to_string()))?;
    let store = crate::profiles::settings_api::load_store().map_err(|_| unavailable())?;
    let account = crate::profiles::settings_api::find(&store, requested.trim()).ok_or_else(|| {
        refuse(
            "unknown_profile",
            crate::profiles::identity::unknown_account_message(
                requested,
                &crate::profiles::identity::available_profile_names(&store),
            ),
        )
    })?;
    let plan = crate::profiles::runtime_variants::plan_for_agent(account, variant)
        .map_err(|refusal| refuse(refusal.code, refusal.message))?;
    if plan.runtime() == &crate::profiles::model::CliKind::Antigravity {
        return Err(refuse("antigravity_owner_only", "Antigravity uses the host owner’s personal subscription; the owner creates these agents."));
    }
    if plan.runtime() == &crate::profiles::model::CliKind::Kimi {
        let (status, reason) = crate::profiles::runtime_variants::compatibility(account, &crate::profiles::model::CliKind::Kimi);
        if status != crate::profiles::runtime_variants::Status::Supported {
            return Err(refuse(
                "variant_runtime_unavailable",
                format!("Kimi Code is not available on this host ({}); nothing was created", reason.unwrap_or(status.as_str())),
            ));
        }
        let (model, reasoning) = plan.kimi_options();
        return Ok(ProfileFacts { name: account.name.clone(), kimi: true, default_model: model, default_reasoning: reasoning, ..Default::default() });
    }
    if plan.runtime() == &crate::profiles::model::CliKind::Dsh {
        // `plan` checked a secondary's availability; a DSH primary needs the
        // installed component too (as the owner's new-agent path).
        let (status, reason) = crate::profiles::runtime_variants::compatibility(account, &crate::profiles::model::CliKind::Dsh);
        if status != crate::profiles::runtime_variants::Status::Supported {
            return Err(refuse(
                "variant_runtime_unavailable",
                format!("DSH is not available on this host ({}); nothing was created", reason.unwrap_or(status.as_str())),
            ));
        }
        let options = plan.dsh_options();
        return Ok(ProfileFacts {
            name: account.name.clone(),
            dsh: true,
            default_model: Some(options.model),
            default_reasoning: options.reasoning_effort,
            ..Default::default()
        });
    }
    let configured = crate::config::store::load_codez_config_checked()
        .ok()
        .and_then(|config| config.new_session_defaults.get(&account.name).and_then(|d| d.model.clone()));
    let default_model = configured
        .or_else(|| {
            crate::config::new_session::inherited(&account.name)
                .ok()
                .and_then(|defaults| defaults.model)
        })
        .filter(|model| !model.trim().is_empty());
    Ok(ProfileFacts {
        name: account.name.clone(),
        claude: account.cli_kind == crate::profiles::model::CliKind::Claude,
        default_model,
        models: crate::profiles::model_check::applies(account).then(|| crate::profiles::model_check::list_for(account)),
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {

    #[test]
    fn memory_injection_sparse_defaults_true_and_false_is_creation_intent() {
        for enabled in [true,false] {
            let mut input = json!({"operation":"create","agent":{"name":"reviewer"}});
            if !enabled {input["agent"]["memoryInjection"]=json!(false);}
            let request = resolve_request(&sparse(input),&caller(),codex).unwrap();
            let AgentOperation::Create {spec,..} = request.operation else {panic!("create")};
            assert_eq!(spec.memory_injection,enabled);
        }
        assert!(SparseAgentSpec::default().memory_injection);
        let legacy=sparse(json!({"operation":"create","agent":{"name":"reviewer"}}));
        let explicit=sparse(json!({"operation":"create","agent":{"name":"reviewer","memoryInjection":true}}));
        let disabled=sparse(json!({"operation":"create","agent":{"name":"reviewer","memoryInjection":false}}));
        assert_eq!(legacy.digest().unwrap(),explicit.digest().unwrap());
        assert_ne!(legacy.digest().unwrap(),disabled.digest().unwrap());
    }


    #[test]
    fn dsh_sparse_creation_is_refused_by_name_when_dsh_is_not_installed() {
        // r265: agent tools create DSH agents; without the dsh-runtime component
        // the refusal names the runtime instead of falling back to cute-codex.
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let account = crate::profiles::lifecycle::create_profile(&crate::profiles::lifecycle::NewProfile {
            name:"DSH sparse".into(), kind:crate::profiles::lifecycle::NewProfileKind::Dsh,
            preset:None, base_url:None, model:None, api_key:None,
        }).unwrap();
        for profile in [&account.id, &account.name] {
            let failure = live_profile_facts(profile).unwrap_err();
            assert_eq!(failure.code, "variant_runtime_unavailable");
            let agent = SparseAgentSpec { name:"child".into(), profile:Some(profile.clone()), ..Default::default() };
            let failure = resolve_spec(&agent, &caller(), live_profile_facts).unwrap_err();
            assert_eq!(failure.code, "variant_runtime_unavailable");
            let failure = live_profile_facts_variant(profile, Some("codex")).unwrap_err();
            assert_eq!(failure.code, "unknown_variant");
        }
    }

    /// r274.1: a Codex profile on the native list refuses a model the list
    /// does not show (invalid_model, naming the allowed models, the source
    /// and allow_unlisted); allow_unlisted and an unreadable list let it
    /// through with a warning; the default model is checked too.
    #[test]
    fn codex_models_are_checked_against_the_native_list() {
        use crate::profiles::model_check::{ModelList, RequestScope};
        let list = || ModelList::from_rows(
            &[serde_json::json!({"slug": "gpt-6.1-sol"}), serde_json::json!({"slug": "gpt-6-astra"})],
            &serde_json::json!({"kind": "nativeCache", "fetchedAt": "2026-11-03T03:00:00Z"}),
        );
        let facts = |models: Result<ModelList, String>, default: &str| {
            let default = default.to_string();
            move |name: &str| Ok(ProfileFacts { name: name.into(), default_model: Some(default.clone()), models: Some(models.clone()), ..Default::default() })
        };
        let _scope = RequestScope::enter(false);
        let agent = SparseAgentSpec { name: "sol-review".into(), profile: Some("Ada".into()), model: Some("gpt-sol-6.1".into()), ..Default::default() };
        let refused = resolve_spec(&agent, &caller(), facts(Ok(list()), "gpt-6.1-sol")).unwrap_err();
        assert_eq!(refused.code, "invalid_model");
        assert!(refused.detail.contains("Allowed models: gpt-6.1-sol, gpt-6-astra."), "{}", refused.detail);
        assert!(refused.detail.contains("models_cache.json (fetched 2026-11-03T03:00:00Z)"), "{}", refused.detail);
        assert!(refused.detail.contains("allow_unlisted: true"), "{}", refused.detail);
        let listed = SparseAgentSpec { model: Some("gpt-6-astra".into()), ..agent.clone() };
        assert_eq!(resolve_spec(&listed, &caller(), facts(Ok(list()), "gpt-6.1-sol")).unwrap().model, "gpt-6-astra");
        let default = SparseAgentSpec { model: None, ..agent.clone() };
        assert_eq!(resolve_spec(&default, &caller(), facts(Ok(list()), "gpt-old")).unwrap_err().code, "invalid_model");
        let allowed = SparseAgentSpec { allow_unlisted: true, ..agent.clone() };
        assert_eq!(resolve_spec(&allowed, &caller(), facts(Ok(list()), "gpt-6.1-sol")).unwrap().model, "gpt-sol-6.1");
        let mut reply = serde_json::json!({"outcome": {"status": "complete", "receipt": {"result": {"kind": "created"}}}});
        crate::profiles::model_check::attach_warning(&mut reply);
        assert!(reply["outcome"]["receipt"]["result"]["model_warning"].as_str().unwrap().contains("allowed by allow_unlisted"));
        let spec = resolve_spec(&agent, &caller(), facts(Err("no local runtime deployment is selected".into()), "gpt-6.1-sol")).unwrap();
        assert_eq!(spec.model, "gpt-sol-6.1");
        let mut reply = serde_json::json!({"outcome": {"status": "complete", "receipt": {"result": {"kind": "created"}}}});
        crate::profiles::model_check::attach_warning(&mut reply);
        assert!(reply["outcome"]["receipt"]["result"]["model_warning"].as_str().unwrap().contains("could not be read"));
        // Profiles without a native list (facts.models None) are not checked here.
        let unchecked = |name: &str| Ok(ProfileFacts { name: name.into(), default_model: Some("x".into()), ..Default::default() });
        assert_eq!(resolve_spec(&agent, &caller(), unchecked).unwrap().model, "gpt-sol-6.1");
        // allow_unlisted is absent from the wire (and the digest) when false.
        assert!(serde_json::to_value(&agent).unwrap().get("allow_unlisted").is_none());
        assert_eq!(serde_json::to_value(&allowed).unwrap()["allow_unlisted"], true);
    }

    /// agent-create aliases: a unique short form resolves (and is reported),
    /// several matches are refused with the candidates, allow_unlisted and
    /// the default model are taken literally.
    #[test]
    fn a_unique_model_short_form_resolves_and_an_ambiguous_one_is_refused() {
        use crate::profiles::model_check::{ModelList, RequestScope};
        let list = ModelList::from_rows(
            &[serde_json::json!({"slug": "gpt-6.1-sol"}), serde_json::json!({"slug": "gpt-6-astra"}), serde_json::json!({"slug": "gpt-6.1-sol-mini"})],
            &serde_json::json!({"kind": "nativeCache"}),
        );
        let facts = |name: &str| Ok(ProfileFacts { name: name.into(), default_model: Some("astra".into()), models: Some(Ok(list.clone())), ..Default::default() });
        let _scope = RequestScope::enter(false);
        let agent = SparseAgentSpec { name: "reviewer".into(), profile: Some("Ada".into()), model: Some("astra".into()), ..Default::default() };
        assert_eq!(resolve_spec(&agent, &caller(), facts).unwrap().model, "gpt-6-astra");
        let mut reply = serde_json::json!({"outcome": {"status": "complete", "receipt": {"result": {"kind": "created"}}}});
        crate::profiles::model_check::attach_warning(&mut reply);
        assert_eq!(reply["outcome"]["receipt"]["result"]["model_resolved"], serde_json::json!({"requested": "astra", "resolved": "gpt-6-astra"}));
        let sol = SparseAgentSpec { model: Some("sol".into()), ..agent.clone() };
        let refused = resolve_spec(&sol, &caller(), facts).unwrap_err();
        assert_eq!(refused.code, "invalid_model");
        assert!(refused.detail.contains("matches several of its models: gpt-6.1-sol, gpt-6.1-sol-mini."), "{}", refused.detail);
        let unknown = SparseAgentSpec { model: Some("astr".into()), ..agent.clone() };
        assert!(resolve_spec(&unknown, &caller(), facts).unwrap_err().detail.contains("Allowed models:"));
        let literal = SparseAgentSpec { allow_unlisted: true, ..agent.clone() };
        assert_eq!(resolve_spec(&literal, &caller(), facts).unwrap().model, "astra");
        let default = SparseAgentSpec { model: None, ..agent.clone() };
        assert_eq!(resolve_spec(&default, &caller(), facts).unwrap_err().code, "invalid_model", "the configured default is not aliased");
    }

    #[test]
    fn a_name_that_is_also_a_profile_or_model_gets_a_hint() {
        let profiles = vec!["Ada".to_string(), "Ceobe".to_string()];
        let models = vec![
            ("Ada".to_string(), "gpt-6-astra".to_string()),
            ("Jasmine".to_string(), "gpt-6-astra".to_string()),
            ("Ada".to_string(), "gpt-6.1-sol".to_string()),
            ("Ada".to_string(), "gpt-6.1-sol-mini".to_string()),
        ];
        let names = || (profiles.clone(), models.clone());
        assert_eq!(
            name_hint("astra", &profiles, &models).unwrap(),
            "the name 'astra' is also a model on this host (gpt-6-astra, account Ada, Jasmine). Did you mean model 'gpt-6-astra'?"
        );
        assert_eq!(name_hint("ceobe", &profiles, &models).unwrap(), "the name 'ceobe' is also an account (Ceobe). Did you mean to use 'Ceobe' in the `profile` field?");
        assert!(name_hint("sol", &profiles, &models).unwrap().contains("(gpt-6.1-sol, gpt-6.1-sol-mini). Did you mean model 'sol'?"));
        assert_eq!(name_hint("sol-review", &profiles, &models), None);
        assert_eq!(name_hint("astr", &profiles, &models), None);

        let mut created = serde_json::json!({"outcome": {"status": "complete", "receipt": {"result": {"kind": "created"}}}});
        attach_name_hint_with(&mut created, "astra", names);
        assert!(created["outcome"]["receipt"]["result"]["name_warning"].as_str().unwrap().contains("Did you mean model 'gpt-6-astra'?"));
        let mut taken = serde_json::json!({"outcome": {"status": "no_write", "code": "active_agent_name_taken", "detail": "the name 'astra' is held."}});
        attach_name_hint_with(&mut taken, "astra", names);
        assert_eq!(
            taken["outcome"]["detail"],
            "the name 'astra' is held. Note: the name 'astra' is also a model on this host (gpt-6-astra, account Ada, Jasmine). Did you mean model 'gpt-6-astra'?"
        );
        let mut other = serde_json::json!({"outcome": {"status": "no_write", "code": "invalid_model", "detail": "d"}});
        attach_name_hint_with(&mut other, "astra", || unreachable!("not read for other refusals"));
        assert_eq!(other["outcome"]["detail"], "d");
        let mut plain = serde_json::json!({"outcome": {"status": "complete", "receipt": {"result": {"kind": "created"}}}});
        attach_name_hint_with(&mut plain, "reviewer", names);
        assert!(plain["outcome"]["receipt"]["result"].get("name_warning").is_none());
    }

    #[test]
    fn dsh_facts_resolve_to_the_dsh_backend_with_catalog_model_and_effort() {
        let facts = |_: &str| Ok(ProfileFacts { name: "DS".into(), dsh: true, default_model: Some("deepseek-flash".into()), default_reasoning: Some("high".into()), ..Default::default() });
        let agent = SparseAgentSpec { name: "child".into(), profile: Some("DS".into()), ..Default::default() };
        let spec = resolve_spec(&agent, &caller(), facts).unwrap();
        assert_eq!((spec.runtime_backend.as_str(), spec.model.as_str(), spec.reasoning.as_str()), ("dsh", "deepseek-flash", "high"));
        let pro = SparseAgentSpec { model: Some("deepseek-v4-pro".into()), reasoning: Some("max".into()), variant: Some("dsh".into()), ..agent.clone() };
        let spec = resolve_spec(&pro, &caller(), facts).unwrap();
        assert_eq!((spec.model.as_str(), spec.reasoning.as_str()), ("deepseek-v4-pro", "max"));
        let bad_effort = SparseAgentSpec { reasoning: Some("medium".into()), ..agent.clone() };
        assert_eq!(resolve_spec(&bad_effort, &caller(), facts).unwrap_err().code, "invalid_reasoning");
        let bad_model = SparseAgentSpec { model: Some("deepseek-chat".into()), ..agent };
        assert_eq!(resolve_spec(&bad_model, &caller(), facts).unwrap_err().code, "invalid_model");
    }

    use super::*;
    use serde_json::json;

    fn caller() -> CallerDefaults {
        CallerDefaults {
            profile: Some("Zephyr".into()),
            cwd: if cfg!(windows) { "F:\\test-1".into() } else { "/work/test-1".into() },
            groups: vec!["project:ac657226".into()],
            sandbox: Some(SandboxLevel::WorkspaceWrite),
            approval: Some(ApprovalStrictness::OnRequest),
            envelope_error: None,
            workspace_root: None,
        }
    }

    fn codex(name: &str) -> Result<ProfileFacts, SparseRefusal> {
        Ok(ProfileFacts {
            name: if name == "zephyr-id" { "Zephyr".into() } else { name.into() },
            claude: name == "Claude",
            default_model: Some(format!("{name}-model")),
            ..Default::default()
        })
    }

    fn sparse(value: serde_json::Value) -> SparseAgentManagementRequest {
        let mut body = json!({"schema":SPARSE_SCHEMA,"action_id":"a-1"});
        body.as_object_mut().unwrap().extend(value.as_object().unwrap().clone());
        serde_json::from_value(body).unwrap()
    }

    #[test]
    fn name_and_task_resolve_to_a_full_valid_spec_from_the_caller() {
        let request = resolve_request(
            &sparse(json!({"operation":"create","agent":{"name":"quokka"},"task":"map the repo"})),
            &caller(),
            codex,
        )
        .unwrap();
        request.validate().unwrap();
        let AgentOperation::Create { spec, start_mode, frozen_message, bootstrap_intent } = &request.operation else {
            panic!("create expected")
        };
        // agent-create-task-delegation: the task is delegated, not a start message.
        assert_eq!(*start_mode, AgentStartMode::BootstrapOnly);
        assert!(frozen_message.is_none());
        assert!(bootstrap_intent.is_none());
        assert_eq!(spec.name, "quokka");
        assert_eq!(spec.profile.as_deref(), Some("Zephyr"));
        assert_eq!(spec.model, "Zephyr-model");
        assert_eq!(spec.reasoning, "default");
        assert_eq!(spec.runtime_backend, "host");
        assert_eq!((spec.sandbox_mode.as_str(), spec.permissions.as_str()), ("workspace-write", "workspace-write"));
        assert_eq!(spec.approval_policy, "on-request");
        assert_eq!(spec.cwd, caller().cwd);
        assert_eq!(spec.groups, ["project:ac657226"]);
    }

    #[test]
    fn no_task_is_bootstrap_only_and_workspace_root_wins_over_the_caller_cwd() {
        let mut defaults = caller();
        let root = if cfg!(windows) { "F:\\project" } else { "/project" };
        defaults.workspace_root = Some(root.into());
        defaults.groups.clear();
        let request = resolve_request(
            &sparse(json!({"operation":"create","agent":{"name":"emu"},"task":"  "})),
            &defaults,
            codex,
        )
        .unwrap();
        let AgentOperation::Create { spec, start_mode, frozen_message, .. } = &request.operation else { panic!() };
        assert_eq!(*start_mode, AgentStartMode::BootstrapOnly);
        assert!(frozen_message.is_none());
        assert_eq!(spec.cwd, root);
        assert_eq!(spec.groups.len(), 1);
        assert!(spec.groups[0].starts_with("project:"));
        request.validate().unwrap();
    }

    #[test]
    fn explicit_fields_win_and_aliases_are_canonical() {
        let cwd = if cfg!(windows) { "F:\\elsewhere" } else { "/elsewhere" };
        let request = resolve_request(
            &sparse(json!({"operation":"create","agent":{"name":"dingo","profile":"zephyr-id","model":"glm-5.3",
                "reasoning":"max","sandbox":"read-only","approval_policy":"on-failure","cwd":cwd,"pin":true}})),
            &caller(),
            codex,
        )
        .unwrap();
        let AgentOperation::Create { spec, .. } = &request.operation else { panic!() };
        assert_eq!(spec.profile.as_deref(), Some("Zephyr"));
        assert_eq!((spec.model.as_str(), spec.reasoning.as_str()), ("glm-5.3", "max"));
        assert_eq!((spec.sandbox_mode.as_str(), spec.permissions.as_str()), ("read-only", "read-only"));
        assert_eq!(spec.approval_policy, "on-request");
        assert_eq!(spec.cwd, cwd);
        assert!(spec.pin);
    }

    #[test]
    fn claude_profiles_get_their_backend_and_launch_shape() {
        let request = resolve_request(
            &sparse(json!({"operation":"create","agent":{"name":"kiwi","profile":"Claude"}})),
            &caller(),
            codex,
        )
        .unwrap();
        let AgentOperation::Create { spec, .. } = &request.operation else { panic!() };
        assert_eq!(spec.runtime_backend, "claude_subscription");
        assert_eq!(spec.sandbox_mode, "danger-full-access");
        assert_eq!(spec.approval_policy, "never");
    }

    #[test]
    fn refusals_name_the_field_and_the_allowed_values() {
        let check = |agent: serde_json::Value, defaults: CallerDefaults, code: &str| {
            let error = resolve_request(&sparse(json!({"operation":"create","agent":agent})), &defaults, |name| {
                if name == "nomodel" {
                    Ok(ProfileFacts { name: name.into(), claude: false, default_model: None, ..Default::default() })
                } else if name == "ghost" {
                    Err(refuse("unknown_profile", "Profile not found"))
                } else {
                    codex(name)
                }
            })
            .unwrap_err();
            assert_eq!(error.code, code, "{}", error.detail);
            error.detail
        };
        assert!(check(json!({"name":"a","sandbox":"full"}), caller(), "invalid_sandbox_mode").contains("danger-full-access"));
        assert!(check(json!({"name":"a","approval_policy":"ask"}), caller(), "invalid_approval_policy").contains("on-request"));
        check(json!({"name":"a","profile":"nomodel"}), caller(), "model_required");
        check(json!({"name":"a","profile":"ghost"}), caller(), "unknown_profile");
        let mut no_profile = caller();
        no_profile.profile = None;
        check(json!({"name":"a"}), no_profile, "profile_required");
        let mut no_envelope = caller();
        no_envelope.sandbox = None;
        no_envelope.envelope_error = Some("the creating agent has no explicit sandbox".into());
        assert!(check(json!({"name":"a"}), no_envelope, "creator_permissions_unknown").contains("explicit sandbox"));
    }

    #[test]
    fn replace_successor_resolves_the_same_way() {
        let request = resolve_request(
            &sparse(json!({"operation":"replace","predecessor_cutex_session_id":"cutex.old","policy":"close_after_ready",
                "successor":{"name":"wombat-2"},"task":"continue"})),
            &caller(),
            codex,
        )
        .unwrap();
        request.validate().unwrap();
        let AgentOperation::Replace { successor, policy, start_mode, .. } = &request.operation else { panic!() };
        assert_eq!(successor.name, "wombat-2");
        assert_eq!(*policy, AgentReplacePolicy::CloseAfterReady);
        assert_eq!(*start_mode, AgentStartMode::BootstrapOnly);
        let replace = sparse(json!({"operation":"replace","predecessor_cutex_session_id":"cutex.old","policy":"close_after_ready",
            "successor":{"name":"wombat-2"},"task":"continue"}));
        assert_eq!(delegated_task(&replace, &request), Some("continue"), "member_replace shares the rule");
    }

    /// agent-create-task-delegation: a task is delegated by default;
    /// `task_mode: message` keeps the start message; no task, a reviewed
    /// intent or a stored pre-release resolution delegates nothing.
    #[test]
    fn task_mode_selects_delegation_or_the_start_message() {
        let delegated = sparse(json!({"operation":"create","agent":{"name":"quokka"},"task":"map the repo"}));
        let request = resolve_request(&delegated, &caller(), codex).unwrap();
        assert_eq!(delegated_task(&delegated, &request), Some("map the repo"));
        let explicit = sparse(json!({"operation":"create","agent":{"name":"quokka"},"task":"map the repo","task_mode":"delegation"}));
        assert_eq!(resolve_request(&explicit, &caller(), codex).unwrap(), request);
        assert_ne!(explicit.digest().unwrap(), delegated.digest().unwrap(), "task_mode is part of the request");

        let message = sparse(json!({"operation":"create","agent":{"name":"quokka"},"task":"map the repo","task_mode":"message"}));
        let old = resolve_request(&message, &caller(), codex).unwrap();
        let AgentOperation::Create { start_mode, frozen_message, .. } = &old.operation else { panic!() };
        assert_eq!(*start_mode, AgentStartMode::CustomMessage);
        assert_eq!(frozen_message.as_deref(), Some("map the repo"));
        assert_eq!(delegated_task(&message, &old), None);
        // A resolution stored before this release (start message) replays as is.
        assert_eq!(delegated_task(&delegated, &old), None);

        // A Human-reviewed intent keeps its reviewed start message.
        let reviewed = sparse(json!({"action_id":"intent-1","operation":"create","agent":{"name":"quokka"},
            "task":"map the repo","bootstrap_intent":"intent-1"}));
        let intent = resolve_request(&reviewed, &caller(), codex).unwrap();
        let AgentOperation::Create { start_mode, .. } = &intent.operation else { panic!() };
        assert_eq!(*start_mode, AgentStartMode::CustomMessage);
        assert_eq!(delegated_task(&reviewed, &intent), None);

        let idle = sparse(json!({"operation":"create","agent":{"name":"quokka"},"task":" "}));
        assert_eq!(delegated_task(&idle, &resolve_request(&idle, &caller(), codex).unwrap()), None);
        // The digest of a call without task_mode is unchanged (exact replays).
        let without: serde_json::Value = serde_json::to_value(&delegated).unwrap();
        assert!(without.get("task_mode").is_none(), "{without}");
        let bogus = serde_json::from_value::<SparseAgentManagementRequest>(
            json!({"schema":SPARSE_SCHEMA,"action_id":"a-1","operation":"create","agent":{"name":"q"},"task_mode":"note"}));
        assert!(bogus.is_err());
    }

    fn creator(id: &CutexSessionId) -> crate::session::model::CutexSessionRecord {
        let cwd = if cfg!(windows) { "C:\\work\\project" } else { "/work/project" };
        let mut record = crate::session::model::CutexSessionRecord::new(
            id.as_str().to_string(),
            None,
            "host".into(),
            cwd.into(),
            None,
        )
        .unwrap();
        record.profile = Some("Zephyr".into());
        record.agent_groups = vec!["project:abcdef12".into()];
        crate::config::new_thread::LaunchPermissions {
            sandbox: "workspace-write".into(),
            approval: "on-request".into(),
            approvals_reviewer: None,
            network_access: false,
            writable_roots: Vec::new(),
        }
        .apply_to_record(&mut record);
        record
    }

    #[test]
    fn a_stored_resolution_replays_exactly_and_binds_its_action_id() {
        let caller = session("c1");
        let (root, store, _) = project_store(&caller);
        let request = sparse(json!({"operation":"create","agent":{"name":"quokka"},"task":"t"}));
        let first = resolve_with(&store, &caller, &request, || Ok(creator(&caller)), codex).unwrap();
        assert!(first.new);
        let full = record_with(&store, &caller, first.clone()).unwrap();
        assert_eq!(full, first.request);
        let AgentOperation::Create { spec, .. } = &full.operation else { panic!() };
        assert_eq!(spec.sandbox_mode, "workspace-write");
        assert_eq!(spec.groups, ["project:abcdef12"]);

        // The same call later replays the stored request, even though the
        // profile's default model changed meanwhile.
        let replay = resolve_with(&store, &caller, &request, || panic!("caller not read on replay"), |name| {
            Ok(ProfileFacts { name: name.into(), claude: false, default_model: Some("new-default".into()), ..Default::default() })
        })
        .unwrap();
        assert!(!replay.new);
        assert_eq!(replay.request, full);
        assert_eq!(replay.sparse_sha256, first.sparse_sha256);
        assert_eq!(record_with(&store, &caller, replay).unwrap(), full);

        // Other arguments, or another caller, under the same action_id conflict.
        let changed = sparse(json!({"operation":"create","agent":{"name":"quokka"},"task":"other"}));
        let error = resolve_with(&store, &caller, &changed, || Ok(creator(&caller)), codex).unwrap_err();
        assert_eq!(error.code, "action_id_payload_conflict");
        assert!(error.detail.contains("Omit action_id"), "{}", error.detail);
        let other = CutexSessionId::new("cutex.00000000-0000-0000-0000-0000000000c2".to_string()).unwrap();
        assert_eq!(
            resolve_with(&store, &other, &request, || Ok(creator(&other)), codex).unwrap_err().code,
            "action_id_payload_conflict"
        );
        // A racing identical call that recorded first wins; a different one conflicts.
        let mut racing = resolve_with(&store, &caller, &sparse(json!({"action_id":"a-2","operation":"create","agent":{"name":"emu"}})), || Ok(creator(&caller)), codex).unwrap();
        racing.request.action_id = AgentActionId::new("a-1").unwrap();
        assert_eq!(record_with(&store, &caller, racing).unwrap_err().code, "action_id_payload_conflict");
        assert_eq!(store.snapshot().unwrap().sparse_requests.len(), 1);
        std::fs::remove_dir_all(root).unwrap();
    }

    fn session(suffix: &str) -> CutexSessionId {
        CutexSessionId::new(format!("cutex.00000000-0000-0000-0000-0000000000{suffix}")).unwrap()
    }

    /// A temp store with project `p-1` whose Primary Director is `director`.
    fn project_store(director: &CutexSessionId) -> (std::path::PathBuf, super::super::AgentManagementStore, ProjectId) {
        let root = std::env::temp_dir().join(format!("cutex-sparse-{}", uuid::Uuid::new_v4()));
        let store = super::super::AgentManagementStore::open(&root).unwrap();
        let project = ProjectId::new("p-1").unwrap();
        store
            .with_state(true, |mut state| {
                state.schema = super::super::AgentManagementStoreSchema::V2;
                state.projects.insert(
                    project.clone(),
                    super::super::ProjectAuthority {
                        project_id: project.clone(),
                        authorized_director_session: director.clone(),
                        authority_epoch: 1,
                        updated_at: super::super::store::now(),
                    },
                );
                Ok((state, (), true))
            })
            .unwrap();
        (root, store, project)
    }

    #[test]
    fn project_profile_scope_skips_unusable_defaults_only_when_profile_is_omitted() {
        use crate::agent_management::profile_scope::{self, Update};

        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let mut profiles = crate::profiles::model::AccountsStore::default();
        profiles.accounts = [
            json!({"id":"owner-id", "name":"Owner subscription"}),
            json!({"id":"zephyr-id", "name":"Zephyr"}),
        ].into_iter().map(|account| serde_json::from_value(account).unwrap()).collect();
        crate::config::atomic::write_private_pretty_json_atomic(
            &crate::config::paths::accounts_path().unwrap(), &profiles, "Profile default test",
        ).unwrap();

        let director = session("d1");
        let (root, store, project) = project_store(&director);
        let update = |revision, allowed: &[&str]| Update {
            expected_revision: revision,
            allowed_profile_ids: allowed.iter().map(|id| (*id).to_owned()).collect(),
            default_profile_id: Some("owner-id".into()),
            ultrafast_policies: None,
        };
        profile_scope::save(&store, &project, update(0, &["owner-id", "zephyr-id"])).unwrap();
        let owner_store = super::super::AgentManagementStore::open_default().unwrap();
        profile_scope::save(&owner_store, &project, update(0, &["owner-id", "zephyr-id"])).unwrap();
        assert_eq!(profile_scope::owner_default(&project).unwrap().as_deref(), Some("owner-id"));

        let facts = |reference: &str| {
            if reference == "owner-id" {
                return Err(refuse("antigravity_owner_only", "Owner subscription"));
            }
            assert_eq!(reference, "Zephyr");
            codex(reference)
        };
        let create = sparse(json!({"operation":"create", "agent":{"name":"new-agent"}}));
        let replace = sparse(json!({"operation":"replace", "predecessor_cutex_session_id":"cutex.old",
            "policy":"close_before_create", "successor":{"name":"new-agent"}}));
        for request in [&create, &replace] {
            let resolved = resolve_with(&store, &director, request, || Ok(creator(&director)), facts).unwrap();
            assert_eq!(resolved.request.operation.bootstrap_spec().unwrap().profile.as_deref(), Some("Zephyr"));
        }
        let explicit = sparse(json!({"operation":"create", "agent":{"name":"new-agent", "profile":"owner-id"}}));
        assert_eq!(resolve_with(&store, &director, &explicit, || Ok(creator(&director)), facts)
            .unwrap_err().code, "antigravity_owner_only");

        let variant = sparse(json!({"operation":"create", "agent":{"name":"new-agent", "variant":"dsh"}}));
        let unavailable_variant = |reference: &str| {
            assert_eq!(reference, "owner-id", "an explicit variant failure must not try another Profile");
            Err(refuse("variant_runtime_unavailable", "Variant unavailable"))
        };
        assert_eq!(resolve_with(&store, &director, &variant, || Ok(creator(&director)), unavailable_variant)
            .unwrap_err().code, "variant_runtime_unavailable");

        profile_scope::save(&store, &project, update(1, &["owner-id"])).unwrap();
        assert_eq!(resolve_with(&store, &director, &create, || Ok(creator(&director)), facts)
            .unwrap_err().code, "project_profile_selection_required");
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Store a Human-reviewed v2 intent for `request` (its action id).
    fn store_intent(store: &super::super::AgentManagementStore, director: &CutexSessionId, request: AgentManagementRequest) {
        let sha = |c: &str| Sha256::new(c.repeat(64)).unwrap();
        let review = super::super::BootstrapIntentReview {
            version: 2,
            request,
            director: director.clone(),
            authority_sha256: sha("a"),
            store_revision: 1,
            native_home: "native".into(),
            bundle_manifest: "bundle.json".into(),
            bundle_sha256: sha("b"),
            configuration: crate::launch::stock::StockConfiguration {
                effort_fallback: None,
                selected_projection: None,
                private_chatgpt_auth: None,
                profile_name: "Zephyr".into(),
                profile_id: uuid::Uuid::nil().to_string(),
                inherited: false,
                profile_sha256: sha("c"),
                account_sha256: sha("d"),
                model: "Zephyr-model".into(),
                reasoning: None,
            reasoning_resolution: None,
                model_provider: "openai".into(),
                provider: crate::launch::stock::DummyProvider {
                    name: "n".into(),
                    base_url: "http://127.0.0.1:1/v1".into(),
                    wire_api: "responses".into(),
                    requires_openai_auth: false,
                    supports_websockets: false,
                },
                sandbox: "workspace-write".into(),
                approval: "on-request".into(),
                approvals_reviewer: None,
                network_access: false,
                writable_roots: Vec::new(),
            },
            runtime_groups: Vec::new(),
            expires_at_unix: chrono::Utc::now().timestamp() + 3600,
            job_mcp: None,
        };
        store
            .with_state(true, |mut state| {
                state.bootstrap_intents.insert(review.request.action_id.clone(), review);
                Ok((state, (), true))
            })
            .unwrap();
        store.snapshot().unwrap();
    }

    fn no_sparse_side_effects(store: &super::super::AgentManagementStore) {
        let snapshot = store.snapshot().unwrap();
        assert!(snapshot.sparse_requests.is_empty(), "{:?}", snapshot.sparse_requests.keys().collect::<Vec<_>>());
        assert!(snapshot.actions.is_empty());
    }

    /// R1 (review 2026-10-11): a sparse call that references a reviewed
    /// intent must match it (operation, project, predecessor / policy,
    /// explicit fields, task); only omitted fields take the reviewed values.
    /// A Create naming the reviewed Replace's successor must not turn into
    /// that Replace (which would close the predecessor).
    #[test]
    fn an_intent_reference_must_match_the_reviewed_operation_and_fields() {
        let director = session("d1");
        let (root, store, project) = project_store(&director);
        let mut reviewed = resolve_request(
            &sparse(json!({"action_id":"intent-r","operation":"replace","predecessor_cutex_session_id":"cutex.old",
                "policy":"close_before_create","successor":{"name":"new-agent"},"bootstrap_intent":"intent-r"})),
            &caller(),
            codex,
        )
        .unwrap();
        reviewed.project_id = Some(project.clone());
        store_intent(&store, &director, reviewed.clone());
        let resolve = |body: serde_json::Value| {
            let mut body = body;
            body["action_id"] = json!("intent-r");
            body["bootstrap_intent"] = json!("intent-r");
            resolve_with(&store, &director, &sparse(body), || Ok(creator(&director)), codex)
        };
        let replace = |extra: serde_json::Value| {
            let mut body = json!({"operation":"replace","predecessor_cutex_session_id":"cutex.old",
                "policy":"close_before_create","successor":{"name":"new-agent"}});
            for (key, value) in extra.as_object().unwrap() {
                if key == "successor" {
                    body["successor"].as_object_mut().unwrap().extend(value.as_object().unwrap().clone());
                } else {
                    body[key] = value.clone();
                }
            }
            body
        };
        for (label, body) in [
            ("create of a reviewed replace", json!({"operation":"create","agent":{"name":"new-agent"}})),
            ("other predecessor", replace(json!({"predecessor_cutex_session_id":"cutex.other"}))),
            ("other policy", replace(json!({"policy":"keep_old"}))),
            ("other project", replace(json!({"project_id":"p-2"}))),
            ("other name", replace(json!({"successor":{"name":"else"}}))),
            ("other model", replace(json!({"successor":{"model":"glm-9"}}))),
            ("other reasoning", replace(json!({"successor":{"reasoning":"max"}}))),
            ("other sandbox", replace(json!({"successor":{"sandbox":"read-only"}}))),
            ("other approval", replace(json!({"successor":{"approval_policy":"never"}}))),
            ("other cwd", replace(json!({"successor":{"cwd":if cfg!(windows) { "F:\\else" } else { "/else" }}}))),
            ("pin not reviewed", replace(json!({"successor":{"pin":true}}))),
            ("task not reviewed", replace(json!({"task":"do something else"}))),
        ] {
            let error = resolve(body).expect_err(label);
            assert_eq!(error.code, "bootstrap_intent_conflict", "{label}: {}", error.detail);
        }
        let error = resolve(replace(json!({"successor":{"profile":"Other"}}))).unwrap_err();
        assert_eq!(error.code, "bootstrap_intent_conflict");
        assert!(error.detail.contains("has another account"), "{}", error.detail);
        // Omitted fields take the reviewed values; explicit equal ones (an
        // alias included) are accepted.
        let same = resolve(replace(json!({"project_id":"p-1","successor":{"profile":"zephyr-id","model":"Zephyr-model",
            "sandbox":"workspace-write","approval_policy":"on-failure","cwd":caller().cwd}})))
        .unwrap();
        assert_eq!(same.request, reviewed);
        assert_eq!(resolve(replace(json!({}))).unwrap().request, reviewed);
        no_sparse_side_effects(&store);
        std::fs::remove_dir_all(root).unwrap();
    }

    /// R2 (review 2026-10-11): an unauthorized caller's sparse call binds
    /// nothing, so the Director can still use the same action_id; a
    /// reviewed intent binds only for its Director.
    #[test]
    fn an_unauthorized_caller_cannot_bind_another_directors_action_id() {
        let director = session("d1");
        let intruder = session("e1");
        let (root, store, project) = project_store(&director);
        let request = sparse(json!({"action_id":"planned","project_id":"p-1","operation":"create","agent":{"name":"quokka"}}));
        let resolved = resolve_with(&store, &intruder, &request, || Ok(creator(&intruder)), codex).unwrap();
        let error = record_with(&store, &intruder, resolved).unwrap_err();
        assert_eq!(error.code, "not_authorized_director", "{}", error.detail);
        no_sparse_side_effects(&store);
        let resolved = resolve_with(&store, &director, &request, || Ok(creator(&director)), codex).unwrap();
        let full = record_with(&store, &director, resolved).unwrap();
        assert_eq!(full.project_id.as_ref(), Some(&project));
        assert_eq!(store.snapshot().unwrap().sparse_requests[&AgentActionId::new("planned").unwrap()].caller_cutex_session, director);

        // A reviewed intent: only its Director may bind it.
        let mut reviewed = resolve_request(
            &sparse(json!({"action_id":"intent-c","operation":"create","agent":{"name":"emu"},"bootstrap_intent":"intent-c"})),
            &caller(),
            codex,
        )
        .unwrap();
        reviewed.project_id = Some(project.clone());
        store_intent(&store, &director, reviewed.clone());
        let by_name = sparse(json!({"action_id":"intent-c","operation":"create","agent":{"name":"emu"},"bootstrap_intent":"intent-c"}));
        let resolved = resolve_with(&store, &intruder, &by_name, || Ok(creator(&intruder)), codex);
        if let Ok(resolved) = resolved {
            assert_eq!(record_with(&store, &intruder, resolved).unwrap_err().code, "bootstrap_intent_conflict");
        }
        assert!(!store.snapshot().unwrap().sparse_requests.contains_key(&AgentActionId::new("intent-c").unwrap()));
        let resolved = resolve_with(&store, &director, &by_name, || Ok(creator(&director)), codex).unwrap();
        assert_eq!(record_with(&store, &director, resolved).unwrap(), reviewed);
        std::fs::remove_dir_all(root).unwrap();
    }

    /// R4 (review 2026-10-11): admission (what the route runs before the
    /// launch policy / approval gate) binds the first resolution, so the
    /// retry after an owner approval gets the request that approval was
    /// asked for even though the profile default changed while it waited.
    #[test]
    fn the_first_resolution_is_frozen_before_the_approval_gate() {
        let director = session("d1");
        let (root, store, _) = project_store(&director);
        let request = sparse(json!({"action_id":"needs-approval","operation":"create","agent":{"name":"quokka"}}));
        let first = admit_with(&store, &director, &request, || Ok(creator(&director)), codex).unwrap();
        let AgentOperation::Create { spec, .. } = &first.request.operation else { panic!() };
        assert_eq!(spec.model, "Zephyr-model");
        // The gate answered approval_required here; the owner changes the
        // profile default, then approves; the caller retries exactly.
        let approval_digest = |request: &AgentManagementRequest| {
            crate::approvals::request_digest(&json!({"project_id": request.project_id, "operation": request.operation}))
        };
        let retry = admit_with(&store, &director, &request, || panic!("frozen: caller not read"), |name| {
            Ok(ProfileFacts { name: name.into(), claude: false, default_model: Some("changed-default".into()), ..Default::default() })
        })
        .unwrap();
        assert_eq!(retry.request, first.request);
        assert_eq!(retry.sparse_sha256, first.sparse_sha256);
        assert_eq!(approval_digest(&retry.request), approval_digest(&first.request));
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Design 041: "auto:<provider>" is picked once; the stored resolution
    /// (what a retry replays and an older release reads) names the picked
    /// profile, never "auto:…", and a refused pick binds nothing.
    #[test]
    fn an_auto_profile_is_picked_once_and_stored_by_name() {
        use crate::management::v2::profile_auto_pick::{PickRefusal, ProfilePick, Resolution};
        let director = session("d1");
        let (root, store, _) = project_store(&director);
        let request = sparse(json!({"action_id":"auto-1","operation":"create","agent":{"name":"numbat","profile":"auto:anthropic"}}));
        let explanation = ProfilePick {
            requested: "auto:anthropic".into(),
            provider: "anthropic".into(),
            picked: "AlphaProfile".into(),
            picked_id: "id-AlphaProfile".into(),
            rule: "only_candidate".into(),
            reason: "AlphaProfile: the only candidate".into(),
            model: None,
            effort: None,
            candidates: Vec::new(),
            excluded: Vec::new(),
            at: "2026-10-23T00:00:00+00:00".into(),
        };
        let mut pick = None;
        let first = admit_with(&store, &director, &request, || Ok(creator(&director)), |requested| {
            assert_eq!(requested, "auto:anthropic");
            auto_profile_facts(requested, |_| Ok(Resolution::Picked(explanation.clone())), &mut pick, codex)
        })
        .unwrap();
        assert_eq!(pick.as_ref().map(|pick| pick.picked.as_str()), Some("AlphaProfile"));
        let AgentOperation::Create { spec, .. } = &first.request.operation else { panic!() };
        assert_eq!(spec.profile.as_deref(), Some("AlphaProfile"));
        let stored = serde_json::to_string(&store.snapshot().unwrap().sparse_requests[&AgentActionId::new("auto-1").unwrap()]).unwrap();
        assert!(stored.contains("\"AlphaProfile\"") && !stored.contains("auto:anthropic"), "{stored}");
        // The retry replays the stored pick: no new pick, no profile read.
        let retry = admit_with(&store, &director, &request, || panic!("frozen"), |_| panic!("not re-picked")).unwrap();
        assert_eq!(retry.request, first.request);
        // Bare "auto" (and any refused pick) binds nothing.
        let bare = sparse(json!({"action_id":"auto-2","operation":"create","agent":{"name":"wombat","profile":"auto"}}));
        let mut none = None;
        let refused = admit_with(&store, &director, &bare, || Ok(creator(&director)), |requested| {
            let refuse_bare = |_: &str| Err(PickRefusal { code: "provider_required", detail: "pass auto:<provider>".into() });
            auto_profile_facts(requested, refuse_bare, &mut none, codex)
        })
        .unwrap_err();
        assert_eq!(refused.code, "provider_required");
        assert!(none.is_none());
        assert!(!store.snapshot().unwrap().sparse_requests.contains_key(&AgentActionId::new("auto-2").unwrap()));
        // An ordinary name is looked up as before.
        let mut ordinary = None;
        let facts = auto_profile_facts("Zephyr", |_| Ok(Resolution::Profile), &mut ordinary, codex).unwrap();
        assert_eq!((facts.name.as_str(), ordinary.is_none()), ("Zephyr", true));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn sparse_wire_is_strict_and_its_digest_is_canonical() {
        for bad in [
            json!({"schema":SPARSE_SCHEMA,"action_id":"a","operation":"create","agent":{"name":"x"},"spec":{}}),
            json!({"schema":SPARSE_SCHEMA,"action_id":"a","operation":"create","agent":{"name":"x","groups":[]}}),
            json!({"schema":SPARSE_SCHEMA,"action_id":"a","operation":"close","cutex_session_id":"cutex.x"}),
            json!({"schema":"cutex/agent-management/v1","action_id":"a","operation":"create","agent":{"name":"x"}}),
        ] {
            assert!(serde_json::from_value::<SparseAgentManagementRequest>(bad.clone()).is_err(), "{bad}");
        }
        let a = sparse(json!({"operation":"create","agent":{"name":"x","pin":false},"task":"t"}));
        let b = sparse(json!({"task":"t","agent":{"name":"x"},"operation":"create"}));
        assert_eq!(a.digest().unwrap(), b.digest().unwrap());
        assert!(is_sparse_body(serde_json::to_vec(&a).unwrap().as_slice()));
    }
}

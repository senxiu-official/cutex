//! Local Personal Assistant authority over persistent, unassigned agents.

use super::{fault, require, Assistant, Store};
use crate::agent_bus::model::AgentRegistrationClass;
use crate::agent_management::{
    AgentActionId, AgentArchiveKind, AgentArchiveOperation, AgentArchiveReceipt,
    AgentArchiveRequest, AgentArchiveReview, AgentArchiveRuntime, AgentArchiveStage,
    AgentManagementError, AgentManagementProvider, AgentManagementSnapshot,
    ArchiveAuthorizationBoundary,
};
use crate::role_revision::CutexSessionId;
use crate::session::model::{CutexSessionRecord, SessionCreatedBy};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Role {
    None,
    Observe,
    Manage,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Policy {
    pub own_agents: Role,
    #[serde(default)]
    pub agents: BTreeMap<CutexSessionId, Role>,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            own_agents: Role::Manage,
            agents: BTreeMap::new(),
        }
    }
}

impl Policy {
    pub(super) fn validate(&self) -> anyhow::Result<()> {
        require(self.agents.len() <= 256, "scope_too_large")
    }
}

fn belongs_to_project(directory: &AgentManagementSnapshot, target: &CutexSessionId) -> bool {
    if let Some(membership) = directory.current_project_memberships.get(target) {
        return membership.project_id.is_some();
    }
    // A retired legacy project member can have no active membership projection.
    // Require an explicit roster detachment before standalone authority applies.
    directory
        .agents
        .get(target)
        .is_some_and(|agent| agent.project_id.is_some())
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
enum Origin {
    CreatedByAssistant,
    OwnerSelection,
}

fn role(
    row: &Assistant,
    directory: &AgentManagementSnapshot,
    record: &CutexSessionRecord,
    host_name: &str,
) -> Option<(Role, Origin)> {
    let target = CutexSessionId::new(record.cutex_session_id.as_str()).ok()?;
    let actor = row.session_id.as_deref()?;
    if target.as_str() == actor
        || record.registration_class != AgentRegistrationClass::Persistent
        || !crate::runtime::lifecycle::cutex_session_host_is_local(&record.host_id, host_name)
        || record
            .creation_action
            .as_deref()
            .is_some_and(|action| action.starts_with("human-agent:personal-assistant-"))
        || belongs_to_project(directory, &target)
    {
        return None;
    }
    let created_here = !record.host_id.trim().is_empty()
        && matches!(&record.created_by, Some(SessionCreatedBy::Agent { cutex_session_id, .. }) if cutex_session_id.as_str() == actor);
    let policy = row.standalone_agents.as_ref();
    if let Some(&role) = policy.and_then(|policy| policy.agents.get(&target)) {
        return (role != Role::None).then_some((
            role,
            if created_here {
                Origin::CreatedByAssistant
            } else {
                Origin::OwnerSelection
            },
        ));
    }
    let role = policy.map_or(Role::Manage, |policy| policy.own_agents);
    (created_here && role != Role::None).then_some((role, Origin::CreatedByAssistant))
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct AgentRef {
    pub instance_id: String,
    pub session_id: CutexSessionId,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AgentView {
    pub target: AgentRef,
    pub formal_name: Option<String>,
    pub display_name: String,
    pub revision: u64,
    pub runtime_generation: u64,
    pub role: Role,
    origin: Origin,
    pub archive_kind: Option<AgentArchiveKind>,
    pub last_seen_at: Option<String>,
}

fn view(
    row: &Assistant,
    directory: &AgentManagementSnapshot,
    record: &CutexSessionRecord,
    host_name: &str,
) -> Option<AgentView> {
    let (role, origin) = role(row, directory, record, host_name)?;
    let session_id = CutexSessionId::new(record.cutex_session_id.as_str()).ok()?;
    // Legacy Close can leave an archived row whose reversibility is unknown.
    // Keep it visible while refusing standalone Restore and Delete.
    let archive_kind = crate::agent_management::agent_archive_disposition(directory, record)
        .ok()
        .map(|disposition| disposition.archive_kind);
    let formal_name = record.formal_agent_name.clone();
    let display_name = record
        .display_name_override
        .as_deref()
        .or(formal_name.as_deref())
        .or(record.display_name_hint.as_deref())
        .unwrap_or(session_id.as_str())
        .to_owned();
    Some(AgentView {
        target: AgentRef {
            instance_id: row.config.home_instance_id.clone(),
            session_id,
        },
        formal_name,
        display_name,
        revision: record.durable_revision(),
        runtime_generation: record.runtime_generation,
        role,
        origin,
        archive_kind,
        last_seen_at: record.last_seen_at.clone(),
    })
}

pub const SEARCH: &str = "pa_standalone_search";
pub const FEATURE: &str = "personal-assistants-standalone-v1";
pub const PREVIEW: &str = "pa_standalone_preview";
pub const ARCHIVE: &str = "pa_standalone_archive";
pub const BATCH: &str = "pa_standalone_batch";

const BATCH_APPROVAL: crate::approvals::ApprovalKind =
    crate::approvals::ApprovalKind::PersonalAssistantStandaloneBatch;

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Filter {
    #[serde(default)]
    query: String,
    #[serde(default)]
    archived: bool,
    #[serde(default)]
    created_by_assistant: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct SearchRequest {
    #[serde(default)]
    filter: Filter,
    cursor: Option<String>,
    limit: Option<usize>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Cursor {
    instance_id: String,
    assistant_id: String,
    assistant_revision: u64,
    directory_revision: u64,
    filter_digest: String,
    session_cursor: String,
    session_snapshot: String,
}

pub(super) fn search(
    store: &Store,
    caller: &super::project_admin::VerifiedCaller,
    request: SearchRequest,
) -> anyhow::Result<serde_json::Value> {
    let row = store.get(caller.assistant_id())?;
    row.require_active()?;
    let limit = request.limit.unwrap_or(30);
    require((1..=100).contains(&limit), "invalid_limit")?;
    require(request.filter.query.len() <= 256, "invalid_query")?;
    let digest = crate::approvals::request_digest(&serde_json::to_value(&request.filter)?);
    let cursor = request
        .cursor
        .as_deref()
        .map(|encoded| {
            require(encoded.len() <= 4096, "invalid_cursor")?;
            let decoded = URL_SAFE_NO_PAD
                .decode(encoded)
                .map_err(|_| fault("invalid_cursor"))?;
            serde_json::from_slice::<Cursor>(&decoded).map_err(|_| fault("invalid_cursor"))
        })
        .transpose()?;
    let host_name = crate::platform::host::current_host_name();
    super::host::read_directory(|directory| {
        caller.revalidate_in(directory)?;
        if let Some(cursor) = &cursor {
            require(
                cursor.instance_id == row.config.home_instance_id
                    && cursor.assistant_id == row.id
                    && cursor.filter_digest == digest,
                "invalid_cursor",
            )?;
            require(
                cursor.assistant_revision == row.revision
                    && cursor.directory_revision == directory.store_revision,
                "revision_conflict",
            )?;
        }
        let page = crate::session::store::session_page_at(
            &crate::session::store::cutex_sessions_path()?,
            request.filter.archived,
            cursor.as_ref().map(|cursor| cursor.session_cursor.as_str()),
            crate::store::PageBudget {
                max_rows: limit,
                max_bytes: 256 * 1024,
            },
        )?;
        if let Some(cursor) = &cursor {
            require(
                page.as_ref()
                    .is_some_and(|page| page.change_cursor.encode() == cursor.session_snapshot),
                "revision_conflict",
            )?;
        }
        let next_cursor = page
            .as_ref()
            .and_then(|page| {
                page.next
                    .as_ref()
                    .map(|next| (next, page.change_cursor.encode()))
            })
            .map(|(next, session_snapshot)| {
                serde_json::to_vec(&Cursor {
                    instance_id: row.config.home_instance_id.clone(),
                    assistant_id: row.id.clone(),
                    assistant_revision: row.revision,
                    directory_revision: directory.store_revision,
                    filter_digest: digest,
                    session_cursor: next.clone(),
                    session_snapshot,
                })
                .map(|bytes| URL_SAFE_NO_PAD.encode(bytes))
            })
            .transpose()?;
        let needle = request.filter.query.trim().to_lowercase();
        let agents: Vec<_> = page
            .into_iter()
            .flat_map(|page| page.rows)
            .filter_map(|record| view(&row, directory, &record, &host_name))
            .filter(|agent| {
                !request.filter.created_by_assistant || agent.origin == Origin::CreatedByAssistant
            })
            .filter(|agent| {
                agent.display_name.to_lowercase().contains(&needle)
                    || agent
                        .formal_name
                        .as_deref()
                        .is_some_and(|name| name.to_lowercase().contains(&needle))
                    || agent
                        .target
                        .session_id
                        .as_str()
                        .to_lowercase()
                        .contains(&needle)
            })
            .collect();
        require(
            store.get(&row.id)?.revision == row.revision,
            "revision_conflict",
        )?;
        Ok(
            serde_json::json!({"instanceId":row.config.home_instance_id, "agents":agents,
            "nextCursor":next_cursor, "scope":"local"}),
        )
    })
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Operation {
    Archive,
    Restore,
    DeleteArchived,
}

impl Operation {
    fn available(self, agent: &AgentView) -> bool {
        agent.role == Role::Manage
            && match self {
                Self::Archive => agent.archive_kind == Some(AgentArchiveKind::Active),
                Self::Restore | Self::DeleteArchived => {
                    agent.archive_kind == Some(AgentArchiveKind::Soft)
                }
            }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct PreviewRequest {
    operation: Operation,
    targets: Vec<AgentRef>,
}

pub(super) fn preview(
    store: &Store,
    caller: &super::project_admin::VerifiedCaller,
    request: PreviewRequest,
) -> anyhow::Result<serde_json::Value> {
    let row = store.get(caller.assistant_id())?;
    row.require_active()?;
    let count = request.targets.len();
    require((1..=20).contains(&count), "invalid_limit")?;
    super::host::read_directory(|directory| {
        caller.revalidate_in(directory)?;
        let mut seen = std::collections::BTreeSet::new();
        let mut items = Vec::with_capacity(count);
        for target in &request.targets {
            require(seen.insert(&target.session_id), "invalid_arguments")?;
            let agent = scoped_view(&row, directory, target)?;
            let available = request.operation.available(&agent);
            items.push(serde_json::json!({"agent":agent,"available":available}));
        }
        require(
            store.get(&row.id)?.revision == row.revision,
            "revision_conflict",
        )?;
        Ok(
            serde_json::json!({"instanceId":row.config.home_instance_id,"operation":request.operation,
            "ownerConfirmationRequired":count > 1 || request.operation == Operation::DeleteArchived,
            "expectedAssistantRevision":row.revision,"items":items}),
        )
    })
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArchiveRequest {
    action_id: String,
    expected_assistant_revision: u64,
    operation: Operation,
    target: AgentRef,
    expected_revision: u64,
    expected_runtime_generation: u64,
}

pub type ArchiveExecutor =
    fn(&super::project_admin::VerifiedCaller, ArchiveRequest) -> anyhow::Result<serde_json::Value>;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct BatchRequest {
    action_id: String,
    expected_assistant_revision: u64,
    operation: Operation,
    targets: Vec<VersionedTarget>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct VersionedTarget {
    target: AgentRef,
    expected_revision: u64,
    expected_runtime_generation: u64,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct BatchPlan {
    pub assistant_id: String,
    pub actor_session_id: String,
    pub instance_id: String,
    pub action_id: String,
    assistant_revision: u64,
    pub operation: Operation,
    pub items: Vec<AgentView>,
}

impl BatchPlan {
    pub(crate) fn confirmation_phrase(&self) -> Option<String> {
        (self.operation == Operation::DeleteArchived)
            .then(|| format!("DELETE {} ARCHIVED AGENTS", self.items.len()))
    }

    pub(crate) fn from_card(card: &crate::approvals::ApprovalRecord) -> anyhow::Result<Self> {
        require(
            card.kind == BATCH_APPROVAL
                && card.request_sha256 == crate::approvals::request_digest(&card.details),
            "action_conflict",
        )?;
        let plan: Self = serde_json::from_value(card.details["plan"].clone())?;
        require(
            card.requester_cutex_session_id == plan.actor_session_id
                && plan.instance_id == crate::management::instance::instance_id()
                && (1..=20).contains(&plan.items.len()),
            "action_conflict",
        )?;
        Ok(plan)
    }

    pub(crate) fn authorize_owner_delete(
        &self,
        card: &crate::approvals::ApprovalRecord,
    ) -> anyhow::Result<()> {
        use crate::approvals::ApprovalState;
        let phrase = self
            .confirmation_phrase()
            .ok_or_else(|| fault("invalid_arguments"))?;
        require(
            crate::management::users::caller_is_explicit_owner()
                && card.kind == BATCH_APPROVAL
                && card.state == ApprovalState::Approved
                && card
                    .decided_by
                    .as_ref()
                    .is_some_and(|decider| decider.by == "owner")
                && !card.auto_decision
                && card.note.as_deref() == Some(phrase.as_str()),
            "owner_required",
        )?;
        require(
            card.details == self.details()
                && card.request_sha256 == crate::approvals::request_digest(&card.details),
            "action_conflict",
        )
    }

    fn details(&self) -> serde_json::Value {
        serde_json::json!({"plan":self,"confirmationPhrase":self.confirmation_phrase()})
    }

    pub(crate) fn check_delete_target(&self, item: &AgentView) -> anyhow::Result<()> {
        require(
            self.operation == Operation::DeleteArchived,
            "invalid_arguments",
        )?;
        let row = Store::open_default()?.get(&self.assistant_id)?;
        require(
            row.session_id.as_deref() == Some(self.actor_session_id.as_str())
                && row.config.home_instance_id == self.instance_id,
            "assistant_required",
        )?;
        super::host::read_directory(|directory| {
            let current = scoped_view(&row, directory, &item.target)?;
            require(
                self.operation.available(&current)
                    && current.revision == item.revision
                    && current.runtime_generation == item.runtime_generation,
                "standalone_archive_authority_changed",
            )
        })
    }

    fn result_key(&self) -> String {
        format!(
            "pa-standalone-result:{}",
            crate::approvals::request_digest(&serde_json::json!(self))
        )
    }

    pub(crate) fn record_delete_result(
        &self,
        result: serde_json::Value,
    ) -> anyhow::Result<serde_json::Value> {
        require(
            self.operation == Operation::DeleteArchived,
            "invalid_arguments",
        )?;
        Store::open_default()?.action(
            &self.actor_session_id,
            &self.result_key(),
            "standaloneBatchDeleted",
            self,
            |_| {
                Ok((
                    self.assistant_id.clone(),
                    result.clone(),
                    serde_json::json!({"actionId":self.action_id,"items":result["items"]}),
                ))
            },
        )
    }

    fn read_delete_result(&self, store: &Store) -> anyhow::Result<Option<serde_json::Value>> {
        use rusqlite::OptionalExtension;
        let bytes: Option<String> = store.connection()?.query_row(
            "SELECT p.reply FROM pa_actions p WHERE p.actor=?1 AND p.action=?2 AND EXISTS (
             SELECT 1 FROM pa_audit a WHERE a.actor=p.actor AND a.action=p.action AND a.assistant=?3 AND a.verb='standaloneBatchDeleted')",
            rusqlite::params![self.actor_session_id,self.result_key(),self.assistant_id], |row| row.get(0),
        ).optional()?;
        bytes
            .map(|bytes| serde_json::from_str(&bytes).map_err(Into::into))
            .transpose()
    }
}

pub(super) fn batch(
    store: &Store,
    caller: &super::project_admin::VerifiedCaller,
    request: BatchRequest,
    execute: ArchiveExecutor,
) -> anyhow::Result<serde_json::Value> {
    use crate::approvals::{ApprovalRequest, ApprovalStore, GateOutcome};
    require((1..=20).contains(&request.targets.len()), "invalid_limit")?;
    let actor = caller.session_id().as_str();
    let plan: BatchPlan = super::host::with_directory(|directory| {
        caller.revalidate_in(directory)?;
        store.action(
            actor,
            &request.action_id,
            "standaloneBatchPlan",
            &request,
            |tx| {
                let row = Store::read(tx, caller.assistant_id())?;
                require(
                    row.revision == request.expected_assistant_revision,
                    "revision_conflict",
                )?;
                let mut seen = std::collections::BTreeSet::new();
                let mut items = Vec::with_capacity(request.targets.len());
                for item in &request.targets {
                    require(seen.insert(&item.target.session_id), "invalid_arguments")?;
                    let agent = scoped_view(&row, directory, &item.target)?;
                    require(
                        request.operation.available(&agent),
                        "standalone_agent_operation_unavailable",
                    )?;
                    require(
                        agent.revision == item.expected_revision
                            && agent.runtime_generation == item.expected_runtime_generation,
                        "revision_conflict",
                    )?;
                    items.push(agent);
                }
                let plan = BatchPlan {
                    assistant_id: row.id,
                    actor_session_id: actor.into(),
                    instance_id: row.config.home_instance_id,
                    action_id: request.action_id.clone(),
                    assistant_revision: row.revision,
                    operation: request.operation,
                    items,
                };
                let audit =
                    serde_json::json!({"operation":plan.operation,"targetCount":plan.items.len()});
                Ok((plan.assistant_id.clone(), plan, audit))
            },
        )
    })?;
    let row = store.get(caller.assistant_id())?;
    row.require_active()?;
    require(
        row.session_id.as_deref() == Some(actor),
        "assistant_required",
    )?;
    if request.operation == Operation::DeleteArchived {
        if let Some(result) = plan.read_delete_result(store)? {
            return Ok(result);
        }
    }
    let details = plan.details();
    let summary = if request.operation == Operation::DeleteArchived {
        "Permanently delete selected archived standalone agents"
    } else {
        "Change archive state of selected standalone agents"
    };
    let card_request = ApprovalRequest {
        kind: BATCH_APPROVAL,
        reason: "personal_assistant_standalone_batch".into(),
        requester_cutex_session_id: actor.into(),
        requester_name: Some(row.config.name),
        project_id: None,
        summary: summary.into(),
        request_sha256: crate::approvals::request_digest(&details),
        details,
    };
    let approvals = ApprovalStore::open_default()?;
    let outcome = approvals.gate_pa_standalone_batch(card_request, chrono::Utc::now())?;
    let approval = match outcome {
        GateOutcome::Approved(card) => card,
        other => return Ok(other.refusal().expect("a non-approved gate has a refusal")),
    };
    require(
        approval
            .decided_by
            .as_ref()
            .is_some_and(|actor| actor.by == "owner")
            && !approval.auto_decision,
        "owner_required",
    )?;
    if request.operation == Operation::DeleteArchived {
        // The authenticated owner route settles irreversible effects. Agent
        // Bus retries only surface the decision and its receipts.
        return Ok(
            serde_json::json!({"actionId":request.action_id,"approvalId":approval.approval_id,
            "state":"ownerExecution"}),
        );
    }
    let mut results = Vec::with_capacity(plan.items.len());
    for item in plan.items {
        let child_action = format!(
            "pa-standalone-{}",
            crate::approvals::request_digest(&serde_json::json!([&plan.action_id, &item.target,]))
        );
        let result = execute(
            caller,
            ArchiveRequest {
                action_id: child_action,
                expected_assistant_revision: plan.assistant_revision,
                operation: plan.operation,
                target: item.target.clone(),
                expected_revision: item.revision,
                expected_runtime_generation: item.runtime_generation,
            },
        );
        results.push(match result {
            Ok(reply) => reply,
            Err(error) => {
                let (_, code) = super::error_status(&error);
                serde_json::json!({"target":item.target,"complete":false,"code":code})
            }
        });
    }
    Ok(
        serde_json::json!({"actionId":request.action_id,"approvalId":approval.approval_id,"items":results}),
    )
}

pub fn archive(
    caller: &super::project_admin::VerifiedCaller,
    request: ArchiveRequest,
    runtime: &mut dyn AgentArchiveRuntime,
) -> anyhow::Result<serde_json::Value> {
    let operation = match request.operation {
        Operation::Archive => AgentArchiveOperation::Archive,
        Operation::Restore => AgentArchiveOperation::Restore,
        Operation::DeleteArchived => return Err(fault("owner_required")),
    };
    let store = Store::open_default()?;
    let actor = caller.session_id().as_str();
    let effect_id = AgentActionId::new(format!(
        "pa-standalone-{}",
        crate::approvals::request_digest(&serde_json::json!([
            caller.assistant_id(),
            actor,
            &request.action_id
        ]),)
    ))?;
    let effect = super::host::with_directory(|directory| {
        caller.revalidate_in(directory)?;
        store.action(
            actor,
            &request.action_id,
            "standaloneArchivePlan",
            &request,
            |tx| {
                let row = Store::read(tx, caller.assistant_id())?;
                require(
                    row.revision == request.expected_assistant_revision,
                    "revision_conflict",
                )?;
                let agent = scoped_view(&row, directory, &request.target)?;
                require(
                    request.operation.available(&agent),
                    "standalone_agent_operation_unavailable",
                )?;
                require(
                    agent.revision == request.expected_revision
                        && agent.runtime_generation == request.expected_runtime_generation,
                    "revision_conflict",
                )?;
                let frozen = AgentArchiveRequest {
                    action_id: effect_id.clone(),
                    reason: Some("personal_assistant_standalone".into()),
                    review: AgentArchiveReview {
                        cutex_session_id: agent.target.session_id,
                        formal_name: agent.formal_name.unwrap_or_default(),
                        operation,
                        current_project_id: None,
                        revision: agent.revision,
                        runtime_generation: agent.runtime_generation,
                    },
                };
                Ok((
                    row.id,
                    frozen,
                    serde_json::json!({"operation":request.operation,"target":request.target}),
                ))
            },
        )
    })?;
    let provider = AgentManagementProvider::open_default()?;
    let path = crate::session::store::cutex_sessions_path()?;
    let check = |directory: &AgentManagementSnapshot, before_effect: bool| -> anyhow::Result<()> {
        caller.revalidate_in(directory)?;
        let row = store.get(caller.assistant_id())?;
        let agent = scoped_view(&row, directory, &request.target)?;
        require(
            request.operation.available(&agent),
            "standalone_agent_operation_unavailable",
        )?;
        require(
            agent.runtime_generation == effect.review.runtime_generation
                && (!before_effect || agent.revision == effect.review.revision),
            "revision_conflict",
        )
    };
    let read_prior = || {
        super::host::read_directory(|directory| {
            caller.revalidate_in(directory)?;
            let row = store.get(caller.assistant_id())?;
            scoped_view(&row, directory, &request.target)?;
            read_archive_receipt(directory, &path, &effect)
        })
    };
    if let Some(receipt) = read_prior()? {
        return Ok(archive_reply(&request, &receipt));
    }
    let receipt = provider.execute_authorized_agent_archive_rechecked(
        &path,
        &effect,
        runtime,
        |boundary, directory, _, _| {
            if directory
                .agent_archive_actions
                .get(&effect.action_id)
                .is_some()
                && boundary == ArchiveAuthorizationBoundary::Admit
            {
                return Err(AgentManagementError::Conflict(
                    "standalone_archive_already_started",
                ));
            }
            check(
                directory,
                matches!(
                    boundary,
                    ArchiveAuthorizationBoundary::Admit | ArchiveAuthorizationBoundary::Prepare
                ),
            )
            .map_err(|_| AgentManagementError::Conflict("standalone_archive_authority_changed"))
        },
        |directory, commit| {
            caller.revalidate_in(directory)?;
            let mut db = store.connection()?;
            let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let row = Store::read(&tx, caller.assistant_id())?;
            let agent = scoped_view(&row, directory, &request.target)?;
            require(
                request.operation.available(&agent)
                    && agent.runtime_generation == effect.review.runtime_generation,
                "standalone_archive_authority_changed",
            )?;
            commit()?;
            tx.commit()?;
            Ok(())
        },
    );
    let receipt = match receipt {
        Ok(receipt) => receipt,
        Err(AgentManagementError::Conflict("standalone_archive_already_started")) => read_prior()?
            .ok_or(AgentManagementError::Conflict(
                "standalone_archive_already_started",
            ))?,
        Err(error) => return Err(error.into()),
    };
    Ok(archive_reply(&request, &receipt))
}

fn read_archive_receipt(
    directory: &AgentManagementSnapshot,
    path: &std::path::Path,
    effect: &AgentArchiveRequest,
) -> anyhow::Result<Option<AgentArchiveReceipt>> {
    let prior = crate::session::store::archive_receipt_at(path, effect.action_id.as_str())?
        .or_else(|| {
            directory
                .agent_archive_actions
                .get(&effect.action_id)
                .cloned()
        });
    require(
        prior
            .as_ref()
            .is_none_or(|receipt| receipt.request == *effect),
        "action_conflict",
    )?;
    Ok(prior)
}

fn archive_reply(request: &ArchiveRequest, receipt: &AgentArchiveReceipt) -> serde_json::Value {
    // Canonical receipts embed a complete session record. Project only the
    // lifecycle result, never runtime launch configuration or paths.
    serde_json::json!({"actionId":request.action_id,"target":request.target,"operation":request.operation,
        "stage":receipt.stage,"complete":receipt.stage == AgentArchiveStage::Committed,
        "outcomeUnknown":receipt.stage == AgentArchiveStage::Uncertain,
        "archiveKind":receipt.archive_kind,"revision":receipt.result.as_ref().map(|row|row.durable_revision())})
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_management::{CurrentProjectMembership, ProjectId};
    use crate::role_revision::Rfc3339;

    #[test]
    fn origin_and_owner_scope_do_not_extend_to_project_members_or_other_hosts() {
        let root =
            std::env::temp_dir().join(format!("pa-standalone-{}", uuid::Uuid::new_v4().simple()));
        let store = Store::open(&root).unwrap();
        let row = store
            .begin(
                "owner",
                "new",
                super::super::Config {
                    name: "Fixture assistant".into(),
                    profile: "fixture".into(),
                    home_instance_id: "fixture-instance".into(),
                    project_ids: Default::default(),
                },
                |_| Ok(()),
            )
            .unwrap();
        let actor = CutexSessionId::new("cutex.fixture-pa").unwrap();
        let mut row = store.bind(&row.id, actor.as_str()).unwrap();
        let target = CutexSessionId::new("cutex.fixture-agent").unwrap();
        let mut record = CutexSessionRecord::new(
            target.as_str().into(),
            None,
            "fixture-host".into(),
            root.to_string_lossy().into_owned(),
            None,
        )
        .unwrap();
        record.registration_class = AgentRegistrationClass::Persistent;
        let mut directory = AgentManagementSnapshot::empty();
        assert_eq!(role(&row, &directory, &record, "fixture-host"), None);
        record
            .stamp_created_by_at_creation(Some(&SessionCreatedBy::Agent {
                cutex_session_id: actor,
                role: None,
            }))
            .unwrap();
        assert_eq!(
            role(&row, &directory, &record, "fixture-host"),
            Some((Role::Manage, Origin::CreatedByAssistant))
        );
        row.standalone_agents = Some(Policy {
            own_agents: Role::Observe,
            agents: BTreeMap::new(),
        });
        assert_eq!(
            role(&row, &directory, &record, "fixture-host"),
            Some((Role::Observe, Origin::CreatedByAssistant))
        );
        assert_eq!(role(&row, &directory, &record, "other-host"), None);

        directory.current_project_memberships.insert(
            target.clone(),
            CurrentProjectMembership {
                cutex_session_id: target.clone(),
                project_id: Some(ProjectId::new("fixture-project").unwrap()),
                revision: 1,
                updated_at: Rfc3339::new("2026-12-02T00:30:00Z").unwrap(),
            },
        );
        assert_eq!(role(&row, &directory, &record, "fixture-host"), None);
        drop(store);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn deletion_card_freezes_the_exact_item_and_typed_confirmation() {
        use crate::approvals::{request_digest, ApprovalRequest, ApprovalStore, GateOutcome};
        let root = std::env::temp_dir().join(format!(
            "pa-standalone-card-{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let approvals = ApprovalStore::at(root.join("approvals.json"));
        let instance_id = crate::management::instance::instance_id();
        let plan = BatchPlan {
            assistant_id: "pa-fixture".into(),
            actor_session_id: "cutex.fixture-pa".into(),
            instance_id: instance_id.clone(),
            action_id: "archive-cleanup".into(),
            assistant_revision: 7,
            operation: Operation::DeleteArchived,
            items: vec![AgentView {
                target: AgentRef {
                    instance_id,
                    session_id: CutexSessionId::new("cutex.fixture-item").unwrap(),
                },
                formal_name: Some("Fixture item".into()),
                display_name: "Display label".into(),
                revision: 10,
                runtime_generation: 3,
                role: Role::Manage,
                origin: Origin::OwnerSelection,
                archive_kind: Some(AgentArchiveKind::Soft),
                last_seen_at: None,
            }],
        };
        let details = plan.details();
        let outcome = approvals
            .gate_pa_standalone_batch(
                ApprovalRequest {
                    kind: BATCH_APPROVAL,
                    reason: "fixture".into(),
                    requester_cutex_session_id: plan.actor_session_id,
                    requester_name: None,
                    project_id: None,
                    summary: "Fixture action".into(),
                    request_sha256: request_digest(&details),
                    details,
                },
                chrono::Utc::now(),
            )
            .unwrap();
        let GateOutcome::Pending {
            mut record,
            created: true,
        } = outcome
        else {
            panic!("expected an explicit owner card")
        };
        let restored = BatchPlan::from_card(&record).unwrap();
        assert_eq!(
            restored.confirmation_phrase().as_deref(),
            Some("DELETE 1 ARCHIVED AGENTS")
        );
        assert_eq!(
            restored.items[0].target.session_id.as_str(),
            "cutex.fixture-item"
        );
        {
            use crate::approvals::{ApprovalDecider, ApprovalState};
            let owner = crate::management::users::authenticated_owner_request(true);
            assert!(
                restored.authorize_owner_delete(&record).is_err(),
                "pending cannot delete"
            );
            record.state = ApprovalState::Approved;
            record.decided_by = Some(ApprovalDecider {
                by: "owner".into(),
                connection: None,
                peer: None,
                client: Default::default(),
            });
            record.note = Some("wrong phrase".into());
            assert!(restored.authorize_owner_delete(&record).is_err());
            record.note = restored.confirmation_phrase();
            record.auto_decision = true;
            assert!(restored.authorize_owner_delete(&record).is_err());
            record.auto_decision = false;
            restored.authorize_owner_delete(&record).unwrap();
            drop(owner);
            assert!(
                restored.authorize_owner_delete(&record).is_err(),
                "persisted approval does not authenticate this caller"
            );
        }
        record.details["plan"]["items"][0]["revision"] = serde_json::json!(11);
        assert!(BatchPlan::from_card(&record).is_err());
        drop(approvals);
        let _ = std::fs::remove_dir_all(root);
    }
    #[test]
    fn exact_retry_can_report_interrupted_archive_without_running_it_again() {
        use crate::role_revision::Sha256;
        let session_id = CutexSessionId::new("cutex.fixture-interrupted").unwrap();
        let request = ArchiveRequest {
            action_id: "archive-attempt".into(),
            expected_assistant_revision: 3,
            operation: Operation::Archive,
            target: AgentRef {
                instance_id: "fixture-instance".into(),
                session_id: session_id.clone(),
            },
            expected_revision: 10,
            expected_runtime_generation: 2,
        };
        let effect = AgentArchiveRequest {
            action_id: AgentActionId::new("archive-interrupted").unwrap(),
            reason: None,
            review: AgentArchiveReview {
                cutex_session_id: session_id,
                formal_name: "Fixture".into(),
                operation: AgentArchiveOperation::Archive,
                current_project_id: None,
                revision: 10,
                runtime_generation: 2,
            },
        };
        let mut directory = AgentManagementSnapshot::empty();
        let absent_store = std::env::temp_dir()
            .join(format!("pa-archive-read-{}", uuid::Uuid::new_v4().simple()))
            .join("cutex-sessions.json");
        for stage in [
            AgentArchiveStage::Prepared,
            AgentArchiveStage::Uncertain,
            AgentArchiveStage::StoppedNotArchived,
        ] {
            directory.agent_archive_actions.insert(
                effect.action_id.clone(),
                AgentArchiveReceipt {
                    request: effect.clone(),
                    request_sha256: Sha256::new("0".repeat(64)).unwrap(),
                    stage: stage.clone(),
                    result: None,
                    error: Some("private fixture diagnostic".into()),
                    committed_at: Rfc3339::new("2026-12-02T00:30:00Z").unwrap(),
                    archive_kind: None,
                    restorable: None,
                },
            );
            let prior = read_archive_receipt(&directory, &absent_store, &effect)
                .unwrap()
                .unwrap();
            let reply = archive_reply(&request, &prior);
            assert_eq!(reply["stage"], serde_json::to_value(&stage).unwrap());
            assert_eq!(
                reply["outcomeUnknown"],
                stage == AgentArchiveStage::Uncertain
            );
            assert_eq!(reply["complete"], false);
            assert!(!reply.to_string().contains("private fixture diagnostic"));
        }
        let mut wrong = effect;
        wrong.review.revision += 1;
        assert!(read_archive_receipt(&directory, &absent_store, &wrong).is_err());
    }
}

pub(crate) fn scoped_view(
    row: &Assistant,
    directory: &AgentManagementSnapshot,
    target: &AgentRef,
) -> anyhow::Result<AgentView> {
    row.require_active()?;
    require(
        target.instance_id == row.config.home_instance_id,
        "destination_scope_required",
    )?;
    let record = crate::session::store::shared_session_row(target.session_id.as_str())?
        .ok_or_else(|| fault("standalone_agent_outside_scope"))?;
    view(
        row,
        directory,
        &record,
        &crate::platform::host::current_host_name(),
    )
    .ok_or_else(|| fault("standalone_agent_outside_scope"))
}

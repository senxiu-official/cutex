//! Scoped Personal Assistant project actions. The provider's existing business
//! core commits the effect, truthful actor and terminal receipt together.
use super::*;
use crate::agent_management::{AgentActionId, AgentManagementSnapshot, ManagedAgentSpec};
use crate::personal_assistants::{project_admin as pa, Store};
use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

const RECEIPT_SCHEMA: &str = "cutex.personal-assistant-project-action.v1";

#[cfg(test)]
#[path = "personal_assistant_tests.rs"]
mod tests;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Recorded {
    request_digest: String,
    reply: Value,
}

const CREATION_OUTBOX_PREFIX: &str = "pa-project-creation-outbox:";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct CreationOutbox {
    pub proposal_id: String,
    pub action_id: AgentActionId,
    pub project_id: ProjectId,
    pub director_session: CutexSessionId,
    pub director_epoch: u64,
    pub first_task: Option<String>,
}

impl CreationOutbox {
    fn key(action: &AgentActionId) -> String {
        format!("{CREATION_OUTBOX_PREFIX}{}", action.as_str())
    }

    pub(crate) fn current(snapshot: &AgentManagementSnapshot, action: &AgentActionId) -> Result<Option<Self>> {
        snapshot.extra.get(&Self::key(action)).cloned()
            .map(serde_json::from_value).transpose().map_err(Into::into)
    }
}

pub(super) enum CommitContext<'a> {
    Scoped {
        key: &'a str,
        digest: &'a str,
        request: &'a pa::Request,
        grant: &'a pa::Grant,
    },
    SelfRecord {
        key: &'a str,
        intent: &'a crate::personal_assistants::self_actions::EffectIntent,
        project: &'a ProjectId,
    },
    ApprovedCreation {
        key: &'a str,
        digest: &'a str,
        proposal: &'a pa::creation::Proposal,
        director: Option<&'a ManagedAgentRecord>,
        plan: &'a pa::creation::CreationPlan,
        workspace: &'a str,
    },
}

impl CommitContext<'_> {
    pub(super) fn prepared_workspace(&self, root: &str) -> bool {
        matches!(self, Self::ApprovedCreation { workspace, .. } if *workspace == root)
    }

    pub(super) fn actor(&self) -> Value {
        match self {
            Self::Scoped { grant, .. } => json!({
                "assistantId":grant.assistant_id(),"cutexSessionId":grant.actor_session(),
                "assistantRevision":grant.assistant_revision(),"scopeSince":grant.scope_since(),
            }),
            Self::SelfRecord { intent, .. } => json!({
                "assistantId":intent.target().assistant_id(),"cutexSessionId":intent.target().actor_session(),
                "assistantRevision":intent.expected_assistant_revision(),"source":intent.source(),
            }),
            Self::ApprovedCreation { proposal, .. } => json!({
                "assistantId":proposal.assistant_id(),"cutexSessionId":proposal.session_id(),
                "assistantRevision":proposal.request.expected_assistant_revision,
                "decidedBy":proposal.decision.as_ref().map(|decision| &decision.decided_by),
            }),
        }
    }

    fn finish(
        &self,
        state: &mut super::super::AgentManagementSnapshot,
        result: Value,
    ) -> Result<()> {
        let (key, digest, assistant_id, action_id, project_ref, operation) = match self {
            Self::Scoped {
                key,
                digest,
                request,
                grant,
            } => (
                *key,
                *digest,
                grant.assistant_id(),
                request.action_id.as_str(),
                json!(request.project_ref),
                json!(request.operation),
            ),
            Self::SelfRecord {
                key,
                intent,
                project,
            } => (
                *key,
                intent.digest(),
                intent.target().assistant_id(),
                intent.action_id(),
                json!({"instanceId":intent.target().instance_id(),"projectId":project}),
                serde_json::to_value(intent.operation()?)?,
            ),
            Self::ApprovedCreation { key, digest, proposal, .. } => (
                *key, *digest, proposal.assistant_id(), proposal.request.action_id.as_str(),
                json!(proposal.request.project_ref), json!(proposal.request.operation),
            ),
        };
        let reply = json!({"schema":RECEIPT_SCHEMA,"state":"completed",
            "assistantId":assistant_id,"actor":self.actor(),"actionId":action_id,
            "projectRef":project_ref,"operation":operation,"result":result,"committedAt":now()});
        if state
            .extra
            .insert(
                key.to_owned(),
                serde_json::to_value(Recorded {
                    request_digest: digest.to_owned(),
                    reply,
                })?,
            )
            .is_some()
        {
            anyhow::bail!("duplicate Personal Assistant project receipt");
        }
        Ok(())
    }

    pub(super) fn finish_mutation(
        &self,
        state: &mut super::super::AgentManagementSnapshot,
        mut receipt: HumanManagementProjectMutationReceipt,
    ) -> std::result::Result<HumanManagementProjectMutationReceipt, AgentManagementError> {
        let previous_event = receipt.audit_event.event_id.clone();
        receipt.audit_event.performed_by_human_management = false;
        receipt.audit_event.event_id = format!(
            "personal-assistant:{}:project:{}",
            receipt.action_id, receipt.project_revision
        );
        state.project_audit_events.remove(&previous_event);
        if state
            .project_audit_events
            .insert(
                receipt.audit_event.event_id.clone(),
                receipt.audit_event.clone(),
            )
            .is_some()
        {
            return Err(AgentManagementError::InvalidStore);
        }
        if matches!(self, Self::ApprovedCreation { .. })
            || matches!(self, Self::Scoped { request, .. } if matches!(request.operation, pa::Operation::CreateProject { .. }))
        {
            let presentation = state
                .project_presentations
                .get_mut(&receipt.project_id)
                .ok_or(AgentManagementError::InvalidStore)?;
            presentation.updated_by_human_management = false;
            presentation
                .extra
                .insert("updatedByPersonalAssistant".into(), self.actor());
        }
        state
            .human_management_project_mutations
            .get_mut(&receipt.action_id)
            .ok_or(AgentManagementError::InvalidStore)?
            .receipt = receipt.clone();
        let mut result = json!(receipt);
        if let Self::ApprovedCreation { proposal, director: Some(director), plan, .. } = self {
            let seat = state.projects.get(&receipt.project_id).ok_or(AgentManagementError::InvalidStore)?;
            if seat.authorized_director_session != director.cutex_session_id || seat.authority_epoch != 1 {
                return Err(AgentManagementError::InvalidStore);
            }
            state.agents.get_mut(&director.cutex_session_id).ok_or(AgentManagementError::InvalidStore)?
                .project_id = Some(receipt.project_id.clone());
            let pending = CreationOutbox {
                proposal_id: proposal.approval_id.clone(), action_id: receipt.action_id.clone(),
                project_id: receipt.project_id.clone(), director_session: director.cutex_session_id.clone(),
                director_epoch: seat.authority_epoch, first_task: plan.first_task.clone(),
            };
            let key = CreationOutbox::key(&receipt.action_id);
            let pending = serde_json::to_value(pending).map_err(|_| AgentManagementError::InvalidStore)?;
            if state.extra.insert(key, pending).is_some() {
                return Err(AgentManagementError::InvalidStore);
            }
            result["directorSessionId"] = json!(director.cutex_session_id);
            result["firstTaskDelivery"] = json!(if plan.first_task.is_some() { "pending" } else { "notRequested" });
        } else if matches!(self, Self::ApprovedCreation { .. }) {
            if state.projects.contains_key(&receipt.project_id) {
                return Err(AgentManagementError::InvalidStore);
            }
            result["directorSessionId"] = Value::Null;
            result["firstTaskDelivery"] = json!("notRequested");
        }
        self.finish(state, result)
            .map_err(|_| AgentManagementError::PersistenceUnavailable)?;
        Ok(receipt)
    }

    pub(super) fn admit_staged_director(
        &self,
        state: &mut super::super::AgentManagementSnapshot,
        request: &HumanManagementProjectMutationRequest,
    ) -> std::result::Result<(), AgentManagementError> {
        let Self::ApprovedCreation { director: Some(director), .. } = self else { return Ok(()); };
        let HumanManagementProjectMutationKind::CreateProject { director_cutex_session_id: Some(id), .. } = &request.operation
        else { return Err(AgentManagementError::InvalidStore); };
        if id != &director.cutex_session_id || director.project_id.is_some() || director.retired_at.is_some()
            || state.agents.contains_key(id)
            || state.agents.values().any(|existing| existing.native_session_id == director.native_session_id)
        {
            return Err(AgentManagementError::Conflict("staged_director_already_published"));
        }
        state.agents.insert(id.clone(), (*director).clone());
        Ok(())
    }

    pub(super) fn finish_presentation(
        &self,
        state: &mut super::super::AgentManagementSnapshot,
        settings: &ProjectPresentationSettings,
    ) -> std::result::Result<(), AgentManagementError> {
        self.finish(state, json!({"presentation":settings}))
            .map_err(|_| AgentManagementError::PersistenceUnavailable)
    }
}

pub(super) fn prior(
    snapshot: &super::super::AgentManagementSnapshot,
    key: &str,
    digest: &str,
) -> Result<Option<Value>> {
    snapshot
        .extra
        .get(key)
        .map(|value| {
            let record: Recorded = serde_json::from_value(value.clone())?;
            if record.request_digest != digest {
                return Err(AgentManagementError::Conflict("action_id_payload_conflict").into());
            }
            Ok(record.reply)
        })
        .transpose()
}

fn staged_director_record(
    proposal: &pa::creation::Proposal,
    id: &CutexSessionId,
    spec: &ManagedAgentSpec,
) -> Result<ManagedAgentRecord> {
    use crate::session::{metadata::same_session_cwd, model::parse_cutex_session_runtime_backend};
    let code = "project_creation_director_changed";
    let record = crate::session::store::shared_session_row(id.as_str())?
        .ok_or_else(|| crate::personal_assistants::fault(code))?;
    let action = proposal.director_creation_action()?;
    let backend = parse_cutex_session_runtime_backend(&spec.runtime_backend)
        .map_err(|_| crate::personal_assistants::fault(code))?;
    crate::personal_assistants::require(
        record.creation_action.as_deref() == Some(action.as_str())
            && record.is_active()
            && record.runtime_backend == backend
            && record.agent_enabled
            && record.runtime_pid.is_none()
            && record.app_server_runtime.is_none()
            && record.current_runtime_agent_id.is_none()
            && record.app_server_launch_claim_id.is_none()
            && record.claude_session.as_ref().is_none_or(|session| session.connection_id.is_none())
            && record.profile == spec.profile
            && record.formal_agent_name.as_deref() == Some(spec.name.as_str())
            && record.model_defaults.as_deref() == Some(spec.model.as_str())
            && (record.reasoning_defaults.as_deref() == Some(spec.reasoning.as_str())
                || (crate::profiles::reasoning::is_default(&spec.reasoning)
                    && record.reasoning_defaults.as_deref().is_none_or(crate::profiles::reasoning::is_default)))
            && record.memory_injection == spec.memory_injection
            && same_session_cwd(&record.cwd, &spec.cwd),
        code,
    )?;
    let native_session_id = record.app_server_thread_id().filter(|id| !id.is_empty())
        .ok_or_else(|| crate::personal_assistants::fault(code))?.to_owned();
    Ok(ManagedAgentRecord {
        project_id: None,
        created_by_director_session: None,
        created_by_operator_session: None,
        cutex_session_id: id.clone(),
        native_session_id,
        spec: spec.clone(),
        created_at: crate::role_revision::Rfc3339::new(
            chrono::DateTime::parse_from_rfc3339(&record.created_at)
                .map_err(|_| crate::personal_assistants::fault(code))?
                .with_timezone(&chrono::Utc).to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
        )
            .map_err(|_| crate::personal_assistants::fault(code))?,
        retired_at: None,
    })
}

impl AgentManagementProvider {
    pub(crate) fn execute_pa_project_role(
        &self,
        plan: &pa::roles::Plan,
        context: crate::management::server::ManagementRequestContext,
        authorize: impl FnOnce(&super::super::AgentManagementSnapshot, &mut dyn FnMut() -> Result<Value>) -> Result<Value>,
    ) -> Result<Value> {
        use crate::management::v2::owner_rotation_api;
        let _execution = super::super::provider::provider_execution_lock().lock()
            .map_err(|_| AgentManagementError::PersistenceUnavailable)?;
        let _mutation = self.store().lock_mutations()?;
        let snapshot = self.store().snapshot_shared()?;
        if let Some(request) = plan.operator_request()? {
            if let Some(prior) = snapshot.human_management_operator_actions.get(&request.action_id) {
                let digest = super::super::store::request_sha256(&request)?;
                crate::personal_assistants::require(prior.request_sha256 == digest, "action_conflict")?;
                return Ok(json!(prior.receipt));
            }
            return authorize(&snapshot, &mut || {
                Ok(json!(self.execute_operator_action_locked(&request,
                    crate::agent_bus::operation_notices::Actor::PersonalAssistant {
                        session: plan.caller_session_id.as_str().into(),
                    })?))
            });
        }
        let request = plan.rotation_request()
            .ok_or_else(|| crate::personal_assistants::fault("invalid_arguments"))?;
        if let Some(prior) = owner_rotation_api::prior_pa_rotation(context, &request)? {
            return Ok(prior);
        }
        authorize(&snapshot, &mut || owner_rotation_api::start_pa_rotation(context, &request))
    }

    pub(crate) fn project_creation_outbox(&self, action: &AgentActionId) -> Result<Option<CreationOutbox>> {
        let snapshot = self.store().directory_snapshot_shared()?;
        CreationOutbox::current(&snapshot, action)
    }

    pub(crate) fn update_project_creation_delivery(
        &self,
        proposal: &pa::creation::Proposal,
        outbox: &CreationOutbox,
        blocked: Option<&str>,
        request_id: Option<&str>,
    ) -> Result<()> {
        let key = pa::receipt_key_for(proposal.assistant_id(), proposal.session_id(), &proposal.request.action_id);
        let digest = pa::request_digest(&proposal.request)?;
        self.store().edit_extra_pair(&key, &CreationOutbox::key(&outbox.action_id), |receipt, pending| {
            let Some(live) = pending.as_ref() else { return Ok(()); };
            let live: CreationOutbox = serde_json::from_value(live.clone()).map_err(|_| AgentManagementError::InvalidStore)?;
            if &live != outbox {
                return Err(AgentManagementError::InvalidStore);
            }
            let prior = receipt.as_ref().ok_or(AgentManagementError::InvalidStore)?;
            let mut recorded: Recorded = serde_json::from_value(prior.clone()).map_err(|_| AgentManagementError::InvalidStore)?;
            if recorded.request_digest != digest {
                return Err(AgentManagementError::InvalidStore);
            }
            let result = &mut recorded.reply["result"];
            if let Some(code) = blocked {
                result["directorRuntime"] = json!({"status":"blocked","code":code});
            } else {
                result["directorRuntime"] = json!({"status":"ready"});
                if outbox.first_task.is_some() {
                    let id = request_id.ok_or(AgentManagementError::InvalidStore)?;
                    result["firstTaskDelivery"] = json!("queued");
                    result["firstTaskRequestId"] = json!(id);
                }
                *pending = None;
            }
            *receipt = Some(serde_json::to_value(recorded).map_err(|_| AgentManagementError::InvalidStore)?);
            Ok(())
        })?;
        Ok(())
    }

    pub(crate) fn approved_project_receipt(&self, proposal: &pa::creation::Proposal) -> Result<Option<Value>> {
        let key = pa::receipt_key_for(proposal.assistant_id(), proposal.session_id(), &proposal.request.action_id);
        let digest = pa::request_digest(&proposal.request)?;
        let snapshot = self.store().snapshot_shared()?;
        prior(&snapshot, &key, &digest)
    }

    /// Publish the verified offline Director and new project in the same
    /// roster transaction as the workspace binding and first-task outbox.
    pub(crate) fn publish_approved_project(
        &self,
        store: &Store,
        proposal: &pa::creation::Proposal,
        director_id: Option<&CutexSessionId>,
    ) -> Result<Value> {
        let key = pa::receipt_key_for(proposal.assistant_id(), proposal.session_id(), &proposal.request.action_id);
        let digest = pa::request_digest(&proposal.request)?;
        if let Some(reply) = prior(self.store().snapshot_shared()?.as_ref(), &key, &digest)? {
            return Ok(reply);
        }
        let workspace = match proposal.prepare_workspace_publication(store) {
            Ok(workspace) => workspace,
            Err(error) => return match prior(self.store().snapshot_shared()?.as_ref(), &key, &digest)? {
                Some(reply) => Ok(reply),
                None => Err(error),
            },
        };
        let _execution = super::super::provider::provider_execution_lock().lock()
            .map_err(|_| AgentManagementError::PersistenceUnavailable)?;
        let _mutation = self.store().lock_mutations()?;
        let snapshot = self.store().snapshot_shared()?;
        if let Some(reply) = prior(&snapshot, &key, &digest)? {
            return Ok(reply);
        }
        proposal.with_current_approval(store, &snapshot, director_id, &workspace, |assistant, plan, directory| {
            if proposal.decision.as_ref().is_some_and(|value| value.decided_by.by == "owner-setting") {
                crate::personal_assistants::require(pa::creation::can_auto_confirm(assistant, plan.director.as_ref())?,
                    "project_creation_approval_changed")?;
            }
            let director = director_id.zip(plan.director.as_ref())
                .map(|(id, spec)| staged_director_record(proposal, id, spec)).transpose()?;
            let action = HumanManagementProjectMutationRequest {
                schema: crate::management::control_plane::HumanManagementProjectMutationSchema::V1,
                project_id: ProjectId::new(&proposal.request.project_ref.project_id)?,
                action_id: proposal.roster_action_id()?,
                expected_authority_epoch: Some(0),
                expected_project_revision: Some(0),
                operation: HumanManagementProjectMutationKind::CreateProject {
                    presentation: plan.presentation.clone(),
                    workspace_root: Some(directory.path().into()),
                    director_cutex_session_id: director_id.cloned(),
                    create_workspace_root: false,
                },
            };
            let context = CommitContext::ApprovedCreation { key:&key, digest:&digest, proposal, director:director.as_ref(), plan, workspace: directory.path() };
            self.execute_project_mutation_as_locked(&action, Some(&context))?;
            let committed = self.store().snapshot_shared()?;
            prior(&committed, &key, &digest)?
                .ok_or_else(|| AgentManagementError::InvalidStore.into())
        })
    }

    pub(crate) fn propose_personal_assistant_project(
        &self,
        store: &Store,
        caller: &pa::VerifiedCaller,
        request: &pa::Request,
        planner: pa::ProjectDirectorPlanner,
    ) -> Result<Value> {
        use pa::creation::{self, CreationPlan};

        request.validate()?;
        caller.revalidate()?;
        let key = pa::receipt_key(caller, &request.action_id);
        let digest = pa::request_digest(request)?;
        let checked_snapshot = || -> Result<_> {
            let snapshot = self.store().snapshot_shared()?;
            if super::super::provider::project_helper::is_helper_receipt_bound(&snapshot, caller, &request.action_id)? {
                return Err(AgentManagementError::Conflict("action_id_domain_conflict").into());
            }
            Ok(snapshot)
        };
        let existing_or_authority = {
            let _execution = super::super::provider::provider_execution_lock().lock()
                .map_err(|_| AgentManagementError::PersistenceUnavailable)?;
            let _mutation = self.store().lock_mutations()?;
            let snapshot = checked_snapshot()?;
            if let Some(reply) = prior(&snapshot, &key, &digest)? {
                anyhow::ensure!(reply["assistantId"] == store.for_session(caller.session_id().as_str())?.id,
                    "project receipt binding changed");
                return Ok(reply);
            }
            if let Some(existing) = creation::read_action(store, caller.assistant_id(), caller.session_id(), &request.action_id)? {
                existing.ensure_exact_request(request)?;
                Err(existing)
            } else {
                Ok(pa::with_creation_grant(store, caller, &snapshot, request, |_, row| Ok(row.clone()))?)
            }
        };
        let proposal = match existing_or_authority {
            Err(proposal) => proposal,
            Ok(assistant) => {
                let plan = CreationPlan::propose(&assistant, request, planner)?;
                let auto_confirm = creation::can_auto_confirm(&assistant, plan.director.as_ref())?;
                let _execution = super::super::provider::provider_execution_lock().lock()
                    .map_err(|_| AgentManagementError::PersistenceUnavailable)?;
                let _mutation = self.store().lock_mutations()?;
                let snapshot = checked_snapshot()?;
                if let Some(reply) = prior(&snapshot, &key, &digest)? {
                    return Ok(reply);
                }
                pa::with_creation_grant(store, caller, &snapshot, request, |tx, row| {
                    creation::reserve(tx, &row.id, caller.session_id(), request, auto_confirm, || Ok(plan))
                })?
            }
        };
        if proposal.decision.is_some() {
            return Ok(proposal.reply(None));
        }
        let approvals = crate::approvals::ApprovalStore::open_default()?;
        let (card, created) = approvals.ensure_pa_project_creation_card(&proposal, chrono::Utc::now())?;
        if created {
            crate::management::v2::approvals::publish_changed(&card, "requested");
        }
        Ok(proposal.reply(Some(&card)))
    }

    pub(crate) fn execute_personal_assistant_project_action(
        &self,
        store: &Store,
        caller: &pa::VerifiedCaller,
        request: &pa::Request,
    ) -> Result<Value> {
        request.validate()?;
        anyhow::ensure!(
            !request.operation.is_helper(),
            "project_helper_executor_required"
        );
        let key = pa::receipt_key(caller, &request.action_id);
        let digest = pa::request_digest(request)?;
        let _execution = super::super::provider::provider_execution_lock()
            .lock()
            .map_err(|_| AgentManagementError::PersistenceUnavailable)?;
        let _mutation = self.store().lock_mutations()?;
        caller.revalidate()?;
        let snapshot = self.store().snapshot()?;
        if let Some(reply) = prior(&snapshot, &key, &digest)? {
            let row = store.for_session(caller.session_id().as_str())?;
            anyhow::ensure!(
                reply["assistantId"] == row.id,
                "project receipt binding changed"
            );
            return Ok(reply); // Reading a terminal receipt never resumes effects.
        }
        if let pa::Operation::CreateProject { setup, .. } = &request.operation {
            anyhow::ensure!(setup.is_some(), super::PROJECT_WORKSPACE_ROOT_REQUIRED);
            anyhow::bail!("project_creation_confirmation_required");
        }
        if super::super::provider::project_helper::is_helper_receipt_bound(
            &snapshot,
            caller,
            &request.action_id,
        )? {
            return Err(AgentManagementError::Conflict("action_id_domain_conflict").into());
        }
        let reply = pa::with_grant(store, caller, &snapshot, request, |grant| {
            let context = CommitContext::Scoped {
                key: &key,
                digest: &digest,
                request,
                grant,
            };
            let project_id = ProjectId::new(&request.project_ref.project_id)?;
            if let pa::Operation::Presentation {
                expected_presentation_revision,
                presentation,
            } = &request.operation
            {
                let payload = HumanManagementPresentationUpdateRequest {
                    schema: crate::management::control_plane::HumanManagementPresentationSchema::V1,
                    project_id,
                    expected_authority_epoch: Some(request.expected_authority_epoch),
                    expected_presentation_revision: Some(*expected_presentation_revision),
                    presentation: presentation.clone(),
                };
                self.update_project_presentation_as_locked(&payload, Some(&context))?;
            } else {
                let operation = match &request.operation {
                    pa::Operation::CreateProject { .. } => unreachable!("creation requires proposal"),
                    pa::Operation::Archive => HumanManagementProjectMutationKind::Archive { archive_members: false },
                    pa::Operation::Restore => HumanManagementProjectMutationKind::Restore,
                    pa::Operation::AddMember { cutex_session_id } => {
                        self.require_not_reversibly_archived(cutex_session_id)?;
                        HumanManagementProjectMutationKind::AddMember {
                            cutex_session_id: cutex_session_id.clone(),
                        }
                    }
                    pa::Operation::DetachMember { cutex_session_id } => {
                        HumanManagementProjectMutationKind::DetachMember {
                            cutex_session_id: cutex_session_id.clone(),
                        }
                    }
                    pa::Operation::Presentation { .. } => unreachable!(),
                    pa::Operation::CreateHelper { .. }
                    | pa::Operation::ArchiveHelper { .. }
                    | pa::Operation::RestoreHelper { .. } => {
                        unreachable!("helper executor required")
                    }
                };
                use sha2::{Digest, Sha256};
                let payload = HumanManagementProjectMutationRequest {
                    schema: HumanManagementProjectMutationSchema::V1,
                    action_id: super::super::AgentActionId::new(format!(
                        "pa-project-{:x}",
                        Sha256::digest(key.as_bytes())
                    ))?,
                    project_id,
                    expected_authority_epoch: Some(request.expected_authority_epoch),
                    expected_project_revision: Some(request.expected_project_revision),
                    operation,
                };
                self.execute_project_mutation_as_locked(&payload, Some(&context))?;
            }
            prior(&self.store().snapshot()?, &key, &digest)?
                .ok_or_else(|| AgentManagementError::InvalidStore.into())
        })?;
        if store.publish_events() {
            crate::management::v2::documents::publish_host_event(
                crate::personal_assistants::CHANGED_EVENT,
                json!({"assistantId":reply["assistantId"],"actionId":request.action_id,
                    "areas":["projectActions","audit","agenda"]}),
            );
        }
        Ok(reply)
    }

    pub(crate) fn personal_assistant_project_action_status(
        &self,
        store: &Store,
        caller: &pa::VerifiedCaller,
        action: &str,
    ) -> Result<Value> {
        crate::personal_assistants::bounded(action, 160)?;
        caller.revalidate()?;
        let row = store.for_session(caller.session_id().as_str())?;
        let snapshot = self.store().directory_snapshot_shared()?;
        let reply = snapshot
            .extra
            .get(&pa::receipt_key(caller, action))
            .map(|value| serde_json::from_value::<Recorded>(value.clone()))
            .transpose()?
            .map(|record| record.reply);
        if let Some(reply) = reply {
            anyhow::ensure!(
                reply["assistantId"] == row.id,
                "project receipt binding changed"
            );
            Ok(reply)
        } else {
            if let Some(proposal) = pa::creation::read_action(store, caller.assistant_id(), caller.session_id(), action)? {
                let approvals = crate::approvals::ApprovalStore::open_default()?;
                let card = approvals.get(&proposal.approval_id, chrono::Utc::now())?;
                return Ok(proposal.reply(card.as_ref()));
            }
            Ok(
                json!({"schema":RECEIPT_SCHEMA,"actionId":action,"state":"notFound","outcomeUnknown":true}),
            )
        }
    }

    pub(crate) fn personal_assistant_project_actions(
        &self,
        store: &Store,
        assistant: &str,
        cursor: &str,
        limit: usize,
    ) -> Result<Value> {
        let row = store.get(assistant)?;
        let prefix = pa::receipt_prefix(&row.id);
        anyhow::ensure!(
            (1..=100).contains(&limit) && (cursor.is_empty() || cursor.starts_with(&prefix)),
            "invalid project action page"
        );
        let start = if cursor.is_empty() {
            prefix.clone()
        } else {
            cursor.to_owned()
        };
        let blocked_prefix = format!("{prefix}!blocked:");
        let blocked_after = if cursor.is_empty() { Some("") } else { cursor.strip_prefix(&blocked_prefix) };
        let blocked = blocked_after.map(|after| pa::creation::owner_blocked_page(store, &row.id, after, limit + 1))
            .transpose()?.unwrap_or_default();
        let snapshot = self.store().directory_snapshot_shared()?;
        let more_blocked = blocked.len() > limit;
        let mut items = Vec::new();
        let mut last_blocked = None;
        for action in blocked.into_iter().take(limit) {
            last_blocked = Some(format!("{blocked_prefix}{}", action.approval_id));
            // A crash can leave the ready row after the completed receipt commits.
            if !snapshot.extra.contains_key(&action.receipt_key) {
                items.push(action.reply);
            }
        }
        if more_blocked {
            return Ok(json!({"items":items,"nextCursor":last_blocked}));
        }
        let remaining = limit - items.len();
        let page = snapshot
            .extra
            .range((
                std::ops::Bound::Excluded(start),
                std::ops::Bound::Excluded(format!("{prefix}~")),
            ))
            .take(remaining + 1)
            .collect::<Vec<_>>();
        let next = if page.len() > remaining {
            if remaining == 0 { last_blocked } else { Some(page[remaining - 1].0.clone()) }
        } else {
            None
        };
        for (_, value) in page.into_iter().take(remaining) {
            let recorded: Recorded = serde_json::from_value(value.clone())?;
            items.push(recorded.reply);
        }
        Ok(json!({"items":items,"nextCursor":next}))
    }
}

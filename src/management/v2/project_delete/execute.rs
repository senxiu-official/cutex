use super::{
    super::{project_events, server::write_v2_error, session_delete, storage_cleanup_fs},
    journal::{Journal, Plan, Step},
    *,
};
use crate::{
    agent_management::{AgentManagementError, AgentManagementProvider},
    artifacts::store::ArtifactStore,
    asks::store::AskStore,
    config::paths::config_dir,
    http::server::{write_json_response, SimpleHttpRequest},
    management::server::ManagementRequestContext,
    memory::store,
    services::store::{Caller, ServiceOwnerScope, ServiceStore},
    session::store::shared_session_row,
};
use serde_json::json;
use std::sync::Mutex;

// One delete runner per daemon. Each accepted project has a persistent
// fence. The runner lock is released when execution returns or the process exits.
static RUNNER: Mutex<()> = Mutex::new(());

fn try_runner() -> Result<std::sync::MutexGuard<'static, ()>, Failure> {
    RUNNER.try_lock().map_err(|error| match error {
        std::sync::TryLockError::WouldBlock => Failure::Busy,
        std::sync::TryLockError::Poisoned(_) => {
            Failure::Unavailable(anyhow::anyhow!("project delete worker lock poisoned"))
        }
    })
}

pub(in crate::management::v2) fn handle_delete(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    encoded: &str,
    context: &ManagementRequestContext,
) -> anyhow::Result<()> {
    if request.method != "POST" {
        return write_v2_error(
            stream,
            405,
            "Method Not Allowed",
            "method_not_allowed",
            "Use POST to confirm project deletion.",
            false,
            json!({}),
        );
    }
    let project =
        super::super::server::decode_path_segment(encoded).and_then(|id| ProjectId::new(id).ok());
    let parsed = serde_json::from_slice::<ProjectDeleteRequest>(&request.body);
    let (Some(project), Ok(input)) = (project, parsed) else {
        return write_v2_error(
            stream,
            400,
            "Bad Request",
            "invalid_request",
            "A project ID, action ID and preview digest are required.",
            false,
            json!({}),
        );
    };
    match delete(&project, &input, context) {
        Ok(receipt) => write_json_response(stream, 200, "OK", &serde_json::to_value(receipt)?),
        Err(failure) => failure.write(stream),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ControlRequest {
    action_id: AgentActionId,
    preview_digest: Sha256,
    expected_control_revision: u32,
    operation: ControlOperation,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum ControlOperation {
    Abandon,
    Resume,
}

pub(in crate::management::v2) fn handle_delete_control(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    encoded: &str,
) -> anyhow::Result<()> {
    if request.method != "POST" {
        return write_v2_error(stream, 405, "Method Not Allowed", "method_not_allowed",
            "Use POST to change an accepted deletion.", false, json!({}));
    }
    let project = super::super::server::decode_path_segment(encoded).and_then(|id| ProjectId::new(id).ok());
    let (Some(project), Ok(input)) = (project, serde_json::from_slice::<ControlRequest>(&request.body)) else {
        return write_v2_error(stream, 400, "Bad Request", "invalid_request",
            "A project ID, action ID, preview digest, control revision and operation are required.", false, json!({}));
    };
    match control(&project, input) {
        Ok(receipt) => write_json_response(stream, 200, "OK", &receipt),
        Err(failure) => failure.write(stream),
    }
}

fn control(project: &ProjectId, input: ControlRequest) -> Result<Value, Failure> {
    let _runner = try_runner()?;
    let provider = AgentManagementProvider::open_default()?;
    let store = provider.store();
    let snapshot = store.snapshot_shared()?;
    let request = ProjectDeleteRequest { action_id: input.action_id, preview_digest: input.preview_digest };
    let Some(operation) = journal::replay(&snapshot, project, &request)? else {
        return Err(Failure::NoAcceptedDeletion);
    };
    let mut next = operation.clone();
    let Journal::Running { step, abandoned, control_revision, .. } = &mut next else {
        return Err(Failure::Deleted);
    };
    let desired = matches!(input.operation, ControlOperation::Abandon);
    let expected = input.expected_control_revision;
    let changed = *control_revision == expected && *abandoned != desired;
    let exact_retry = *abandoned == desired && expected.checked_add(1) == Some(*control_revision);
    if changed {
        *control_revision = control_revision.checked_add(1).ok_or(Failure::ControlConflict(*control_revision))?;
        *abandoned = desired;
    } else if *control_revision != expected && !exact_retry {
        return Err(Failure::ControlConflict(*control_revision));
    }
    let receipt = json!({"controlRevision":control_revision,"step":step_name(step),
        "state":if *abandoned { "abandoned" } else { "ready" }});
    if changed {
        journal::checkpoint(store, project, &operation, next, |_| unreachable!())?;
    }
    Ok(receipt)
}

#[derive(Debug)]
enum Failure {
    Missing,
    Deleted,
    Conflict,
    Stale,
    Blocked(Vec<DeleteBlocker>),
    Running(AgentActionId, Sha256),
    Busy,
    NoAcceptedDeletion,
    Abandoned(u32),
    ControlConflict(u32),
    Retry(AgentActionId, Sha256, Step, anyhow::Error),
    Unavailable(anyhow::Error),
}

impl From<AgentManagementError> for Failure {
    fn from(error: AgentManagementError) -> Self {
        match error {
            AgentManagementError::Conflict("action_id_payload_conflict") => Self::Conflict,
            AgentManagementError::Conflict("project_deleted") => Self::Deleted,
            AgentManagementError::Conflict("project_delete_preview_stale") => Self::Stale,
            _ => Self::Unavailable(error.into()),
        }
    }
}

impl From<anyhow::Error> for Failure {
    fn from(error: anyhow::Error) -> Self {
        Self::Unavailable(error)
    }
}

impl Failure {
    fn write(self, stream: &mut TcpStream) -> anyhow::Result<()> {
        let (status, reason, code, message, retryable, details) = match self {
            Self::Missing => (
                404,
                "Not Found",
                "project_not_found",
                "The project was not found on this host.",
                false,
                json!({}),
            ),
            Self::Deleted => (
                410,
                "Gone",
                "project_deleted",
                "The project has been deleted.",
                false,
                json!({}),
            ),
            Self::Conflict => (
                409,
                "Conflict",
                "action_id_payload_conflict",
                "The action ID is already bound to a different request.",
                false,
                json!({}),
            ),
            Self::Stale => (
                409,
                "Conflict",
                "project_delete_preview_stale",
                "The project changed. Refresh the deletion preview.",
                false,
                json!({}),
            ),
            Self::Blocked(blockers) => (
                409,
                "Conflict",
                "project_delete_blocked",
                "Resolve the blockers before deleting the project.",
                false,
                json!({"blockers":blockers}),
            ),
            Self::Running(action_id, digest) => (
                409,
                "Conflict",
                "project_delete_in_progress",
                "Continue the project's accepted deletion.",
                true,
                json!({"actionId":action_id,"previewDigest":digest}),
            ),
            Self::Busy => (
                409,
                "Conflict",
                "project_delete_worker_busy",
                "A project deletion is running on this host. Retry shortly.",
                true,
                json!({}),
            ),
            Self::NoAcceptedDeletion => (
                404, "Not Found", "project_delete_action_not_found",
                "The accepted project deletion was not found.", false, json!({}),
            ),
            Self::Abandoned(revision) => (
                409, "Conflict", "project_delete_abandoned",
                "The owner abandoned this deletion. Use the deletion preview to resume it explicitly.",
                false, json!({"controlRevision":revision}),
            ),
            Self::ControlConflict(revision) => (
                409, "Conflict", "project_delete_control_stale",
                "The deletion control state changed. Refresh the deletion preview.",
                false, json!({"controlRevision":revision}),
            ),
            Self::Retry(action_id, digest, step, error) => {
                eprintln!(
                    "project deletion {action_id}, {}: {error:#}",
                    step_name(&step)
                );
                (
                    503,
                    "Service Unavailable",
                    "project_delete_retry_required",
                    "Retry the accepted deletion using its original request.",
                    true,
                    json!({"actionId":action_id,"previewDigest":digest,"step":step_name(&step)}),
                )
            }
            Self::Unavailable(error) => {
                eprintln!("project deletion unavailable: {error:#}");
                (
                    503,
                    "Service Unavailable",
                    "project_delete_unavailable",
                    "Project deletion is temporarily unavailable.",
                    true,
                    json!({}),
                )
            }
        };
        write_v2_error(stream, status, reason, code, message, retryable, details)
    }
}

fn delete(
    project: &ProjectId,
    input: &ProjectDeleteRequest,
    context: &ManagementRequestContext,
) -> Result<ProjectDeleteReceipt, Failure> {
    let _runner = try_runner()?;
    let provider = AgentManagementProvider::open_default()?;
    let store = provider.store();
    let snapshot = store.snapshot_shared()?;
    let operation = if let Some(operation) = journal::replay(&snapshot, project, input)? {
        operation
    } else {
        if let Some(Journal::Running {
            action_id,
            preview_digest,
            ..
        }) = journal::read(&snapshot, project)?
        {
            return Err(Failure::Running(action_id, preview_digest));
        }
        if snapshot.project_tombstones.contains_key(project) {
            return Err(Failure::Deleted);
        }
        let prepared = preview::make(&snapshot, project, context.load_runtime_status, true)?
            .ok_or(Failure::Missing)?;
        if prepared.preview.preview_digest != input.preview_digest {
            return Err(Failure::Stale);
        }
        if !prepared.preview.blockers.is_empty() {
            return Err(Failure::Blocked(prepared.preview.blockers));
        }
        journal::admit(store, project, input, prepared.plan, |current| {
            if preview::roster(current, project) != prepared.roster {
                return Err(AgentManagementError::Conflict(
                    "project_delete_preview_stale",
                ));
            }
            Ok(())
        })?
    };
    drop(snapshot);
    run(&provider, project, operation, context)
}

fn run(
    provider: &AgentManagementProvider,
    project: &ProjectId,
    mut operation: Journal,
    context: &ManagementRequestContext,
) -> Result<ProjectDeleteReceipt, Failure> {
    let store = provider.store();
    loop {
        let Journal::Running {
            action_id,
            preview_digest,
            plan,
            step,
            abandoned,
            control_revision,
        } = &operation
        else {
            let Journal::Complete { receipt, .. } = operation else {
                unreachable!()
            };
            return Ok(receipt);
        };
        if *abandoned {
            return Err(Failure::Abandoned(*control_revision));
        }
        let retry = |error| {
            Failure::Retry(
                action_id.clone(),
                preview_digest.clone(),
                step.clone(),
                error,
            )
        };
        let advanced = if *step == Step::Validate {
            let snapshot = store
                .snapshot_shared()
                .map_err(|error| retry(error.into()))?;
            let prepared = preview::make(&snapshot, project, context.load_runtime_status, false)
                .map_err(retry)?;
            if !prepared.is_some_and(|prepared| {
                prepared.preview.preview_digest == *preview_digest
                    && prepared.preview.blockers.is_empty()
            }) {
                journal::withdraw_unvalidated(store, project, &operation)
                    .map_err(|error| retry(error.into()))?;
                return Err(Failure::Stale);
            }
            Some(if plan.members.is_empty() {
                Step::Delegations
            } else {
                Step::Member(0)
            })
        } else {
            execute_step(project, action_id, plan, step, context).map_err(retry)?
        };
        let next = match advanced {
            Some(step) => Journal::Running {
                action_id: action_id.clone(),
                preview_digest: preview_digest.clone(),
                plan: plan.clone(),
                step,
                abandoned: false,
                control_revision: *control_revision,
            },
            None => Journal::Complete {
                preview_digest: preview_digest.clone(),
                retained_worktrees: plan.retained_worktrees.clone(),
                receipt: ProjectDeleteReceipt {
                    contract_version: CONTRACT_VERSION,
                    action_id: action_id.clone(),
                    project_id: project.clone(),
                    state: DeleteState::Complete,
                    retained_paths: plan.retained_paths.clone(),
                },
            },
        };
        journal::checkpoint(store, project, &operation, next.clone(), |state| {
            journal::finalize_project(state, project, plan)
        })
        .map_err(|error| retry(error.into()))?;
        operation = next;
    }
}

fn step_name(step: &Step) -> &'static str {
    match step {
        Step::Validate => "validate",
        Step::Member(_) => "member",
        Step::MemberRecovery { .. } => "member_recovery",
        Step::Delegations => "delegations",
        Step::TasksAndBoard => "tasks_and_board",
        Step::Artifacts => "artifacts",
        Step::Services => "services",
        Step::Memory => "memory",
        Step::References => "references",
        Step::Roster => "roster",
    }
}

fn member_key(project: &ProjectId, action: &AgentActionId, member: &journal::Member) -> Sha256 {
    sha256_bytes(format!("{project}\0{action}\0{}", member.session_id.as_str()).as_bytes())
}

fn after_member(index: usize, plan: &Plan) -> Step {
    if index + 1 < plan.members.len() {
        Step::Member(index + 1)
    } else {
        Step::Delegations
    }
}

fn execute_step(
    project: &ProjectId,
    action: &AgentActionId,
    plan: &Plan,
    step: &Step,
    context: &ManagementRequestContext,
) -> anyhow::Result<Option<Step>> {
    let next = match *step {
        Step::Validate => anyhow::bail!("validation requires a project repository"),
        Step::Member(index) => {
            let member = plan
                .members
                .get(index)
                .ok_or_else(|| anyhow::anyhow!("invalid member position"))?;
            let id = member.session_id.as_str();
            let key = member_key(project, action, member);
            if let Some(record) = shared_session_row(id)? {
                anyhow::ensure!(
                    record.is_retired(),
                    "member {id} was restored during deletion"
                );
                let request = session_delete::SessionDeleteRequest {
                    expected_revision: Some(member.revision),
                    only_if_empty: false,
                    project_recovery: Some(session_delete::ProjectRecovery {
                        key: key.clone(),
                        retained_paths: retained_local_paths(&plan.retained_paths),
                    }),
                };
                let receipt = (context.delete_session)(id, &request)
                    .map_err(|error| anyhow::anyhow!("{}: {}", error.code, error.message))?;
                anyhow::ensure!(
                    receipt["deleted"] == true,
                    "session delete did not confirm {id}"
                );
            }
            AgentManagementProvider::open_default()?.forget_deleted_session(&member.session_id)?;
            let home = config_dir()?;
            if let Some(fingerprint) =
                storage_cleanup_fs::project_recovery_fingerprint(&home, &key)?
            {
                Step::MemberRecovery { index, fingerprint }
            } else {
                after_member(index, plan)
            }
        }
        Step::MemberRecovery {
            index,
            ref fingerprint,
        } => {
            let member = plan
                .members
                .get(index)
                .ok_or_else(|| anyhow::anyhow!("invalid member position"))?;
            let key = member_key(project, action, member);
            anyhow::ensure!(
                shared_session_row(member.session_id.as_str())?.is_none(),
                "the member's record reappeared during deletion"
            );
            ensure_record_storage_separate(
                &session_delete::project_recovery_path(&key)?,
                &retained_local_paths(&plan.retained_paths),
            )?;
            storage_cleanup_fs::delete_project_recovery(&config_dir()?, &key, fingerprint)?;
            after_member(index, plan)
        }
        Step::Delegations => {
            AskStore::open_default()?.remove_deleted_project(project.as_str())?;
            Step::TasksAndBoard
        }
        Step::TasksAndBoard => {
            crate::personal_assistants::project_tasks::remove_deleted_project(project)?;
            project_events::remove_deleted_project(project.as_str())?;
            Step::Artifacts
        }
        Step::Artifacts => {
            let store = ArtifactStore::open_default()?;
            ensure_record_storage_separate(
                &store.dir().join("blobs"),
                &retained_local_paths(&plan.retained_paths),
            )?;
            store.remove_deleted_project(project)?;
            Step::Services
        }
        Step::Services => {
            let store = ServiceStore::open_default()?;
            for record in store.load()?.services.into_values().filter(|record| {
                record.owner_scope == ServiceOwnerScope::Project
                    && record.project_id.as_deref() == Some(project.as_str())
            }) {
                let removed = store.remove_if_unchanged_with_reason(
                    &record.slug,
                    &Caller::Owner,
                    &record,
                    Some("project deletion"),
                )?;
                crate::services::usage::retire(&store, &removed);
            }
            if let Some(supervisor) = crate::services::supervisor::global() {
                supervisor.sync();
            }
            Step::Memory
        }
        Step::Memory => {
            store::project_delete::remove(
                project,
                &plan.memory,
                &retained_local_paths(&plan.retained_paths),
            )?;
            Step::References
        }
        Step::References => {
            if crate::personal_assistants::Store::present()? {
                crate::personal_assistants::Store::open_default()?
                    .forget_deleted_project(project)?;
            }
            crate::peers::store::Store::open()?.forget_project_exports(project.as_str())?;
            ServiceStore::open_default()?.forget_deleted_project_group(project.as_str())?;
            Step::Roster
        }
        Step::Roster => {
            // The last step is also reached by plans resumed after an upgrade.
            crate::project_agendas::Store::for_host()?.remove_deleted_project(project.as_str())?;
            crate::member_requests::remove_project(project.as_str())?;
            return Ok(None)
        }
    };
    Ok(Some(next))
}

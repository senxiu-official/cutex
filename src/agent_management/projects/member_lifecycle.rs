use sha2::{Digest, Sha256};

use crate::management::control_plane::{
    HumanManagementPrincipal, HumanManagementProjectMutationKind as Operation,
    HumanManagementProjectMutationReceipt as Receipt, HumanManagementProjectMutationRequest,
    ProjectMemberLifecycleResult as Member, ProjectMemberLifecycleStatus as Status,
};

use super::{AgentManagementError, AgentManagementProvider, ProjectLifecycle, current_project_id};
use crate::agent_management::{
    AgentActionId, AgentArchiveOperation, AgentArchiveReceipt, AgentArchiveRequest,
    AgentArchiveReview, AgentArchiveRuntime, AgentManagementSnapshot, ProjectId,
};
use std::path::Path;

pub(super) fn plan(
    state: &AgentManagementSnapshot,
    request: &HumanManagementProjectMutationRequest,
) -> Result<Option<Vec<Member>>, AgentManagementError> {
    if !matches!(
        request.operation,
        Operation::Archive { .. } | Operation::Restore | Operation::Remove
    ) {
        return Ok(None);
    }
    let previous = latest_lifecycle(state, &request.project_id);
    let previous_members = previous
        .map(|receipt| load_members(state, &receipt.action_id))
        .transpose()?
        .flatten();
    if previous_members.as_ref().is_some_and(|members| {
        members
            .iter()
            .any(|member| member.status == Status::Pending)
    }) {
        return Err(AgentManagementError::Conflict(
            "project_member_lifecycle_pending",
        ));
    }

    match request.operation {
        Operation::Archive {
            archive_members: true,
        } => {
            let members = state
                .agents
                .values()
                .filter(|agent| {
                    agent.retired_at.is_none()
                        && current_project_id(state, agent).as_ref() == Some(&request.project_id)
                })
                .map(|agent| pending(request, &agent.cutex_session_id, None))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Some(members))
        }
        Operation::Restore => {
            let Some(members) = previous_members.filter(|_| {
                previous.is_some_and(|receipt| {
                    receipt
                        .project_state
                        .as_ref()
                        .is_some_and(|project| project.lifecycle == ProjectLifecycle::Archived)
                })
            }) else {
                return Ok(None);
            };
            let restores = members
                .iter()
                .filter(|member| member.status == Status::Archived)
                .map(|member| {
                    pending(
                        request,
                        &member.cutex_session_id,
                        Some(member.action_id.clone()),
                    )
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Some(restores))
        }
        _ => Ok(None),
    }
}

fn pending(
    request: &HumanManagementProjectMutationRequest,
    id: &crate::role_revision::CutexSessionId,
    archive_action_id: Option<AgentActionId>,
) -> Result<Member, AgentManagementError> {
    let digest = Sha256::digest(format!(
        "{}\0{}\0{}",
        request.project_id,
        request.action_id,
        id.as_str()
    ));
    let action_id = AgentActionId::new(format!("project-member-{digest:x}"))?;
    Ok(Member {
        cutex_session_id: id.clone(),
        action_id,
        archive_action_id,
        status: Status::Pending,
        reason: None,
        error_code: None,
        error_message: None,
    })
}

// Use opaque, per-action extension rows. r320 preserves these rows across writes
// and still decodes every project mutation receipt using its original schema.
const KEY_PREFIX: &str = "project_member_lifecycle_v1/";

fn key(action: &AgentActionId) -> String {
    format!("{KEY_PREFIX}{action}")
}

pub(super) fn pending_in_snapshot(
    state: &AgentManagementSnapshot,
    project: Option<&ProjectId>,
) -> Result<Vec<Receipt>, AgentManagementError> {
    let mut batches = Vec::new();
    for extension in state.extra.keys().filter_map(|key| key.strip_prefix(KEY_PREFIX)) {
        let id = AgentActionId::new(extension)?;
        let row = state.human_management_project_mutations.get(&id)
            .ok_or(AgentManagementError::InvalidStore)?;
        if project.is_some_and(|project| row.receipt.project_id != *project) {
            continue;
        }
        let receipt = with_member_changes(state, row.receipt.clone())?;
        if receipt.member_changes.as_ref().is_some_and(|members| {
            members.iter().any(|member| member.status == Status::Pending)
        }) {
            batches.push(receipt);
        }
    }
    batches.sort_by_key(|receipt| receipt.project_revision);
    Ok(batches)
}

pub(super) fn forget_members(state: &mut AgentManagementSnapshot, action: &AgentActionId) {
    state.extra.remove(&key(action));
}

fn latest_lifecycle<'a>(
    state: &'a AgentManagementSnapshot,
    project: &ProjectId,
) -> Option<&'a Receipt> {
    state
        .human_management_project_mutations
        .values()
        .map(|record| &record.receipt)
        .filter(|receipt| {
            receipt.project_id == *project
                && matches!(
                    receipt.operation,
                    Operation::Archive { .. } | Operation::Restore | Operation::Remove
                )
        })
        .max_by_key(|receipt| receipt.project_revision)
}

fn load_members(
    state: &AgentManagementSnapshot,
    action: &AgentActionId,
) -> Result<Option<Vec<Member>>, AgentManagementError> {
    state
        .extra
        .get(&key(action))
        .map(|value| {
            serde_json::from_value(value.clone()).map_err(|_| AgentManagementError::InvalidStore)
        })
        .transpose()
}

pub(super) fn save_members(
    state: &mut AgentManagementSnapshot,
    action: &AgentActionId,
    members: &[Member],
) -> Result<(), AgentManagementError> {
    let value = serde_json::to_value(members).map_err(|_| AgentManagementError::InvalidStore)?;
    state.extra.insert(key(action), value);
    Ok(())
}

pub(super) fn with_member_changes(
    state: &AgentManagementSnapshot,
    mut receipt: Receipt,
) -> Result<Receipt, AgentManagementError> {
    receipt.member_changes = load_members(state, &receipt.action_id)?;
    if receipt.member_changes.is_some() && matches!(receipt.operation, Operation::Archive { .. }) {
        receipt.operation = Operation::Archive {
            archive_members: true,
        };
    }
    Ok(receipt)
}

const MAX_PROBE_FAILURES: u8 = 5;
const MIN_PROBE_RETRY_SPACING: chrono::TimeDelta = chrono::TimeDelta::seconds(15);
const MAX_PROBE_RETRY_AGE: chrono::TimeDelta = chrono::TimeDelta::minutes(10);

#[derive(serde::Deserialize, serde::Serialize)]
struct ProbeRetry {
    failures: u8,
    first_failed_at: chrono::DateTime<chrono::Utc>,
    #[serde(default)]
    last_counted_at: Option<chrono::DateTime<chrono::Utc>>,
}

fn probe_retry_key(child: &AgentActionId) -> String {
    format!("project_member_probe_retry_v1/{child}")
}

impl AgentManagementProvider {
    pub fn project_member_lifecycle_receipt(
        &self,
        action: &AgentActionId,
    ) -> Result<Receipt, AgentManagementError> {
        let state = self.store().snapshot_shared()?;
        let row = state
            .human_management_project_mutations
            .get(action)
            .ok_or(AgentManagementError::InvalidStore)?;
        with_member_changes(&state, row.receipt.clone())
    }

    pub fn pending_project_member_lifecycles(
        &self,
        project: Option<&ProjectId>,
    ) -> Result<Vec<Receipt>, AgentManagementError> {
        pending_in_snapshot(self.store().snapshot_shared()?.as_ref(), project)
    }

    /// Record one terminal outcome against the project action's frozen plan.
    pub fn finish_project_member_lifecycle(
        &self,
        action: &AgentActionId,
        outcome: &Member,
    ) -> Result<(), AgentManagementError> {
        if outcome.status == Status::Pending {
            return Err(AgentManagementError::InvalidStore);
        }
        self.update_project_member(action, outcome, |retry, member| {
            if member.status != Status::Pending {
                return if member == outcome {
                    Ok(((), false))
                } else {
                    Err(AgentManagementError::Conflict(
                        "project_member_lifecycle_outcome_changed",
                    ))
                };
            }
            *retry = None;
            *member = outcome.clone();
            Ok(((), true))
        })
    }

    /// Bound only member probe failures. A failed store write or an uncertain
    /// archive commit must still replay the same action to settlement.
    pub fn record_project_member_probe_failure(
        &self,
        action: &AgentActionId,
        pending: &Member,
        code: &str,
        message: &str,
        observed_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<Option<Member>, AgentManagementError> {
        self.update_project_member(action, pending, |retry_row, member| {
            if member.status != Status::Pending {
                return Ok((Some(member.clone()), false));
            }
            let mut retry: ProbeRetry = retry_row
                .as_ref()
                .map(|value| {
                    serde_json::from_value(value.clone())
                        .map_err(|_| AgentManagementError::InvalidStore)
                })
                .transpose()?
                .unwrap_or(ProbeRetry {
                    failures: 0,
                    first_failed_at: observed_at,
                    last_counted_at: None,
                });
            let expired =
                observed_at.signed_duration_since(retry.first_failed_at) >= MAX_PROBE_RETRY_AGE;
            if !expired
                && retry.failures != 0
                && observed_at
                    .signed_duration_since(retry.last_counted_at.unwrap_or(retry.first_failed_at))
                    < MIN_PROBE_RETRY_SPACING
            {
                return Ok((None, false));
            }
            retry.failures = retry.failures.saturating_add(1);
            retry.last_counted_at = Some(observed_at);
            if retry.failures >= MAX_PROBE_FAILURES || expired {
                member.status = Status::Skipped;
                member.reason = Some("probe_failed_repeatedly".into());
                member.error_code = Some(code.to_owned());
                member.error_message = Some(
                    message
                        .chars()
                        .take(200)
                        .map(|character| {
                            if character.is_control() {
                                ' '
                            } else {
                                character
                            }
                        })
                        .collect(),
                );
                *retry_row = None;
                return Ok((Some(member.clone()), true));
            }
            let value =
                serde_json::to_value(retry).map_err(|_| AgentManagementError::InvalidStore)?;
            *retry_row = Some(value);
            Ok((None, true))
        })
    }

    fn update_project_member<T>(
        &self,
        action: &AgentActionId,
        expected: &Member,
        update: impl FnOnce(
            &mut Option<serde_json::Value>,
            &mut Member,
        ) -> Result<(T, bool), AgentManagementError>,
    ) -> Result<T, AgentManagementError> {
        let _mutation = self.store().lock_mutations()?;
        self.store().edit_extra_pair(&key(action), &probe_retry_key(&expected.action_id), |plan, retry| {
            let mut members: Vec<Member> = serde_json::from_value(
                plan.clone().ok_or(AgentManagementError::InvalidStore)?,
            ).map_err(|_| AgentManagementError::InvalidStore)?;
            let member = members
                .iter_mut()
                .find(|member| {
                    member.action_id == expected.action_id
                        && member.cutex_session_id == expected.cutex_session_id
                        && member.archive_action_id == expected.archive_action_id
                })
                .ok_or(AgentManagementError::InvalidStore)?;
            let (result, changed) = update(retry, member)?;
            if changed {
                *plan = Some(serde_json::to_value(members).map_err(|_| AgentManagementError::InvalidStore)?);
            }
            Ok(result)
        })
    }

    pub fn review_project_member_archive(
        &self,
        receipt: &Receipt,
        path: &Path,
        member: &Member,
        operation: AgentArchiveOperation,
    ) -> Result<AgentArchiveReview, AgentManagementError> {
        check_child(
            self.store().snapshot_shared()?.as_ref(),
            receipt,
            &member.action_id,
            &member.cutex_session_id,
            operation,
        )?;
        self.review_agent_archive(
            &HumanManagementPrincipal::authenticated(),
            path,
            &member.cutex_session_id,
            operation,
        )
    }

    pub fn execute_project_member_archive(
        &self,
        receipt: &Receipt,
        path: &Path,
        request: &AgentArchiveRequest,
        runtime: &mut dyn AgentArchiveRuntime,
    ) -> Result<AgentArchiveReceipt, AgentManagementError> {
        // No principal is manufactured from the recovery caller. The durable
        // owner action authorizes exactly this child, and only while current.
        self.execute_authorized_agent_archive(path, request, runtime, |state, id, operation| {
            check_child(state, receipt, &request.action_id, id, operation)
        })
    }
}

fn check_child(
    state: &AgentManagementSnapshot,
    receipt: &Receipt,
    action: &AgentActionId,
    id: &crate::role_revision::CutexSessionId,
    operation: AgentArchiveOperation,
) -> Result<(), AgentManagementError> {
    let project = &receipt.project_id;
    let expected = match operation {
        AgentArchiveOperation::Archive => ProjectLifecycle::Archived,
        AgentArchiveOperation::Restore => ProjectLifecycle::Active,
        _ => return Err(AgentManagementError::Unauthorized),
    };
    if latest_lifecycle(state, project).is_none_or(|current| current.action_id != receipt.action_id)
        || super::project_entry(state, project)
            .is_none_or(|(_, record)| record.lifecycle != expected)
        || state
            .agents
            .get(id)
            .and_then(|agent| current_project_id(state, agent))
            .as_ref()
            != Some(project)
    {
        return Err(AgentManagementError::Conflict("project_member_changed"));
    }
    let members =
        load_members(state, &receipt.action_id)?.ok_or(AgentManagementError::InvalidStore)?;
    if !members.iter().any(|member| {
        member.action_id == *action
            && member.cutex_session_id == *id
            && member.status == Status::Pending
            && member.archive_action_id.is_some() == (operation == AgentArchiveOperation::Restore)
    }) {
        return Err(AgentManagementError::Conflict(
            "project_member_action_not_pending",
        ));
    }
    Ok(())
}

//! The roster owns deletion admission. Each operation has a project row and
//! an action-ID index in the existing keyed roster extension table.
use super::{DeleteInventory, DeleteMember, ProjectDeleteReceipt, ProjectDeleteRequest, RetainedPath};
use crate::{
    agent_management::{
        effective_authority_epoch, AgentActionId, AgentManagementError, AgentManagementSnapshot,
        AgentManagementStore, ProjectId, ProjectLifecycle, ProjectTombstone,
    },
    role_revision::{CutexSessionId, Sha256},
};
use serde::{Deserialize, Serialize};
use crate::management::v2::managed_worktrees::ownership::RetainedWorktree;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) struct Member {
    pub session_id: CutexSessionId,
    pub revision: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) struct Plan {
    pub project_revision: u64,
    pub members: Vec<Member>,
    pub retained_paths: Vec<RetainedPath>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) visible_members: Vec<DeleteMember>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) inventory: Vec<DeleteInventory>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) retained_worktrees: Vec<RetainedWorktree>,
    pub memory: crate::memory::store::project_delete::Inventory,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Step {
    Validate,
    Member(usize),
    MemberRecovery {
        index: usize,
        #[serde(with = "encoded_fingerprint")]
        fingerprint: crate::management::v2::storage_cleanup_fs::Fingerprint,
    },
    Delegations,
    TasksAndBoard,
    Artifacts,
    Services,
    Memory,
    References,
    Roster,
}

// The generic roster extension uses a JSON value and the journal buffers its
// tagged state. Persist the precise u128 timestamps through the fingerprint's
// JSON decoder instead of Serde's intermediate tagged-enum buffer.
mod encoded_fingerprint {
    use crate::management::v2::storage_cleanup_fs::Fingerprint;
    use serde::{Deserialize, Deserializer, Serializer};

    pub(super) fn serialize<S: Serializer>(
        value: &Fingerprint,
        output: S,
    ) -> Result<S::Ok, S::Error> {
        let encoded = serde_json::to_string(value).map_err(serde::ser::Error::custom)?;
        output.serialize_str(&encoded)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        input: D,
    ) -> Result<Fingerprint, D::Error> {
        let encoded = String::deserialize(input)?;
        serde_json::from_str(&encoded).map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub(crate) enum Journal {
    Running {
        action_id: AgentActionId,
        preview_digest: Sha256,
        plan: Plan,
        step: Step,
        #[serde(default)]
        abandoned: bool,
        #[serde(default)]
        control_revision: u32,
    },
    Complete {
        preview_digest: Sha256,
        receipt: ProjectDeleteReceipt,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        retained_worktrees: Vec<RetainedWorktree>,
    },
}

fn project_key(project_id: &ProjectId) -> String {
    format!("project_delete_v1:project:{project_id}")
}

fn action_key(action_id: &AgentActionId) -> String {
    format!("project_delete_v1:action:{action_id}")
}

fn unavailable(error: serde_json::Error) -> AgentManagementError {
    eprintln!("project deletion journal encoding: {error}");
    AgentManagementError::PersistenceUnavailable
}

/// The host fence covers the operation's project and action index together.
/// The roster computes its SQLite write from the persistent map's row diff.
fn edit<T>(
    store: &AgentManagementStore,
    operation: impl FnOnce(
        AgentManagementSnapshot,
    ) -> Result<(AgentManagementSnapshot, T, bool), AgentManagementError>,
) -> Result<T, AgentManagementError> {
    let _mutation = store.lock_mutations()?;
    store.with_state(true, operation)
}

pub(crate) fn read(
    snapshot: &AgentManagementSnapshot,
    project_id: &ProjectId,
) -> Result<Option<Journal>, AgentManagementError> {
    snapshot
        .extra
        .get(&project_key(project_id))
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(unavailable)
}

pub(in crate::management::v2) fn retained_worktrees(
    snapshot: &AgentManagementSnapshot,
    project_id: &ProjectId,
) -> Result<Option<Vec<RetainedWorktree>>, AgentManagementError> {
    Ok(match read(snapshot, project_id)? {
        Some(Journal::Complete { retained_worktrees, .. }) => Some(retained_worktrees),
        _ => None,
    })
}

pub(crate) fn require_no_running(
    snapshot: &AgentManagementSnapshot,
    project_id: &ProjectId,
) -> Result<(), AgentManagementError> {
    if is_running(snapshot, project_id) {
        return Err(AgentManagementError::Conflict("project_delete_in_progress"));
    }
    Ok(())
}

pub(crate) fn is_running(snapshot: &AgentManagementSnapshot, project_id: &ProjectId) -> bool {
    snapshot
        .extra
        .get(&project_key(project_id))
        .is_some_and(|journal| {
            journal.get("state").and_then(serde_json::Value::as_str) != Some("complete")
        })
}

pub(crate) fn replay(
    snapshot: &AgentManagementSnapshot,
    project_id: &ProjectId,
    request: &ProjectDeleteRequest,
) -> Result<Option<Journal>, AgentManagementError> {
    let conflict = || AgentManagementError::Conflict("action_id_payload_conflict");
    if let Some(bound_project) = snapshot.extra.get(&action_key(&request.action_id)) {
        let bound_project: ProjectId =
            serde_json::from_value(bound_project.clone()).map_err(unavailable)?;
        if &bound_project != project_id {
            return Err(conflict());
        }
        let journal =
            read(snapshot, project_id)?.ok_or(AgentManagementError::PersistenceUnavailable)?;
        let digest = match &journal {
            Journal::Running { preview_digest, .. } | Journal::Complete { preview_digest, .. } => {
                preview_digest
            }
        };
        if digest != &request.preview_digest {
            return Err(conflict());
        }
        return Ok(Some(journal));
    }
    Ok(None)
}

/// Admit under the roster's transaction lock. The validator compares the
/// captured roster evidence without performing any filesystem or runtime I/O.
pub(crate) fn admit(
    store: &AgentManagementStore,
    project_id: &ProjectId,
    request: &ProjectDeleteRequest,
    plan: Plan,
    validate: impl FnOnce(&AgentManagementSnapshot) -> Result<(), AgentManagementError>,
) -> Result<Journal, AgentManagementError> {
    edit(store, |mut snapshot| {
        if let Some(journal) = replay(&snapshot, project_id, request)? {
            return Ok((snapshot, journal, false));
        }
        require_no_running(&snapshot, project_id)?;
        if snapshot.project_tombstones.contains_key(project_id) {
            return Err(AgentManagementError::Conflict("project_deleted"));
        }
        let project =
            snapshot
                .project_states
                .get(project_id)
                .ok_or(AgentManagementError::Conflict(
                    "project_delete_preview_stale",
                ))?;
        if project.lifecycle != ProjectLifecycle::Archived
            || project.revision != plan.project_revision
        {
            return Err(AgentManagementError::Conflict(
                "project_delete_preview_stale",
            ));
        }
        validate(&snapshot)?;
        let journal = Journal::Running {
            action_id: request.action_id.clone(),
            preview_digest: request.preview_digest.clone(),
            plan,
            step: Step::Validate,
            abandoned: false,
            control_revision: 0,
        };
        snapshot.extra.insert(
            action_key(&request.action_id),
            serde_json::to_value(project_id).map_err(unavailable)?,
        );
        snapshot.extra.insert(
            project_key(project_id),
            serde_json::to_value(&journal).map_err(unavailable)?,
        );
        Ok((snapshot, journal, true))
    })
}

/// A reserved request has produced no effects until the inventory has been
/// checked under the project fence. State drift at that point needs a fresh
/// preview and may safely release the reservation.
pub(crate) fn withdraw_unvalidated(
    store: &AgentManagementStore,
    project_id: &ProjectId,
    expected: &Journal,
) -> Result<(), AgentManagementError> {
    let Journal::Running {
        action_id,
        step: Step::Validate,
        ..
    } = expected
    else {
        return Err(AgentManagementError::PersistenceUnavailable);
    };
    edit(store, |mut snapshot| {
        if read(&snapshot, project_id)?.as_ref() != Some(expected) {
            return Err(AgentManagementError::Conflict("project_delete_in_progress"));
        }
        snapshot.extra.remove(&project_key(project_id));
        snapshot.extra.remove(&action_key(action_id));
        Ok((snapshot, (), true))
    })
}

/// A caller runs one idempotent cleanup step outside roster locks, then
/// checkpoints it here. Roster removal and the terminal receipt share a write.
pub(crate) fn checkpoint(
    store: &AgentManagementStore,
    project_id: &ProjectId,
    expected: &Journal,
    next: Journal,
    finish_roster: impl FnOnce(&mut AgentManagementSnapshot) -> Result<(), AgentManagementError>,
) -> Result<(), AgentManagementError> {
    edit(store, |mut snapshot| {
        if read(&snapshot, project_id)?.as_ref() != Some(expected) {
            return Err(AgentManagementError::Conflict("project_delete_in_progress"));
        }
        if matches!(&next, Journal::Complete { .. }) {
            finish_roster(&mut snapshot)?;
        }
        snapshot.extra.insert(
            project_key(project_id),
            serde_json::to_value(next).map_err(unavailable)?,
        );
        Ok((snapshot, (), true))
    })
}

pub(crate) fn finalize_project(
    snapshot: &mut AgentManagementSnapshot,
    project_id: &ProjectId,
    plan: &Plan,
) -> Result<(), AgentManagementError> {
    let project = snapshot
        .project_states
        .get(project_id)
        .ok_or(AgentManagementError::NotFound("project_not_found"))?;
    if project.lifecycle != ProjectLifecycle::Archived || project.revision != plan.project_revision
    {
        return Err(AgentManagementError::Conflict(
            "project_delete_preview_stale",
        ));
    }
    let final_revision = project
        .revision
        .checked_add(1)
        .filter(|revision| *revision <= crate::management::v2::model::MAX_SAFE_SEQUENCE)
        .ok_or(AgentManagementError::Conflict("project_revision_overflow"))?;
    let authority = snapshot.projects.get(project_id);
    let final_authority_epoch = effective_authority_epoch(snapshot, project_id, authority);
    let removed_at = crate::agent_management::now();
    let tombstone = ProjectTombstone {
        project_id: project_id.clone(),
        final_revision,
        final_authority_epoch,
        removed_at,
        removed_by_human_management: true,
    };
    snapshot.projects.remove(project_id);
    snapshot.project_states.remove(project_id);
    snapshot.project_presentations.remove(project_id);
    snapshot.operator_grants.remove(project_id);
    snapshot.operator_grant_revisions.remove(project_id);
    snapshot
        .project_tombstones
        .insert(project_id.clone(), tombstone);
    snapshot
        .current_project_memberships
        .retain(|_, membership| membership.project_id.as_ref() != Some(project_id));
    snapshot
        .project_audit_events
        .retain(|_, event| &event.project_id != project_id);
    snapshot
        .operator_audit_events
        .retain(|_, event| &event.project_id != project_id);
    crate::agent_management::forget_project_mutation_receipts(snapshot, project_id);
    snapshot
        .authority_receipts
        .retain(|_, receipt| &receipt.authority.project_id != project_id);
    snapshot
        .legacy_director_ownership_import_receipts
        .retain(|_, receipt| &receipt.authority.project_id != project_id);
    let action_ids = snapshot
        .actions
        .iter()
        .filter(|(_, action)| &action.project_id == project_id)
        .map(|(id, _)| id.clone())
        .collect::<Vec<_>>();
    for id in action_ids {
        snapshot.actions.remove(&id);
        snapshot.sparse_requests.remove(&id);
        snapshot.tool_action_receipts.remove(id.as_str());
    }
    snapshot
        .phase_events
        .retain(|_, event| &event.project_id != project_id);
    snapshot
        .failure_events
        .retain(|_, event| &event.project_id != project_id);
    snapshot
        .reservation_reconciliation_events
        .retain(|_, event| &event.project_id != project_id);
    snapshot
        .human_management_operator_actions
        .retain(|_, action| &action.receipt.project_id != project_id);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        agent_management::ProjectStateRecord,
        management::v2::project_delete::{DeleteState, CONTRACT_VERSION},
        role_revision::{sha256_bytes, Rfc3339},
    };

    #[test]
    fn accepted_operation_resumes_from_its_last_committed_step() {
        let path =
            std::env::temp_dir().join(format!("cutex-project-delete-{}", uuid::Uuid::new_v4()));
        let store = AgentManagementStore::open(&path).unwrap();
        let project = ProjectId::new("archived").unwrap();
        let at = Rfc3339::new("2026-12-09T00:00:00Z").unwrap();
        store
            .with_state(true, |mut snapshot| {
                snapshot.project_states.insert(
                    project.clone(),
                    ProjectStateRecord {
                        project_id: project.clone(),
                        lifecycle: ProjectLifecycle::Archived,
                        revision: 12,
                        created_at: at.clone(),
                        updated_at: at.clone(),
                        archived_at: Some(at),
                        workspace_root: None,
                        last_director_epoch: None,
                        allow_director_ultrafast: false,
                    },
                );
                Ok((snapshot, (), true))
            })
            .unwrap();
        let mut plan = Plan {
            project_revision: 11,
            members: vec![],
            retained_paths: vec![],
            visible_members: vec![],
            inventory: vec![],
            retained_worktrees: vec![],
            memory: Default::default(),
        };
        let request = ProjectDeleteRequest {
            action_id: AgentActionId::new("delete-test").unwrap(),
            preview_digest: sha256_bytes(b"preview"),
        };
        assert!(matches!(
            admit(&store, &project, &request, plan.clone(), |_| Ok(())),
            Err(AgentManagementError::Conflict(
                "project_delete_preview_stale"
            ))
        ));
        assert!(read(&store.snapshot().unwrap(), &project)
            .unwrap()
            .is_none());
        plan.project_revision = 12;
        let initial = admit(&store, &project, &request, plan.clone(), |_| Ok(())).unwrap();
        std::fs::write(path.join("recovery-record"), b"fixture").unwrap();
        let fingerprint = crate::management::v2::storage_cleanup_fs::fingerprint(
            &path,
            std::path::Path::new("recovery-record"),
        )
        .unwrap();
        let next = Journal::Running {
            action_id: request.action_id.clone(),
            preview_digest: request.preview_digest.clone(),
            plan,
            step: Step::MemberRecovery {
                index: 0,
                fingerprint,
            },
            abandoned: false,
            control_revision: 0,
        };
        checkpoint(&store, &project, &initial, next.clone(), |_| unreachable!()).unwrap();
        drop(store);
        let store = AgentManagementStore::open(&path).unwrap();
        let snapshot = store.snapshot().unwrap();
        assert_eq!(
            replay(&snapshot, &project, &request).unwrap(),
            Some(next.clone())
        );
        let altered = ProjectDeleteRequest {
            action_id: request.action_id.clone(),
            preview_digest: sha256_bytes(b"another preview"),
        };
        assert!(matches!(
            replay(&snapshot, &project, &altered),
            Err(AgentManagementError::Conflict("action_id_payload_conflict"))
        ));
        let finished = Journal::Complete {
            preview_digest: request.preview_digest.clone(),
            retained_worktrees: vec![],
            receipt: ProjectDeleteReceipt {
                contract_version: CONTRACT_VERSION,
                action_id: request.action_id.clone(),
                project_id: project.clone(),
                state: DeleteState::Complete,
                retained_paths: vec![],
            },
        };
        assert!(checkpoint(
            &store,
            &project,
            &initial,
            finished.clone(),
            |_| unreachable!()
        )
        .is_err());
        assert!(checkpoint(&store, &project, &next, finished.clone(), |_| {
            Err(AgentManagementError::PersistenceUnavailable)
        })
        .is_err());
        assert_eq!(
            replay(&store.snapshot().unwrap(), &project, &request).unwrap(),
            Some(next.clone())
        );
        let Journal::Running { plan, .. } = &next else {
            unreachable!()
        };
        checkpoint(&store, &project, &next, finished.clone(), |snapshot| {
            finalize_project(snapshot, &project, plan)
        })
        .unwrap();
        let snapshot = store.snapshot().unwrap();
        assert!(!snapshot.project_states.contains_key(&project));
        assert_eq!(snapshot.project_tombstones[&project].final_revision, 13);
        assert_eq!(
            replay(&snapshot, &project, &request).unwrap(),
            Some(finished)
        );
    }
}

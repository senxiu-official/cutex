//! Owner-authorized host effects for the durable PA lifecycle journal.
use super::lifecycle::{self, Effect, Effects, Receipt, Request, State};
use super::Store;
use crate::agent_management::{
    agent_archive_disposition, effective_authority_epoch, project_entry, AgentActionId,
    AgentArchiveKind, AgentArchiveOperation, AgentArchiveReceipt, AgentArchiveRequest,
    AgentArchiveReview, AgentArchiveReviewRequest, AgentArchiveStage, AgentManagementSnapshot,
    AgentManagementStore, ProjectId, ProjectLifecycle,
};
use crate::management::{
    control_plane::{
        HumanManagementPrincipal, HumanManagementProjectMutationKind,
        HumanManagementProjectMutationRequest, HumanManagementProjectMutationSchema,
    },
    server::ManagementRequestContext,
};
use crate::role_revision::CutexSessionId;
use crate::schedules::{Schedule, Store as ScheduleStore};
use crate::session::model::CutexSessionRecord;
use crate::session::store::{archive_receipt_at, cutex_sessions_path, shared_session_row};
use anyhow::{bail, ensure, Context, Result};
use serde_json::json;

pub fn run(
    store: &Store,
    id: &str,
    request: &Request,
    principal: &HumanManagementPrincipal,
    context: &ManagementRequestContext,
) -> Result<Receipt> {
    super::require(!super::self_actions::owns_core_action(store,id,&request.action_id)?, "self_action_owner_settlement_required")?;
    lifecycle::run(
        store,
        id,
        request,
        &mut HostEffects {
            assistant_id: id,
            principal,
            context,
        },
    )
}

/// Replay only under a current owner principal. One unavailable assistant
/// should not prevent the remaining journal entries from finishing.
pub fn replay_pending(
    store: &Store,
    principal: &HumanManagementPrincipal,
    context: &ManagementRequestContext,
) -> Result<Vec<(String, Result<Receipt>)>> {
    Ok(lifecycle::pending(store)?
        .into_iter()
        .filter(|(id,request)| !super::self_actions::owns_core_action(store,id,&request.action_id).unwrap_or(true))
        .map(|(id, request)| {
            let result = run(store, &id, &request, principal, context);
            (id, result)
        })
        .collect())
}

struct HostEffects<'a> {
    assistant_id: &'a str,
    principal: &'a HumanManagementPrincipal,
    context: &'a ManagementRequestContext,
}

pub(super) fn owner_effects<'a>(id: &'a str, owner: &'a HumanManagementPrincipal, context: &'a ManagementRequestContext) -> impl Effects + 'a {
    HostEffects { assistant_id:id, principal:owner, context }
}

impl Effects for HostEffects<'_> {
    fn schedules(&mut self, session: &str) -> Result<Vec<Schedule>> {
        lifecycle::collect_schedules(&ScheduleStore::open_default()?, session)
    }

    fn apply(&mut self, effect: Effect<'_>) -> Result<()> {
        match effect {
            Effect::Session {
                session,
                archived,
                action_id,
            } => self.session(session, archived, action_id),
            Effect::Project {
                project,
                session,
                archived,
                action_id,
            } => self.project(project, session, archived, action_id),
            Effect::Schedule {
                original,
                enabled,
                action_id,
            } => lifecycle::apply_schedule(
                &ScheduleStore::open_default()?,
                original,
                enabled,
                action_id,
                chrono::Utc::now(),
            ),
            Effect::Alarms { session, paused } => {
                crate::agent_bus::alarms::pause_personal_assistant(session, paused)
            }
        }
    }

    fn changed(&mut self, state: State, receipt: Option<&Receipt>) {
        let mut areas = vec!["assistant", "lifecycle", "requests", "agenda", "brief"];
        if receipt.is_some() {
            areas.push("audit");
        }
        let mut event = json!({"assistantId": self.assistant_id, "areas": areas, "state": state});
        if let Some(receipt) = receipt {
            event["defaultInvalidationReason"] = json!(receipt.default_invalidation_reason);
        }
        crate::management::v2::documents::publish_host_event(super::CHANGED_EVENT, event);
    }
}

impl HostEffects<'_> {
    fn bound_session(
        &self,
        snapshot: &AgentManagementSnapshot,
        session: &str,
        project: &ProjectId,
    ) -> Result<(std::sync::Arc<CutexSessionRecord>, AgentArchiveKind)> {
        let row = shared_session_row(session)?
            .ok_or_else(|| super::fault("assistant_lifecycle_conflict"))
            .context("assistant session missing")?;
        let creation_action = format!("human-agent:personal-assistant-{}", self.assistant_id);
        super::require(
            row.creation_action.as_deref() == Some(creation_action.as_str())
                && crate::memory::project_for_session(snapshot, session).as_ref() == Some(project),
            "assistant_lifecycle_conflict",
        )
        .context("assistant session binding changed")?;
        let kind = agent_archive_disposition(snapshot, &row)?.archive_kind;
        super::require(
            kind != AgentArchiveKind::Permanent,
            "assistant_lifecycle_conflict",
        )
        .context("assistant session permanently retired")?;
        Ok((row, kind))
    }

    fn session(&self, session: &str, archived: bool, action_id: &str) -> Result<()> {
        let id = CutexSessionId::new(session).map_err(|_| super::fault("binding_conflict"))?;
        let project = ProjectId::new(format!("{}-home", self.assistant_id))?;
        let authority = AgentManagementStore::open_default()?;
        let snapshot = authority.snapshot_shared()?;
        let (row, current) = self.bound_session(&snapshot, session, &project)?;
        let path = cutex_sessions_path()?;
        SessionStep {
            id: &id,
            project: &project,
            row: &row,
            current,
            archived,
            action_id,
        }
        .run(
            |child| {
                // The session projection commits before the authority mirror.
                Ok(archive_receipt_at(&path, child.as_str())?
                    .or_else(|| snapshot.agent_archive_actions.get(child).cloned()))
            },
            |request| {
                Ok((self.context.review_agent_archive)(
                    self.principal,
                    request,
                )?)
            },
            |request| {
                Ok((self.context.execute_agent_archive)(
                    self.principal,
                    request,
                )?)
            },
        )
    }

    fn project(&self, project: &str, session: &str, archived: bool, action_id: &str) -> Result<()> {
        ensure!(
            project == format!("{}-home", self.assistant_id),
            "assistant project binding changed"
        );
        let id = ProjectId::new(project)?;
        let action_id = AgentActionId::new(action_id)?;
        let authority = AgentManagementStore::open_default()?;
        let snapshot = authority.snapshot_shared()?;
        let (director, project) = project_entry(&snapshot, &id)
            .ok_or_else(|| super::fault("assistant_lifecycle_conflict"))
            .context("assistant coordination project missing")?;
        let (operation, target) = if archived {
            (
                HumanManagementProjectMutationKind::Archive { archive_members: false },
                ProjectLifecycle::Archived,
            )
        } else {
            (
                HumanManagementProjectMutationKind::Restore,
                ProjectLifecycle::Active,
            )
        };
        super::require(
            project.lifecycle != ProjectLifecycle::Removed,
            "assistant_lifecycle_conflict",
        )
        .context("assistant coordination project removed")?;
        self.bound_session(&snapshot, session, &id)?;
        if let Some(action) = snapshot.human_management_project_mutations.get(&action_id) {
            let receipt = &action.receipt;
            ensure!(
                receipt.action_id == action_id
                    && receipt.project_id == id
                    && receipt.operation == operation,
                "assistant project archive receipt identity mismatch"
            );
            ensure!(
                project.lifecycle == target,
                "assistant project archive state changed"
            );
            return Ok(());
        }
        if project.lifecycle == target {
            return Ok(());
        }
        let receipt = (self.context.execute_personal_assistant_project_lifecycle)(
            self.principal,
            &HumanManagementProjectMutationRequest {
                schema: HumanManagementProjectMutationSchema::V1,
                action_id: action_id.clone(),
                project_id: id.clone(),
                expected_authority_epoch: Some(effective_authority_epoch(&snapshot, &id, director)),
                expected_project_revision: Some(project.revision),
                operation: operation.clone(),
            },
        )?;
        ensure!(
            receipt.action_id == action_id
                && receipt.project_id == id
                && receipt.operation == operation
                && receipt
                    .project_state
                    .is_some_and(|state| state.lifecycle == target),
            "assistant project archive receipt identity mismatch"
        );
        Ok(())
    }
}

struct SessionStep<'a> {
    id: &'a CutexSessionId,
    project: &'a ProjectId,
    row: &'a CutexSessionRecord,
    current: AgentArchiveKind,
    archived: bool,
    action_id: &'a str,
}

impl SessionStep<'_> {
    fn run(
        &self,
        mut read_receipt: impl FnMut(&AgentActionId) -> Result<Option<AgentArchiveReceipt>>,
        review: impl FnOnce(&AgentArchiveReviewRequest) -> Result<AgentArchiveReview>,
        execute: impl FnOnce(&AgentArchiveRequest) -> Result<AgentArchiveReceipt>,
    ) -> Result<()> {
        let (operation, target) = if self.archived {
            (AgentArchiveOperation::Archive, AgentArchiveKind::Soft)
        } else {
            (AgentArchiveOperation::Restore, AgentArchiveKind::Active)
        };
        ensure!(
            self.current != AgentArchiveKind::Permanent,
            "assistant session permanently retired"
        );
        let mut attempt = 0u64;
        let request = loop {
            let child = AgentActionId::new(if attempt == 0 {
                self.action_id.to_owned()
            } else {
                format!("{}-retry-{attempt}", self.action_id)
            })?;
            if let Some(saved) = read_receipt(&child)? {
                ensure!(
                    saved.request.action_id == child
                        && &saved.request.review.cutex_session_id == self.id
                        && saved.request.review.operation == operation
                        && saved.request.review.current_project_id.as_ref() == Some(self.project),
                    "assistant session archive receipt identity mismatch"
                );
                match saved.stage {
                    AgentArchiveStage::Committed => {
                        ensure!(
                            self.current == target,
                            "assistant session archive state changed"
                        );
                        return verify_session_receipt(&saved, target);
                    }
                    AgentArchiveStage::StoppedNotArchived => {
                        // Only advance the key after a known terminal failure.
                        attempt = attempt.checked_add(1).context("archive attempt overflow")?;
                        continue;
                    }
                    AgentArchiveStage::Prepared
                    | AgentArchiveStage::Stopped
                    | AgentArchiveStage::Uncertain => {
                        break saved.request;
                    }
                    AgentArchiveStage::PermanentRetirementCommitted => {
                        bail!("assistant session permanently retired");
                    }
                }
            }
            // A PA may already have been soft archived through an older host.
            if self.current == target {
                return Ok(());
            }
            let review = review(&AgentArchiveReviewRequest {
                cutex_session_id: self.id.clone(),
                operation,
            })?;
            ensure!(
                &review.cutex_session_id == self.id
                    && review.operation == operation
                    && review.current_project_id.as_ref() == Some(self.project)
                    && review.revision == self.row.durable_revision()
                    && review.runtime_generation == self.row.runtime_generation,
                "assistant session changed during archive review"
            );
            break AgentArchiveRequest {
                action_id: child,
                review,
                reason: Some("personal assistant lifecycle".into()),
            };
        };
        let receipt = execute(&request)?;
        ensure!(
            receipt.request == request,
            "assistant session archive receipt identity mismatch"
        );
        verify_session_receipt(&receipt, target)
    }
}

fn verify_session_receipt(receipt: &AgentArchiveReceipt, target: AgentArchiveKind) -> Result<()> {
    ensure!(
        receipt.stage == AgentArchiveStage::Committed,
        "assistant session archive incomplete ({:?}): {}",
        receipt.stage,
        receipt
            .error
            .as_deref()
            .unwrap_or("archive receipt pending")
    );
    ensure!(
        receipt.archive_kind == Some(target)
            && receipt.result.as_ref().is_some_and(|row| {
                row.cutex_session_id == receipt.request.review.cutex_session_id.as_str()
                    && row.is_retired() == (target == AgentArchiveKind::Soft)
            }),
        "assistant session archive result mismatch"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::role_revision::{Rfc3339, Sha256};
    use crate::session::model::CutexSessionArchiveState;

    struct SessionFixture {
        id: CutexSessionId,
        project: ProjectId,
        row: CutexSessionRecord,
    }

    impl SessionFixture {
        fn new() -> Self {
            let id = CutexSessionId::new("cutex.fixture-pa").unwrap();
            Self {
                row: CutexSessionRecord::new(
                    id.as_str().into(),
                    None,
                    "local".into(),
                    "cwd".into(),
                    None,
                )
                .unwrap(),
                id,
                project: ProjectId::new("pa-fixture-home").unwrap(),
            }
        }

        fn step(&self, current: AgentArchiveKind) -> SessionStep<'_> {
            SessionStep {
                id: &self.id,
                project: &self.project,
                row: &self.row,
                current,
                archived: true,
                action_id: "lifecycle-session",
            }
        }

        fn review(&self) -> AgentArchiveReview {
            AgentArchiveReview {
                cutex_session_id: self.id.clone(),
                formal_name: "PA fixture".into(),
                operation: AgentArchiveOperation::Archive,
                current_project_id: Some(self.project.clone()),
                revision: self.row.durable_revision(),
                runtime_generation: self.row.runtime_generation,
            }
        }

        fn receipt(&self, stage: AgentArchiveStage) -> AgentArchiveReceipt {
            let archived = stage == AgentArchiveStage::Committed;
            let mut row = self.row.clone();
            row.archive_state = CutexSessionArchiveState::Retired;
            AgentArchiveReceipt {
                request: AgentArchiveRequest {
                    action_id: AgentActionId::new("lifecycle-session").unwrap(),
                    review: self.review(),
                    reason: Some("original persisted reason".into()),
                },
                request_sha256: Sha256::new("a".repeat(64)).unwrap(),
                stage,
                result: archived.then_some(row),
                error: None,
                committed_at: Rfc3339::new("2026-11-28T00:00:00Z").unwrap(),
                archive_kind: archived.then_some(AgentArchiveKind::Soft),
                restorable: archived.then_some(true),
            }
        }
    }

    #[test]
    fn uncertain_archive_replays_exact_request_and_key() {
        let fixture = SessionFixture::new();
        let mut saved = fixture.receipt(AgentArchiveStage::Uncertain);
        saved.request.review.runtime_generation += 1;
        fixture
            .step(AgentArchiveKind::Active)
            .run(
                |key| {
                    assert_eq!(key, &saved.request.action_id);
                    Ok(Some(saved.clone()))
                },
                |_| panic!("a persisted action must reuse its review"),
                |request| {
                    assert_eq!(request, &saved.request);
                    let mut committed = fixture.receipt(AgentArchiveStage::Committed);
                    committed.request = request.clone();
                    Ok(committed)
                },
            )
            .unwrap();
    }

    #[test]
    fn committed_archive_skips_callbacks_only_for_the_exact_target() {
        let fixture = SessionFixture::new();
        let saved = fixture.receipt(AgentArchiveStage::Committed);
        for (current, correct_project, succeeds) in [
            (AgentArchiveKind::Soft, true, true),
            (AgentArchiveKind::Active, true, false),
            (AgentArchiveKind::Soft, false, false),
            (AgentArchiveKind::Permanent, true, false),
        ] {
            let mut receipt = saved.clone();
            if !correct_project {
                receipt.request.review.current_project_id = None;
            }
            let result = fixture.step(current).run(
                |_| Ok(Some(receipt.clone())),
                |_| panic!("a committed action must not review again"),
                |_| panic!("a committed or mismatched action must not execute again"),
            );
            assert_eq!(result.is_ok(), succeeds);
        }
    }

    #[test]
    fn terminal_failure_advances_to_the_same_retry_key() {
        let fixture = SessionFixture::new();
        let failed = fixture.receipt(AgentArchiveStage::StoppedNotArchived);
        let mut retried = fixture.receipt(AgentArchiveStage::Committed);
        let retry_key = AgentActionId::new("lifecycle-session-retry-1").unwrap();
        retried.request.action_id = retry_key.clone();
        fixture
            .step(AgentArchiveKind::Active)
            .run(
                |key| {
                    if *key == failed.request.action_id {
                        return Ok(Some(failed.clone()));
                    }
                    assert_eq!(key, &retry_key);
                    Ok(None)
                },
                |request| {
                    assert_eq!(request.cutex_session_id, fixture.id);
                    assert_eq!(request.operation, AgentArchiveOperation::Archive);
                    Ok(fixture.review())
                },
                |request| {
                    assert_eq!(request.action_id, retry_key);
                    retried.request = request.clone();
                    Ok(retried.clone())
                },
            )
            .unwrap();
        fixture
            .step(AgentArchiveKind::Soft)
            .run(
                |key| {
                    if *key == failed.request.action_id {
                        return Ok(Some(failed.clone()));
                    }
                    assert_eq!(key, &retried.request.action_id);
                    Ok(Some(retried.clone()))
                },
                |_| panic!("a committed retry must not review again"),
                |_| panic!("a committed retry must not execute again"),
            )
            .unwrap();
    }
}

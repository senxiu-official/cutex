//! Provider effects restricted to the accepted assistant's own durable records.
use super::super::provider::project_helper::ArchiveAuthorizationBoundary;
use super::super::{
    AgentArchiveKind, AgentArchiveOperation, AgentArchiveReceipt, AgentArchiveRequest,
    AgentArchiveReview, AgentArchiveRuntime, AgentArchiveStage, AgentManagementSnapshot,
};
use super::{personal_assistant, *};
use crate::{
    personal_assistants::{
        lifecycle,
        self_actions::{self, EffectIntent},
        Assistant, Store as PaStore,
    },
    role_revision::CutexSessionId,
    session::{
        model::CutexSessionRecord,
        store::{archive_receipt_at, cutex_sessions_path, load_session_row},
    },
};
use anyhow::{ensure, Context, Result};
use serde_json::json;
use std::path::{Path, PathBuf};

pub(in crate::agent_management) fn coordination_project(
    intent: &EffectIntent,
) -> Result<ProjectId> {
    let target = intent.target();
    ensure!(
        target.session_id() == target.actor_session(),
        AgentManagementError::Unauthorized
    );
    Ok(ProjectId::new(format!("{}-home", target.assistant_id()))?)
}

pub(in crate::agent_management) fn verify_bound_session(
    state: &AgentManagementSnapshot,
    row: &Assistant,
    intent: &EffectIntent,
    record: &CutexSessionRecord,
) -> Result<ProjectId> {
    let target = intent.target();
    let project = coordination_project(intent)?;
    let id = CutexSessionId::new(target.session_id()).map_err(|_|AgentManagementError::Unauthorized)?;
    let creation = format!("human-agent:personal-assistant-{}", row.id);
    ensure!(
        row.id == target.assistant_id()
            && row.session_id.as_deref() == Some(target.session_id())
            && row.config.home_instance_id == target.instance_id()
            && row.coordination_project_id == project.as_str()
            && record.cutex_session_id == target.session_id()
            && record.creation_action.as_deref() == Some(creation.as_str())
            && record.agent_enabled
            && record.registration_class
                == crate::agent_bus::model::AgentRegistrationClass::Persistent,
        AgentManagementError::Conflict("assistant_self_binding_changed"),
    );
    let agent = state
        .agents
        .get(&id)
        .ok_or(AgentManagementError::NotFound("durable_agent_missing"))?;
    ensure!(
        agent.retired_at.is_none() && current_project_id(state, agent).as_ref() == Some(&project),
        AgentManagementError::Conflict("assistant_self_binding_changed"),
    );
    super::super::ensure_agent_not_permanently_retired_in(state, record)?;
    Ok(project)
}

fn record_at(path: &Path, intent: &EffectIntent) -> Result<CutexSessionRecord> {
    load_session_row(path, intent.target().session_id())?
        .map(|(_, record)| record)
        .ok_or_else(|| AgentManagementError::NotFound("durable_agent_missing").into())
}

fn step_key(intent: &EffectIntent, step: &str) -> String {
    format!("pa-self-provider-v1:{}:{step}", intent.effect_action_id())
}

impl AgentManagementProvider {
    fn self_record_path(&self) -> Result<PathBuf> {
        self.current_names_path
            .clone()
            .map(Ok)
            .unwrap_or_else(cutex_sessions_path)
    }

    pub fn rename_personal_assistant_self_project(
        &self,
        pa: &PaStore,
        intent: &EffectIntent,
    ) -> Result<ProjectPresentationSettings> {
        let _entry = self.entry_locks(None, true, "PA self project rename")?;
        let state = self.store().snapshot()?;
        let record = record_at(&self.self_record_path()?, intent)?;
        self_actions::with_provider_rename(pa, intent, |row, journal| {
            let project = verify_bound_session(&state, row, intent, &record)?;
            ensure!(
                record.is_active(),
                AgentManagementError::Conflict("assistant_self_binding_changed")
            );
            let key = step_key(intent, "project-name");
            let mut result = None;
            journal.apply(
                row,
                |_| Ok(()),
                |step| {
                    ensure!(
                        step.id == project.as_str(),
                        AgentManagementError::Unauthorized
                    );
                    let (director, _) = project_entry(&state, &project)
                        .ok_or(AgentManagementError::ProjectNotAuthorized)?;
                    let current = state
                        .project_presentations
                        .get(&project)
                        .ok_or(AgentManagementError::InvalidStore)?;
                    if let Some(prior) = personal_assistant::prior(&state, &key, intent.digest())? {
                        let previous: ProjectPresentationSettings =
                            serde_json::from_value(prior["result"]["presentation"].clone())?;
                        ensure!(
                            previous.display_name == step.desired
                                && current.display_name == step.desired,
                            AgentManagementError::Conflict("assistant_self_name_changed"),
                        );
                        result = Some(previous);
                        return Ok(());
                    }
                    step.should_write(&current.display_name)?;
                    let request = HumanManagementPresentationUpdateRequest {
                        schema:
                            crate::management::control_plane::HumanManagementPresentationSchema::V1,
                        project_id: project.clone(),
                        expected_authority_epoch: Some(effective_authority_epoch(
                            &state, &project, director,
                        )),
                        expected_presentation_revision: Some(current.revision),
                        presentation: ProjectPresentationInput {
                            display_name: step.desired.into(),
                            badge_label: current.badge_label.clone(),
                            color: current.color,
                            icon: None,
                        },
                    };
                    let context = personal_assistant::CommitContext::SelfRecord {
                        key: &key,
                        intent,
                        project: &project,
                    };
                    result =
                        Some(self.update_project_presentation_as_locked(&request, Some(&context))?);
                    Ok(())
                },
            )?;
            result.ok_or_else(|| AgentManagementError::InvalidStore.into())
        })
    }

    pub fn archive_personal_assistant_self_project(
        &self,
        pa: &PaStore,
        intent: &EffectIntent,
    ) -> Result<HumanManagementProjectMutationReceipt> {
        let _entry = self.entry_locks(None, true, "PA self project archive")?;
        let state = self.store().snapshot()?;
        let path = self.self_record_path()?;
        let record = record_at(&path, intent)?;
        self_actions::with_provider_archive(pa, intent, |row, journal| {
            let project = verify_bound_session(&state, row, intent, &record)?;
            let (director, current) = project_entry(&state, &project)
                .ok_or(AgentManagementError::ProjectNotAuthorized)?;
            ensure!(
                super::super::agent_archive_disposition(&state, &record)?.archive_kind
                    == AgentArchiveKind::Soft,
                AgentManagementError::Conflict("assistant_self_session_not_archived"),
            );
            ensure!(
                matches!(
                    archive_plan(&state, &path, intent, journal, row, &record, &project)?,
                    ArchivePlan::Completed(_)
                ),
                AgentManagementError::Conflict("assistant_self_session_not_archived"),
            );
            let key = step_key(intent, "project-archive");
            let action_id =
                super::super::AgentActionId::new(lifecycle::step_id(&row.id, journal, "project"))?;
            if let Some(prior) = personal_assistant::prior(&state, &key, intent.digest())? {
                let receipt: HumanManagementProjectMutationReceipt =
                    serde_json::from_value(prior["result"].clone())?;
                ensure!(
                    receipt.action_id == action_id
                        && receipt.project_id == project
                        && matches!(receipt.operation, HumanManagementProjectMutationKind::Archive { archive_members: false })
                        && !receipt.audit_event.performed_by_human_management
                        && current.lifecycle == ProjectLifecycle::Archived,
                    AgentManagementError::Conflict("assistant_self_project_state_changed"),
                );
                return Ok(receipt);
            }
            ensure!(
                !state
                    .human_management_project_mutations
                    .contains_key(&action_id),
                AgentManagementError::Conflict("action_id_domain_conflict"),
            );
            let request = HumanManagementProjectMutationRequest {
                schema: HumanManagementProjectMutationSchema::V1,
                action_id,
                project_id: project.clone(),
                expected_authority_epoch: Some(effective_authority_epoch(
                    &state, &project, director,
                )),
                expected_project_revision: Some(current.revision),
                operation: HumanManagementProjectMutationKind::Archive { archive_members: false },
            };
            let context = personal_assistant::CommitContext::SelfRecord {
                key: &key,
                intent,
                project: &project,
            };
            Ok(self.execute_project_mutation_as_locked(&request, Some(&context))?)
        })
    }

    pub fn archive_personal_assistant_self_session(
        &self,
        pa: &PaStore,
        intent: &EffectIntent,
        runtime: &mut dyn AgentArchiveRuntime,
    ) -> Result<AgentArchiveReceipt> {
        let path = self.self_record_path()?;
        super::super::with_archive_fence_first(None, || {
            let plan = {
                let _entry = self.entry_locks(None, true, "PA self archive review")?;
                let state = self.store().snapshot()?;
                let record = record_at(&path, intent)?;
                self_actions::with_provider_archive(pa, intent, |row, journal| {
                    let project = verify_bound_session(&state, row, intent, &record)?;
                    archive_plan(&state, &path, intent, journal, row, &record, &project)
                })?
            };
            let (request, fresh) = match plan {
                ArchivePlan::Completed(receipt) => return Ok(receipt),
                ArchivePlan::Execute { request, fresh } => (request, fresh),
            };
            let authorize = |state: &AgentManagementSnapshot, check_revision: bool| -> Result<()> {
                let record = record_at(&path, intent)?;
                self_actions::with_provider_archive(pa, intent, |row, _| {
                    let project = verify_bound_session(state, row, intent, &record)?;
                    verify_frozen_request(&request, intent, &record, &project)?;
                    if fresh && check_revision {
                        ensure!(
                            record.durable_revision() == request.review.revision,
                            AgentManagementError::Conflict("assistant_self_occurrence_changed"),
                        );
                    }
                    Ok(())
                })
            };
            let commit = |state: &AgentManagementSnapshot, run: &mut dyn FnMut() -> Result<()>| {
                let record = record_at(&path, intent)?;
                self_actions::with_provider_archive(pa, intent, |row, _| {
                    let project = verify_bound_session(state, row, intent, &record)?;
                    verify_frozen_request(&request, intent, &record, &project)?;
                    run()
                })
            };
            Ok(self.execute_authorized_agent_archive_rechecked(
                &path,
                &request,
                runtime,
                |boundary, state, _, _| {
                    authorize(
                        state,
                        matches!(
                            boundary,
                            ArchiveAuthorizationBoundary::Admit
                                | ArchiveAuthorizationBoundary::Prepare
                        ),
                    )
                    .map_err(archive_authorization_error)
                },
                commit,
            )?)
        })
    }
}

fn archive_authorization_error(error: anyhow::Error) -> AgentManagementError {
    error
        .downcast()
        .unwrap_or(AgentManagementError::Unauthorized)
}

enum ArchivePlan {
    Completed(AgentArchiveReceipt),
    Execute {
        request: AgentArchiveRequest,
        fresh: bool,
    },
}

fn archive_plan(
    state: &AgentManagementSnapshot,
    path: &Path,
    intent: &EffectIntent,
    journal: &lifecycle::Request,
    row: &Assistant,
    record: &CutexSessionRecord,
    project: &ProjectId,
) -> Result<ArchivePlan> {
    use super::super::{store::request_sha256, AgentActionId};
    let base = lifecycle::step_id(&row.id, journal, "session");
    let mut attempt = 0_u64;
    loop {
        let action = AgentActionId::new(if attempt == 0 {
            base.clone()
        } else {
            format!("{base}-retry-{attempt}")
        })?;
        if let Some(saved) = archive_receipt_at(path, action.as_str())?
            .or_else(|| state.agent_archive_actions.get(&action).cloned())
        {
            ensure!(
                saved.request.action_id == action
                    && saved.request_sha256 == request_sha256(&saved.request)?,
                AgentManagementError::InvalidStore,
            );
            verify_frozen_request(&saved.request, intent, record, project)?;
            match saved.stage {
                AgentArchiveStage::Committed => {
                    let result = saved
                        .result
                        .as_ref()
                        .ok_or(AgentManagementError::InvalidStore)?;
                    ensure!(
                        saved.archive_kind == Some(AgentArchiveKind::Soft)
                            && result.is_retired()
                            && record.is_retired()
                            && result.cutex_session_id == record.cutex_session_id
                            && result.runtime_generation == record.runtime_generation
                            && result.app_server_thread_id() == record.app_server_thread_id(),
                        AgentManagementError::Conflict("assistant_self_session_archive_changed"),
                    );
                    return Ok(ArchivePlan::Completed(saved));
                }
                AgentArchiveStage::StoppedNotArchived => {
                    attempt = attempt.checked_add(1).context("archive attempt overflow")?;
                    continue;
                }
                AgentArchiveStage::Prepared
                | AgentArchiveStage::Stopped
                | AgentArchiveStage::Uncertain => {
                    return Ok(ArchivePlan::Execute {
                        request: saved.request,
                        fresh: false,
                    });
                }
                AgentArchiveStage::PermanentRetirementCommitted => {
                    return Err(AgentManagementError::Unauthorized.into())
                }
            }
        }
        ensure!(
            record.is_active(),
            AgentManagementError::Conflict("assistant_self_session_archive_changed")
        );
        let id = CutexSessionId::new(intent.target().session_id()).map_err(|_|AgentManagementError::Unauthorized)?;
        return Ok(ArchivePlan::Execute {
            request: AgentArchiveRequest {
                action_id: action,
                reason: Some(archive_reason(intent, record)),
                review: AgentArchiveReview {
                    cutex_session_id: id,
                    formal_name: record
                        .formal_agent_name
                        .clone()
                        .unwrap_or_else(|| record.cutex_session_id.clone()),
                    operation: AgentArchiveOperation::Archive,
                    current_project_id: Some(project.clone()),
                    revision: record.durable_revision(),
                    runtime_generation: record.runtime_generation,
                },
            },
            fresh: true,
        });
    }
}

fn archive_reason(intent: &EffectIntent, record: &CutexSessionRecord) -> String {
    json!({
        "kind":"personalAssistantSelf",
        "assistantId":intent.target().assistant_id(),
        "actorSessionId":intent.target().actor_session(),
        "intentSha256":intent.digest(),
        "source":intent.source(),
        "threadSha256":crate::approvals::request_digest(&json!(record.app_server_thread_id())),
    })
    .to_string()
}

fn verify_frozen_request(
    request: &AgentArchiveRequest,
    intent: &EffectIntent,
    record: &CutexSessionRecord,
    project: &ProjectId,
) -> Result<()> {
    ensure!(
        request.review.operation == AgentArchiveOperation::Archive
            && request.review.cutex_session_id.as_str() == record.cutex_session_id
            && request.review.runtime_generation == record.runtime_generation
            && request.review.current_project_id.as_ref() == Some(project)
            && request.reason.as_deref() == Some(archive_reason(intent, record).as_str()),
        AgentManagementError::Conflict("assistant_self_occurrence_changed"),
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        agent_bus::model::AgentRegistrationClass,
        agent_management::ManagedAgentSpec,
        personal_assistants::{naming, Config, Update},
        session::store::{update_session_row, with_locked_session_rows},
    };
    use rusqlite::{params, Connection, TransactionBehavior};
    use serde_json::Value;

    fn accepted(
        pa_db: &Connection,
        row: &Assistant,
        action: &str,
        operation: Value,
    ) -> EffectIntent {
        let session = row.session_id.as_deref().unwrap();
        let digest = crate::approvals::request_digest(&json!([action, row.revision, operation]));
        let data = json!({
            "target": {
                "assistantId":row.id,"instanceId":row.config.home_instance_id,
                "sessionId":session,"actorSession":session
            },
            "actionId":action,
            "effectActionId":format!("pa-self-{}", crate::approvals::request_digest(&json!([session,action]))),
            "digest":digest,
            "expectedAssistantRevision":row.revision,
            "source":{
                "origin":"ownerInstruction","sessionId":session,"inputId":"fixture-input",
                "turnId":"fixture-turn","timelineItemId":null,"runtimeGeneration":7
            },
            "operation":operation
        });
        pa_db
            .execute_batch(
                "CREATE TABLE IF NOT EXISTS pa_self_actions (
                actor TEXT NOT NULL, action TEXT NOT NULL, digest TEXT NOT NULL,
                state TEXT NOT NULL, body TEXT NOT NULL, PRIMARY KEY(actor, action)
            );",
            )
            .unwrap();
        pa_db.execute(
            "INSERT INTO pa_self_actions(actor,action,digest,state,body) VALUES(?1,?2,?3,'accepted',?4)",
            params![session,action,digest,json!({"state":"accepted","intent":data}).to_string()],
        ).unwrap();
        serde_json::from_value(data).unwrap()
    }

    struct Runtime<'a> {
        pa_path: &'a Path,
        fail_prepare: bool,
        prepares: usize,
        stops: usize,
    }

    impl AgentArchiveRuntime for Runtime<'_> {
        fn prepare(&mut self, _: &CutexSessionRecord, restoring: bool) -> Result<()> {
            assert!(!restoring);
            self.prepares += 1;
            // Native preparation must not run with the PA transaction held.
            let mut conn = Connection::open(self.pa_path)?;
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.rollback()?;
            anyhow::ensure!(!self.fail_prepare, "fixture stopped at native prepare");
            Ok(())
        }
        fn stop_and_verify(&mut self, _: &CutexSessionRecord) -> Result<()> {
            self.stops += 1;
            Ok(())
        }
        fn verify_offline(&mut self, _: &CutexSessionRecord) -> Result<()> {
            Ok(())
        }
    }

    struct Effects<'a> {
        provider: &'a AgentManagementProvider,
        pa: &'a PaStore,
        intent: &'a EffectIntent,
        runtime: Runtime<'a>,
    }

    impl lifecycle::Effects for Effects<'_> {
        fn schedules(&mut self, _: &str) -> Result<Vec<crate::schedules::Schedule>> {
            Ok(Vec::new())
        }
        fn apply(&mut self, effect: lifecycle::Effect<'_>) -> Result<()> {
            match effect {
                lifecycle::Effect::Alarms { paused: true, .. } => Ok(()),
                lifecycle::Effect::Session { archived: true, .. } => {
                    let receipt = self.provider.archive_personal_assistant_self_session(
                        self.pa,
                        self.intent,
                        &mut self.runtime,
                    )?;
                    anyhow::ensure!(
                        receipt.stage == AgentArchiveStage::Committed,
                        "fixture archive incomplete"
                    );
                    Ok(())
                }
                lifecycle::Effect::Project { archived: true, .. } => {
                    let receipt = self
                        .provider
                        .archive_personal_assistant_self_project(self.pa, self.intent)?;
                    assert!(!receipt.audit_event.performed_by_human_management);
                    Ok(())
                }
                _ => unreachable!("fixture only archives the assistant"),
            }
        }
    }

    #[test]
    fn own_name_and_archive_are_bound_and_replay_exactly() {
        const CASE: &str = "agent_management::projects::self_record::tests::own_name_and_archive_are_bound_and_replay_exactly";
        const CHILD: &str = "CUTEX_PA_SELF_PROVIDER_TEST_CHILD";
        if crate::config::env::var_os(CHILD).is_none() {
            let _lock = crate::config::paths::test_home_env_lock();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", CASE, "--test-threads=1"])
                .env_remove(crate::config::env::current_name(CHILD).as_ref())
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            return;
        }
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        let root = home.root().join("self-provider");
        let pa_root = root.join("pa");
        let pa = PaStore::open(&pa_root).unwrap();
        let row = pa
            .begin(
                "owner",
                "create-fixture",
                Config {
                    name: "Previous PA".into(),
                    profile: "fixture".into(),
                    home_instance_id: crate::management::instance::instance_id(),
                    project_ids: Default::default(),
                },
                |_| Ok(()),
            )
            .unwrap();
        let session = CutexSessionId::new(format!("cutex.{}", uuid::Uuid::new_v4())).unwrap();
        let row = pa.bind(&row.id, session.as_str()).unwrap();
        let project = ProjectId::new(&row.coordination_project_id).unwrap();
        let path = root.join("cutex-sessions.json");
        let provider = AgentManagementProvider::open(root.join("roster"))
            .unwrap()
            .with_current_names_path(path.clone());

        let mut record = CutexSessionRecord::new(
            session.as_str().into(),
            Some("fixture-thread".into()),
            crate::platform::host::current_host_name(),
            root.to_string_lossy().into_owned(),
            None,
        )
        .unwrap();
        record.formal_agent_name = Some("Previous PA".into());
        record.creation_action = Some(format!("human-agent:personal-assistant-{}", row.id));
        record.registration_class = AgentRegistrationClass::Persistent;
        record.agent_enabled = true;
        record.runtime_generation = 7;
        with_locked_session_rows(&path, |rows| {
            rows.insert_session(session.as_str(), record);
            rows.commit()?;
            Ok(())
        })
        .unwrap();
        provider
            .store()
            .with_state(true, |mut state| {
                let at = now();
                state.project_states.insert(
                    project.clone(),
                    ProjectStateRecord {
                        project_id: project.clone(),
                        lifecycle: ProjectLifecycle::Active,
                        revision: 1,
                        created_at: at.clone(),
                        updated_at: at.clone(),
                        archived_at: None,
                        workspace_root: None,
                        allow_director_ultrafast: false,
                        last_director_epoch: None,
                    },
                );
                state.project_presentations.insert(
                    project.clone(),
                    ProjectPresentationSettings {
                        display_name: "Previous PA".into(),
                        badge_label: "PA".into(),
                        color: ProjectPaletteColor::Blue,
                        icon: None,
                        revision: 1,
                        updated_at: at.clone(),
                        updated_by_director_session: None,
                        updated_by_human_management: true,
                        extra: Default::default(),
                    },
                );
                state.agents.insert(
                    session.clone(),
                    ManagedAgentRecord {
                        project_id: Some(project.clone()),
                        created_by_director_session: None,
                        created_by_operator_session: None,
                        cutex_session_id: session.clone(),
                        native_session_id: "fixture-thread".into(),
                        created_at: at,
                        retired_at: None,
                        spec: ManagedAgentSpec {
                            name: "Previous PA".into(),
                            cwd: root.to_string_lossy().into_owned(),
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
                    },
                );
                Ok((state, (), true))
            })
            .unwrap();

        let pa_db_path = pa_root.join("assistants-v1.sqlite3");
        let pa_db = Connection::open(&pa_db_path).unwrap();
        let rename = accepted(
            &pa_db,
            &row,
            "rename",
            json!({"kind":"rename","name":"Next PA"}),
        );
        assert!(provider
            .rename_personal_assistant_self_session(&pa, &rename)
            .is_err());
        let old = naming::Names {
            session_name: "Previous PA".into(),
            project_display_name: "Previous PA".into(),
        };
        let new = naming::Names {
            session_name: "Next PA".into(),
            project_display_name: "Next PA".into(),
        };
        let pending =
            naming::RenameIntent::plan(&row, "Next PA", rename.effect_action_id(), old, new)
                .unwrap()
                .unwrap();
        let row = pa
            .configure_named(
                session.as_str(),
                &row.id,
                rename.effect_action_id(),
                row.revision,
                &Update::Name {
                    name: "Next PA".into(),
                },
                Some(&pending),
                |_| Ok(()),
            )
            .unwrap();
        let event = provider
            .rename_personal_assistant_self_session(&pa, &rename)
            .unwrap()
            .unwrap()
            .event;
        assert_eq!(
            event.actor,
            format!("personal-assistant:{}:{}", row.id, session.as_str())
        );
        let replay = provider
            .rename_personal_assistant_self_session(&pa, &rename)
            .unwrap()
            .unwrap();
        assert!(replay.replayed);
        assert_eq!(replay.event, event);
        let mut altered = serde_json::to_value(&rename).unwrap();
        altered["operation"]["name"] = json!("Unverified name");
        let altered = serde_json::from_value(altered).unwrap();
        assert!(provider
            .rename_personal_assistant_self_session(&pa, &altered)
            .is_err());
        let presentation = provider
            .rename_personal_assistant_self_project(&pa, &rename)
            .unwrap();
        assert!(!presentation.updated_by_human_management);
        assert_eq!(
            presentation.extra["updatedByPersonalAssistant"]["cutexSessionId"],
            session.as_str()
        );
        assert_eq!(
            provider
                .rename_personal_assistant_self_project(&pa, &rename)
                .unwrap(),
            presentation
        );
        assert!(naming::finish_pending(&pa_db, &pending).unwrap());

        let archive = accepted(&pa_db, &row, "archive", json!({"kind":"archive"}));
        let request = lifecycle::Request {
            action_id: archive.effect_action_id().into(),
            expected_revision: row.revision,
            operation: lifecycle::Operation::Archive,
        };
        let mut effects = Effects {
            provider: &provider,
            pa: &pa,
            intent: &archive,
            runtime: Runtime {
                pa_path: &pa_db_path,
                fail_prepare: true,
                prepares: 0,
                stops: 0,
            },
        };
        assert!(provider
            .archive_personal_assistant_self_session(&pa, &archive, &mut effects.runtime)
            .is_err());
        assert_eq!(effects.runtime.prepares, 0);
        assert!(lifecycle::run(&pa, &row.id, &request, &mut effects).is_err());
        assert_eq!(effects.runtime.prepares, 1);
        assert_eq!(effects.runtime.stops, 0);
        let child = lifecycle::step_id(&row.id, &request, "session");
        let stopped = provider.store().snapshot().unwrap();
        let action = super::super::super::AgentActionId::new(&child).unwrap();
        let prepared = &stopped.agent_archive_actions[&action];
        assert_eq!(prepared.stage, AgentArchiveStage::Prepared);
        assert!(provider
            .archive_personal_assistant_self_project(&pa, &archive)
            .is_err());

        effects.runtime.fail_prepare = false;
        update_session_row(&path, session.as_str(), |r| {
            r.codex_session_id = Some("different-thread".into());
            Ok(())
        })
        .unwrap();
        assert!(lifecycle::run(&pa, &row.id, &request, &mut effects).is_err());
        assert_eq!(effects.runtime.prepares, 1);
        update_session_row(&path, session.as_str(), |r| {
            r.codex_session_id = Some("fixture-thread".into());
            Ok(())
        })
        .unwrap();

        let finished = lifecycle::run(&pa, &row.id, &request, &mut effects).unwrap();
        assert_eq!(finished.state, lifecycle::State::Archived);
        let final_archive = archive_receipt_at(&path, &child).unwrap().unwrap();
        assert_eq!(final_archive.request, prepared.request);
        assert_eq!(final_archive.stage, AgentArchiveStage::Committed);
        assert_eq!(effects.runtime.stops, 1);
        let replay = provider
            .archive_personal_assistant_self_session(&pa, &archive, &mut effects.runtime)
            .unwrap();
        assert_eq!(replay, final_archive);
        assert_eq!(effects.runtime.stops, 1);
        let project_replay = provider
            .archive_personal_assistant_self_project(&pa, &archive)
            .unwrap();
        assert!(!project_replay.audit_event.performed_by_human_management);
        assert_eq!(
            project_replay.project_state.unwrap().lifecycle,
            ProjectLifecycle::Archived
        );
        crate::session::store::close_session_store(&path);
    }
}

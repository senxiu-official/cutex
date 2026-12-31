//! Formal-name mutation for Management and admitted PA renames. The provider supplies the scope/Director
//! and holds the ordinary authority -> session lane -> session store fences.
use super::*;
use crate::agent_names::{NameError, NameScope, RenameCommit, RenameRequest};
use crate::management::control_plane::HumanManagementPrincipal;
use crate::personal_assistants::{
    paset::{MemberAccess, RENAME_CAPABILITY},
    self_actions::{self, EffectIntent},
    Store as PaStore,
};

enum NameActor<'a> {
    Management(&'a RenameRequest),
    PersonalAssistantMember {
        access: &'a MemberAccess<'a>,
        request: &'a RenameRequest,
    },
    PersonalAssistant {
        store: &'a PaStore,
        intent: &'a EffectIntent,
    },
}

impl AgentManagementProvider {
    /// Called inside the host authority fence before a membership mutation.
    /// The session row is the current-name authority; roster spec is history.
    pub(super) fn require_name_scope_available(
        &self,
        session: &crate::role_revision::CutexSessionId,
        project: Option<&ProjectId>,
    ) -> Result<(), AgentManagementError> {
        let Some(path) = self.current_names_path.as_deref() else {
            return Ok(());
        };
        let Some((_, record)) = crate::session::store::load_session_row(path, session.as_str())
            .map_err(|_| AgentManagementError::PersistenceUnavailable)?
        else {
            return Err(AgentManagementError::NotFound("durable_agent"));
        };
        let Some(name) = record.formal_agent_name.as_deref() else {
            return Ok(());
        };
        let scope = NameScope::for_project(project.map(|project| project.as_str()));
        crate::session::store::assert_formal_name_available_at(
            path,
            &scope,
            name,
            Some(session.as_str()),
        )
        .map_err(|error| {
            if error.downcast_ref::<NameError>().is_some() {
                AgentManagementError::Conflict("agent_name_reserved_in_target_scope")
            } else {
                AgentManagementError::PersistenceUnavailable
            }
        })
    }

    pub fn rename_formal_name_for_management(
        &self,
        principal: &HumanManagementPrincipal,
        session: &str,
        request: &RenameRequest,
    ) -> anyhow::Result<RenameCommit> {
        self.rename_formal_name_in_project(principal, session, request, None)
    }

    /// Same ledger and authority fences as ordinary rename, with a caller's
    /// durable project binding checked under that fence before replay/write.
    pub fn rename_formal_name_for_management_in_project(
        &self,
        principal: &HumanManagementPrincipal,
        session: &str,
        request: &RenameRequest,
        project: &ProjectId,
    ) -> anyhow::Result<RenameCommit> {
        self.rename_formal_name_in_project(principal, session, request, Some(project))
    }

    pub fn rename_personal_assistant_self_session(
        &self,
        store: &PaStore,
        intent: &EffectIntent,
    ) -> anyhow::Result<Option<RenameCommit>> {
        let project = super::projects::self_record::coordination_project(intent)?;
        self.rename_formal_name_as(
            intent.target().session_id(),
            Some(&project),
            NameActor::PersonalAssistant { store, intent },
        )
    }

    pub(crate) fn rename_personal_assistant_member(
        &self,
        access: &MemberAccess<'_>,
        request: &RenameRequest,
    ) -> anyhow::Result<RenameCommit> {
        request.validate_typed()?;
        self.rename_formal_name_as(
            access.target().as_str(),
            Some(access.project()),
            NameActor::PersonalAssistantMember { access, request },
        )?
        .ok_or_else(|| AgentManagementError::InvalidStore.into())
    }

    fn rename_formal_name_in_project(
        &self,
        _principal: &HumanManagementPrincipal,
        session: &str,
        request: &RenameRequest,
        expected_project: Option<&ProjectId>,
    ) -> anyhow::Result<RenameCommit> {
        request.validate_typed()?;
        self.rename_formal_name_as(session, expected_project, NameActor::Management(request))?
            .ok_or_else(|| AgentManagementError::InvalidStore.into())
    }

    fn rename_formal_name_as(
        &self,
        session: &str,
        expected_project: Option<&ProjectId>,
        actor: NameActor<'_>,
    ) -> anyhow::Result<Option<RenameCommit>> {
        let id = crate::role_revision::CutexSessionId::new(session.to_owned())
            .map_err(|_| NameError::new("invalid_request", "a full session ID is required"))?;
        let _execution = super::provider::provider_execution_lock()
            .lock()
            .map_err(|_| {
                NameError::new(
                    "persistence_unavailable",
                    "provider execution lock is poisoned",
                )
            })?;
        let _authority = self.store().lock_mutations()?;
        let path = self
            .current_names_path
            .as_ref()
            .cloned()
            .map(Ok)
            .unwrap_or_else(crate::session::store::cutex_sessions_path)?;
        let snapshot = self.store().directory_snapshot()?;
        if let NameActor::PersonalAssistantMember { access, .. } = &actor {
            access.check(&snapshot, RENAME_CAPABILITY)?;
        }
        if let Some(expected) = expected_project {
            let current = snapshot
                .agents
                .get(&id)
                .and_then(|agent| current_project_id(&snapshot, agent));
            if current.as_ref() != Some(expected) {
                return Err(NameError::new(
                    "binding_conflict",
                    if matches!(&actor, NameActor::PersonalAssistant { .. }) {
                        "The Personal Assistant session changed coordination project."
                    } else {
                        "The target member no longer belongs to the expected project."
                    },
                )
                .into());
            }
        }
        if let NameActor::Management(request) = &actor {
            if let Some(replay) =
                crate::session::store::formal_name_replay_at(&path, session, request)?
            {
                return Ok(Some(replay));
            }
        }
        if snapshot
            .agents
            .get(&id)
            .is_some_and(|agent| agent.retired_at.is_some())
            || pending_forget::contains(session)
        {
            return Err(NameError::new(
                "agent_permanently_retired",
                "a retired or deleted agent cannot be renamed",
            )
            .into());
        }
        let agent = snapshot.agents.get(&id).ok_or_else(|| {
            NameError::new("agent_not_found", "the target is not a managed agent")
        })?;
        let project = current_project_id(&snapshot, agent);
        let scope = NameScope::for_project(project.as_ref().map(|project| project.as_str()));
        let director = project
            .as_ref()
            .and_then(|project| snapshot.projects.get(project))
            .map(|authority| authority.authorized_director_session.as_str());
        let lane = crate::management::v2::session_coordination::session_lane(session)?;
        let _reservation = lane.try_lock().map_err(|_| {
            NameError::new(
                "admission_busy",
                "the session is busy; retry the same rename request",
            )
        })?;
        let (_, record) =
            crate::session::store::load_session_row(&path, session)?.ok_or_else(|| {
                NameError::new("session_not_found", "the target session no longer exists")
            })?;
        ensure_agent_not_permanently_retired_in(&snapshot, &record).map_err(|_| {
            NameError::new(
                "agent_permanently_retired",
                "a permanently retired agent cannot be renamed",
            )
        })?;
        let commit = |request: &RenameRequest, actor: &str| {
            crate::session::store::rename_formal_name_at(
                &path, session, request, &scope, director, actor,
            )
            .map(Some)
        };
        match actor {
            NameActor::Management(request) => commit(request, "human-management"),
            NameActor::PersonalAssistantMember { access, request } => {
                access.with_write(&snapshot, RENAME_CAPABILITY, |_| {
                    let caller = access.caller();
                    let actor = format!("personal-assistant:{}:{}", caller.assistant_id(), caller.session_id().as_str());
                    if let Some(replay) = crate::session::store::formal_name_replay_at(&path, session, request)? {
                        if replay.event.actor != actor || replay.event.scope != scope {
                            return Err(NameError::new(
                                "idempotency_conflict",
                                "The action ID is already bound to a different rename.",
                            ).into());
                        }
                        return Ok(Some(replay));
                    }
                    commit(request, &actor)
                })
            }
            NameActor::PersonalAssistant { store, intent } => {
                self_actions::with_provider_rename(store, intent, |row, journal| {
                    super::projects::self_record::verify_bound_session(
                        &snapshot, row, intent, &record,
                    )?;
                    anyhow::ensure!(
                        record.is_active(),
                        AgentManagementError::Conflict("assistant_self_binding_changed")
                    );
                    let mut receipt = None;
                    journal.apply(
                        row,
                        |step| {
                            let current = record.formal_agent_name.as_deref().ok_or_else(|| {
                                NameError::new(
                                    "binding_conflict",
                                    "The Personal Assistant has no formal name.",
                                )
                            })?;
                            let actor = format!("personal-assistant:{}:{}", row.id, session);
                            if step.should_write(current)? {
                                let request = step.session_request(record.durable_revision());
                                request.validate_typed()?;
                                receipt = commit(&request, &actor)?;
                            } else {
                                // The journal still holds the accepted rename. Recover the
                                // matching ledger receipt without reusing today's revision.
                                let history = crate::session::store::formal_name_history_at(
                                    &path, session, None, 1,
                                )?;
                                if let Some(event) = history.events.first().filter(|event| {
                                    event.actor == actor
                                        && event.scope == scope
                                        && event.old_name == step.previous
                                        && event.new_name == step.desired
                                }) {
                                    let request = step.session_request(event.previous_revision);
                                    if request.request_id == event.request_id {
                                        receipt = crate::session::store::formal_name_replay_at(
                                            &path, session, &request,
                                        )?;
                                    }
                                }
                            }
                            Ok(())
                        },
                        |_| Ok(()),
                    )?;
                    Ok(receipt)
                })
            }
        }
    }
}

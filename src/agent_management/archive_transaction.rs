//! Shared reversible archive and owner-confirmed permanent retirement transaction.
use super::*;
use anyhow::Context as _;

impl AgentManagementProvider {
    pub(super) fn execute_agent_archive_locked(
        &self,
        path: &Path,
        request: &AgentArchiveRequest,
        runtime: &mut dyn AgentArchiveRuntime,
        occurrence: Option<&ReviewedArchiveOccurrence>,
    ) -> Result<AgentArchiveReceipt, AgentManagementError> {
        self.execute_agent_archive_locked_rechecked(path, request, runtime, occurrence, None, None)
    }

    pub(super) fn execute_agent_archive_locked_rechecked(
        &self, path: &Path, request: &AgentArchiveRequest, runtime: &mut dyn AgentArchiveRuntime,
        occurrence: Option<&ReviewedArchiveOccurrence>,
        authorize: Option<&ArchiveRecheck<'_>>, commit_authorized: Option<&ArchiveCommit<'_>>,
    ) -> Result<AgentArchiveReceipt, AgentManagementError> {
        let state = self.store().snapshot()?;
        let id = &request.review.cutex_session_id;
        if let Some(row) = crate::session::store::session_record_at(path, id.as_str())
            .map_err(|_| AgentManagementError::PersistenceUnavailable)?
        {
            crate::management::v2::workspace_migrations::ensure_lifecycle_unheld(&row)?;
        }
        let project = state.agents.get(id).and_then(|agent|super::super::current_project_id(&state,agent));
        let _name_scope = crate::agent_names::mutation_scope::enter(
            crate::agent_names::NameScope::for_project(project.as_ref().map(|project|project.as_str())),
        );
        let restoring = request.review.operation == AgentArchiveOperation::Restore;
        let permanent = request.review.operation == AgentArchiveOperation::PermanentRetire;
        let finishing_permanent = permanent
            && state.agent_archive_audit.values().any(|r| {
                r.request.action_id == request.action_id
                    && r.request.review.cutex_session_id == *id
                    && r.stage == AgentArchiveStage::PermanentRetirementCommitted
            });
        if policy::is_permanently_retired(&state, id) && !finishing_permanent {
            return Err(conflict("permanent_retirement_is_not_restorable"));
        }
        if !restoring {
            if let Some(blocked) = archive_blockers_in(&state, id).conflict() {
                return Err(blocked);
            }
        }
        let outcome = (|| -> anyhow::Result<AgentArchiveReceipt> {
            let before = crate::session::store::session_record_at(path, id.as_str())?
                .ok_or_else(|| anyhow::anyhow!("durable_agent_missing"))?;
            let prior = state.agent_archive_actions.get(&request.action_id);
            if let Some(original) = prior.filter(|_| !finishing_permanent).and_then(|receipt| receipt.result.as_ref()) {
                check_archive_occurrence(&before, original)?;
            }
            anyhow::ensure!(
                before.cutex_session_id == id.as_str()
                    && before.agent_enabled
                    && before.registration_class
                        == crate::agent_bus::model::AgentRegistrationClass::Persistent,
                "requires_exact_persistent_durable_agent"
            );
            anyhow::ensure!(
                before.app_server_launch_claim_id.is_none(),
                "archive_runtime_launch_in_progress"
            );
            if permanent {
                occurrence.ok_or_else(|| anyhow::anyhow!("archive_confirmation_occurrence_missing"))?.validate(&before)?;
                anyhow::ensure!(before.runtime_generation == request.review.runtime_generation,
                    "archive_confirmation_occurrence_changed");
                if !finishing_permanent && before.durable_revision() != request.review.revision {
                    return Err(conflict("archive_confirmation_stale").into());
                }
                let current_name = before
                    .formal_agent_name
                    .as_deref()
                    .or_else(|| state.agents.get(id).map(|a| a.spec.name.as_str()))
                    .ok_or_else(|| anyhow::anyhow!("permanent_retirement_name_unavailable"))?;
                policy::validate_permanent_retirement_name(
                    current_name,
                    &request.review.formal_name,
                )?;
            }
            if restoring {
                if policy::legacy_archive_ambiguous(&state, &before) {
                    return Err(conflict("legacy_close_requires_owner_review").into());
                }
                crate::session::archive::validate_restore_preconditions(
                    &before,
                    before.durable_revision(),
                )?;
                archive_effect("restore name scan", || {
                    crate::session::store::with_cutex_session_store_at(path, |store| {
                        require_free_restore_name(store, &before)
                    })?
                })??;
                if let Some(name) = before.formal_agent_name.as_deref() {
                    crate::session::store::assert_formal_name_available_at(
                        path, &crate::agent_names::mutation_scope::current(), name, Some(id.as_str()),
                    ).map_err(|error| {
                        if let Some(detail)=error.downcast_ref::<crate::agent_names::NameError>() {
                            let mut detail=detail.clone();detail.details["name"]=serde_json::json!(name);
                            return anyhow::Error::new(detail);
                        }
                        error
                    })?;
                }
            } else if !(permanent && before.is_retired()) {
                crate::session::archive::validate_retire_preconditions(
                    &before,
                    before.durable_revision(),
                    before.runtime_generation,
                )?;
            }
            let recheck = |boundary| -> anyhow::Result<()> {
                let current_state = self.store().snapshot_shared()?;
                let current = crate::session::store::session_record_at(path, id.as_str())?
                    .ok_or_else(|| anyhow::anyhow!("durable_agent_missing"))?;
                check_archive_occurrence(&current, &before)?;
                let current_project = current_state.agents.get(id)
                    .and_then(|agent| super::super::current_project_id(&current_state, agent));
                anyhow::ensure!(current_project == project, "archive_project_changed");
                if !restoring {
                    if let Some(blocked) = archive_blockers_in(&current_state, id).conflict() {
                        return Err(blocked.into());
                    }
                }
                if permanent {
                    occurrence.ok_or_else(|| anyhow::anyhow!("archive_confirmation_occurrence_missing"))?.validate(&current)?;
                    anyhow::ensure!(current.formal_agent_name == before.formal_agent_name,
                        "permanent_retirement_name_confirmation_required");
                }
                if restoring {
                    anyhow::ensure!(current.formal_agent_name == before.formal_agent_name,
                        "archive_name_changed");
                }
                if let Some(check) = authorize {
                    check(boundary, &current_state, id, request.review.operation)?;
                }
                Ok(())
            };
            recheck(ArchiveAuthorizationBoundary::Prepare)?;
            let mut receipt = AgentArchiveReceipt {
                request: request.clone(),
                request_sha256: super::super::store::request_sha256(request)?,
                stage: AgentArchiveStage::Prepared,
                result: Some(before.clone()),
                error: None,
                committed_at: prior.map(|receipt| receipt.committed_at.clone()).unwrap_or_else(super::super::store::now),
                archive_kind: None,
                restorable: None,
            };
            // Restore preparation can move history. An ordinary archive's
            // prepare is an observation and can refuse without a receipt.
            let persist_before_prepare = restoring || commit_authorized.is_some();
            if persist_before_prepare && !finishing_permanent {
                self.save_agent_archive_receipt(&receipt)?;
            }
            archive_effect("archive prepare", || {
                if restoring {
                    crate::platform::lock_accounting::check_slow_operation(
                        crate::platform::lock_accounting::SlowOperation::ArchiveRestore,
                    );
                }
                runtime.prepare(&before, restoring)
            })??;
            if !restoring {
                recheck(ArchiveAuthorizationBoundary::Stop)?;
                if !persist_before_prepare && !finishing_permanent {
                    self.save_agent_archive_receipt(&receipt)?;
                }
                if let Err(error) = archive_effect("archive stop", || {
                    crate::management::v2::voice::end_for_policy(&before.cutex_session_id, "archived");
                    crate::platform::lock_accounting::checked_operation!(RuntimeStop, runtime.stop_and_verify(&before))
                })? {
                    receipt.stage = AgentArchiveStage::Uncertain;
                    receipt.error = Some(format!("stop_not_proven: {error:#}"));
                    self.save_agent_archive_receipt(&receipt)?;
                    return Ok(receipt);
                }
                receipt.stage = AgentArchiveStage::Stopped;
                receipt.result = Some(before.clone());
                if !finishing_permanent {
                    self.save_agent_archive_receipt(&receipt)?;
                }
            }
            let checked = archive_effect("archive verify", || -> anyhow::Result<_> {
                if let Err(error) = crate::platform::lock_accounting::checked_operation!(RuntimeVerify, runtime.verify_offline(&before)) {
                    return Ok(Err(error));
                }
                let observed = crate::session::store::with_cutex_session_store_at(path, |sessions| -> anyhow::Result<_> {
                    let observed = sessions.sessions.get(id.as_str()).context("durable_agent_missing")?;
                    check_archive_occurrence(observed, &before)?;
                    if restoring {
                        require_free_restore_name(sessions, observed)?;
                    }
                    Ok(observed.clone())
                })??;
                let mut projection = observed.clone();
                crate::session::runtime_reconciliation::clear_runtime_fields(&mut projection, true);
                Ok(Ok((observed, projection)))
            })??;
            recheck(ArchiveAuthorizationBoundary::Commit)?;
            let (observed, projection) = match checked {
                Ok(prepared) => prepared,
                Err(error) => {
                    receipt.stage = if finishing_permanent {
                        AgentArchiveStage::PermanentRetirementCommitted
                    } else {
                        AgentArchiveStage::StoppedNotArchived
                    };
                    receipt.error = Some(format!("stopped_not_archived: {error:#}"));
                    self.save_agent_archive_receipt(&receipt)?;
                    return Ok(receipt);
                }
            };
            let mut commit_projection = || crate::session::store::with_locked_session_rows(path, |rows| {
                anyhow::ensure!(rows.session(id.as_str()) == Some(&observed), "archive_identity_or_state_changed");
                if permanent {
                    anyhow::ensure!(
                        observed.formal_agent_name == before.formal_agent_name,
                        "permanent_retirement_name_confirmation_required"
                    );
                }
                // The restore row writer checks live name ownership in its
                // transaction. Unrelated session writes need not abort it.
                let revision = observed.durable_revision();
                let mut record = projection.clone();
                if permanent {
                    // Authority tombstone precedes the session projection. A
                    // crash can leave an active projection, never restoration.
                    receipt.stage = AgentArchiveStage::PermanentRetirementCommitted;
                    receipt.archive_kind = Some(AgentArchiveKind::Permanent);
                    receipt.restorable = Some(false);
                    receipt.result = Some(record.clone());
                    self.store().with_state(true, |mut state| {
                        policy::mark_archive_reader_requirement(&mut state);
                        if let Some(agent) = state.agents.get_mut(id) {
                            agent
                                .retired_at
                                .get_or_insert_with(|| receipt.committed_at.clone());
                        }
                        state
                            .agent_archive_actions
                            .insert(request.action_id.clone(), receipt.clone());
                        state.agent_archive_audit.insert(
                            format!("{}/PermanentRetirementCommitted", request.action_id),
                            receipt.clone(),
                        );
                        Ok((state, (), true))
                    })?;
                }
                if restoring {
                    crate::session::archive::commit_restore(
                        &mut record,
                        revision,
                        receipt.committed_at.as_str().to_string(),
                    )?;
                } else if !record.is_retired() {
                    crate::session::archive::commit_retire(
                        &mut record,
                        revision,
                        before.runtime_generation,
                        true,
                        receipt.committed_at.as_str().to_string(),
                    )?;
                }
                anyhow::ensure!(
                    !record_has_runtime_claim(&record),
                    "archive_runtime_claim_remaining"
                );
                receipt.stage = AgentArchiveStage::Committed;
                receipt.archive_kind = Some(if permanent {
                    AgentArchiveKind::Permanent
                } else if restoring {
                    AgentArchiveKind::Active
                } else {
                    AgentArchiveKind::Soft
                });
                receipt.restorable = Some(!permanent && !restoring);
                receipt.result = Some(record.clone());
                if let Some(actor) = crate::agent_bus::operation_notices::Actor::current() {
                    use crate::agent_bus::operation_notices::{Change, Fact};
                    let change = match request.review.operation {
                        AgentArchiveOperation::Archive => Change::Archived,
                        AgentArchiveOperation::Restore => Change::Restored,
                        AgentArchiveOperation::PermanentRetire => Change::PermanentlyRetired,
                    };
                    rows.operation_fact(Fact::member(format!("agent-archive:{}", request.action_id),
                        chrono::Utc::now().timestamp(), Some(record.durable_revision()), actor, change,
                        id.as_str().into(), project.as_ref().map(|project| project.as_str().into())));
                }
                rows.insert_session(id.as_str(), record);
                rows.insert_receipt::<crate::session::store::AgentArchiveReceipts>(request.action_id.to_string(), receipt.clone());
                if let Err(error) = rows.commit() {
                    // The name guard runs inside the SQLite transaction before
                    // commit. A collision is a known refusal, never uncertainty.
                    if error.downcast_ref::<crate::agent_names::NameError>().is_some() {
                        return Err(error);
                    }
                    receipt.stage = AgentArchiveStage::Uncertain;
                    receipt.error = Some(format!(
                        "durable_commit_uncertain_replay_same_action: {error:#}"
                    ));
                }
                self.save_agent_archive_receipt(&receipt)?;
                Ok(())
            });
            if let Some(commit) = commit_authorized {
                commit(&self.store().snapshot()?, &mut commit_projection)?;
            } else {
                commit_projection()?;
            }
            drop(commit_projection);
            Ok(receipt)
        })();
        outcome.map_err(|error| {
            if let Some(name_error) = error.downcast_ref::<crate::agent_names::NameError>() {
                if matches!(name_error.code, "agent_name_reserved" | "agent_name_conflict") {
                    let mut name_error = name_error.clone();
                    if name_error.code == "agent_name_conflict" {
                        name_error.code = "agent_name_taken";
                    }
                    name_error.message.push_str("; rename this archived agent before restoring it");
                    name_error.details["scope"] = serde_json::to_value(crate::agent_names::mutation_scope::current()).unwrap();
                    name_error.details["renameRequired"] = serde_json::json!(true);
                    return AgentManagementError::NameConflict(name_error);
                }
            }
            error
                .downcast_ref::<AgentManagementError>()
                .cloned()
                .unwrap_or_else(|| AgentManagementError::OwnerActionRequired(error.to_string()))
        })
    }
}

pub(in crate::agent_management) fn archive_effect<T>(what: &str, effect: impl FnOnce() -> T) -> Result<T, AgentManagementError> {
    // An archive can finish only after reacquiring authority, even when the
    // generic lifecycle helper permits a durable CAS without that fence.
    if !crate::agent_management::host_fence_registered() {
        return Err(AgentManagementError::HostBusy(format!("{what}: archive authority is unavailable")));
    }
    let result = crate::agent_management::outside_host_fence(what, effect)?;
    if !crate::agent_management::host_fence_registered() {
        return Err(AgentManagementError::HostBusy(format!("{what}: retry the same archive action")));
    }
    Ok(result)
}

fn check_archive_occurrence(current: &CutexSessionRecord, before: &CutexSessionRecord) -> anyhow::Result<()> {
    anyhow::ensure!(
        current.cutex_session_id == before.cutex_session_id
            && current.app_server_thread_id() == before.app_server_thread_id()
            && current.runtime_backend == before.runtime_backend
            && current.runtime_generation == before.runtime_generation
            && current.archive_state == before.archive_state
            && current.app_server_launch_claim_id.is_none(),
        "archive_identity_or_state_changed"
    );
    Ok(())
}

fn require_free_restore_name(
    sessions: &crate::session::model::CutexSessionStore,
    record: &CutexSessionRecord,
) -> anyhow::Result<()> {
    if let Some(holder) = sessions.sessions.values().find(|other| {
        other.cutex_session_id != record.cutex_session_id && !other.is_retired()
            && record.formal_agent_name.as_deref().zip(other.formal_agent_name.as_deref())
                .is_some_and(|(name,other)|name.eq_ignore_ascii_case(other))
    }) {
        let name = record.formal_agent_name.clone().unwrap_or_default();
        let mut error = crate::agent_names::NameError::new("agent_name_taken",
            format!("the name '{name}' belongs to the active agent {}; rename this archived agent before restoring it",holder.cutex_session_id));
        error.details = serde_json::json!({"name":name,"holderSessionIds":[holder.cutex_session_id],
            "scope":crate::agent_names::mutation_scope::current(),"renameRequired":true});
        return Err(AgentManagementError::NameConflict(error).into());
    }
    Ok(())
}

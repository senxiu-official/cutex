//! Settle a stale accepted intent only when its durable effects can be classified.
use super::{
    fault, lifecycle, naming, project_scope,
    self_actions::{self, EffectIntent, Operation, SelfActionOutcome},
    self_settlement, Assistant, Fault, Store, Update,
};
use crate::{
    agent_management::{AgentManagementError, AgentManagementSnapshot},
    agent_names::NameError,
    session::{model::CutexSessionRecord, pa_self_effects, store::shared_session_row},
};
use anyhow::Result;
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde_json::{json, Value};

enum Evidence {
    Unwritten,
    Committed(Value),
    NeedsSettlement,
}

fn stale_code(error: &anyhow::Error) -> Option<&'static str> {
    let code = if let Some(Fault(code)) = error.downcast_ref::<Fault>() {
        *code
    } else if let Some(AgentManagementError::Conflict(code)) =
        error.downcast_ref::<AgentManagementError>()
    {
        *code
    } else if let Some(error) = error.downcast_ref::<crate::agent_names::NameError>() {
        error.code
    } else {
        return None;
    };
    matches!(
        code,
        "revision_conflict"
            | "confirmation_stale"
            | "stale_runtime_generation"
            | "binding_conflict"
            | "assistant_self_binding_changed"
            | "assistant_self_occurrence_changed"
            | "assistant_required"
            | "assistant_not_found"
            | "assistant_disabled"
            | "request_not_found"
            | "director_changed"
            | "project_not_found"
            | "project_inactive"
            | "project_confirmation_required"
            | "destination_scope_required"
            | "invalid_transition"
    )
    .then_some(code)
}

/// Runtime I/O and uncertain failures remain recoverable. Only a typed stale
/// failure followed by a fresh durable mismatch can close an unwritten action.
pub(super) fn resolve_stale(
    store: &Store,
    intent: &EffectIntent,
    error: &anyhow::Error,
) -> Result<Option<SelfActionOutcome>> {
    let profile_conflict = error.downcast_ref::<NameError>().filter(|reason| reason.code == "name_is_profile");
    let Some(code) = profile_conflict.map(|reason| reason.code).or_else(|| stale_code(error)) else {
        return Ok(None);
    };
    let target = intent.target();
    if target.actor_session() != target.session_id()
        || intent.source().session_id() != target.session_id()
        || !target
            .assistant_id()
            .strip_prefix("pa-")
            .is_some_and(|suffix| {
                suffix.len() == 32 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit())
            })
    {
        return Ok(None);
    }
    let _provision = store.provisioning_lock(target.assistant_id())?;
    let operation = intent.operation()?;
    if profile_conflict.is_some() && !matches!(&operation, Operation::Rename { .. }) {
        return Ok(None);
    }
    let input_lane = if expected_session_revision(&operation).is_some() || profile_conflict.is_some() {
        Some(crate::management::v2::user_input::session_input_lock(
            target.session_id(),
        )?)
    } else {
        None
    };
    let _reservation = input_lane.as_ref().map(|lane| lane.reserve()).transpose()?;
    let result = if matches!(&operation, Operation::ConfirmRequest { .. }) {
        super::host::with_directory(|directory| {
            resolve_locked(store, intent, &operation, code, profile_conflict, Some(directory))
        })?
    } else {
        resolve_locked(store, intent, &operation, code, profile_conflict, None)?
    };
    if result.is_some() {
        self_actions::publish(store, target.assistant_id());
        if profile_conflict.is_some() {
            super::naming_host::publish_sync(store, target.assistant_id());
        }
    }
    Ok(result)
}

fn resolve_locked(
    store: &Store,
    intent: &EffectIntent,
    operation: &Operation,
    code: &str,
    profile_conflict: Option<&NameError>,
    directory: Option<&AgentManagementSnapshot>,
) -> Result<Option<SelfActionOutcome>> {
    let target = intent.target();
    let mut conn = store.connection()?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if !matches!(self_actions::prior(&tx,target.actor_session(),intent.action_id(),intent.digest())?,
        Some(SelfActionOutcome::Accepted { intent: stored }) if stored == *intent)
        || self_settlement::claimed_in(&tx, intent)?
    {
        return Ok(None);
    }
    let row = match Store::read(&tx, target.assistant_id()) {
        Ok(row) => Some(row),
        Err(error)
            if matches!(
                error.downcast_ref::<Fault>(),
                Some(Fault("assistant_not_found"))
            ) =>
        {
            None
        }
        Err(error) => return Err(error),
    };
    let result = match evidence(&tx, intent, operation, row.as_ref())? {
        Evidence::NeedsSettlement if profile_conflict.is_some() => {
            let Some(row) = row.as_ref() else { return Ok(None); };
            let Some(pending) = naming::pending(&tx, &row.id)? else { return Ok(None); };
            if pending.action() != intent.effect_action_id()
                || pending.session_id != target.session_id()
                || row.config.home_instance_id != target.instance_id()
                || intent.expected_assistant_revision().checked_add(1) != Some(row.revision)
            {
                return Ok(None);
            }
            let Some(record) = shared_session_row(target.session_id())? else { return Ok(None); };
            let mut blocked_before_session_rename = false;
            let pending_matches_row = pending.apply(row, |step| {
                blocked_before_session_rename = record.formal_agent_name.as_deref() == Some(step.previous)
                    && step.previous != step.desired;
                Ok(())
            }, |_| Ok(())).is_ok();
            if !pending_matches_row || !blocked_before_session_rename { return Ok(None); }
            let error = profile_conflict.expect("matched profile name conflict");
            // The formal-name step was refused, so its following project step
            // could not run. Settle the PA journal and effect together.
            super::naming_host::finish_self_name_conflict(&tx, &pending, error)?;
            refused_profile_rename(error)
        }
        Evidence::NeedsSettlement => return Ok(None),
        Evidence::Committed(result) => result,
        Evidence::Unwritten if profile_conflict.is_some() => {
            refused_profile_rename(profile_conflict.expect("matched profile name conflict"))
        }
        Evidence::Unwritten => {
            let stop = stop_generation(&tx, intent, operation)?;
            let Some(facts) = drift(&tx, intent, operation, row.as_ref(), directory, stop)? else {
                return Ok(None);
            };
            json!({
                "outcome":"superseded","reason":code,"current":facts,
                "runtimeStopMayHaveRun":stop.is_some(),
            })
        }
    };
    let settled = self_actions::finish_effect_in(&tx, intent, result)?;
    tx.commit()?;
    Ok(Some(settled))
}

fn refused_profile_rename(error: &NameError) -> Value {
    json!({
        "outcome":"superseded","reason":error.code,"current":{"fact":"nameTakenByProfile"},
        "details":error.details,"runtimeStopMayHaveRun":false,
    })
}

fn evidence(
    db: &Connection,
    intent: &EffectIntent,
    operation: &Operation,
    row: Option<&Assistant>,
) -> Result<Evidence> {
    use Operation::*;
    match operation {
        Avatar { .. } | MemoryInjection { .. } => {
            Ok(pa_self_effects::lookup(intent)?.map_or(Evidence::Unwritten, Evidence::Committed))
        }
        Profile { .. } => Ok(if pa_self_effects::lookup_profile(intent)?.is_some() {
            Evidence::NeedsSettlement
        } else {
            Evidence::Unwritten
        }),
        Runtime { policy, .. } => {
            let pending = row
                .and_then(|row| row.runtime_transition.as_ref())
                .is_some_and(|transition| transition.action == intent.effect_action_id());
            if pending {
                return Ok(Evidence::NeedsSettlement);
            }
            if let Some(mut physical) = pa_self_effects::lookup_runtime(intent)? {
                let target = intent.target();
                let core = intent.effect_action_id();
                let completion = format!(
                    "runtime-complete-{}",
                    crate::approvals::request_digest(&json!([target.actor_session(), core]))
                );
                let digest = crate::approvals::request_digest(&json!([
                    "runtimeComplete",
                    [target.assistant_id(), core, policy]
                ]));
                let Some(done) = pa_reply(db, intent, &completion, &digest)? else {
                    return Ok(Evidence::NeedsSettlement);
                };
                if done.runtime_policy.as_ref() != Some(policy) || done.runtime_transition.is_some()
                {
                    return Err(fault("action_conflict"));
                }
                physical["assistantRevision"] = json!(done.revision);
                return Ok(Evidence::Committed(physical));
            }
            let change = Update::Runtime {
                policy: policy.clone(),
            };
            Ok(if configuration(db, intent, &change)?.is_some() {
                Evidence::NeedsSettlement
            } else {
                Evidence::Unwritten
            })
        }
        WriteMemo { .. } => Ok(
            crate::owner_pins::OwnerPinsStore::pa_self_memo_receipt(intent)?
                .map_or(Evidence::Unwritten, Evidence::Committed),
        ),
        Rename { name } => {
            if naming::pending(db, intent.target().assistant_id())?
                .is_some_and(|pending| pending.action() == intent.effect_action_id())
            {
                return Ok(Evidence::NeedsSettlement);
            }
            let change = Update::Name { name: name.clone() };
            let Some(done) = configuration(db, intent, &change)? else {
                return Ok(Evidence::Unwritten);
            };
            if done.config.name.trim() != name.trim() {
                return Err(fault("action_conflict"));
            }
            Ok(Evidence::Committed(
                json!({"assistantRevision":done.revision,"name":done.config.name}),
            ))
        }
        Archive => archive_evidence(db, intent),
        Enabled { enabled } => {
            let Some(done) = configuration(db, intent, &Update::Enabled { enabled: *enabled })?
            else {
                return Ok(Evidence::Unwritten);
            };
            if done.enabled != *enabled {
                return Err(fault("action_conflict"));
            }
            Ok(Evidence::Committed(serde_json::to_value(done)?))
        }
        Grants { grants } => {
            let Some(done) = configuration(
                db,
                intent,
                &Update::Grants {
                    grants: grants.clone(),
                },
            )?
            else {
                return Ok(Evidence::Unwritten);
            };
            if done.grants != *grants {
                return Err(fault("action_conflict"));
            }
            Ok(Evidence::Committed(serde_json::to_value(done)?))
        }
        ScopeRoles { .. }
        | ScopeSelection { .. }
        | ProjectRules { .. }
        | SharedFolders { .. }
        | CancelRequest { .. }
        | ConfirmRequest { .. } => {
            // The only writer commits the business record and SelfAction
            // receipt in this same PA transaction.
            Ok(Evidence::Unwritten)
        }
        _ => Ok(Evidence::NeedsSettlement),
    }
}

fn configuration(
    db: &Connection,
    intent: &EffectIntent,
    change: &Update,
) -> Result<Option<Assistant>> {
    let digest = crate::approvals::request_digest(&json!([
        "configure",
        [
            intent.target().assistant_id(),
            intent.expected_assistant_revision(),
            change,
        ]
    ]));
    pa_reply(db, intent, intent.effect_action_id(), &digest)
}

fn pa_reply(
    db: &Connection,
    intent: &EffectIntent,
    action: &str,
    expected_digest: &str,
) -> Result<Option<Assistant>> {
    let target = intent.target();
    let row: Option<(String, String)> = db
        .query_row(
            "SELECT digest,reply FROM pa_actions WHERE actor=?1 AND action=?2",
            params![target.actor_session(), action],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    row.map(|(digest, raw)| {
        let saved: Assistant = serde_json::from_str(&raw)?;
        super::require(
            digest == expected_digest
                && saved.id == target.assistant_id()
                && saved.session_id.as_deref() == Some(target.session_id())
                && saved.config.home_instance_id == target.instance_id(),
            "action_conflict",
        )?;
        Ok(saved)
    })
    .transpose()
}

fn has_table(db: &Connection, table: &str) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
        [table],
        |r| r.get(0),
    )?)
}

fn archive_evidence(db: &Connection, intent: &EffectIntent) -> Result<Evidence> {
    let target = intent.target();
    let core = intent.effect_action_id();
    if has_table(db, "pa_lifecycle_actions")? {
        let old: Option<(String, String, Option<String>)> = db
            .query_row(
                "SELECT assistant,request,receipt FROM pa_lifecycle_actions WHERE action=?1",
                [core],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        if let Some((assistant, raw, receipt)) = old {
            let request: lifecycle::Request = serde_json::from_str(&raw)?;
            super::require(
                assistant == target.assistant_id()
                    && request.action_id == core
                    && request.operation == lifecycle::Operation::Archive
                    && request.expected_revision == intent.expected_assistant_revision(),
                "action_conflict",
            )?;
            let Some(receipt) = receipt else {
                return Ok(Evidence::NeedsSettlement);
            };
            let result: lifecycle::Receipt = serde_json::from_str(&receipt)?;
            super::require(
                result.assistant_id == assistant
                    && result.action_id == core
                    && result.session_id == target.session_id()
                    && result.state == lifecycle::State::Archived,
                "action_conflict",
            )?;
            return Ok(Evidence::Committed(serde_json::to_value(result)?));
        }
    }
    if has_table(db,"pa_lifecycle")? && db.query_row(
        "SELECT EXISTS(SELECT 1 FROM pa_lifecycle WHERE assistant=?1 AND json_extract(body,'$.request.actionId')=?2)",
        params![target.assistant_id(),core],|r|r.get::<_,bool>(0),
    )? {
        return Ok(Evidence::NeedsSettlement);
    }
    Ok(Evidence::Unwritten)
}

fn expected_session_revision(operation: &Operation) -> Option<u64> {
    match operation {
        Operation::Avatar {
            expected_session_revision,
            ..
        }
        | Operation::MemoryInjection {
            expected_session_revision,
            ..
        }
        | Operation::Runtime {
            expected_session_revision,
            ..
        }
        | Operation::Profile {
            expected_session_revision,
            ..
        } => Some(*expected_session_revision),
        _ => None,
    }
}

fn stop_generation(
    db: &Connection,
    intent: &EffectIntent,
    operation: &Operation,
) -> Result<Option<u64>> {
    let table = match operation {
        Operation::Runtime { .. } => "pa_self_runtime_stops",
        Operation::Profile { .. } => "pa_self_profile_stops",
        _ => return Ok(None),
    };
    if !has_table(db, table)? {
        return Ok(None);
    }
    let sql=match operation {
        Operation::Runtime {..} => "SELECT digest,json_extract(body,'$.generation') FROM pa_self_runtime_stops WHERE action=?1",
        _ => "SELECT digest,json_extract(body,'$.generation') FROM pa_self_profile_stops WHERE action=?1",
    };
    let stored: Option<(String, i64)> = db
        .query_row(sql, [intent.effect_action_id()], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .optional()?;
    stored
        .map(|(digest, generation)| {
            super::require(digest == intent.digest(), "action_conflict")?;
            Ok(u64::try_from(generation)?)
        })
        .transpose()
}

fn drift(
    db: &Connection,
    intent: &EffectIntent,
    operation: &Operation,
    row: Option<&Assistant>,
    directory: Option<&AgentManagementSnapshot>,
    stop_generation: Option<u64>,
) -> Result<Option<Value>> {
    let target = intent.target();
    let Some(row) = row else {
        return Ok(Some(json!({"fact":"assistantMissing"})));
    };
    if row.id != target.assistant_id()
        || row.session_id.as_deref() != Some(target.session_id())
        || row.config.home_instance_id != target.instance_id()
    {
        return Ok(Some(
            json!({"fact":"assistantBindingChanged","assistantRevision":row.revision}),
        ));
    }
    if row.revision != intent.expected_assistant_revision() {
        return Ok(Some(
            json!({"fact":"assistantRevisionChanged","assistantRevision":row.revision}),
        ));
    }
    if let Some(expected) = expected_session_revision(operation) {
        let Some(record) = shared_session_row(target.session_id())? else {
            return Ok(Some(json!({"fact":"sessionMissing"})));
        };
        if session_changed(intent, &record, expected, stop_generation) {
            return Ok(Some(
                json!({"fact":"sessionOccurrenceChanged","sessionRevision":record.durable_revision(),
                "runtimeGeneration":record.runtime_generation}),
            ));
        }
    }
    let change = match operation {
        Operation::ScopeRoles {
            expected_revision, ..
        } => (row.project_rules.is_some() || row.scope_rules.as_ref().map_or(0, |rules| rules.revision) != *expected_revision)
            .then_some("scopeRolesChanged"),
        Operation::ScopeSelection {
            expected_revision, ..
        } => (row.project_rules.is_some() || row.project_scope.as_ref().map_or(0, |scope| scope.revision) != *expected_revision)
            .then_some("scopeSelectionChanged"),
        Operation::SharedFolders {
            expected_revision, ..
        } => (project_scope::state::<project_scope::Folders>(db, "folders")?.revision
            != *expected_revision)
            .then_some("sharedFoldersChanged"),
        Operation::ProjectRules { expected_revision, expected_directory_revision, expected_catalog_revision, .. } => {
            let current = super::project_rules::view_in(db, row)?;
            (current["revision"].as_u64() != Some(*expected_revision)
                || current["directoryRevision"].as_u64() != Some(*expected_directory_revision)
                || current["catalogRevision"].as_str() != Some(expected_catalog_revision.as_str()))
                .then_some("projectRulesChanged")
        }
        Operation::CancelRequest { request_id, expected_revision } => {
            let current=match super::inbox::load(db,request_id) {
                Ok(current)=>current,
                Err(error) if matches!(error.downcast_ref::<Fault>(),Some(Fault("request_not_found"))) => return Ok(Some(json!({"fact":"requestMissing"}))),
                Err(error)=>return Err(error),
            };
            (current.assistant_id!=row.id || current.revision!=*expected_revision || matches!(current.state,super::RequestState::Completed|super::RequestState::Declined|super::RequestState::Cancelled)).then_some("requestChanged")
        }
        Operation::ConfirmRequest {
            request_id,
            expected_revision,
            director,
        } => {
            let current = match super::inbox::load(db, request_id) {
                Ok(current) => current,
                Err(error)
                    if matches!(
                        error.downcast_ref::<Fault>(),
                        Some(Fault("request_not_found"))
                    ) =>
                {
                    return Ok(Some(json!({"fact":"requestMissing"})))
                }
                Err(error) => return Err(error),
            };
            if current.assistant_id != row.id
                || current.revision != *expected_revision
                || current.needs_owner != Some(false)
                || current.state == super::RequestState::AwaitingOwner
                || !row.config.project_ids.contains(&current.project_id)
                || current.project_ref.as_ref().is_some_and(|reference| {
                    reference != &row.config.project_ref(&current.project_id)
                })
                || super::phase1::role(row, &current.project_id)
                    != super::phase1::Role::ConfirmForYou
            {
                Some("requestChanged")
            } else if let Some(directory) = directory {
                match super::host::seat(directory, &current.project_id) {
                    Ok(seat) if &seat != director => Some("directorSeatChanged"),
                    Ok(_) => {
                        use super::RequestState;
                        let seat_changed = current.director != *director;
                        let can_confirm = match current.state {
                            RequestState::Queued => {
                                seat_changed || current.assistant_revision != row.revision
                            }
                            RequestState::Accepted | RequestState::Clarification => seat_changed,
                            _ => false,
                        };
                        (!can_confirm).then_some("requestChanged")
                    }
                    Err(error)
                        if matches!(
                            error.downcast_ref::<Fault>(),
                            Some(Fault("project_not_found" | "project_inactive"))
                        ) =>
                    {
                        Some("requestProjectUnavailable")
                    }
                    Err(error) => return Err(error),
                }
            } else {
                None
            }
        }
        _ => None,
    };
    Ok(change.map(|fact| json!({"fact":fact,"assistantRevision":row.revision})))
}

fn session_changed(
    intent: &EffectIntent,
    record: &CutexSessionRecord,
    expected: u64,
    stop_generation: Option<u64>,
) -> bool {
    let target = intent.target();
    let creation = format!("human-agent:personal-assistant-{}", target.assistant_id());
    record.cutex_session_id != target.session_id()
        || !record.is_active()
        || record.retired_at.is_some()
        || !record.agent_enabled
        || record.registration_class != crate::agent_bus::model::AgentRegistrationClass::Persistent
        || record.creation_action.as_deref() != Some(creation.as_str())
        || record.durable_revision() != expected
        || target
            .native_thread_id()
            .is_some_and(|thread| record.app_server_thread_id() != Some(thread))
        || stop_generation.is_some_and(|generation| record.runtime_generation != generation)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        personal_assistants::Config,
        profiles::lifecycle::tests::TestHome,
        session::store::{cutex_sessions_path, update_session_row, with_locked_session_rows},
    };

    fn accepted(store: &Store, row: &Assistant, action: &str, operation: Value) -> EffectIntent {
        let session = row.session_id.as_deref().unwrap();
        let intent: EffectIntent = serde_json::from_value(json!({
            "target":{"assistantId":row.id,"sessionId":session,"actorSession":session,
                "instanceId":row.config.home_instance_id,"nativeThreadId":"original-thread"},
            "actionId":action,"effectActionId":format!("pa-self-{action}"),
            "digest":format!("fixture-{action}"),"expectedAssistantRevision":row.revision,
            "source":{"origin":"ownerInstruction","sessionId":session,"inputId":"fixture-input",
                "turnId":null,"timelineItemId":null,"runtimeGeneration":3},
            "operation":operation,
        }))
        .unwrap();
        let db = store.connection().unwrap();
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS pa_self_actions(actor TEXT NOT NULL,action TEXT NOT NULL,
             digest TEXT NOT NULL,state TEXT NOT NULL,body TEXT NOT NULL,PRIMARY KEY(actor,action));",
        )
        .unwrap();
        db.execute(
            "INSERT INTO pa_self_actions(actor,action,digest,state,body)
             VALUES(?1,?2,?3,'accepted',?4)",
            params![
                session,
                action,
                intent.digest(),
                serde_json::to_string(&SelfActionOutcome::Accepted {
                    intent: intent.clone()
                })
                .unwrap()
            ],
        )
        .unwrap();
        intent
    }

    fn result(outcome: Option<SelfActionOutcome>) -> Value {
        match outcome.unwrap() {
            SelfActionOutcome::Applied { receipt } => receipt.result,
            other => panic!("expected a terminal receipt, got {other:?}"),
        }
    }

    #[test]
    fn stale_effects_preserve_commits_and_incomplete_journals() {
        const CHILD: &str = "CUTEX_PA_SUPERSESSION_TEST_CHILD";
        if crate::config::env::var_os(CHILD).is_none() {
            let _lock = crate::config::paths::test_home_env_lock();
            let child = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "personal_assistants::self_supersession::tests::stale_effects_preserve_commits_and_incomplete_journals",
                    "--test-threads=1",
                ])
                .env_remove(crate::config::env::current_name(CHILD).as_ref())
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                child.status.success()
                    && String::from_utf8_lossy(&child.stdout).contains("1 passed"),
                "{}\n{}",
                String::from_utf8_lossy(&child.stdout),
                String::from_utf8_lossy(&child.stderr)
            );
            return;
        }

        let home = TestHome::new();
        let store = Store::open_default().unwrap();
        let row = store
            .begin(
                "owner",
                "create-fixture",
                Config {
                    name: "Original".into(),
                    profile: "fixture".into(),
                    home_instance_id: crate::management::instance::instance_id(),
                    project_ids: Default::default(),
                },
                |_| Ok(()),
            )
            .unwrap();
        let id = format!("cutex.{}", uuid::Uuid::new_v4());
        let row = store.bind(&row.id, &id).unwrap();
        let path = cutex_sessions_path().unwrap();
        let mut record = CutexSessionRecord::new(
            id.clone(),
            Some("original-thread".into()),
            crate::platform::host::current_host_name(),
            home.root().to_string_lossy().into_owned(),
            None,
        )
        .unwrap();
        record.creation_action = Some(format!("human-agent:personal-assistant-{}", row.id));
        record.formal_agent_name = Some("Original".into());
        record.agent_enabled = true;
        record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
        record.runtime_generation = 3;
        with_locked_session_rows(&path, |rows| {
            rows.insert_session(&id, record.clone());
            rows.commit()?;
            Ok(())
        })
        .unwrap();

        let enabled = accepted(
            &store,
            &row,
            "disable",
            json!({"kind":"enabled","enabled":false}),
        );
        let rename = accepted(
            &store,
            &row,
            "rename",
            json!({"kind":"rename","name":"Old PA name"}),
        );
        let committed = accepted(
            &store,
            &row,
            "memory",
            json!({"kind":"memoryInjection","expectedSessionRevision":record.durable_revision(),"enabled":false}),
        );
        let stale = fault("confirmation_stale");
        assert!(resolve_stale(&store, &enabled, &stale).unwrap().is_none());

        // Execute the business core while leaving the PA action Accepted.
        let physical = pa_self_effects::execute(&store, &committed).unwrap();
        update_session_row(&path, &id, |record| {
            record.memory_injection = true;
            record.bump_durable_revision()?;
            Ok(())
        })
        .unwrap();
        assert_eq!(
            result(resolve_stale(&store, &committed, &stale).unwrap()),
            physical
        );
        assert!(shared_session_row(&id).unwrap().unwrap().memory_injection);

        let pending_name = naming::RenameIntent::plan(
            &row,
            "Old PA name",
            rename.effect_action_id(),
            naming::Names {
                session_name: "Original".into(),
                project_display_name: "Original".into(),
            },
            naming::Names {
                session_name: "Old PA name".into(),
                project_display_name: "Old PA name".into(),
            },
        )
        .unwrap()
        .unwrap();
        let mut later = row.clone();
        later.config.name = "Later owner name".into();
        later.revision += 1;
        let mut db = store.connection().unwrap();
        let tx = db.transaction().unwrap();
        naming::save_pending(&tx, &pending_name).unwrap();
        Store::save(&tx, &later).unwrap();
        tx.commit().unwrap();

        assert!(
            resolve_stale(&store, &enabled, &anyhow::anyhow!("confirmation_stale"))
                .unwrap()
                .is_none()
        );
        let terminal = result(resolve_stale(&store, &enabled, &stale).unwrap());
        assert_eq!(terminal["outcome"], "superseded");
        assert_eq!(terminal["current"]["assistantRevision"], later.revision);
        assert!(resolve_stale(&store, &rename, &stale).unwrap().is_none());
        assert_eq!(naming::pending(&db, &row.id).unwrap(), Some(pending_name));

        let current = shared_session_row(&id).unwrap().unwrap();
        let stop_only = accepted(
            &store,
            &later,
            "profile",
            json!({"kind":"profile","expectedSessionRevision":current.durable_revision(),"profile":"replacement"}),
        );
        db.execute_batch(
            "CREATE TABLE pa_self_profile_stops(action TEXT PRIMARY KEY,digest TEXT NOT NULL,body TEXT NOT NULL)
             WITHOUT ROWID;",
        )
        .unwrap();
        let witness = json!({"generation":3,"runtime_claim":"original","was_online":true,"offline_proven":false});
        db.execute(
            "INSERT INTO pa_self_profile_stops VALUES(?1,?2,?3)",
            params![
                stop_only.effect_action_id(),
                stop_only.digest(),
                witness.to_string()
            ],
        )
        .unwrap();
        update_session_row(&path, &id, |record| {
            record.runtime_generation = 4;
            Ok(())
        })
        .unwrap();
        let terminal =
            result(resolve_stale(&store, &stop_only, &fault("stale_runtime_generation")).unwrap());
        assert_eq!(terminal["outcome"], "superseded");
        assert_eq!(terminal["runtimeStopMayHaveRun"], true);
        assert_eq!(terminal["current"]["runtimeGeneration"], 4);
        let saved: String = db
            .query_row(
                "SELECT body FROM pa_self_profile_stops WHERE action=?1",
                [stop_only.effect_action_id()],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(serde_json::from_str::<Value>(&saved).unwrap(), witness);

        assert_eq!(
            self_actions::pending_effects(&store, 20).unwrap(),
            vec![rename.clone()]
        );
        let assistant = store.get(&row.id).unwrap();
        assert!(assistant.enabled);
        assert_eq!(assistant.config.name, "Later owner name");
        assert_eq!(assistant.config.profile, "fixture");

        // An upgraded instance may find a self-rename whose PA settings were
        // written before the session rename started rejecting profile names.
        let profile_conflict = NameError::new("name_is_profile", "Old PA name belongs to a profile").into();
        assert!(resolve_stale(&store, &rename, &profile_conflict).unwrap().is_none());
        later.config.name = "Old PA name".into();
        let tx = db.transaction().unwrap();
        Store::save(&tx, &later).unwrap();
        tx.commit().unwrap();
        let settled = result(resolve_stale(&store, &rename, &profile_conflict).unwrap());
        assert_eq!(settled["outcome"], "superseded");
        assert_eq!(settled["reason"], "name_is_profile");
        assert!(naming::pending(&db, &row.id).unwrap().is_none());
        let sync = crate::personal_assistants::naming_host::status(&store, &row.id).unwrap().unwrap();
        assert_eq!(sync.code.as_deref(), Some("name_is_profile"));
        assert_eq!(shared_session_row(&id).unwrap().unwrap().formal_agent_name.as_deref(), Some("Original"));
        assert!(resolve_stale(&store, &rename, &profile_conflict).unwrap().is_none());

        let unwritten = accepted(&store, &later, "rename-unwritten", json!({"kind":"rename","name":"Another profile"}));
        assert_eq!(result(resolve_stale(&store, &unwritten, &profile_conflict).unwrap())["reason"], "name_is_profile");
        assert_eq!(store.get(&row.id).unwrap(), later);
        assert!(self_actions::pending_effects(&store, 20).unwrap().is_empty());
    }
}

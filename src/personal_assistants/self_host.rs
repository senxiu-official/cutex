//! Recover accepted own-record effects outside the PA write transaction.
use super::{
    fault, require,
    self_actions::{self, EffectIntent, Operation, SelfActionOutcome},
    Store,
};
use crate::agent_management::{AgentArchiveRuntime, AgentArchiveStage, AgentManagementProvider};
use anyhow::Result;
use serde_json::{json, Value};

pub(crate) fn response(store: &Store, outcome: &SelfActionOutcome) -> Result<Value> {
    let mut reply = self_actions::view_outcome(store, outcome)?;
    if let SelfActionOutcome::NeedsOwner { proposal } = outcome {
        if proposal.required_proof == self_actions::OwnerProof::Confirmation {
            let card = super::self_confirmation::request_card(
                store,
                &crate::approvals::ApprovalStore::open_default()?,
                proposal,
                chrono::Utc::now(),
            )?;
            crate::management::v2::approvals::publish_changed(&card, "requested");
            reply["approval"] = json!(card);
        } else {
            reply["ownerAction"] = json!({"requiredProof":proposal.required_proof,"assistantId":proposal.intent.target().assistant_id(),"operation":proposal.intent.operation()?,"expectedAssistantRevision":proposal.intent.expected_assistant_revision(),"source":proposal.intent.source()});
        }
    }
    Ok(reply)
}

pub fn execute(
    store: &Store,
    intent: &EffectIntent,
    runtime: &mut dyn AgentArchiveRuntime,
    mutate: impl Fn(&str, &str, Value) -> Result<Value>,
) -> Result<Value> {
    require(!super::self_settlement::claimed_in(&store.connection()?,intent)?, "self_action_owner_settlement_required")?;
    let _notice_actor = crate::agent_bus::operation_notices::ActorScope::enter(
        crate::agent_bus::operation_notices::Actor::PersonalAssistant { session: intent.target().actor_session().into() },
    );
    let operation = intent.operation()?;
    let result = match &operation {
        Operation::Avatar { .. } | Operation::MemoryInjection { .. } => {
            crate::session::pa_self_effects::execute(store, intent)?
        }
        Operation::WriteMemo { .. } => crate::owner_pins::OwnerPinsStore::open_default()
            .map_err(|e| anyhow::anyhow!("{}", e.code().1))?
            .pa_self_memo(store, intent)?,
        Operation::Rename { name } => return rename(store, intent, name),
        Operation::Archive => {
            let request = super::lifecycle::Request {
                action_id: intent.effect_action_id().into(),
                expected_revision: intent.expected_assistant_revision(),
                operation: super::lifecycle::Operation::Archive,
            };
            if !super::lifecycle::has_action(store, &request.action_id)? {
                self_actions::verify_effect(store, intent)?;
            }
            let provider = AgentManagementProvider::open_default()?;
            json!(super::lifecycle::run(
                store,
                intent.target().assistant_id(),
                &request,
                &mut ArchiveEffects {
                    store,
                    intent,
                    provider: &provider,
                    runtime
                }
            )?)
        }
        Operation::Enabled { enabled } => {
            let _lock = store.provisioning_lock(intent.target().assistant_id())?;
            if !core_recorded(store, intent)? {
                self_actions::verify_effect(store, intent)?;
            }
            json!(store.configure(
                intent.target().actor_session(),
                intent.target().assistant_id(),
                intent.effect_action_id(),
                intent.expected_assistant_revision(),
                &super::Update::Enabled { enabled: *enabled },
                |_| Ok(())
            )?)
        }
        Operation::Runtime { .. } =>return super::self_runtime::execute(store,intent,|session,generation|mutate(session,"cutex/runtime/offline",json!({"expectedRuntimeGeneration":generation}))),
        Operation::Grants { grants } => {
            let _lock = store.provisioning_lock(intent.target().assistant_id())?;
            if !core_recorded(store, intent)? {
                self_actions::verify_effect(store, intent)?;
            }
            json!(store.configure(
                intent.target().actor_session(),
                intent.target().assistant_id(),
                intent.effect_action_id(),
                intent.expected_assistant_revision(),
                &super::Update::Grants {
                    grants: grants.clone()
                },
                |_| Ok(())
            )?)
        }
        Operation::ScopeSelection {
            expected_revision,
            rules,
            include,
            exclude,
        } => {
            return Ok(json!(self_actions::apply_accepted(
                store,
                intent,
                |tx, row| super::self_local::scope_selection_in(
                    tx,
                    &row.id,
                    *expected_revision,
                    rules,
                    include,
                    exclude
                )
            )?))
        }
        Operation::ScopeRoles {
            expected_revision,
            rules,
        } => {
            return Ok(json!(self_actions::apply_accepted(
                store,
                intent,
                |tx, row| super::self_local::scope_roles_in(tx, &row.id, *expected_revision, rules)
            )?))
        }
        Operation::ProjectRules { expected_revision, expected_directory_revision, expected_catalog_revision, rules } => {
            return super::host::with_directory(|snapshot| {
                store.reconcile_project_catalog(snapshot)?;
                Ok(json!(self_actions::apply_accepted(store, intent, |tx, row| {
                    super::project_rules::apply_self_rules(tx, row, *expected_revision,
                        *expected_directory_revision, expected_catalog_revision, rules)
                })?))
            });
        }
        Operation::SharedFolders {
            expected_revision,
            folders,
        } => {
            let mut committed = None;
            let reply = self_actions::apply_accepted(store, intent, |tx, _| {
                let (folders, changed) =
                    super::project_scope::save_folders_in(tx, *expected_revision, folders)?;
                let result = json!(folders);
                committed = Some((folders, changed));
                Ok(result)
            })?;
            if let Some((folders, changed)) = committed {
                store.publish_saved_folders(&folders, &changed);
            }
            return Ok(json!(reply));
        }
        Operation::CancelRequest { request_id, expected_revision } => {
            return super::host::with_directory(|directory| {
                let request=store.request(request_id)?;
                let current=super::host::seat(directory,&request.project_id)?;
                Ok(json!(self_actions::apply_accepted(store,intent,|tx,row| {
                    let source=super::request_results::StopSource::instruction(intent.target().actor_session(),intent.action_id(),intent.source());
                    Ok(json!(super::request_stop::cancel_in(tx,&row.id,request_id,*expected_revision,source,Some(&current))?))
                })?))
            });
        }
        Operation::ConfirmRequest {
            request_id,
            expected_revision,
            director,
        } => {
            return super::host::with_directory(|directory| {
                let request = store.request(request_id)?;
                let current = super::host::seat(directory, &request.project_id)?;
                Ok(json!(self_actions::apply_accepted(
                    store,
                    intent,
                    |tx, row| {
                        let (_, after) = super::self_local::confirm_owner_message_in(
                            tx,
                            intent.target().actor_session(),
                            &row.id,
                            request_id,
                            *expected_revision,
                            intent.expected_assistant_revision(),
                            director,
                            &current,
                            intent.source(),
                            intent.request_confirmation(),
                        )?;
                        Ok(json!(after))
                    }
                )?))
            });
        }
        Operation::Profile { .. } => {
            return super::self_profile::execute(store, intent, |_pa, intent| {
                mutate(
                    intent.target().session_id(),
                    "pa-self/profile",
                    json!(intent),
                )
            })
        }
        _ => return Err(fault("invalid_local_operation")),
    };
    Ok(json!(self_actions::finish_effect(store, intent, result)?))
}

fn core_recorded(store: &Store, intent: &EffectIntent) -> Result<bool> {
    use rusqlite::OptionalExtension;
    let db = store.connection()?;
    let reply: Option<String> = db
        .query_row(
            "SELECT reply FROM pa_actions WHERE actor=?1 AND action=?2",
            rusqlite::params![intent.target().actor_session(), intent.effect_action_id()],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(reply) = reply {
        let row: super::Assistant = serde_json::from_str(&reply)?;
        require(
            row.id == intent.target().assistant_id()
                && row.session_id.as_deref() == Some(intent.target().session_id()),
            "binding_conflict",
        )?;
        Ok(true)
    } else {
        Ok(false)
    }
}

fn rename(store: &Store, intent: &EffectIntent, name: &str) -> Result<Value> {
    let id = intent.target().assistant_id();
    let _lock = store.provisioning_lock(id)?;
    if !core_recorded(store, intent)? {
        self_actions::verify_effect(store, intent)?;
        let naming =
            super::naming_host::prepare_locked(store, id, name, intent.effect_action_id())?;
        store.configure_named(
            intent.target().actor_session(),
            id,
            intent.effect_action_id(),
            intent.expected_assistant_revision(),
            &super::Update::Name { name: name.into() },
            naming.as_ref(),
            |_| Ok(()),
        )?;
    }
    let provider = AgentManagementProvider::open_default()?;
    if super::naming::pending(&store.connection()?, id)?.is_some() {
        provider.rename_personal_assistant_self_session(store, intent)?;
        provider.rename_personal_assistant_self_project(store, intent)?;
    }
    let row = store.get(id)?;
    require(row.config.name == name.trim(), "assistant_rename_stale")?;
    let result = self_actions::finish_effect_with(
        store,
        intent,
        json!({"assistantRevision":row.revision,"name":row.config.name}),
        |tx| {
            if let Some(pending) = super::naming::pending(tx, id)? {
                require(
                    pending.action() == intent.effect_action_id(),
                    "assistant_rename_stale",
                )?;
                super::naming::finish_pending(tx, &pending)?;
                tx.execute("DELETE FROM pa_name_sync WHERE assistant_id=?1", [id])?;
            }
            Ok(())
        },
    )?;
    Ok(json!(result))
}

struct ArchiveEffects<'a> {
    store: &'a Store,
    intent: &'a EffectIntent,
    provider: &'a AgentManagementProvider,
    runtime: &'a mut dyn AgentArchiveRuntime,
}
impl super::lifecycle::Effects for ArchiveEffects<'_> {
    fn schedules(&mut self, session: &str) -> Result<Vec<crate::schedules::Schedule>> {
        super::lifecycle::collect_schedules(&crate::schedules::Store::open_default()?, session)
    }
    fn apply(&mut self, effect: super::lifecycle::Effect<'_>) -> Result<()> {
        use super::lifecycle::Effect;
        match effect {
            Effect::Session {
                session, archived, ..
            } => {
                require(
                    archived && session == self.intent.target().session_id(),
                    "binding_conflict",
                )?;
                let receipt = self.provider.archive_personal_assistant_self_session(
                    self.store,
                    self.intent,
                    self.runtime,
                )?;
                require(
                    receipt.stage == AgentArchiveStage::Committed,
                    "assistant_lifecycle_conflict",
                )
            }
            Effect::Project {
                session, archived, ..
            } => {
                require(
                    archived && session == self.intent.target().session_id(),
                    "binding_conflict",
                )?;
                self.provider
                    .archive_personal_assistant_self_project(self.store, self.intent)?;
                Ok(())
            }
            Effect::Schedule {
                original,
                enabled,
                action_id,
            } => super::lifecycle::apply_schedule(
                &crate::schedules::Store::open_default()?,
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
}

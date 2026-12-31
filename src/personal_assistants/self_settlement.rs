//! Explicit owner takeover of a stuck PA self action. Old evidence stays in place.
use super::{
    bounded, fault, lifecycle, naming, naming_host, require, runtime_policy,
    self_actions::{self, EffectIntent, Operation, SelfActionOutcome},
    Assistant, Store, Update,
};
use crate::{
    agent_management::{
        agent_archive_disposition, current_project_id, AgentActionId, AgentArchiveKind,
        AgentArchiveOperation, AgentArchiveReceipt, AgentArchiveRequest, AgentArchiveRuntime,
        AgentArchiveStage, AgentManagementError, AgentManagementProvider, AgentManagementSnapshot,
        ArchiveAuthorizationBoundary, ProjectId,
    },
    management::{control_plane::HumanManagementPrincipal, server::ManagementRequestContext},
    role_revision::CutexSessionId,
    session::{
        model::CutexSessionRecord,
        store::{archive_receipt_at, cutex_sessions_path, shared_session_row},
    },
};
use anyhow::{Context, Result};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS pa_self_settlements (
    seq INTEGER PRIMARY KEY, assistant TEXT NOT NULL, actor TEXT NOT NULL, action TEXT NOT NULL,
    digest TEXT NOT NULL, step TEXT NOT NULL UNIQUE, body TEXT NOT NULL, receipt TEXT,
    UNIQUE(actor, action, digest)
);
CREATE INDEX IF NOT EXISTS pa_self_settlements_latest
    ON pa_self_settlements(actor, action, seq DESC);";
pub(super) const OWNER_STEP_PREFIX: &str = "pa-owner-settlement-";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
pub enum Choice {
    Complete,
    Cancel,
    Rename { name: String },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SettlementRequest {
    pub expected_assistant_revision: u64,
    pub expected_session_revision: u64,
    pub expected_runtime_generation: u64,
    pub choice: Choice,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Plan {
    intent: EffectIntent,
    request: SettlementRequest,
    step: String,
    native_thread: Option<String>,
    started_at: String,
}

impl Plan {
    fn actor(&self) -> &str {
        self.intent.target().actor_session()
    }
    fn assistant(&self) -> &str {
        self.intent.target().assistant_id()
    }
    fn session(&self) -> &str {
        self.intent.target().session_id()
    }
    fn action(&self) -> &str {
        self.intent.action_id()
    }
}

fn latest(db: &Connection, actor: &str, action: &str) -> Result<Option<(Plan, Option<Value>)>> {
    if !has_legacy_table(db, "pa_self_settlements")? {
        return Ok(None);
    }
    let stored: Option<(String, Option<String>)> = db.query_row(
        "SELECT body,receipt FROM pa_self_settlements WHERE actor=?1 AND action=?2 ORDER BY seq DESC LIMIT 1",
        params![actor,action],
        |r| Ok((r.get(0)?, r.get(1)?)),
    ).optional()?;
    stored
        .map(|(body, receipt)| {
            Ok((
                serde_json::from_str(&body)?,
                receipt.as_deref().map(serde_json::from_str).transpose()?,
            ))
        })
        .transpose()
}

pub(super) fn owner_status_in(
    db: &Connection,
    assistant: &str,
    actor: &str,
    action: &str,
) -> Result<Option<Value>> {
    let Some((plan, receipt)) = latest(db, actor, action)? else {
        return Ok(None);
    };
    require(
        plan.assistant() == assistant && plan.actor() == actor && plan.action() == action,
        "binding_conflict",
    )?;
    let state = match &receipt {
        None => "inProgress",
        Some(result) if result["receipt"]["result"]["outcome"] == "cancelled" => "cancelled",
        Some(_) => "completed",
    };
    Ok(Some(json!({
        "state":state,"settledBy":"owner","startedAt":plan.started_at,"ownerReview":plan.request,
    })))
}

pub(super) fn claimed_in(db: &Connection, intent: &EffectIntent) -> Result<bool> {
    let Some((plan, _)) = latest(db, intent.target().actor_session(), intent.action_id())? else {
        return Ok(false);
    };
    require(plan.intent == *intent, "action_conflict")?;
    Ok(true)
}

/// The old lifecycle wrapper writes a separate audit row. Its actor must
/// follow the durable ownership transfer while the original PA intent remains.
pub(super) fn claimed_core_in(db: &Connection, id: &str, core: &str) -> Result<bool> {
    let Some(intent) = self_actions::core_intent_in(db, id, core)? else {
        return Ok(false);
    };
    claimed_in(db, &intent)
}

pub(super) fn ensure_owner_name_step_in(db: &Connection, id: &str, step: &str) -> Result<()> {
    if let Some(intent) = owner_rename_intent(db, id, step)? {
        let (plan, receipt) = latest(db, intent.target().actor_session(), intent.action_id())?
            .ok_or_else(|| fault("owner_settlement_stale"))?;
        require(
            plan.step == step && plan.intent == intent && receipt.is_none(),
            "owner_settlement_stale",
        )?;
        current_claim(db, &plan)?;
    }
    Ok(())
}

pub(super) fn ensure_runtime_cancel_plan(
    db: &Connection,
    intent: &EffectIntent,
    expected_pa: u64,
    expected_session: u64,
    expected_generation: u64,
    expected_thread: Option<&str>,
) -> Result<()> {
    if let Some((plan, receipt)) = latest(db, intent.target().actor_session(), intent.action_id())?
    {
        require(
            plan.intent == *intent
                && (plan.request.choice == Choice::Cancel)
                && plan.request.expected_assistant_revision == expected_pa
                && plan.request.expected_session_revision == expected_session
                && plan.request.expected_runtime_generation == expected_generation
                && plan.native_thread.as_deref() == expected_thread
                && receipt.is_none(),
            "owner_settlement_stale",
        )?;
    }
    Ok(())
}

pub(super) fn ensure_profile_plan(
    db: &Connection,
    intent: &EffectIntent,
    expected_pa: u64,
    expected_session: u64,
    expected_generation: u64,
    expected_thread: Option<&str>,
    cancel: bool,
) -> Result<()> {
    if let Some((plan, receipt)) = latest(db, intent.target().actor_session(), intent.action_id())?
    {
        require(
            plan.intent == *intent
                && plan.request.choice
                    == (if cancel {
                        Choice::Cancel
                    } else {
                        Choice::Complete
                    })
                && plan.request.expected_assistant_revision == expected_pa
                && plan.request.expected_session_revision == expected_session
                && plan.request.expected_runtime_generation == expected_generation
                && plan.native_thread.as_deref() == expected_thread
                && receipt.is_none(),
            "owner_settlement_stale",
        )?;
    }
    Ok(())
}

fn row_for(db: &Connection, intent: &EffectIntent) -> Result<Assistant> {
    let target = intent.target();
    let row = Store::read(db, target.assistant_id())?;
    require(
        row.id == target.assistant_id()
            && row.session_id.as_deref() == Some(target.session_id())
            && target.session_id() == target.actor_session()
            && intent.source().session_id() == target.session_id()
            && row.config.home_instance_id == target.instance_id()
            && row.coordination_project_id == format!("{}-home", row.id),
        "binding_conflict",
    )?;
    Ok(row)
}

fn bound_record(intent: &EffectIntent) -> Result<std::sync::Arc<CutexSessionRecord>> {
    let record = shared_session_row(intent.target().session_id())?
        .ok_or_else(|| fault("binding_conflict"))?;
    verify_record(intent, &record)?;
    Ok(record)
}

fn verify_record(intent: &EffectIntent, record: &CutexSessionRecord) -> Result<()> {
    let creation = format!(
        "human-agent:personal-assistant-{}",
        intent.target().assistant_id()
    );
    require(
        record.cutex_session_id == intent.target().session_id()
            && record.creation_action.as_deref() == Some(creation.as_str())
            && record.agent_enabled
            && record.registration_class
                == crate::agent_bus::model::AgentRegistrationClass::Persistent,
        "binding_conflict",
    )
}

fn current_project(
    state: &AgentManagementSnapshot,
    row: &Assistant,
    record: &CutexSessionRecord,
) -> Result<ProjectId> {
    let session =
        CutexSessionId::new(&record.cutex_session_id).map_err(|_| fault("binding_conflict"))?;
    let project = ProjectId::new(&row.coordination_project_id)?;
    let entry = state
        .agents
        .get(&session)
        .ok_or_else(|| fault("binding_conflict"))?;
    require(
        entry.retired_at.is_none() && current_project_id(state, entry).as_ref() == Some(&project),
        "binding_conflict",
    )?;
    crate::agent_management::ensure_agent_not_permanently_retired_in(state, record)?;
    Ok(project)
}

fn check_occurrence(plan: &Plan, record: &CutexSessionRecord, check_revision: bool) -> Result<()> {
    verify_record(&plan.intent, record)?;
    require(
        record.runtime_generation == plan.request.expected_runtime_generation
            && record.app_server_thread_id() == plan.native_thread.as_deref()
            && (!check_revision
                || record.durable_revision() == plan.request.expected_session_revision),
        "owner_settlement_stale",
    )
}

fn current_claim(db: &Connection, plan: &Plan) -> Result<Assistant> {
    require(
        latest(db, plan.actor(), plan.action())?
            .is_some_and(|(current, receipt)| current == *plan && receipt.is_none()),
        "owner_settlement_stale",
    )?;
    require(
        matches!(self_actions::prior(db, plan.actor(), plan.action(), plan.intent.digest())?,
            Some(SelfActionOutcome::Accepted { intent }) if intent == plan.intent),
        "action_conflict",
    )?;
    row_for(db, &plan.intent)
}

fn needs_takeover(db: &Connection, row: &Assistant, intent: &EffectIntent) -> Result<bool> {
    Ok(match intent.operation()? {
        Operation::Rename { .. } => naming::pending(db, &row.id)?
            .is_some_and(|pending| pending.action() == intent.effect_action_id()),
        Operation::Archive if has_legacy_table(db, "pa_lifecycle_actions")? => {
            let recorded: Option<String> = db
                .query_row(
                    "SELECT request FROM pa_lifecycle_actions WHERE assistant=?1 AND action=?2",
                    params![row.id, intent.effect_action_id()],
                    |r| r.get(0),
                )
                .optional()?;
            recorded
                .map(|raw| {
                    let request: lifecycle::Request = serde_json::from_str(&raw)?;
                    Ok::<_, anyhow::Error>(
                        request.action_id == intent.effect_action_id()
                            && request.expected_revision == intent.expected_assistant_revision()
                            && request.operation == lifecycle::Operation::Archive,
                    )
                })
                .transpose()?
                .unwrap_or(false)
        }
        Operation::Runtime { .. } => {
            row.runtime_transition
                .as_ref()
                .is_some_and(|transition| transition.action == intent.effect_action_id())
                || crate::session::pa_self_effects::lookup_runtime(intent)?.is_some()
        }
        Operation::Profile { .. } => {
            crate::session::pa_self_effects::lookup_profile(intent)?.is_some()
                || (has_legacy_table(db, "pa_self_profile_stops")?
                    && db.query_row(
                        "SELECT EXISTS(SELECT 1 FROM pa_self_profile_stops WHERE action=?1)",
                        [intent.effect_action_id()],
                        |r| r.get::<_, bool>(0),
                    )?)
        }
        _ => false,
    })
}

fn has_legacy_table(db: &Connection, table: &str) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
        [table],
        |r| r.get(0),
    )?)
}

enum Start {
    Run(Plan),
    Done(Value),
}

fn start(store: &Store, id: &str, action: &str, request: &SettlementRequest) -> Result<Start> {
    let initial = store.get(id)?;
    let _provision = store.provisioning_lock(&initial.id)?;
    let mut db = store.connection()?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let row = Store::read(&tx, id)?;
    let actor = row
        .session_id
        .as_deref()
        .ok_or_else(|| fault("binding_conflict"))?;
    let previous = latest(&tx, actor, action)?;
    let prior = self_actions::read(&tx, actor, action)?.ok_or_else(|| fault("action_conflict"))?;
    if let Some((plan, receipt)) = &previous {
        if plan.request == *request {
            return Ok(match receipt {
                Some(result) => Start::Done(result.clone()),
                None => Start::Run(plan.clone()),
            });
        }
        require(receipt.is_none(), "action_conflict")?;
        require(plan.intent.digest() == prior.0, "action_conflict")?;
    }
    let (digest, SelfActionOutcome::Accepted { intent }) = prior else {
        return Err(fault("action_conflict"));
    };
    require(
        intent.digest() == digest
            && intent.action_id() == action
            && intent.target().assistant_id() == id
            && row_for(&tx, &intent)?.revision == request.expected_assistant_revision,
        "owner_settlement_stale",
    )?;
    match (intent.operation()?, &request.choice) {
        (Operation::Rename { .. }, Choice::Complete | Choice::Rename { .. })
        | (Operation::Archive, Choice::Complete)
        | (
            Operation::Runtime { .. } | Operation::Profile { .. },
            Choice::Complete | Choice::Cancel,
        ) => {}
        _ => return Err(fault("invalid_local_operation")),
    }
    require(
        previous.is_some() || needs_takeover(&tx, &row, &intent)?,
        "self_action_has_no_effect_to_settle",
    )?;
    let record = bound_record(&intent)?;
    require(
        record.durable_revision() == request.expected_session_revision
            && record.runtime_generation == request.expected_runtime_generation,
        "owner_settlement_stale",
    )?;
    let request_digest = crate::approvals::request_digest(&json!([&intent, request]));
    if previous.is_some() {
        let superseded: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM pa_self_settlements WHERE actor=?1 AND action=?2 AND digest=?3)",
            params![actor, action, request_digest],
            |row| row.get(0),
        )?;
        require(!superseded, "owner_settlement_stale")?;
    }
    let plan = Plan {
        intent,
        request: request.clone(),
        step: format!("{OWNER_STEP_PREFIX}{request_digest}"),
        native_thread: record.app_server_thread_id().map(str::to_owned),
        started_at: crate::management::instance::now_utc(),
    };
    tx.execute_batch(SCHEMA)?;
    tx.execute("INSERT INTO pa_self_settlements(assistant,actor,action,digest,step,body) VALUES (?1,?2,?3,?4,?5,?6)",
        params![id,actor,action,request_digest,plan.step,serde_json::to_string(&plan)?])?;
    tx.commit()?;
    Ok(Start::Run(plan))
}

fn owner_result(plan: &Plan, state: &str, result: Value) -> Value {
    json!({
        "state":state,"settledBy":{"kind":"owner","startedAt":plan.started_at},
        "ownerReview":plan.request,"result":result,
    })
}

fn finish(
    store: &Store,
    plan: &Plan,
    result: Value,
    owner: &HumanManagementPrincipal,
) -> Result<Value> {
    let mut db = store.connection()?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let Some((active, old_receipt)) = latest(&tx, plan.actor(), plan.action())? else {
        return Err(fault("owner_settlement_stale"));
    };
    require(active == *plan, "owner_settlement_stale")?;
    if let Some(old_receipt) = old_receipt {
        return Ok(old_receipt);
    }
    let existing = self_actions::prior(&tx, plan.actor(), plan.action(), plan.intent.digest())?;
    let outcome = match existing {
        Some(SelfActionOutcome::Accepted { intent }) if intent == plan.intent => {
            row_for(&tx, &plan.intent)?;
            self_actions::finish_effect_as_owner_in(&tx, &plan.intent, result, owner)?
        }
        Some(SelfActionOutcome::Applied { receipt })
            if &receipt.target == plan.intent.target()
                && receipt.action_id == plan.action()
                && receipt.digest == plan.intent.digest()
                && &receipt.source == plan.intent.source() =>
        {
            SelfActionOutcome::Applied { receipt }
        }
        _ => return Err(fault("action_conflict")),
    };
    persist_receipt(&tx, plan, &outcome)?;
    tx.commit()?;
    self_actions::publish(store, plan.assistant());
    Ok(json!(outcome))
}

fn persist_receipt(tx: &Transaction<'_>, plan: &Plan, outcome: &SelfActionOutcome) -> Result<()> {
    let changed = tx.execute(
        "UPDATE pa_self_settlements SET receipt=?2 WHERE step=?1 AND receipt IS NULL",
        params![plan.step, serde_json::to_string(outcome)?],
    )?;
    require(changed == 1, "owner_settlement_stale")?;
    tx.execute(
        "INSERT INTO pa_audit(assistant,actor,action,verb,at,detail) VALUES(?1,'owner',?2,'selfSettlement',?3,?4)",
        params![plan.assistant(),plan.step,crate::management::instance::now_utc(),serde_json::to_string(&json!({
            "originalActionId":plan.action(),"source":plan.intent.source(),"choice":plan.request.choice,"outcome":outcome,
        }))?],
    )?;
    Ok(())
}

pub fn settle(
    store: &Store,
    owner: &HumanManagementPrincipal,
    id: &str,
    action: &str,
    request: &SettlementRequest,
    context: &ManagementRequestContext,
    runtime: &mut dyn AgentArchiveRuntime,
) -> Result<Value> {
    require(
        crate::management::users::caller_is_owner(),
        "owner_required",
    )?;
    bounded(action, 160)?;
    if let Choice::Rename { name } = &request.choice {
        bounded(name, 320)?;
        crate::agent_names::validate_new_name(name.trim()).map_err(|_| fault("invalid_name"))?;
    }
    let plan = match start(store, id, action, request)? {
        Start::Run(plan) => plan,
        Start::Done(result) => return Ok(result),
    };
    if let Some(applied @ SelfActionOutcome::Applied { .. }) = self_actions::prior(
        &store.connection()?,
        plan.actor(),
        plan.action(),
        plan.intent.digest(),
    )? {
        return finish(store, &plan, json!(applied), owner);
    }
    match (plan.intent.operation()?, &request.choice) {
        (Operation::Rename { name }, Choice::Complete) => {
            settle_name(store, owner, context, &plan, &name)
        }
        (Operation::Rename { .. }, Choice::Rename { name }) => {
            settle_name(store, owner, context, &plan, name)
        }
        (Operation::Archive, Choice::Complete) => {
            settle_archive(store, owner, context, &plan, runtime)
        }
        (Operation::Runtime { policy, .. }, Choice::Complete) => {
            settle_runtime(store, &plan, &policy, owner)
        }
        (Operation::Runtime { .. }, Choice::Cancel) => {
            let outcome = super::self_runtime_settlement::cancel_as_owner(
                store,
                &plan.intent,
                owner,
                request.expected_assistant_revision,
                request.expected_session_revision,
                plan.request.expected_runtime_generation,
                plan.native_thread.as_deref(),
            )?;
            finish(store, &plan, json!(outcome), owner)
        }
        (Operation::Profile { .. }, Choice::Complete | Choice::Cancel) => {
            let effect = if matches!(request.choice, Choice::Cancel) {
                super::self_profile_settlement::cancel_as_owner
            } else {
                super::self_profile_settlement::complete_as_owner
            };
            let outcome = effect(
                store,
                &plan.intent,
                owner,
                request.expected_assistant_revision,
                request.expected_session_revision,
                request.expected_runtime_generation,
                plan.native_thread.as_deref(),
            )?;
            finish(store, &plan, json!(outcome), owner)
        }
        _ => Err(fault("invalid_local_operation")),
    }
}

fn owns_name_step(db: &Connection, plan: &Plan, pending: &naming::RenameIntent) -> Result<bool> {
    Ok(pending.action() == plan.intent.effect_action_id()
        || db.query_row(
            "SELECT EXISTS(SELECT 1 FROM pa_self_settlements WHERE actor=?1 AND action=?2 AND step=?3)",
            params![plan.actor(),plan.action(),pending.action()],
            |r| r.get(0),
        )?)
}

fn owner_name_configured(db: &Connection, plan: &Plan) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM pa_actions WHERE actor='owner' AND action=?1)",
        [&plan.step],
        |r| r.get(0),
    )?)
}

fn settle_name(
    store: &Store,
    owner: &HumanManagementPrincipal,
    context: &ManagementRequestContext,
    plan: &Plan,
    name: &str,
) -> Result<Value> {
    let _provision = store.provisioning_lock(plan.assistant())?;
    let db = store.connection()?;
    let row = current_claim(&db, plan)?;
    let pending = naming::pending(&db, plan.assistant())?;
    if let Some(pending) = &pending {
        require(
            owns_name_step(&db, plan, pending)?,
            "assistant_rename_stale",
        )?;
    }
    let record = bound_record(&plan.intent)?;
    require(record.is_active(), "binding_conflict")?;
    let project = ProjectId::new(&row.coordination_project_id)?;
    let (presentation, _) = naming_host::project(&project, plan.session())?;
    let name = name.trim();
    let configured = owner_name_configured(&db, plan)?;
    if !configured {
        check_occurrence(plan, &record, true)?;
        require(
            row.revision == plan.request.expected_assistant_revision,
            "owner_settlement_stale",
        )?;
        let before = naming::Names {
            session_name: record
                .formal_agent_name
                .clone()
                .ok_or_else(|| fault("binding_conflict"))?,
            project_display_name: presentation.display_name,
        };
        let after = naming_host::derive(name, project.as_str(), Some(plan.session()))?;
        let journal = naming::RenameIntent::plan(&row, name, &plan.step, before, after)?;
        store.prepare_configuration(
            "owner",
            plan.assistant(),
            &plan.step,
            row.revision,
            &Update::Name { name: name.into() },
            journal.as_ref(),
            |_| Ok(()),
            |tx| {
                current_claim(tx, plan)?;
                require(
                    naming::pending(tx, plan.assistant())? == pending,
                    "assistant_rename_stale",
                )?;
                if let Some(pending) = &pending {
                    require(
                        naming::finish_pending(tx, pending)?,
                        "assistant_rename_stale",
                    )?;
                }
                Ok(())
            },
        )?;
    } else if let Some(pending) = &pending {
        require(pending.action() == plan.step, "assistant_rename_stale")?;
        check_occurrence(plan, &record, false)?;
    }
    drop(db);
    naming_host::reconcile_locked(store, plan.assistant(), owner, context)?;
    let row = store.get(plan.assistant())?;
    let record = bound_record(&plan.intent)?;
    let (presentation, _) = naming_host::project(&project, plan.session())?;
    require(
        row.config.name.trim() == name
            && record.formal_agent_name.as_deref() == Some(name)
            && presentation.display_name == name,
        "assistant_rename_stale",
    )?;
    finish(
        store,
        plan,
        owner_result(
            plan,
            "completed",
            json!({
                "assistantRevision":row.revision,"name":name,
            }),
        ),
        owner,
    )
}

fn settle_archive(
    store: &Store,
    owner: &HumanManagementPrincipal,
    context: &ManagementRequestContext,
    plan: &Plan,
    runtime: &mut dyn AgentArchiveRuntime,
) -> Result<Value> {
    let request = lifecycle::Request {
        action_id: plan.intent.effect_action_id().into(),
        expected_revision: plan.intent.expected_assistant_revision(),
        operation: lifecycle::Operation::Archive,
    };
    {
        let _provision = store.provisioning_lock(plan.assistant())?;
        let mut db = store.connection()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let row = current_claim(&tx, plan)?;
        require(
            row.revision == plan.request.expected_assistant_revision,
            "owner_settlement_stale",
        )?;
        lifecycle::rebase_owner_settlement_in(&tx, &row, &request)?;
        tx.commit()?;
    }
    let base = super::lifecycle_host::owner_effects(plan.assistant(), owner, context);
    let provider = AgentManagementProvider::open_default()?;
    let mut effects = ArchiveEffects {
        base,
        store,
        provider,
        plan,
        runtime,
    };
    let receipt = lifecycle::run(store, plan.assistant(), &request, &mut effects)?;
    require(
        receipt.state == lifecycle::State::Archived
            && receipt.assistant_id == plan.assistant()
            && receipt.session_id == plan.session(),
        "assistant_lifecycle_conflict",
    )?;
    finish(
        store,
        plan,
        owner_result(plan, "completed", json!(receipt)),
        owner,
    )
}

struct ArchiveEffects<'a, E> {
    base: E,
    store: &'a Store,
    provider: AgentManagementProvider,
    plan: &'a Plan,
    runtime: &'a mut dyn AgentArchiveRuntime,
}

impl<E: lifecycle::Effects> lifecycle::Effects for ArchiveEffects<'_, E> {
    fn schedules(&mut self, session: &str) -> Result<Vec<crate::schedules::Schedule>> {
        self.base.schedules(session)
    }

    fn apply(&mut self, effect: lifecycle::Effect<'_>) -> Result<()> {
        match effect {
            lifecycle::Effect::Session {
                session,
                archived: true,
                ..
            } if session == self.plan.session() => {
                settle_archive_session(self.store, &self.provider, self.plan, self.runtime)
            }
            lifecycle::Effect::Session { .. } => Err(fault("binding_conflict")),
            other => self.base.apply(other),
        }
    }

    fn changed(&mut self, state: lifecycle::State, receipt: Option<&lifecycle::Receipt>) {
        self.base.changed(state, receipt);
    }
}

fn owner_archive_reason(plan: &Plan) -> String {
    json!({
        "kind":"personalAssistantOwnerSettlement","assistantId":plan.assistant(),
        "originalActionId":plan.action(),"intentSha256":plan.intent.digest(),"source":plan.intent.source(),
        "reviewedThreadSha256":crate::approvals::request_digest(&json!(plan.native_thread)),
    }).to_string()
}

fn settle_archive_session(
    store: &Store,
    provider: &AgentManagementProvider,
    plan: &Plan,
    runtime: &mut dyn AgentArchiveRuntime,
) -> Result<()> {
    let path = cutex_sessions_path()?;
    let state = provider.store().snapshot()?;
    let row = current_claim(&store.connection()?, plan)?;
    let record = bound_record(&plan.intent)?;
    let project = current_project(&state, &row, &record)?;
    check_occurrence(plan, &record, false)?;
    if agent_archive_disposition(&state, &record)?.archive_kind == AgentArchiveKind::Soft {
        require(
            !super::self_runtime::has_runtime_claim(&record),
            "assistant_runtime_stop_required",
        )?;
        return Ok(());
    }
    let reason = owner_archive_reason(plan);
    let id = CutexSessionId::new(plan.session()).map_err(|_| fault("binding_conflict"))?;
    let (request, fresh) = {
        let mut attempt = 0_u64;
        loop {
            let key = if attempt == 0 {
                format!("{}-session", plan.step)
            } else {
                format!("{}-session-retry-{attempt}", plan.step)
            };
            let child = AgentActionId::new(key)?;
            if let Some(prior) = archive_receipt_at(&path, child.as_str())?
                .or_else(|| state.agent_archive_actions.get(&child).cloned())
            {
                validate_archive_receipt(&prior, &child, &id, &project, plan, &reason)?;
                match prior.stage {
                    AgentArchiveStage::StoppedNotArchived => {
                        attempt = attempt.checked_add(1).context("archive attempt overflow")?;
                        continue;
                    }
                    AgentArchiveStage::Prepared
                    | AgentArchiveStage::Stopped
                    | AgentArchiveStage::Uncertain => break (prior.request, false),
                    _ => return Err(fault("assistant_lifecycle_conflict")),
                }
            }
            if attempt == 0 {
                check_occurrence(plan, &record, true)?;
            }
            let principal_review = crate::agent_management::AgentArchiveReview {
                cutex_session_id: id.clone(),
                formal_name: record
                    .formal_agent_name
                    .clone()
                    .unwrap_or_else(|| id.as_str().into()),
                operation: AgentArchiveOperation::Archive,
                current_project_id: Some(project.clone()),
                revision: record.durable_revision(),
                runtime_generation: record.runtime_generation,
            };
            break (
                AgentArchiveRequest {
                    action_id: child,
                    reason: Some(reason.clone()),
                    review: principal_review,
                },
                true,
            );
        }
    };

    let authorize =
        |db: &Connection, state: &AgentManagementSnapshot, check_revision: bool| -> Result<()> {
            let row = current_claim(db, plan)?;
            require(
                row.revision == plan.request.expected_assistant_revision,
                "owner_settlement_stale",
            )?;
            let record = bound_record(&plan.intent)?;
            require(
                current_project(state, &row, &record)? == project,
                "binding_conflict",
            )?;
            check_occurrence(plan, &record, false)?;
            if check_revision {
                require(
                    record.durable_revision() == request.review.revision,
                    "owner_settlement_stale",
                )?;
            }
            Ok(())
        };
    let receipt = crate::agent_management::with_archive_fence_first(None, || {
        provider.execute_authorized_agent_archive_rechecked(
            &path,
            &request,
            runtime,
            |boundary, state, _, _| {
                let check = || -> Result<()> {
                    let db = store.connection()?;
                    authorize(
                        &db,
                        state,
                        fresh
                            && matches!(
                                boundary,
                                ArchiveAuthorizationBoundary::Admit
                                    | ArchiveAuthorizationBoundary::Prepare
                            ),
                    )
                };
                check().map_err(|error| {
                    error
                        .downcast()
                        .unwrap_or(AgentManagementError::Unauthorized)
                })
            },
            |state, commit| {
                let mut db = store.connection()?;
                let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
                authorize(&tx, state, false)?;
                commit()
            },
        )
    })?;
    validate_archive_receipt(&receipt, &request.action_id, &id, &project, plan, &reason)?;
    require(
        receipt.stage == AgentArchiveStage::Committed
            && receipt.archive_kind == Some(AgentArchiveKind::Soft)
            && receipt
                .result
                .as_ref()
                .is_some_and(CutexSessionRecord::is_retired),
        "assistant_lifecycle_conflict",
    )
}

fn validate_archive_receipt(
    receipt: &AgentArchiveReceipt,
    key: &AgentActionId,
    id: &CutexSessionId,
    project: &ProjectId,
    plan: &Plan,
    reason: &str,
) -> Result<()> {
    let request = &receipt.request;
    require(
        &request.action_id == key
            && &request.review.cutex_session_id == id
            && request.review.operation == AgentArchiveOperation::Archive
            && request.review.current_project_id.as_ref() == Some(project)
            && request.review.runtime_generation == plan.request.expected_runtime_generation
            && request.reason.as_deref() == Some(reason)
            && receipt.request_sha256 == crate::agent_management::request_sha256(request)?,
        "action_conflict",
    )
}

fn settle_runtime(
    store: &Store,
    plan: &Plan,
    policy: &runtime_policy::AgentRuntime,
    owner: &HumanManagementPrincipal,
) -> Result<Value> {
    let _provision = store.provisioning_lock(plan.assistant())?;
    let physical = crate::session::pa_self_effects::lookup_runtime(&plan.intent)?
        .ok_or_else(|| fault("self_runtime_cancel_then_configure_required"))?;
    let result = super::host::with_directory(|state| {
        let lane = crate::management::v2::session_coordination::session_lane(plan.session())?;
        let _operation = lane.try_lock().map_err(|_| fault("admission_busy"))?;
        let mut db = store.connection()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut row = current_claim(&tx, plan)?;
        require(
            row.revision == plan.request.expected_assistant_revision,
            "owner_settlement_stale",
        )?;
        if let Some(transition) = &row.runtime_transition {
            require(
                transition.action == plan.intent.effect_action_id()
                    && row.runtime_policy.as_ref() == Some(policy),
                "owner_settlement_stale",
            )?;
        }
        lifecycle::ensure_configurable(&tx, plan.assistant())?;
        let live = bound_record(&plan.intent)?;
        current_project(state, &row, &live)?;
        check_occurrence(plan, &live, true)?;
        if row.runtime_transition.take().is_some() {
            Store::save(&tx, &row)?;
        }
        let outcome = self_actions::finish_effect_as_owner_in(
            &tx,
            &plan.intent,
            owner_result(
                plan,
                "completed",
                json!({
                    "cutexSessionId":plan.session(),"assistantRevision":row.revision,
                    "currentSessionRevision":live.durable_revision(),"committedSessionEffect":physical,
                }),
            ),
            owner,
        )?;
        persist_receipt(&tx, plan, &outcome)?;
        tx.commit()?;
        Ok(json!(outcome))
    })?;
    self_actions::publish(store, plan.assistant());
    Ok(result)
}

pub(super) fn owner_rename_intent(
    db: &Connection,
    id: &str,
    step: &str,
) -> Result<Option<EffectIntent>> {
    if !step.starts_with(OWNER_STEP_PREFIX) || !has_legacy_table(db, "pa_self_settlements")? {
        return Ok(None);
    }
    let raw: Option<String> = db
        .query_row(
            "SELECT body FROM pa_self_settlements WHERE assistant=?1 AND step=?2",
            params![id, step],
            |r| r.get(0),
        )
        .optional()?;
    let Some(raw) = raw else {
        return Ok(None);
    };
    let plan: Plan = serde_json::from_str(&raw)?;
    require(
        plan.assistant() == id
            && plan.step == step
            && matches!(plan.intent.operation()?, Operation::Rename { .. }),
        "action_conflict",
    )?;
    Ok(Some(plan.intent))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        agent_management::{
            ManagedAgentRecord, ManagedAgentSpec, ProjectLifecycle, ProjectPaletteColor,
            ProjectPresentationSettings, ProjectStateRecord,
        },
        personal_assistants::Config,
        session::store::{
            load_session_row, update_session_row, with_locked_session_rows, PaSelfEffectReceipts,
        },
    };

    fn seed_accepted(
        store: &Store,
        row: &Assistant,
        action: &str,
        operation: Value,
    ) -> EffectIntent {
        let session = row.session_id.as_deref().unwrap();
        let effect = format!(
            "pa-self-{}",
            crate::approvals::request_digest(&json!([session, action]))
        );
        let intent = json!({
            "target":{"assistantId":row.id,"sessionId":session,"actorSession":session,
                "instanceId":row.config.home_instance_id,"nativeThreadId":"old-owner-thread"},
            "actionId":action,"effectActionId":effect,"digest":"frozen-fixture","expectedAssistantRevision":row.revision,
            "source":{"origin":"ownerInstruction","sessionId":session,"inputId":"fixture-instruction",
                "turnId":null,"timelineItemId":null,"runtimeGeneration":3},
            "operation":operation,
        });
        let db = store.connection().unwrap();
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS pa_self_actions(
            actor TEXT NOT NULL,action TEXT NOT NULL,digest TEXT NOT NULL,state TEXT NOT NULL,
            body TEXT NOT NULL,PRIMARY KEY(actor,action));",
        )
        .unwrap();
        db.execute("INSERT INTO pa_self_actions(actor,action,digest,state,body) VALUES(?1,?2,'frozen-fixture','accepted',?3)",
            params![session,action,json!({"state":"accepted","intent":intent}).to_string()]).unwrap();
        serde_json::from_value(intent).unwrap()
    }

    struct InterruptBeforeEffects;
    impl lifecycle::Effects for InterruptBeforeEffects {
        fn schedules(&mut self, _: &str) -> Result<Vec<crate::schedules::Schedule>> {
            Err(anyhow::anyhow!(
                "fixture interrupted after lifecycle admission"
            ))
        }
        fn apply(&mut self, _: lifecycle::Effect<'_>) -> Result<()> {
            panic!("fixture does not start external effects");
        }
    }

    struct OwnerProject<'a> {
        provider: &'a AgentManagementProvider,
        principal: &'a HumanManagementPrincipal,
    }
    impl lifecycle::Effects for OwnerProject<'_> {
        fn schedules(&mut self, _: &str) -> Result<Vec<crate::schedules::Schedule>> {
            Ok(vec![])
        }
        fn apply(&mut self, effect: lifecycle::Effect<'_>) -> Result<()> {
            use crate::management::control_plane::{
                HumanManagementProjectMutationKind, HumanManagementProjectMutationRequest,
                HumanManagementProjectMutationSchema,
            };
            match effect {
                lifecycle::Effect::Alarms { paused: true, .. } => Ok(()),
                lifecycle::Effect::Project {
                    project,
                    archived: true,
                    action_id,
                    ..
                } => {
                    self.provider.execute_project_mutation_for_management(
                        self.principal,
                        &HumanManagementProjectMutationRequest {
                            schema: HumanManagementProjectMutationSchema::V1,
                            action_id: AgentActionId::new(action_id)?,
                            project_id: ProjectId::new(project)?,
                            expected_authority_epoch: Some(0),
                            expected_project_revision: Some(1),
                            operation: HumanManagementProjectMutationKind::Archive { archive_members: false },
                        },
                    )?;
                    Ok(())
                }
                _ => unreachable!("only the original archive reaches this test effect"),
            }
        }
    }

    #[derive(Default)]
    struct OfflineRuntime(usize);
    impl AgentArchiveRuntime for OfflineRuntime {
        fn prepare(&mut self, record: &CutexSessionRecord, restoring: bool) -> Result<()> {
            assert!(!restoring);
            assert_eq!(record.runtime_generation, 4);
            assert_eq!(record.app_server_thread_id(), Some("new-owner-thread"));
            Ok(())
        }
        fn stop_and_verify(&mut self, _: &CutexSessionRecord) -> Result<()> {
            self.0 += 1;
            Ok(())
        }
        fn verify_offline(&mut self, _: &CutexSessionRecord) -> Result<()> {
            Ok(())
        }
    }

    fn review(row: &Assistant, record: &CutexSessionRecord) -> SettlementRequest {
        SettlementRequest {
            expected_assistant_revision: row.revision,
            expected_session_revision: record.durable_revision(),
            expected_runtime_generation: record.runtime_generation,
            choice: Choice::Complete,
        }
    }

    fn in_private_test(module_case: &str) -> bool {
        let (_, case) = module_case.split_once("::").unwrap();
        const CHILD: &str = "CUTEX_PA_OWNER_SETTLEMENT_TEST_CHILD";
        if crate::config::env::var_os(CHILD).is_none() {
            let _lock = crate::config::paths::test_home_env_lock();
            let child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", case, "--test-threads=1"])
                .env_remove(crate::config::env::current_name(CHILD).as_ref())
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                child.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&child.stdout),
                String::from_utf8_lossy(&child.stderr)
            );
            assert!(String::from_utf8_lossy(&child.stdout).contains("1 passed"));
            return false;
        }
        true
    }

    struct Fixture {
        store: Store,
        assistant: Assistant,
        id: CutexSessionId,
        project: ProjectId,
        config: std::path::PathBuf,
        path: std::path::PathBuf,
        provider: AgentManagementProvider,
        record: CutexSessionRecord,
        _home: crate::profiles::lifecycle::tests::TestHome,
    }
    impl Fixture {
        fn new() -> Self {
            let home = crate::profiles::lifecycle::tests::TestHome::new();
            let config = crate::config::paths::config_dir().unwrap();
            let store = Store::open_default().unwrap();
            let assistant = store
                .begin(
                    "owner",
                    "create-owner-settle",
                    Config {
                        name: "Owner settlement fixture".into(),
                        profile: "fixture".into(),
                        home_instance_id: crate::management::instance::instance_id(),
                        project_ids: Default::default(),
                    },
                    |_| Ok(()),
                )
                .unwrap();
            let id = CutexSessionId::new(format!("cutex.{}", uuid::Uuid::new_v4())).unwrap();
            let assistant = store.bind(&assistant.id, id.as_str()).unwrap();
            let project = ProjectId::new(&assistant.coordination_project_id).unwrap();
            let path = cutex_sessions_path().unwrap();
            let provider = AgentManagementProvider::open_default().unwrap();
            let mut record = CutexSessionRecord::new(
                id.as_str().into(),
                Some("old-owner-thread".into()),
                crate::platform::host::current_host_name(),
                home.root().to_string_lossy().into_owned(),
                None,
            )
            .unwrap();
            record.creation_action =
                Some(format!("human-agent:personal-assistant-{}", assistant.id));
            record.formal_agent_name = Some("Owner settlement fixture".into());
            record.agent_enabled = true;
            record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
            record.runtime_generation = 3;
            with_locked_session_rows(&path, |rows| {
                rows.insert_session(id.as_str(), record.clone());
                rows.commit()?;
                Ok(())
            })
            .unwrap();
            provider
                .store()
                .with_state(true, |mut state| {
                    let at = crate::agent_management::now();
                    state.project_presentations.insert(
                        project.clone(),
                        ProjectPresentationSettings {
                            display_name: "Owner settlement fixture".into(),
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
                    state.agents.insert(
                        id.clone(),
                        ManagedAgentRecord {
                            project_id: Some(project.clone()),
                            created_by_director_session: None,
                            created_by_operator_session: None,
                            cutex_session_id: id.clone(),
                            native_session_id: "old-owner-thread".into(),
                            created_at: at,
                            retired_at: None,
                            spec: ManagedAgentSpec {
                                name: "Owner settlement fixture".into(),
                                cwd: home.root().to_string_lossy().into_owned(),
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

            Self {
                store,
                assistant,
                id,
                project,
                config,
                path,
                provider,
                record,
                _home: home,
            }
        }
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            crate::session::store::close_session_store(&self.path);
        }
    }

    #[test]
    fn owner_can_replace_a_drifted_archive_review_without_using_the_old_occurrence() {
        if !in_private_test(concat!(
            module_path!(),
            "::owner_can_replace_a_drifted_archive_review_without_using_the_old_occurrence"
        )) {
            return;
        }
        let Fixture {
            store,
            assistant,
            id,
            project,
            config,
            path,
            provider,
            record,
            ..
        } = &Fixture::new();
        let intent = seed_accepted(
            store,
            assistant,
            "archive-from-owner-message",
            json!({"kind":"archive"}),
        );
        let before = review(assistant, record);
        assert_eq!(
            start(store, &assistant.id, intent.action_id(), &before)
                .err()
                .unwrap()
                .to_string(),
            "self_action_has_no_effect_to_settle"
        );
        assert!(!claimed_in(&store.connection().unwrap(), &intent).unwrap());
        let lifecycle_request = lifecycle::Request {
            action_id: intent.effect_action_id().into(),
            expected_revision: assistant.revision,
            operation: lifecycle::Operation::Archive,
        };
        assert!(lifecycle::run(
            store,
            &assistant.id,
            &lifecycle_request,
            &mut InterruptBeforeEffects
        )
        .is_err());
        let paused = store.get(&assistant.id).unwrap();
        assert!(!paused.enabled);
        assert!(super::super::self_rollback::preflight(config).is_err());
        let old_request = review(&paused, record);
        let Start::Run(old_plan) =
            start(store, &assistant.id, intent.action_id(), &old_request).unwrap()
        else {
            panic!("expected owner plan");
        };
        let original_child = AgentActionId::new(lifecycle::step_id(
            &paused.id,
            &lifecycle_request,
            "session",
        ))
        .unwrap();
        let old_archive = AgentArchiveRequest {
            action_id: original_child.clone(),
            reason: Some("original PA fixture evidence".into()),
            review: crate::agent_management::AgentArchiveReview {
                cutex_session_id: id.clone(),
                formal_name: "Owner settlement fixture".into(),
                operation: AgentArchiveOperation::Archive,
                current_project_id: Some(project.clone()),
                revision: record.durable_revision(),
                runtime_generation: 3,
            },
        };
        let prepared = AgentArchiveReceipt {
            request_sha256: crate::agent_management::request_sha256(&old_archive).unwrap(),
            request: old_archive,
            stage: AgentArchiveStage::Prepared,
            result: None,
            error: None,
            committed_at: crate::agent_management::now(),
            archive_kind: None,
            restorable: None,
        };
        provider
            .store()
            .with_state(true, |mut state| {
                state
                    .agent_archive_actions
                    .insert(original_child.clone(), prepared.clone());
                Ok((state, (), true))
            })
            .unwrap();
        update_session_row(path, id.as_str(), |row| {
            row.codex_session_id = Some("new-owner-thread".into());
            row.runtime_generation = 4;
            row.bump_durable_revision()?;
            Ok(())
        })
        .unwrap();
        let mut runtime = OfflineRuntime::default();
        assert!(settle_archive_session(store, provider, &old_plan, &mut runtime).is_err());
        assert_eq!(runtime.0, 0);
        let new_record = load_session_row(path, id.as_str()).unwrap().unwrap().1;
        let new_request = review(&paused, &new_record);
        let Start::Run(new_plan) =
            start(store, &assistant.id, intent.action_id(), &new_request).unwrap()
        else {
            panic!("expected fresh owner plan");
        };
        assert_ne!(new_plan.step, old_plan.step);
        assert!(current_claim(&store.connection().unwrap(), &old_plan).is_err());
        settle_archive_session(store, provider, &new_plan, &mut runtime).unwrap();
        settle_archive_session(store, provider, &new_plan, &mut runtime).unwrap();
        assert_eq!(runtime.0, 1);
        let saved = archive_receipt_at(path, &format!("{}-session", new_plan.step))
            .unwrap()
            .unwrap();
        assert_eq!(saved.stage, AgentArchiveStage::Committed);
        assert_eq!(saved.request.review.runtime_generation, 4);
        assert_eq!(
            provider.store().snapshot().unwrap().agent_archive_actions[&original_child],
            prepared
        );
        assert!(
            super::super::self_rollback::preflight(config).is_err(),
            "archiving still needs its project and PA receipt"
        );
        let owner = HumanManagementPrincipal::authenticated();
        let mut effects = ArchiveEffects {
            base: OwnerProject {
                provider,
                principal: &owner,
            },
            store,
            provider: AgentManagementProvider::open_default().unwrap(),
            plan: &new_plan,
            runtime: &mut runtime,
        };
        let lifecycle_receipt =
            lifecycle::run(store, &assistant.id, &lifecycle_request, &mut effects).unwrap();
        assert_eq!(lifecycle_receipt.state, lifecycle::State::Archived);
        let outcome = finish(
            store,
            &new_plan,
            owner_result(&new_plan, "completed", json!(lifecycle_receipt)),
            &owner,
        )
        .unwrap();
        let Start::Done(replayed) =
            start(store, &assistant.id, intent.action_id(), &new_request).unwrap()
        else {
            panic!("expected exact completed owner settlement receipt");
        };
        assert_eq!(outcome, replayed);
        assert_eq!(outcome["receipt"]["result"]["settledBy"]["kind"], "owner");
        assert_eq!(runtime.0, 1);
        super::super::self_rollback::preflight(config).unwrap();
    }

    #[test]
    fn owner_replaces_a_partially_written_name_and_cannot_replay_the_old_plan() {
        if !in_private_test(concat!(
            module_path!(),
            "::owner_replaces_a_partially_written_name_and_cannot_replay_the_old_plan"
        )) {
            return;
        }
        let fixture = Fixture::new();
        let store = &fixture.store;
        let assistant = &fixture.assistant;
        let intent = seed_accepted(
            store,
            assistant,
            "rename-from-owner-message",
            json!({"kind":"rename","name":"Assistant choice"}),
        );
        let previous = naming::Names {
            session_name: "Owner settlement fixture".into(),
            project_display_name: "Owner settlement fixture".into(),
        };
        let proposed = naming::Names {
            session_name: "Assistant choice".into(),
            project_display_name: "Assistant choice".into(),
        };
        let journal = naming::RenameIntent::plan(
            assistant,
            "Assistant choice",
            intent.effect_action_id(),
            previous,
            proposed,
        )
        .unwrap()
        .unwrap();
        let staged = store
            .configure_named(
                fixture.id.as_str(),
                &assistant.id,
                intent.effect_action_id(),
                assistant.revision,
                &Update::Name {
                    name: "Assistant choice".into(),
                },
                Some(&journal),
                |_| Ok(()),
            )
            .unwrap();
        let partial = fixture
            .provider
            .rename_personal_assistant_self_session(store, &intent)
            .unwrap()
            .expect("the original action writes only the formal session name");
        assert!(partial.event.actor.starts_with("personal-assistant:"));
        let (project, _) = naming_host::project(&fixture.project, fixture.id.as_str()).unwrap();
        assert_eq!(project.display_name, "Owner settlement fixture");
        assert_eq!(
            naming::pending(&store.connection().unwrap(), &assistant.id).unwrap(),
            Some(journal)
        );
        assert!(super::super::self_rollback::preflight(&fixture.config).is_err());

        let session = bound_record(&intent).unwrap();
        assert_eq!(
            session.formal_agent_name.as_deref(),
            Some("Assistant choice")
        );
        let original = review(&staged, &session);
        let Start::Run(old_plan) =
            start(store, &assistant.id, intent.action_id(), &original).unwrap()
        else {
            panic!("expected an owner plan for the existing name");
        };
        let old_owner_journal = naming::RenameIntent::plan(
            &staged,
            "Assistant choice",
            &old_plan.step,
            naming::Names {
                session_name: "Assistant choice".into(),
                project_display_name: "Owner settlement fixture".into(),
            },
            naming::Names {
                session_name: "Assistant choice".into(),
                project_display_name: "Assistant choice".into(),
            },
        )
        .unwrap()
        .unwrap();
        let owner_staged = store
            .prepare_configuration(
                "owner",
                &assistant.id,
                &old_plan.step,
                staged.revision,
                &Update::Name {
                    name: "Assistant choice".into(),
                },
                Some(&old_owner_journal),
                |_| Ok(()),
                |tx| {
                    let pending = naming::pending(tx, &assistant.id)?.unwrap();
                    require(
                        naming::finish_pending(tx, &pending)?,
                        "assistant_rename_stale",
                    )
                },
            )
            .unwrap();
        let replacement = SettlementRequest {
            choice: Choice::Rename {
                name: "Owner replacement".into(),
            },
            ..review(&owner_staged, &session)
        };
        let principal = HumanManagementPrincipal::authenticated();
        let context = crate::management::v2::server::personal_assistant_fixture_context();
        assert!(matches!(
            start(store, &assistant.id, intent.action_id(), &replacement).unwrap(),
            Start::Run(_)
        ));
        assert_eq!(
            naming_host::reconcile_locked(store, &assistant.id, &principal, &context)
                .unwrap_err()
                .to_string(),
            "owner_settlement_stale"
        );
        assert_eq!(
            naming_host::project(&fixture.project, fixture.id.as_str())
                .unwrap()
                .0
                .display_name,
            "Owner settlement fixture"
        );
        let mut runtime = OfflineRuntime::default();
        let resolved = settle(
            store,
            &principal,
            &assistant.id,
            intent.action_id(),
            &replacement,
            &context,
            &mut runtime,
        )
        .unwrap();
        assert_eq!(resolved["receipt"]["result"]["settledBy"]["kind"], "owner");
        assert_eq!(
            store.get(&assistant.id).unwrap().config.name,
            "Owner replacement"
        );
        let history = crate::session::store::formal_name_history_at(
            &fixture.path,
            fixture.id.as_str(),
            None,
            10,
        )
        .unwrap();
        assert_eq!(history.events.len(), 2);
        assert_eq!(history.events[0].old_name, "Assistant choice");
        assert_eq!(history.events[0].new_name, "Owner replacement");
        assert_eq!(history.events[0].actor, "human-management");
        assert_eq!(history.events[1], partial.event);
        let (project, _) = naming_host::project(&fixture.project, fixture.id.as_str()).unwrap();
        assert_eq!(project.display_name, "Owner replacement");
        assert!(
            fixture
                .provider
                .store()
                .snapshot()
                .unwrap()
                .project_presentations[&fixture.project]
                .updated_by_human_management
        );
        assert!(naming::pending(&store.connection().unwrap(), &assistant.id)
            .unwrap()
            .is_none());

        assert!(settle_name(store, &principal, &context, &old_plan, "Assistant choice").is_err());
        assert!(fixture
            .provider
            .rename_personal_assistant_self_project(store, &intent)
            .is_err());
        assert_eq!(
            settle(
                store,
                &principal,
                &assistant.id,
                intent.action_id(),
                &replacement,
                &context,
                &mut runtime,
            )
            .unwrap(),
            resolved
        );
        assert_eq!(
            bound_record(&intent).unwrap().formal_agent_name.as_deref(),
            Some("Owner replacement")
        );
        assert_eq!(runtime.0, 0);
        super::super::self_rollback::preflight(&fixture.config).unwrap();
    }

    #[test]
    fn owner_runtime_completion_preserves_later_settings_and_rejects_superseded_cancel() {
        if !in_private_test(concat!(
            module_path!(),
            "::owner_runtime_completion_preserves_later_settings_and_rejects_superseded_cancel"
        )) {
            return;
        }
        use runtime_policy::{AgentRuntime, PermissionMode, RuntimeTransition};
        let fixture = Fixture::new();
        let store = &fixture.store;
        let assistant = &fixture.assistant;
        let attempted_policy = AgentRuntime::new(PermissionMode::Auto);
        let intent = seed_accepted(
            store,
            assistant,
            "runtime-from-owner-message",
            json!({
                "kind":"runtime","policy":attempted_policy,"expectedSessionRevision":fixture.record.durable_revision(),
            }),
        );

        let mut staged = assistant.clone();
        staged.revision += 1;
        staged.runtime_policy = Some(attempted_policy.clone());
        staged.runtime_transition = Some(RuntimeTransition {
            action: intent.effect_action_id().into(),
            from_legacy: true,
        });
        let mut db = store.connection().unwrap();
        let tx = db.transaction().unwrap();
        Store::save(&tx, &staged).unwrap();
        tx.commit().unwrap();
        let first_review = SettlementRequest {
            choice: Choice::Cancel,
            ..review(&staged, &fixture.record)
        };
        let Start::Run(cancel) =
            start(store, &assistant.id, intent.action_id(), &first_review).unwrap()
        else {
            panic!("expected an owner cancellation plan");
        };
        let Start::Run(second_plan) = start(
            store,
            &assistant.id,
            intent.action_id(),
            &review(&staged, &fixture.record),
        )
        .unwrap() else {
            panic!("expected a replacement owner plan");
        };
        assert_ne!(cancel.step, second_plan.step);
        let owner = HumanManagementPrincipal::authenticated();
        let stale = super::super::self_runtime_settlement::cancel_as_owner(
            store,
            &intent,
            &owner,
            first_review.expected_assistant_revision,
            first_review.expected_session_revision,
            first_review.expected_runtime_generation,
            cancel.native_thread.as_deref(),
        )
        .unwrap_err();
        assert_eq!(stale.to_string(), "owner_settlement_stale");
        assert_eq!(store.get(&assistant.id).unwrap(), staged);

        // Persist the original session effect, then move current settings ahead.
        // The settlement reads that exact receipt; it cannot apply the old policy.
        let physical = json!({"cutexSessionId":fixture.id.as_str(),"permissionMode":"auto",
            "revision":fixture.record.durable_revision()+1});
        with_locked_session_rows(&fixture.path, |rows| {
            let initial = rows.session_mut(fixture.id.as_str()).unwrap();
            initial.sandbox_mode = Some("workspace-write".into());
            assert_eq!(
                initial.bump_durable_revision()?,
                physical["revision"].as_u64().unwrap()
            );
            rows.insert_receipt::<PaSelfEffectReceipts>(
                intent.effect_action_id(),
                serde_json::from_value(json!({"intent":intent,"result":physical}))?,
            );
            rows.commit()?;
            Ok(())
        })
        .unwrap();
        update_session_row(&fixture.path, fixture.id.as_str(), |row| {
            row.codex_session_id = Some("later-owner-thread".into());
            row.runtime_generation = 9;
            row.sandbox_mode = Some("danger-full-access".into());
            row.bump_durable_revision()?;
            Ok(())
        })
        .unwrap();
        let current_session = bound_record(&intent).unwrap();
        let mut later = staged.clone();
        later.revision += 1;
        later.runtime_transition = None;
        later.runtime_policy = Some(AgentRuntime::new(PermissionMode::FullAccess));
        later.config.name = "Later owner metadata".into();
        let tx = db.transaction().unwrap();
        Store::save(&tx, &later).unwrap();
        tx.commit().unwrap();

        let newest = review(&later, &current_session);
        let Start::Run(completion) =
            start(store, &assistant.id, intent.action_id(), &newest).unwrap()
        else {
            panic!("expected a fresh owner review");
        };
        let before = owner_status_in(&db, &assistant.id, fixture.id.as_str(), intent.action_id())
            .unwrap()
            .unwrap();
        assert_eq!(before["state"], "inProgress");
        assert_eq!(before["ownerReview"]["expectedRuntimeGeneration"], 9);
        let result = settle_runtime(store, &completion, &attempted_policy, &owner).unwrap();
        assert_eq!(
            result["receipt"]["result"]["result"]["committedSessionEffect"],
            physical
        );
        assert_eq!(store.get(&assistant.id).unwrap(), later);
        assert_eq!(*bound_record(&intent).unwrap(), *current_session);
        let projected =
            owner_status_in(&db, &assistant.id, fixture.id.as_str(), intent.action_id())
                .unwrap()
                .unwrap();
        assert_eq!(projected["state"], "completed");
        assert_eq!(projected["settledBy"], "owner");
        let Start::Done(replayed) =
            start(store, &assistant.id, intent.action_id(), &newest).unwrap()
        else {
            panic!("expected exact terminal owner replay");
        };
        assert_eq!(replayed, result);
        super::super::self_rollback::preflight(&fixture.config).unwrap();
    }
}

//! Typed changes to the authenticated Personal Assistant's own settings.

use anyhow::Result;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeSet;

use super::owner_instruction::{OwnerInstruction, SourceRef};
use super::project_admin::VerifiedCaller;
use super::{
    bounded, calendar, fault, lifecycle, phase1, project_scope, require,
    runtime_policy::{AgentRuntime, PermissionMode},
    Assistant, Grants, ProjectRef, Seat, Store, Tier,
};
use crate::role_revision::MAX_JSON_SAFE_INTEGER;
use crate::session::model::{CutexSessionAvatar, CutexSessionAvatarMode};

pub const FEATURE: &str = "personal-assistants-self-actions-v1";
const MAX_PENDING_PAGE: usize = 100;
const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS pa_self_actions (
    actor TEXT NOT NULL, action TEXT NOT NULL, digest TEXT NOT NULL,
    state TEXT NOT NULL, body TEXT NOT NULL,
    PRIMARY KEY (actor, action)
);
CREATE INDEX IF NOT EXISTS pa_self_actions_state ON pa_self_actions(state);
CREATE INDEX IF NOT EXISTS pa_self_actions_actor ON pa_self_actions(actor);
CREATE INDEX IF NOT EXISTS pa_self_actions_effect ON pa_self_actions(actor,json_extract(body,'$.intent.effectActionId')) WHERE state='accepted';";

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SelfActionRequest {
    pub action_id: String,
    pub expected_assistant_revision: u64,
    pub source: SourceRef,
    pub operation: Operation,
}

#[derive(Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum Operation {
    MemoryWrite {
        key: String,
        expected_revision: u64,
        content: String,
    },
    MemoryDelete {
        key: String,
        expected_revision: u64,
    },
    WriteMemo {
        key: String,
        title: String,
        detail: Option<String>,
    },
    Rename {
        name: String,
    },
    Avatar {
        expected_session_revision: u64,
        avatar: Option<CutexSessionAvatar>,
        mode: Option<CutexSessionAvatarMode>,
    },
    ScopeSelection {
        expected_revision: u64,
        rules: Vec<project_scope::Rule>,
        include: BTreeSet<ProjectRef>,
        exclude: BTreeSet<ProjectRef>,
    },
    ScopeRoles {
        expected_revision: u64,
        rules: Vec<phase1::Rule>,
    },
    ProjectRules {
        expected_revision: u64,
        expected_directory_revision: u64,
        expected_catalog_revision: String,
        rules: Vec<super::project_rules::Rule>,
    },
    SharedFolders {
        expected_revision: u64,
        folders: Vec<project_scope::Folder>,
    },
    Grants {
        grants: Grants,
    },
    Runtime {
        policy: AgentRuntime,
        expected_session_revision: u64,
    },
    Profile {
        expected_session_revision: u64,
        profile: String,
    },
    MemoryInjection {
        expected_session_revision: u64,
        enabled: bool,
    },
    Enabled {
        enabled: bool,
    },
    Default {
        expected_settings_revision: u64,
        #[serde(deserialize_with = "super::owner_settings::explicit_default")]
        default_assistant: Option<super::owner_settings::AssistantRef>,
    },
    Archive,
    Restore,
    CancelRequest {
        request_id: String,
        expected_revision: u64,
    },
    ConfirmRequest {
        request_id: String,
        expected_revision: u64,
        director: Seat,
    },
    Calendar {
        expected_revision: u64,
        snapshot: Option<calendar::Snapshot>,
    },
    ReviewCredentials {
        provider: String,
    },
}

// The protocol can carry calendar content. Avoid logging the operation with Debug.
impl std::fmt::Debug for Operation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SelfActionOperation")
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecordedSource {
    origin: String,
    session_id: String,
    input_id: String,
    turn_id: Option<String>,
    timeline_item_id: Option<String>,
    runtime_generation: Option<u64>,
}

impl RecordedSource {
    pub(super) fn is_owner_instruction(&self) -> bool {
        self.origin == "ownerInstruction"
    }
    pub fn session_id(&self) -> &str {
        &self.session_id
    }
    pub fn input_id(&self) -> &str {
        &self.input_id
    }
    pub fn turn_id(&self) -> Option<&str> {
        self.turn_id.as_deref()
    }
    pub fn timeline_item_id(&self) -> Option<&str> {
        self.timeline_item_id.as_deref()
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActionTarget {
    assistant_id: String,
    session_id: String,
    instance_id: String,
    actor_session: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    native_thread_id: Option<String>,
}

impl ActionTarget {
    pub fn native_thread_id(&self) -> Option<&str> {
        self.native_thread_id.as_deref()
    }
    pub fn assistant_id(&self) -> &str {
        &self.assistant_id
    }
    pub fn session_id(&self) -> &str {
        &self.session_id
    }
    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }
    pub fn actor_session(&self) -> &str {
        &self.actor_session
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Receipt {
    pub target: ActionTarget,
    pub action_id: String,
    pub digest: String,
    pub source: RecordedSource,
    pub result: Value,
}

/// This persisted data identifies work; authority comes from a fresh lookup
/// of the same intent and the scoped business adapter, never from its JSON.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EffectIntent {
    target: ActionTarget,
    action_id: String,
    effect_action_id: String,
    digest: String,
    expected_assistant_revision: u64,
    source: RecordedSource,
    operation: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    request_confirmation: Option<super::request_notice::ConfirmedBy>,
}

impl EffectIntent {
    pub fn target(&self) -> &ActionTarget {
        &self.target
    }
    pub fn action_id(&self) -> &str {
        &self.action_id
    }
    pub fn effect_action_id(&self) -> &str {
        &self.effect_action_id
    }
    pub fn digest(&self) -> &str {
        &self.digest
    }
    pub fn expected_assistant_revision(&self) -> u64 {
        self.expected_assistant_revision
    }
    pub fn operation(&self) -> Result<Operation> {
        Ok(serde_json::from_value(self.operation.clone())?)
    }
    pub fn source(&self) -> &RecordedSource {
        &self.source
    }
    pub(super) fn request_confirmation(&self) -> Option<super::request_notice::ConfirmedBy> {
        self.request_confirmation
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OwnerProof {
    Confirmation,
    NativeOwnerProof,
    OwnerManagement,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Proposal {
    pub intent: EffectIntent,
    pub before: Value,
    pub required_proof: OwnerProof,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "camelCase")]
pub enum SelfActionOutcome {
    Applied { receipt: Receipt },
    NeedsOwner { proposal: Proposal },
    Accepted { intent: EffectIntent },
}

impl SelfActionOutcome {
    fn state(&self) -> &'static str {
        match self {
            Self::Applied { .. } => "applied",
            Self::NeedsOwner { .. } => "needsOwner",
            Self::Accepted { .. } => "accepted",
        }
    }

    fn target(&self) -> &ActionTarget {
        match self {
            Self::Applied { receipt } => &receipt.target,
            Self::NeedsOwner { proposal } => proposal.intent.target(),
            Self::Accepted { intent } => intent.target(),
        }
    }
}

/// The transaction and this context come from the same authenticated call.
/// Local adapters reuse domain functions that accept the existing transaction.
pub struct LocalAction<'a> {
    intent: &'a EffectIntent,
    operation: &'a Operation,
}

impl LocalAction<'_> {
    pub fn assistant_id(&self) -> &str {
        self.intent.target.assistant_id()
    }
    pub fn actor_session(&self) -> &str {
        self.intent.target.actor_session()
    }
    pub fn action_id(&self) -> &str {
        self.intent.effect_action_id()
    }
    pub fn operation(&self) -> &Operation {
        self.operation
    }
    pub fn source(&self) -> &RecordedSource {
        self.intent.source()
    }
}

impl SelfActionRequest {
    fn digest(&self) -> Result<String> {
        Ok(crate::approvals::request_digest(&serde_json::to_value(
            self,
        )?))
    }

    pub fn validate(&self) -> Result<()> {
        bounded(&self.action_id, 160)?;
        bounded(&self.source.input_id, 256)?;
        require(
            !self.action_id.chars().any(char::is_control),
            "invalid_action_id",
        )?;
        if let Some(turn) = &self.source.turn_id {
            bounded(turn, 256)?;
        }
        let revision = match &self.operation {
            Operation::MemoryWrite {
                key,
                expected_revision,
                content,
            } => {
                bounded(key, 160)?;
                bounded(content, 8192)?;
                *expected_revision
            }
            Operation::MemoryDelete {
                key,
                expected_revision,
            } => {
                bounded(key, 160)?;
                *expected_revision
            }
            Operation::WriteMemo { key, title, detail } => {
                bounded(key, 80)?;
                bounded(title, 256)?;
                if let Some(detail) = detail {
                    bounded(detail, 4096)?;
                }
                0
            }
            Operation::Rename { name } => {
                bounded(name, 320)?;
                require(name.chars().count() <= 80, "invalid_name")?;
                crate::agent_names::validate_new_name(name.trim())
                    .map_err(|_| fault("invalid_name"))?;
                0
            }
            Operation::Avatar {
                expected_session_revision,
                avatar,
                mode,
            } => {
                if let Some(avatar) = avatar {
                    crate::session::model::validate_session_avatar(avatar)
                        .map_err(|_| fault("invalid_arguments"))?;
                }
                require(
                    !(avatar.is_some() && matches!(mode, Some(CutexSessionAvatarMode::Inherit))),
                    "invalid_arguments",
                )?;
                *expected_session_revision
            }
            Operation::ScopeSelection {
                expected_revision,
                rules,
                include,
                exclude,
            } => {
                require(
                    rules.len() <= 256 && include.len() <= 256 && exclude.len() <= 256,
                    "scope_too_large",
                )?;
                for reference in include.iter().chain(exclude) {
                    reference.local_project()?;
                    crate::agent_management::ProjectId::new(&reference.project_id)?;
                }
                *expected_revision
            }
            Operation::ScopeRoles {
                expected_revision,
                rules,
            } => {
                require(rules.len() <= 128, "scope_too_large")?;
                *expected_revision
            }
            Operation::ProjectRules { expected_revision, expected_catalog_revision, rules, .. } => {
                require(rules.len() <= super::project_rules::MAX_RULES, "scope_too_large")?;
                bounded(expected_catalog_revision, 128)?;
                *expected_revision
            }
            Operation::SharedFolders {
                expected_revision,
                folders,
            } => {
                require(
                    folders.len() <= 256
                        && folders.iter().map(|f| f.members.len()).sum::<usize>() <= 16384,
                    "scope_too_large",
                )?;
                *expected_revision
            }
            Operation::Profile {
                expected_session_revision,
                profile,
            } => {
                bounded(profile, 256)?;
                crate::management::v2::feature_profiles::require_agent_id(profile)?;
                *expected_session_revision
            }
            Operation::MemoryInjection {
                expected_session_revision,
                ..
            } => *expected_session_revision,
            Operation::Default {
                expected_settings_revision,
                ..
            } => *expected_settings_revision,
            Operation::Runtime {
                policy,
                expected_session_revision,
            } => {
                policy.validate()?;
                *expected_session_revision
            }
            Operation::CancelRequest {
                request_id,
                expected_revision,
            }
            | Operation::ConfirmRequest {
                request_id,
                expected_revision,
                ..
            } => {
                bounded(request_id, 160)?;
                *expected_revision
            }
            Operation::Calendar {
                expected_revision,
                snapshot,
            } => {
                if let Some(snapshot) = snapshot {
                    snapshot.validate()?;
                }
                *expected_revision
            }
            Operation::ReviewCredentials { provider } => {
                bounded(provider, 100)?;
                0
            }
            Operation::Grants { .. }
            | Operation::Enabled { .. }
            | Operation::Archive
            | Operation::Restore => 0,
        };
        require(
            revision <= MAX_JSON_SAFE_INTEGER
                && self.expected_assistant_revision <= MAX_JSON_SAFE_INTEGER,
            "invalid_arguments",
        )
    }
}

fn verified_source(
    caller: &VerifiedCaller,
    request: &SelfActionRequest,
    source: &OwnerInstruction,
) -> Result<RecordedSource> {
    let record = RecordedSource {
        origin: "ownerInstruction".into(),
        session_id: source.session_id().into(),
        input_id: source.input_id().into(),
        turn_id: source.turn_id().map(str::to_owned),
        timeline_item_id: source.timeline_item_id().map(str::to_owned),
        runtime_generation: source.runtime_generation(),
    };
    require_matching_source(caller.session_id().as_str(), &request.source, &record)?;
    Ok(record)
}

fn require_matching_source(
    actor: &str,
    request: &SourceRef,
    source: &RecordedSource,
) -> Result<()> {
    // The source preserves the historical ingress generation for audit. The
    // verified caller establishes live runtime identity independently.
    require(
        source.session_id() == actor
            && source.input_id() == request.input_id.as_str()
            && request
                .turn_id
                .as_deref()
                .is_none_or(|turn| source.turn_id() == Some(turn)),
        "owner_source_unverified",
    )
}

fn schema_exists(db: &Connection) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='pa_self_actions')",
        [],
        |r| r.get(0),
    )?)
}

pub(super) fn read(
    db: &Connection,
    actor: &str,
    action: &str,
) -> Result<Option<(String, SelfActionOutcome)>> {
    if !schema_exists(db)? {
        return Ok(None);
    }
    let row: Option<(String, String)> = db
        .query_row(
            "SELECT digest,body FROM pa_self_actions WHERE actor=?1 AND action=?2",
            params![actor, action],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    row.map(|(digest, body)| Ok((digest, serde_json::from_str(&body)?)))
        .transpose()
}

pub(super) fn prior(
    db: &Connection,
    actor: &str,
    action: &str,
    digest: &str,
) -> Result<Option<SelfActionOutcome>> {
    let Some((stored, receipt)) = read(db, actor, action)? else {
        return Ok(None);
    };
    require(stored == digest, "action_conflict")?;
    Ok(Some(receipt))
}

/// Call before resolving the owner input, so pruning a historical source
/// does not invalidate a completed exact replay.
pub fn lookup_terminal(
    store: &Store,
    caller: &VerifiedCaller,
    request: &SelfActionRequest,
) -> Result<Option<SelfActionOutcome>> {
    caller.revalidate()?;
    let db = store.connection()?;
    let row = Store::by_session(&db, caller.session_id().as_str())?;
    require(
        row.session_id.as_deref() == Some(caller.session_id().as_str()),
        "assistant_required",
    )?;
    Ok(prior(&db, caller.session_id().as_str(), &request.action_id, &request.digest()?)?
        .filter(|outcome| matches!(outcome, SelfActionOutcome::Applied { receipt } if receipt.target.assistant_id == row.id)))
}

pub(crate) fn lookup_existing(
    store: &Store,
    caller: &VerifiedCaller,
    request: &SelfActionRequest,
) -> Result<Option<SelfActionOutcome>> {
    caller.revalidate()?;
    let db = store.connection()?;
    let row = Store::by_session(&db, caller.session_id().as_str())?;
    let outcome = prior(
        &db,
        caller.session_id().as_str(),
        &request.action_id,
        &request.digest()?,
    )?;
    if let Some(outcome) = &outcome {
        require(
            outcome.target().assistant_id() == row.id,
            "assistant_required",
        )?;
    }
    Ok(outcome)
}

/// A status read never authorizes an effect or resumes accepted work.
pub fn status(store: &Store, caller: &VerifiedCaller, action: &str) -> Result<Value> {
    bounded(action, 160)?;
    caller.revalidate()?;
    let db = store.connection()?;
    let row = Store::by_session(&db, caller.session_id().as_str())?;
    match read(&db, caller.session_id().as_str(), action)? {
        Some((_, outcome)) => {
            require(
                outcome.target().assistant_id() == row.id,
                "assistant_required",
            )?;
            view_in(&db, &outcome)
        }
        None => Ok(json!({"state":"notFound","actionId":action})),
    }
}

fn action_of(outcome: &SelfActionOutcome) -> &str {
    match outcome {
        SelfActionOutcome::Applied { receipt } => &receipt.action_id,
        SelfActionOutcome::Accepted { intent } => intent.action_id(),
        SelfActionOutcome::NeedsOwner { proposal } => proposal.intent.action_id(),
    }
}
fn projected(mut value: Value) -> Value {
    if value["state"] == "applied" && value["receipt"]["result"]["outcome"] == "superseded" {
        value["state"] = json!("superseded");
        value["ownerActionRequired"] = json!(false);
    }
    if value["state"] == "accepted" && !value["lastError"].is_null() {
        value["state"] = json!("unresolved");
        value["ownerActionRequired"] = value["lastError"]["ownerActionRequired"].clone();
    }
    value
}
fn projected_in(db: &Connection, outcome: &SelfActionOutcome, value: Value) -> Result<Value> {
    let mut value = projected(value);
    let target = outcome.target();
    if let Some(status) = super::self_settlement::owner_status_in(
        db,
        target.assistant_id(),
        target.actor_session(),
        action_of(outcome),
    )? {
        if status["state"] == "inProgress" {
            value["ownerActionRequired"] = json!(true);
        }
        value["ownerSettlement"] = status;
    }
    Ok(value)
}
fn view_in(db: &Connection, outcome: &SelfActionOutcome) -> Result<Value> {
    let raw: Option<String> = db
        .query_row(
            "SELECT body FROM pa_self_actions WHERE actor=?1 AND action=?2",
            params![outcome.target().actor_session(), action_of(outcome)],
            |r| r.get(0),
        )
        .optional()?;
    projected_in(
        db,
        outcome,
        raw.map(|raw| serde_json::from_str(&raw))
            .transpose()?
            .unwrap_or_else(|| json!(outcome)),
    )
}
pub(crate) fn view_outcome(store: &Store, outcome: &SelfActionOutcome) -> Result<Value> {
    view_in(&store.connection()?, outcome)
}

/// Save uncertainty without converting a partially completed effect to failure.
pub(crate) fn record_effect_error(
    store: &Store,
    intent: &EffectIntent,
    error: &anyhow::Error,
) -> Result<bool> {
    let (status, code) = super::error_status(error);
    let mut db = store.connection()?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if !matches!(prior(&tx,intent.target.actor_session(),intent.action_id(),intent.digest())?,Some(SelfActionOutcome::Accepted{intent:stored}) if stored==*intent)
    {
        return Ok(false);
    }
    let raw: String = tx.query_row(
        "SELECT body FROM pa_self_actions WHERE actor=?1 AND action=?2",
        params![intent.target.actor_session(), intent.action_id()],
        |r| r.get(0),
    )?;
    let mut body: Value = serde_json::from_str(&raw)?;
    let same = body["lastError"]["code"] == code;
    if same {
        return Ok(false);
    }
    body["lastError"] = json!({"code":code,"message":super::error_message(code),"retryable":status>=500,"ownerActionRequired":status<500,"outcomeUnknown":true,"observedAt":crate::management::instance::now_utc()});
    tx.execute(
        "UPDATE pa_self_actions SET body=?1 WHERE actor=?2 AND action=?3",
        params![
            serde_json::to_string(&body)?,
            intent.target.actor_session(),
            intent.action_id()
        ],
    )?;
    tx.commit()?;
    if !same {
        publish(store, intent.target.assistant_id());
    }
    Ok(!same)
}

/// Owner reads remain available after an effect takes its PA offline.
pub(crate) fn owner_page(
    store: &Store,
    assistant: &str,
    before: i64,
    limit: usize,
) -> Result<Value> {
    require((1..=100).contains(&limit) && before > 0, "invalid_cursor")?;
    let db = store.connection()?;
    let row = Store::read(&db, assistant)?;
    if !schema_exists(&db)? {
        return Ok(json!({"items":[],"nextCursor":null}));
    }
    let mut query=db.prepare("SELECT rowid,body FROM pa_self_actions WHERE actor=?1 AND rowid<?2 ORDER BY rowid DESC LIMIT ?3")?;
    let rows = query.query_map(params![row.session_id, before, (limit + 1) as i64], |r| {
        Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
    })?;
    let mut items = Vec::new();
    let mut bytes = 0;
    let mut last = None;
    let mut more = false;
    for record in rows {
        let (seq, body) = record?;
        if items.len() == limit {
            more = true;
            break;
        }
        let outcome: SelfActionOutcome = serde_json::from_str(&body)?;
        require(
            outcome.target().assistant_id() == row.id,
            "binding_conflict",
        )?;
        let item = projected_in(&db, &outcome, serde_json::from_str(&body)?)?;
        let item_bytes = serde_json::to_vec(&item)?.len();
        if !items.is_empty() && bytes + item_bytes > 256 * 1024 {
            more = true;
            break;
        }
        bytes += item_bytes;
        last = Some(seq);
        items.push(item);
    }
    Ok(json!({"items":items,"nextCursor":if more{last}else{None}}))
}

fn intent_for(
    row: &Assistant,
    actor: &str,
    request: &SelfActionRequest,
    source: RecordedSource,
    digest: String,
) -> Result<EffectIntent> {
    let effect_digest = crate::approvals::request_digest(&json!([actor, request.action_id]));
    Ok(EffectIntent {
        target: ActionTarget {
            assistant_id: row.id.clone(),
            session_id: actor.into(),
            instance_id: row.config.home_instance_id.clone(),
            actor_session: actor.into(),
            native_thread_id: None,
        },
        action_id: request.action_id.clone(),
        effect_action_id: format!("pa-self-{effect_digest}"),
        digest,
        expected_assistant_revision: request.expected_assistant_revision,
        source,
        operation: serde_json::to_value(&request.operation)?,
        request_confirmation: matches!(request.operation, Operation::ConfirmRequest { .. })
            .then_some(super::request_notice::ConfirmedBy::OwnerMessage),
    })
}

fn receipt(intent: &EffectIntent, result: Value) -> SelfActionOutcome {
    SelfActionOutcome::Applied {
        receipt: Receipt {
            target: intent.target.clone(),
            action_id: intent.action_id.clone(),
            digest: intent.digest.clone(),
            source: intent.source.clone(),
            result,
        },
    }
}

const OPEN_PROJECT_RULES_ACTIONS: &str =
    "actor=?1 AND (
        (state='accepted' AND json_extract(body,'$.intent.target.assistantId')=?2
                          AND json_extract(body,'$.intent.operation.kind')='projectRules')
     OR (state='needsOwner' AND json_extract(body,'$.proposal.intent.target.assistantId')=?2
                            AND json_extract(body,'$.proposal.intent.operation.kind')='projectRules')
    )";

pub(super) fn count_open_project_rules_in(conn: &Connection, assistant: &Assistant) -> Result<i64> {
    let Some(actor) = assistant.session_id.as_deref() else {
        return Ok(0);
    };
    if !conn.table_exists(None, "pa_self_actions")? {
        return Ok(0);
    }
    Ok(conn.query_row(
        &format!("SELECT count(*) FROM pa_self_actions WHERE {OPEN_PROJECT_RULES_ACTIONS}"),
        params![actor, assistant.id],
        |row| row.get(0),
    )?)
}

/// Settle old proposals in the same transaction that removes their ruleset.
/// Applying an accepted project-rules intent and recording its receipt are atomic.
pub(super) fn retire_project_rules_in(tx: &Transaction<'_>, assistant: &Assistant) -> Result<usize> {
    let Some(actor) = assistant.session_id.as_deref() else {
        return Ok(0);
    };
    if !tx.table_exists(None, "pa_self_actions")? {
        return Ok(0);
    }
    let mut query = tx.prepare(&format!(
        "SELECT action,digest,body FROM pa_self_actions WHERE {OPEN_PROJECT_RULES_ACTIONS} AND action>?3 ORDER BY action LIMIT 64"
    ))?;
    let mut retired = 0;
    let mut after = String::new();
    loop {
        let actions = query.query_map(params![actor, assistant.id, after], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?))
        })?.collect::<rusqlite::Result<Vec<_>>>()?;
        if actions.is_empty() {
            return Ok(retired);
        }
        for (action, digest, body) in actions {
            let intent = match serde_json::from_str::<SelfActionOutcome>(&body)? {
                SelfActionOutcome::Accepted { intent } => intent,
                SelfActionOutcome::NeedsOwner { proposal } => proposal.intent,
                SelfActionOutcome::Applied { .. } => return Err(fault("action_conflict")),
            };
            require(
                intent.target.actor_session() == actor && intent.action_id() == action
                    && intent.digest() == digest,
                "action_conflict",
            )?;
            let terminal = receipt(&intent, json!({"outcome":"superseded","reason":"project_rules_rolled_back"}));
            tx.execute(
                "UPDATE pa_self_actions SET state='applied',body=?1 WHERE actor=?2 AND action=?3",
                params![serde_json::to_string(&terminal)?, actor, action],
            )?;
            retired += 1;
            after = action;
        }
    }
}

/// Serialize direct changes with the live PA binding, grant, and receipt.
/// The callback must perform bounded PA database work in the given transaction.
pub fn execute(
    store: &Store,
    caller: &VerifiedCaller,
    request: &SelfActionRequest,
    source: &OwnerInstruction,
    apply_local: impl FnOnce(&Transaction<'_>, &LocalAction<'_>) -> Result<Value>,
) -> Result<SelfActionOutcome> {
    caller.revalidate()?;
    request.validate()?;
    let source_proof = source;
    let source = verified_source(caller, request, source)?;
    let actor = caller.session_id().as_str();
    let digest = request.digest()?;
    let outer_action = format!(
        "record-{}",
        crate::approvals::request_digest(&json!([actor, request.action_id]))
    );
    let db = store.connection()?;
    let bound = Store::by_session(&db, actor)?;
    require(
        bound.session_id.as_deref() == Some(actor),
        "assistant_required",
    )?;
    if let Some(existing) = prior(&db, actor, &request.action_id, &digest)? {
        require(
            existing.target().assistant_id() == bound.id,
            "assistant_required",
        )?;
        return Ok(existing);
    }
    drop(db);
    let recorded = std::cell::Cell::new(false);
    store.guarded_action(
        actor, &outer_action, "selfAction", request,
        |tx| {
            caller.revalidate()?;
            let row = Store::by_session(tx, actor)?;
            require(row.session_id.as_deref() == Some(actor), "assistant_required")
        },
        |tx| {
            let mut row = Store::by_session(tx, actor)?;
            require(row.revision == request.expected_assistant_revision, "revision_conflict")?;
            if !matches!(request.operation, Operation::Restore | Operation::Enabled { enabled: true }) {
                row.require_active()?;
                lifecycle::ensure_configurable(tx, &row.id)?;
                require(row.runtime_transition.is_none(), "assistant_runtime_migration_pending")?;
            }
            let mut intent = intent_for(&row, actor, request, source, digest.clone())?;
            intent.target.native_thread_id=Some(caller.thread().into());
            let plan = plan(tx, &row, &request.operation)?;
            if let Operation::ConfirmRequest { request_id, expected_revision, .. } = &request.operation {
                super::request_confirmation::admit(tx, caller, source_proof,
                    request_id, *expected_revision, &request.action_id, request.source.turn_id.as_deref())?;
            }
            let outcome = match plan {
                Plan::Owner(before, required_proof) => SelfActionOutcome::NeedsOwner {
                    proposal: Proposal { intent: intent.clone(), before, required_proof },
                },
                Plan::Effect => SelfActionOutcome::Accepted { intent: intent.clone() },
                Plan::Local => receipt(&intent, apply_local(tx, &LocalAction { intent: &intent, operation: &request.operation })?),
                Plan::Row => {
                    let original = row.clone();
                    match &request.operation {
                        Operation::Grants { grants } => row.grants = grants.clone(),
                        Operation::Runtime { policy,.. } => row.runtime_policy = Some(policy.clone()),
                        _ => unreachable!("only direct pure row changes"),
                    }
                    row.revision = row.revision.checked_add(1)
                        .filter(|value| *value <= MAX_JSON_SAFE_INTEGER).ok_or_else(|| fault("revision_conflict"))?;
                    row.track_scope_change(&original);
                    Store::save(tx, &row)?;
                    receipt(&intent, json!({"assistantRevision":row.revision}))
                }
            };
            tx.execute_batch(SCHEMA)?;
            tx.execute(
                "INSERT INTO pa_self_actions(actor,action,digest,state,body) VALUES(?1,?2,?3,?4,?5)",
                params![actor, request.action_id, digest, outcome.state(), serde_json::to_string(&outcome)?],
            )?;
            let details = json!({"actionId":request.action_id,"source":intent.source,"state":outcome.state()});
            recorded.set(true);
            Ok((row.id, outcome, details))
        },
    )?;
    // The audit action's first receipt is immutable; this projection advances
    // to the effect result, even if a concurrent call raced with us.
    let outcome = prior(&store.connection()?, actor, &request.action_id, &digest)?
        .ok_or_else(|| fault("assistant_unavailable"))?;
    if recorded.get() {
        publish(store, outcome.target().assistant_id());
    }
    Ok(outcome)
}

enum Plan {
    Owner(Value, OwnerProof),
    Effect,
    Local,
    Row,
}

fn plan(tx: &Transaction<'_>, row: &Assistant, operation: &Operation) -> Result<Plan> {
    let confirmed = |before| Plan::Owner(before, OwnerProof::Confirmation);
    Ok(match operation {
        Operation::MemoryWrite { .. }
        | Operation::MemoryDelete { .. }
        | Operation::Default { .. }
        | Operation::Calendar { .. } => Plan::Local,
        Operation::Rename { name } => {
            if crate::agent_names::profile_name_key(name) != crate::agent_names::profile_name_key(&row.config.name) {
                super::naming::check_new_name_profile_collision(name)?;
            }
            Plan::Effect
        }
        Operation::WriteMemo { .. }
        | Operation::Avatar { .. }
        | Operation::MemoryInjection { .. }
        | Operation::Archive
        | Operation::Enabled { enabled: false } => Plan::Effect,
        Operation::Enabled { enabled: true } => confirmed(json!({"enabled":row.enabled})),
        Operation::Restore => Plan::Owner(
            json!({"lifecycle": "archived"}),
            OwnerProof::OwnerManagement,
        ),
        Operation::Profile { .. } => confirmed(json!({"profile":row.config.profile})),
        Operation::ReviewCredentials { .. } => {
            Plan::Owner(Value::Null, OwnerProof::OwnerManagement)
        }
        Operation::Grants { grants } => {
            if grants.full_owner && !row.grants.full_owner {
                Plan::Owner(json!(row.grants), OwnerProof::NativeOwnerProof)
            } else if grants_narrow(&row.grants, grants) {
                Plan::Row
            } else {
                confirmed(json!(row.grants))
            }
        }
        Operation::Runtime {
            policy,
            expected_session_revision,
        } => {
            let session = row
                .session_id
                .as_deref()
                .ok_or_else(|| fault("assistant_required"))?;
            let record = crate::session::store::shared_session_row(session)?
                .ok_or_else(|| fault("assistant_required"))?;
            require(
                record.durable_revision() == *expected_session_revision,
                "revision_conflict",
            )?;
            let current = super::runtime_policy::view(row, Some(&record));
            let before = json!({"policy":row.runtime_policy,"sessionRevision":record.durable_revision(),"nativeThreadId":record.app_server_thread_id(),"permissionMode":current["permissionMode"]});
            if let Some(old) = &row.runtime_policy {
                let mode = match current["permissionMode"].as_str() {
                    Some("auto") => Some(PermissionMode::Auto),
                    Some("fullAccess") => Some(PermissionMode::FullAccess),
                    _ => None,
                };
                let mut effective = old.clone();
                if let Some(mode) = mode {
                    effective.initial_permission_mode = mode;
                }
                if mode.is_some() && runtime_narrows(&effective, policy) {
                    if mode == Some(policy.initial_permission_mode) {
                        Plan::Row
                    } else {
                        Plan::Effect
                    }
                } else {
                    confirmed(before)
                }
            } else {
                confirmed(before)
            }
        }
        Operation::ScopeSelection {
            expected_revision,
            rules,
            include,
            exclude,
        } => {
            require(row.project_rules.is_none(), "project_rules_upgrade_required")?;
            require(
                row.project_scope.as_ref().map_or(0, |s| s.revision) == *expected_revision,
                "revision_conflict",
            )?;
            if selection_narrows(row, rules, include, exclude) {
                Plan::Local
            } else {
                confirmed(json!({
                    "selection":row.project_scope, "projectIds":row.config.project_ids,
                }))
            }
        }
        Operation::ScopeRoles {
            expected_revision,
            rules,
        } => {
            require(row.project_rules.is_none(), "project_rules_upgrade_required")?;
            require(
                row.scope_rules.as_ref().map_or(0, |s| s.revision) == *expected_revision,
                "revision_conflict",
            )?;
            if roles_narrow(row, rules) {
                Plan::Local
            } else {
                confirmed(json!(row.scope_rules))
            }
        }
        Operation::ProjectRules { expected_revision, expected_directory_revision, expected_catalog_revision, rules } => {
            let (narrows, before) = super::project_rules::self_plan(tx, row, *expected_revision,
                *expected_directory_revision, expected_catalog_revision, rules)?;
            if narrows { Plan::Local } else { confirmed(before) }
        }
        Operation::SharedFolders {
            expected_revision, ..
        } => {
            let folders = tx
                .query_row(
                    "SELECT body FROM pa_project_scope_state WHERE key='folders'",
                    [],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
                .map(|body| serde_json::from_str::<project_scope::Folders>(&body))
                .transpose()?
                .unwrap_or_default();
            require(folders.revision == *expected_revision, "revision_conflict")?;
            confirmed(json!(folders))
        }
        Operation::CancelRequest {
            request_id,
            expected_revision,
        } => {
            let request=owned_request(tx, row, request_id, *expected_revision)?;
            if super::request_stop::needs_handshake(&request) { Plan::Effect } else { Plan::Local }
        }
        Operation::ConfirmRequest {
            request_id,
            expected_revision,
            ..
        } => {
            let current = owned_request(tx, row, request_id, *expected_revision)?;
            require(
                matches!(
                    current.state,
                    super::RequestState::AwaitingOwner
                        | super::RequestState::Queued
                        | super::RequestState::Accepted
                        | super::RequestState::Clarification
                ),
                "invalid_transition",
            )?;
            // This lane has a verified OwnerInstruction, frozen with this exact
            // request/revision. A role or an approval rule is never that proof.
            row.requestable(&current.project_id)?;
            Plan::Effect
        }
    })
}

fn owned_request(
    tx: &Transaction<'_>,
    row: &Assistant,
    id: &str,
    revision: u64,
) -> Result<super::DirectorRequest> {
    let body: String = tx
        .query_row(
            "SELECT body FROM pa_requests WHERE assistant=?1 AND id=?2",
            params![row.id, id],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(|| fault("request_not_found"))?;
    let request: super::DirectorRequest = serde_json::from_str(&body)?;
    require(
        request.assistant_id == row.id && request.id == id,
        "request_not_found",
    )?;
    require(request.revision == revision, "revision_conflict")?;
    Ok(request)
}

fn grants_narrow(old: &Grants, new: &Grants) -> bool {
    let rank = |tier| match tier {
        Tier::Inbox => 0,
        Tier::Coordinator => 1,
        Tier::ProjectAdmin => 2,
        Tier::Operational => 3,
    };
    rank(new.tier) <= rank(old.tier)
        && new.operations.is_subset(&old.operations)
        && (!new.full_owner || old.full_owner)
}

fn runtime_narrows(old: &AgentRuntime, new: &AgentRuntime) -> bool {
    (new.initial_permission_mode == PermissionMode::Auto
        || new.initial_permission_mode == old.initial_permission_mode)
        && (new.check_in_full_access || !old.check_in_full_access)
        && new
            .authorized_write_projects
            .is_subset(&old.authorized_write_projects)
}

fn selection_narrows(
    row: &Assistant,
    rules: &[project_scope::Rule],
    include: &BTreeSet<ProjectRef>,
    exclude: &BTreeSet<ProjectRef>,
) -> bool {
    let finite = rules
        .iter()
        .all(|rule| rule.effect == project_scope::Effect::Exclude);
    match &row.project_scope {
        None => {
            finite
                && include.iter().all(|r| {
                    r.instance_id == row.config.home_instance_id
                        && row.config.project_ids.contains(&r.project_id)
                })
        }
        Some(old) => {
            (finite || rules == old.rules)
                && include.is_subset(&old.include)
                && exclude.is_superset(&old.exclude)
        }
    }
}

fn roles_narrow(row: &Assistant, rules: &[phase1::Rule]) -> bool {
    let previous = row
        .scope_rules
        .as_ref()
        .map_or(&[][..], |set| set.rules.as_slice());
    let explicit = |rule: &phase1::Rule| matches!(rule.scope, phase1::Scope::Project { .. });
    if !previous
        .iter()
        .filter(|rule| !explicit(rule))
        .eq(rules.iter().filter(|rule| !explicit(rule)))
    {
        return false;
    }
    let mut inherited = row.clone();
    inherited.scope_rules = Some(phase1::RuleSet {
        revision: 0,
        rules: previous
            .iter()
            .filter(|rule| !explicit(rule))
            .cloned()
            .collect(),
    });
    // Equal Project rules would pin inherited authority across a later owner
    // downgrade. New/changed overrides must be strictly below that baseline.
    let additions_are_narrow = rules
        .iter()
        .filter(|rule| !previous.contains(rule))
        .all(|rule| {
            if let phase1::Scope::Project { r#ref } = &rule.scope {
                r#ref.instance_id == row.config.home_instance_id
                    && rule.role < phase1::role(&inherited, &r#ref.project_id)
                    && rule.role <= phase1::role(row, &r#ref.project_id)
            } else {
                true
            }
        });
    let mut proposed = row.clone();
    proposed.scope_rules = Some(phase1::RuleSet {
        revision: 0,
        rules: rules.to_vec(),
    });
    additions_are_narrow
        && previous
            .iter()
            .chain(rules)
            .filter_map(|rule| {
                if let phase1::Scope::Project { r#ref } = &rule.scope {
                    Some(r#ref)
                } else {
                    None
                }
            })
            .all(|reference| {
                reference.instance_id == row.config.home_instance_id
                    && phase1::role(&proposed, &reference.project_id)
                        <= phase1::role(row, &reference.project_id)
            })
}

pub fn pending_effects(store: &Store, limit: usize) -> Result<Vec<EffectIntent>> {
    Ok(pending_effects_after(store, 0, limit)?
        .into_iter()
        .map(|(_, intent)| intent)
        .collect())
}

pub(crate) fn pending_effects_after(
    store: &Store,
    after: i64,
    limit: usize,
) -> Result<Vec<(i64, EffectIntent)>> {
    require((1..=MAX_PENDING_PAGE).contains(&limit), "invalid_limit")?;
    let db = store.connection()?;
    if !schema_exists(&db)? {
        return Ok(Vec::new());
    }
    let mut query = db.prepare(
        "SELECT rowid,body FROM pa_self_actions WHERE state='accepted' AND rowid>?1 ORDER BY rowid LIMIT ?2",
    )?;
    let rows = query.query_map([after, limit as i64], |r| {
        Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
    })?;
    rows.map(|body| {
        let (sequence, body) = body?;
        match serde_json::from_str::<SelfActionOutcome>(&body)? {
            SelfActionOutcome::Accepted { intent } => Ok((sequence, intent)),
            _ => Err(fault("assistant_unavailable")),
        }
    })
    .collect()
}

/// Resolve trusted stored data to a still-current target before first effect.
/// An executor may first recover an exact completed core receipt after a crash.
pub fn verify_effect(store: &Store, intent: &EffectIntent) -> Result<Assistant> {
    let db = store.connection()?;
    verify_effect_in(&db, intent)
}

pub(super) fn verify_effect_in(db: &Connection, intent: &EffectIntent) -> Result<Assistant> {
    require(
        !super::self_settlement::claimed_in(db, intent)?,
        "self_action_owner_settlement_required",
    )?;
    let Some(SelfActionOutcome::Accepted { intent: stored }) = prior(
        &db,
        intent.target.actor_session(),
        intent.action_id(),
        intent.digest(),
    )?
    else {
        return Err(fault("action_conflict"));
    };
    require(stored == *intent, "action_conflict")?;
    let row = verify_target(&db, intent)?;
    if let Operation::Runtime {
        expected_session_revision,
        ..
    } = intent.operation()?
    {
        let record = crate::session::store::shared_session_row(intent.target.session_id())?
            .ok_or_else(|| fault("assistant_required"))?;
        require(
            record.durable_revision() == expected_session_revision
                && intent.target.native_thread_id() == record.app_server_thread_id(),
            "confirmation_stale",
        )?;
    }
    if !matches!(intent.operation()?, Operation::Enabled { enabled: true }) {
        row.require_active()?;
    }
    lifecycle::ensure_configurable(&db, &row.id)?;
    require(
        row.runtime_transition.is_none(),
        "assistant_runtime_migration_pending",
    )?;
    Ok(row)
}

/// Hold PA authority through a bounded session/roster commit. Session writers
/// take PA before the global session rows lock, matching runtime configuration.
pub(crate) fn with_verified_effect<T>(
    store: &Store,
    intent: &EffectIntent,
    apply: impl FnOnce(&Assistant) -> Result<T>,
) -> Result<T> {
    let mut db = store.connection()?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let row = verify_effect_in(&tx, intent)?;
    apply(&row)
}

fn accepted_in(db: &Connection, intent: &EffectIntent) -> Result<Assistant> {
    require(
        !super::self_settlement::claimed_in(db, intent)?,
        "self_action_owner_settlement_required",
    )?;
    require(
        matches!(prior(db,intent.target.actor_session(),intent.action_id(),intent.digest())?,Some(SelfActionOutcome::Accepted{intent:stored}) if stored==*intent),
        "action_conflict",
    )?;
    let row = Store::read(db, intent.target.assistant_id())?;
    require(
        row.session_id.as_deref() == Some(intent.target.session_id())
            && row.config.home_instance_id == intent.target.instance_id(),
        "binding_conflict",
    )?;
    Ok(row)
}

pub(crate) fn with_provider_rename<T>(
    store: &Store,
    intent: &EffectIntent,
    run: impl FnOnce(&Assistant, &super::naming::RenameIntent) -> Result<T>,
) -> Result<T> {
    let mut db = store.connection()?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let row = accepted_in(&tx, intent)?;
    let Operation::Rename { name } = intent.operation()? else {
        return Err(fault("invalid_arguments"));
    };
    lifecycle::ensure_configurable(&tx, &row.id)?;
    row.require_active()?;
    let rename =
        super::naming::pending(&tx, &row.id)?.ok_or_else(|| fault("assistant_rename_stale"))?;
    require(
        rename.action() == intent.effect_action_id()
            && rename.assistant_id == row.id
            && rename.session_id == intent.target.session_id()
            && rename.project_id == row.coordination_project_id
            && row.config.name == name.trim()
            && row.revision
                == intent
                    .expected_assistant_revision()
                    .checked_add(1)
                    .ok_or_else(|| fault("revision_conflict"))?,
        "assistant_rename_stale",
    )?;
    let change = super::Update::Name { name };
    let expected = crate::approvals::request_digest(&json!([
        "configure",
        [row.id, intent.expected_assistant_revision(), change]
    ]));
    let digest: Option<String> = tx
        .query_row(
            "SELECT digest FROM pa_actions WHERE actor=?1 AND action=?2",
            params![intent.target.actor_session(), intent.effect_action_id()],
            |r| r.get(0),
        )
        .optional()?;
    require(
        digest.as_deref() == Some(expected.as_str()),
        "assistant_rename_stale",
    )?;
    require(
        row.runtime_transition.is_none(),
        "assistant_runtime_migration_pending",
    )?;
    run(&row, &rename)
}

pub(crate) fn with_provider_archive<T>(
    store: &Store,
    intent: &EffectIntent,
    run: impl FnOnce(&Assistant, &lifecycle::Request) -> Result<T>,
) -> Result<T> {
    let mut db = store.connection()?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let row = accepted_in(&tx, intent)?;
    require(
        matches!(intent.operation()?, Operation::Archive),
        "invalid_arguments",
    )?;
    let request = lifecycle::verify_self_archive_in(
        &tx,
        &row,
        intent.effect_action_id(),
        intent.expected_assistant_revision(),
    )?;
    run(&row, &request)
}

pub(super) fn core_intent_in(
    db: &Connection,
    id: &str,
    core_action: &str,
) -> Result<Option<EffectIntent>> {
    if !schema_exists(db)? {
        return Ok(None);
    }
    let row = Store::read(db, id)?;
    let raw:Option<String>=db.query_row("SELECT body FROM pa_self_actions WHERE actor=?1 AND state='accepted' AND json_extract(body,'$.intent.effectActionId')=?2",params![row.session_id,core_action],|r|r.get(0)).optional()?;
    raw.map(|raw| match serde_json::from_str(&raw)? {
        SelfActionOutcome::Accepted { intent } => Ok(intent),
        _ => Err(fault("action_conflict")),
    })
    .transpose()
}

pub(super) fn owns_core_action(store: &Store, id: &str, action: &str) -> Result<bool> {
    Ok(core_intent_in(&store.connection()?, id, action)?.is_some())
}

/// Read and revalidate an exact frozen proposal. Calling this does not approve it.
pub fn verify_proposal(store: &Store, proposal: &Proposal) -> Result<Assistant> {
    let mut db = store.connection()?;
    let tx = db.transaction()?;
    verify_frozen_proposal(&tx, proposal)
}

fn verify_frozen_proposal(tx: &Transaction<'_>, proposal: &Proposal) -> Result<Assistant> {
    let intent = &proposal.intent;
    let Some(SelfActionOutcome::NeedsOwner { proposal: stored }) = prior(
        tx,
        intent.target.actor_session(),
        intent.action_id(),
        intent.digest(),
    )?
    else {
        return Err(fault("action_conflict"));
    };
    require(stored == *proposal, "action_conflict")?;
    let row = verify_target(tx, intent)?;
    lifecycle::ensure_configurable(tx, &row.id)?;
    require(
        row.runtime_transition.is_none(),
        "assistant_runtime_migration_pending",
    )?;
    if !matches!(intent.operation()?, Operation::Enabled { enabled: true }) {
        row.require_active()?;
    }
    let Plan::Owner(before, proof) = plan(tx, &row, &intent.operation()?)? else {
        return Err(fault("confirmation_stale"));
    };
    require(
        before == proposal.before && proof == proposal.required_proof,
        "confirmation_stale",
    )?;
    Ok(row)
}

/// The owner decision adapter calls this only after authenticating the owner
/// and checking the exact durable approval kind, digest and decision.
/// Native proof and owner-management operations use their own entry points.
pub(crate) fn accept_confirmed(
    store: &Store,
    proposal: &Proposal,
    _owner: &crate::management::control_plane::HumanManagementPrincipal,
) -> Result<SelfActionOutcome> {
    require(
        proposal.required_proof == OwnerProof::Confirmation,
        "owner_proof_required",
    )?;
    let intent = &proposal.intent;
    let actor = intent.target.actor_session();
    let mut db = store.connection()?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if let Some(existing) = prior(&tx, actor, intent.action_id(), intent.digest())? {
        match &existing {
            SelfActionOutcome::Accepted { intent: stored } if stored == intent => {
                return Ok(existing)
            }
            SelfActionOutcome::Applied { receipt } if receipt.target == intent.target => {
                return Ok(existing)
            }
            _ => {}
        }
    }
    verify_frozen_proposal(&tx, proposal)?;
    let outcome = SelfActionOutcome::Accepted {
        intent: intent.clone(),
    };
    tx.execute(
        "UPDATE pa_self_actions SET state='accepted',body=?1 WHERE actor=?2 AND action=?3",
        params![serde_json::to_string(&outcome)?, actor, intent.action_id()],
    )?;
    tx.commit()?;
    publish(store, intent.target.assistant_id());
    Ok(outcome)
}

fn verify_target(db: &Connection, intent: &EffectIntent) -> Result<Assistant> {
    let row = Store::read(db, intent.target.assistant_id())?;
    require(
        row.revision == intent.expected_assistant_revision
            && row.config.home_instance_id == intent.target.instance_id
            && row.session_id.as_deref() == Some(intent.target.session_id()),
        "confirmation_stale",
    )?;
    Ok(row)
}

/// Record a provider's exact terminal result after effect or recovery.
pub fn finish_effect(
    store: &Store,
    intent: &EffectIntent,
    result: Value,
) -> Result<SelfActionOutcome> {
    finish_effect_with(store, intent, result, |_| Ok(()))
}

pub(super) fn finish_effect_with(
    store: &Store,
    intent: &EffectIntent,
    result: Value,
    finish: impl FnOnce(&Transaction<'_>) -> Result<()>,
) -> Result<SelfActionOutcome> {
    let mut db = store.connection()?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let actor = intent.target.actor_session();
    let existing = prior(&tx, actor, intent.action_id(), intent.digest())?
        .ok_or_else(|| fault("action_conflict"))?;
    match &existing {
        SelfActionOutcome::Accepted { intent: stored } if *stored == *intent => {}
        SelfActionOutcome::Applied { receipt } if receipt.target == intent.target => {
            return Ok(existing)
        }
        _ => return Err(fault("action_conflict")),
    }
    require(
        !super::self_settlement::claimed_in(&tx, intent)?,
        "self_action_owner_settlement_required",
    )?;
    finish(&tx)?;
    let final_outcome = finish_effect_in(&tx, intent, result)?;
    tx.commit()?;
    publish(store, intent.target.assistant_id());
    Ok(final_outcome)
}

pub(super) fn finish_effect_in(
    tx: &Transaction<'_>,
    intent: &EffectIntent,
    result: Value,
) -> Result<SelfActionOutcome> {
    require(
        !super::self_settlement::claimed_in(tx, intent)?,
        "self_action_owner_settlement_required",
    )?;
    finish_effect_record_in(tx, intent, result)
}

pub(super) fn finish_effect_as_owner_in(
    tx: &Transaction<'_>,
    intent: &EffectIntent,
    result: Value,
    _owner: &crate::management::control_plane::HumanManagementPrincipal,
) -> Result<SelfActionOutcome> {
    finish_effect_record_in(tx, intent, result)
}

fn finish_effect_record_in(
    tx: &Transaction<'_>,
    intent: &EffectIntent,
    result: Value,
) -> Result<SelfActionOutcome> {
    let actor = intent.target.actor_session();
    match prior(tx, actor, intent.action_id(), intent.digest())? {
        Some(SelfActionOutcome::Accepted { intent: stored }) if stored == *intent => {}
        Some(applied @ SelfActionOutcome::Applied { .. })
            if applied.target() == intent.target() =>
        {
            return Ok(applied)
        }
        _ => return Err(fault("action_conflict")),
    }
    let final_outcome = receipt(intent, result);
    tx.execute(
        "UPDATE pa_self_actions SET state='applied',body=?1 WHERE actor=?2 AND action=?3",
        params![
            serde_json::to_string(&final_outcome)?,
            actor,
            intent.action_id
        ],
    )?;
    Ok(final_outcome)
}

pub(super) fn apply_accepted(
    store: &Store,
    intent: &EffectIntent,
    apply: impl FnOnce(&Transaction<'_>, &Assistant) -> Result<Value>,
) -> Result<SelfActionOutcome> {
    let mut db = store.connection()?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if let Some(applied @ SelfActionOutcome::Applied { .. }) = prior(
        &tx,
        intent.target.actor_session(),
        intent.action_id(),
        intent.digest(),
    )? {
        return Ok(applied);
    }
    let row = verify_effect_in(&tx, intent)?;
    let result = apply(&tx, &row)?;
    let reply = finish_effect_in(&tx, intent, result)?;
    tx.commit()?;
    publish(store, intent.target.assistant_id());
    Ok(reply)
}

pub(super) fn publish(store: &Store, assistant: &str) {
    if store.publish_events() {
        crate::management::v2::documents::publish_host_event(
            super::CHANGED_EVENT,
            json!({"assistantId":assistant,"areas":["assistant","selfActions","calendar","notes","projectScope","projectRules","agenda","requests","audit"]}),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::personal_assistants::{Config, Fault};

    struct Fixture {
        root: std::path::PathBuf,
        store: Store,
        row: Assistant,
    }

    impl Fixture {
        fn new() -> Self {
            let root =
                std::env::temp_dir().join(format!("self-pa-{}", uuid::Uuid::new_v4().simple()));
            let store = Store::open(&root).unwrap();
            let row = store
                .begin(
                    "owner",
                    "create",
                    Config {
                        name: "小爱".into(),
                        profile: "test-profile".into(),
                        home_instance_id: crate::management::instance::instance_id(),
                        project_ids: ["one".to_owned()].into(),
                    },
                    |_| Ok(()),
                )
                .unwrap();
            let row = store
                .bind(&row.id, &format!("cutex.{}", uuid::Uuid::new_v4()))
                .unwrap();
            Self { root, store, row }
        }

        fn request(&self, operation: Operation) -> SelfActionRequest {
            SelfActionRequest {
                action_id: "action".into(),
                expected_assistant_revision: self.row.revision,
                source: SourceRef {
                    input_id: "input".into(),
                    turn_id: Some("turn".into()),
                },
                operation,
            }
        }

        fn source(&self) -> RecordedSource {
            RecordedSource {
                origin: "ownerInstruction".into(),
                session_id: self.row.session_id.clone().unwrap(),
                input_id: "input".into(),
                turn_id: Some("turn".into()),
                timeline_item_id: Some("item".into()),
                runtime_generation: Some(2),
            }
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    fn code(err: anyhow::Error) -> &'static str {
        err.downcast_ref::<Fault>().unwrap().0
    }

    fn persist(db: &Connection, intent: &EffectIntent, outcome: &SelfActionOutcome) {
        db.execute_batch(SCHEMA).unwrap();
        db.execute(
            "INSERT INTO pa_self_actions(actor,action,digest,state,body) VALUES(?1,?2,?3,?4,?5)",
            params![
                intent.target.actor_session(),
                intent.action_id(),
                intent.digest(),
                outcome.state(),
                serde_json::to_string(outcome).unwrap()
            ],
        )
        .unwrap();
    }

    #[test]
    fn rule_rollback_supersedes_open_rule_edits_and_keeps_unrelated_actions() {
        let f = Fixture::new();
        let id = &f.row.id;
        assert_eq!(
            code(f.store.preview_legacy_project_rules_restore(id).unwrap_err()),
            "project_rules_rollback_snapshot_unavailable",
        );
        f.store.save_project_scope(id, "empty-scope", 0, &[], &BTreeSet::new(), &BTreeSet::new()).unwrap();
        assert!(f.store.auto_migrate_project_rules(id).unwrap());
        let view = f.store.preview_legacy_project_rules_restore(id).unwrap();
        assert_eq!(view["retiredProjectRulesActions"], 0);
        let mut request = f.request(Operation::ProjectRules {
            expected_revision: 1,
            expected_directory_revision: 0,
            expected_catalog_revision: view["catalogRevision"].as_str().unwrap().into(),
            rules: vec![],
        });
        let session = f.row.session_id.as_deref().unwrap();
        let db = f.store.connection().unwrap();
        let make_intent = |request: &SelfActionRequest| {
            intent_for(&f.row, session, request, f.source(), request.action_id.clone()).unwrap()
        };
        request.action_id = "pending-rule-edit".into();
        let pending = make_intent(&request);
        persist(&db, &pending, &SelfActionOutcome::NeedsOwner {
            proposal: Proposal { intent: pending.clone(), before: json!(null), required_proof: OwnerProof::Confirmation },
        });
        request.action_id = "accepted-rule-edit".into();
        let accepted = make_intent(&request);
        persist(&db, &accepted, &SelfActionOutcome::Accepted { intent: accepted.clone() });
        let mut retired = vec![pending, accepted];
        for index in 0..64 {
            request.action_id = format!("additional-edit-{index}");
            let intent = make_intent(&request);
            persist(&db, &intent, &SelfActionOutcome::Accepted { intent: intent.clone() });
            retired.push(intent);
        }
        request.action_id = "unrelated-edit".into();
        request.operation = Operation::Rename { name: "other name".into() };
        let unrelated = make_intent(&request);
        let untouched = SelfActionOutcome::Accepted { intent: unrelated.clone() };
        persist(&db, &unrelated, &untouched);

        let preview = f.store.preview_legacy_project_rules_restore(id).unwrap();
        assert_eq!(preview["retiredProjectRulesActions"], 66);
        let request = serde_json::from_value(json!({
            "actionId":"restore-with-open-edits","expectedRevision":view["revision"],
            "expectedDirectoryRevision":view["directoryRevision"],"expectedCatalogRevision":view["catalogRevision"],
            "rollbackDigest":view["rollbackDigest"]
        })).unwrap();
        let restore = f.store.restore_legacy_project_rules(id, &request).unwrap();
        assert_eq!(restore["retiredProjectRulesActions"], 66);
        assert_eq!(f.store.restore_legacy_project_rules(id, &request).unwrap(), restore);
        for intent in retired {
            let outcome = prior(&db, session, intent.action_id(), intent.digest()).unwrap();
            assert_eq!(outcome, Some(receipt(&intent, json!({"outcome":"superseded","reason":"project_rules_rolled_back"}))));
        }
        assert_eq!(prior(&db, session, unrelated.action_id(), unrelated.digest()).unwrap(), Some(untouched));
    }

    #[test]
    fn cannot_self_grant_wider_authority_or_native_owner_proof() {
        let f = Fixture::new();
        let mut db = f.store.connection().unwrap();
        let tx = db.transaction().unwrap();
        let reducing = Grants {
            tier: Tier::Inbox,
            ..Grants::default()
        };
        assert!(matches!(
            plan(&tx, &f.row, &Operation::Grants { grants: reducing }).unwrap(),
            Plan::Row
        ));
        let wider = Grants {
            tier: Tier::ProjectAdmin,
            ..Grants::default()
        };
        assert!(matches!(
            plan(&tx, &f.row, &Operation::Grants { grants: wider }).unwrap(),
            Plan::Owner(_, OwnerProof::Confirmation)
        ));
        let full = Grants {
            full_owner: true,
            ..Grants::default()
        };
        assert!(matches!(
            plan(&tx, &f.row, &Operation::Grants { grants: full }).unwrap(),
            Plan::Owner(_, OwnerProof::NativeOwnerProof)
        ));
    }

    #[test]
    fn runtime_authority_uses_current_session_mode_instead_of_provisioning_intent() {
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        let mut f = Fixture::new();
        let session = f.row.session_id.as_deref().unwrap();
        let mut record = crate::session::model::CutexSessionRecord::new(
            session.into(),
            Some(uuid::Uuid::new_v4().to_string()),
            "test-profile".into(),
            home.root().to_string_lossy().into(),
            None,
        )
        .unwrap();
        record.sandbox_mode = Some("workspace-write".into());
        record.approval_policy = Some("on-request".into());
        record.approvals_reviewer = Some("auto_review".into());
        let path = crate::session::store::cutex_sessions_path().unwrap();
        crate::session::store::with_locked_session_rows(&path, |rows| {
            rows.insert_session(session, record);
            rows.commit().map(|_| ())
        })
        .unwrap();
        f.row.runtime_policy = Some(AgentRuntime::new(PermissionMode::FullAccess));
        let mut db = f.store.connection().unwrap();
        let mut classify = |row: &Assistant, desired| {
            let record = crate::session::store::shared_session_row(session)
                .unwrap()
                .unwrap();
            let tx = db.transaction().unwrap();
            plan(
                &tx,
                row,
                &Operation::Runtime {
                    policy: AgentRuntime::new(desired),
                    expected_session_revision: record.durable_revision(),
                },
            )
            .unwrap()
        };
        // The owner narrowed the live Composer mode after provisioning. The
        // old FullAccess intent cannot authorize restoring that wider mode.
        assert!(matches!(
            classify(&f.row, PermissionMode::FullAccess),
            Plan::Owner(_, OwnerProof::Confirmation)
        ));
        assert!(matches!(classify(&f.row, PermissionMode::Auto), Plan::Row));
        crate::session::store::update_session_row(&path, session, |record| {
            record.sandbox_mode = Some("danger-full-access".into());
            record.approval_policy = Some("never".into());
            Ok(())
        })
        .unwrap();
        f.row.runtime_policy = Some(AgentRuntime::new(PermissionMode::Auto));
        assert!(matches!(
            classify(&f.row, PermissionMode::Auto),
            Plan::Effect
        ));
        crate::session::store::update_session_row(&path, session, |record| {
            record.sandbox_mode = Some("read-only".into());
            Ok(())
        })
        .unwrap();
        assert!(matches!(
            classify(&f.row, PermissionMode::Auto),
            Plan::Owner(_, OwnerProof::Confirmation)
        ));
        drop(classify);
        let tx = db.transaction().unwrap();
        assert!(plan(
            &tx,
            &f.row,
            &Operation::Runtime {
                policy: AgentRuntime::new(PermissionMode::Auto),
                expected_session_revision: 0,
            }
        )
        .is_err());
    }

    #[test]
    fn equal_current_projection_does_not_prove_a_future_subset() {
        let mut f = Fixture::new();
        let allow_all = project_scope::Rule {
            id: "all".into(),
            scope: project_scope::Scope::All,
            effect: project_scope::Effect::Include,
        };
        let one = f.row.config.project_ref("one");
        assert!(!selection_narrows(
            &f.row,
            &[allow_all.clone()],
            &[one.clone()].into(),
            &BTreeSet::new()
        ));
        f.row.project_scope = Some(project_scope::Selection {
            revision: 4,
            rules: vec![allow_all.clone()],
            include: BTreeSet::new(),
            exclude: [one.clone()].into(),
        });
        assert!(selection_narrows(
            &f.row,
            &[allow_all.clone()],
            &BTreeSet::new(),
            &[one].into()
        ));
        assert!(!selection_narrows(
            &f.row,
            &[allow_all],
            &BTreeSet::new(),
            &BTreeSet::new()
        ));
    }

    #[test]
    fn same_role_project_pins_require_owner_and_cannot_survive_an_all_downgrade() {
        let mut f = Fixture::new();
        let all = phase1::Rule {
            id: "all".into(),
            scope: phase1::Scope::All,
            role: phase1::Role::ConfirmForYou,
            note: None,
        };
        f.store
            .save_scope_rules(&f.row.id, "owner-initial", 0, &[all.clone()])
            .unwrap();
        f.row = f.store.get(&f.row.id).unwrap();
        let pin = phase1::Rule {
            id: "pin".into(),
            scope: phase1::Scope::Project {
                r#ref: f.row.config.project_ref("one"),
            },
            role: phase1::Role::ConfirmForYou,
            note: None,
        };
        let rules = vec![all.clone(), pin.clone()];
        let mut db = f.store.connection().unwrap();
        let tx = db.transaction().unwrap();
        assert!(matches!(
            plan(
                &tx,
                &f.row,
                &Operation::ScopeRoles {
                    expected_revision: 1,
                    rules
                }
            )
            .unwrap(),
            Plan::Owner(_, OwnerProof::Confirmation)
        ));
        tx.rollback().unwrap();
        assert_eq!(
            f.store
                .get(&f.row.id)
                .unwrap()
                .scope_rules
                .as_ref()
                .unwrap()
                .rules,
            [all.clone()]
        );
        let mut lower = pin.clone();
        lower.role = phase1::Role::Coordinate;
        assert!(roles_narrow(&f.row, &[all.clone(), lower.clone()]));
        let mut with_lower = f.row.clone();
        with_lower.scope_rules.as_mut().unwrap().rules.push(lower);
        assert!(!roles_narrow(&with_lower, &[all.clone(), pin.clone()]));
        let mut downgraded = all.clone();
        downgraded.role = phase1::Role::Coordinate;
        f.store
            .save_scope_rules(&f.row.id, "owner-downgrade", 1, &[downgraded.clone()])
            .unwrap();
        let current = f.store.get(&f.row.id).unwrap();
        for project in ["one", "another", "future"] {
            assert_eq!(phase1::role(&current, project), phase1::Role::Coordinate);
        }
        let mut same = pin.clone();
        same.role = phase1::Role::Coordinate;
        assert!(!roles_narrow(&current, &[downgraded.clone(), same]));
        let mut careful = pin;
        careful.role = phase1::Role::Observe;
        assert!(roles_narrow(
            &current,
            &[downgraded.clone(), careful.clone()]
        ));
        let mut with_project = current;
        with_project
            .scope_rules
            .as_mut()
            .unwrap()
            .rules
            .push(careful);
        assert!(!roles_narrow(&with_project, &[downgraded]));
        for role in [phase1::Role::Coordinate, phase1::Role::Observe] {
            let lower = phase1::Rule {
                id: "owner-limit".into(),
                scope: phase1::Scope::Project {
                    r#ref: f.row.config.project_ref("one"),
                },
                role,
                note: None,
            };
            let revision = f
                .store
                .get(&f.row.id)
                .unwrap()
                .scope_rules
                .unwrap()
                .revision;
            f.store
                .save_scope_rules(
                    &f.row.id,
                    &format!("owner-limit-{role:?}"),
                    revision,
                    &[all.clone(), lower],
                )
                .unwrap();
            let row = f.store.get(&f.row.id).unwrap();
            let tx = db.transaction().unwrap();
            assert!(matches!(
                plan(
                    &tx,
                    &row,
                    &Operation::ScopeRoles {
                        expected_revision: row.scope_rules.as_ref().unwrap().revision,
                        rules: vec![all.clone()]
                    }
                )
                .unwrap(),
                Plan::Owner(_, OwnerProof::Confirmation)
            ));
            tx.rollback().unwrap();
        }
        for inherited in [phase1::Role::Coordinate, phase1::Role::ConfirmForYou] {
            let mut base = all.clone();
            base.role = inherited;
            let mut row = f.row.clone();
            let higher = phase1::Rule {
                id: "owner-higher".into(),
                scope: phase1::Scope::Project {
                    r#ref: row.config.project_ref("one"),
                },
                role: phase1::Role::ConfirmForYou,
                note: None,
            };
            row.scope_rules = Some(phase1::RuleSet {
                revision: 1,
                rules: vec![base.clone(), higher],
            });
            assert!(roles_narrow(&row, &[base]));
        }
    }

    #[test]
    fn refuses_self_rename_to_a_profile_before_recording_an_effect() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let f = Fixture::new();
        let mut profiles = crate::profiles::model::AccountsStore::default();
        profiles.accounts.push(crate::profiles::lifecycle::base_account(
            "Profile Clash", crate::profiles::model::CliKind::Dsh, "dsh",
        ));
        crate::profiles::store::save_store(&profiles).unwrap();
        let mut db = f.store.connection().unwrap();
        let tx = db.transaction().unwrap();
        let result = plan(&tx, &f.row, &Operation::Rename { name: "profile clash".into() });
        let Err(error) = result else { panic!("self rename should be refused during planning"); };
        assert_eq!(error.downcast_ref::<crate::agent_names::NameError>().unwrap().code, "name_is_profile");
        drop(tx);
        assert_eq!(f.store.get(&f.row.id).unwrap(), f.row);
        assert!(super::super::naming::pending(&db, &f.row.id).unwrap().is_none());
    }

    #[test]
    fn matches_historical_owner_source_and_refuses_wire_retargeting() {
        let f = Fixture::new();
        let request = f.request(Operation::Rename {
            name: "小青".into(),
        });
        let mut source = f.source();
        let actor = source.session_id.clone();
        assert!(require_matching_source(&actor, &request.source, &source).is_ok());
        source.runtime_generation = None;
        assert!(require_matching_source(&actor, &request.source, &source).is_ok());
        assert_eq!(
            code(require_matching_source("cutex.other", &request.source, &source).unwrap_err()),
            "owner_source_unverified"
        );
        for (input, turn) in [("other-input", "turn"), ("input", "other-turn")] {
            let reference = SourceRef {
                input_id: input.into(),
                turn_id: Some(turn.into()),
            };
            assert_eq!(
                code(require_matching_source(&actor, &reference, &source).unwrap_err()),
                "owner_source_unverified"
            );
        }
        let mut wire = serde_json::to_value(&request).unwrap();
        wire["operation"]["assistantId"] = json!("pa-other");
        assert!(serde_json::from_value::<SelfActionRequest>(wire).is_err());
    }

    #[test]
    fn memory_delete_is_local_and_requires_a_key_and_revision() {
        let f = Fixture::new();
        let request = f.request(Operation::MemoryDelete {
            key: "preferences".into(),
            expected_revision: 2,
        });
        request.validate().unwrap();
        let mut db = f.store.connection().unwrap();
        let tx = db.transaction().unwrap();
        assert!(matches!(
            plan(&tx, &f.row, &request.operation).unwrap(),
            Plan::Local
        ));
        let mut wire = serde_json::to_value(&request).unwrap();
        assert_eq!(
            wire["operation"],
            json!({"kind": "memoryDelete", "key": "preferences", "expectedRevision": 2})
        );
        wire["operation"]["assistantId"] = json!("pa-other");
        assert!(serde_json::from_value::<SelfActionRequest>(wire.clone()).is_err());
        let operation = wire["operation"].as_object_mut().unwrap();
        operation.remove("assistantId");
        operation.remove("expectedRevision");
        assert!(serde_json::from_value::<SelfActionRequest>(wire).is_err());
        assert!(f
            .request(Operation::MemoryDelete {
                key: String::new(),
                expected_revision: 2,
            })
            .validate()
            .is_err());
    }

    #[test]
    fn accepted_effect_finishes_once_and_changed_digest_is_rejected() {
        let f = Fixture::new();
        let request = f.request(Operation::Archive);
        let actor = f.row.session_id.as_deref().unwrap();
        let intent = intent_for(
            &f.row,
            actor,
            &request,
            f.source(),
            request.digest().unwrap(),
        )
        .unwrap();
        let db = f.store.connection().unwrap();
        let accepted = SelfActionOutcome::Accepted {
            intent: intent.clone(),
        };
        persist(&db, &intent, &accepted);
        assert_eq!(pending_effects(&f.store, 1).unwrap(), vec![intent.clone()]);
        assert!(record_effect_error(&f.store, &intent, &fault("revision_conflict")).unwrap());
        assert!(!record_effect_error(&f.store, &intent, &fault("revision_conflict")).unwrap());
        let view = owner_page(&f.store, &f.row.id, i64::MAX, 1).unwrap();
        assert_eq!(view["items"][0]["state"], "unresolved");
        assert_eq!(view["items"][0]["ownerActionRequired"], true);
        assert_eq!(pending_effects(&f.store, 1).unwrap(), vec![intent.clone()]);
        assert_eq!(verify_effect(&f.store, &intent).unwrap().id, f.row.id);
        let applied = finish_effect(&f.store, &intent, json!({"state":"archived"})).unwrap();
        assert_eq!(
            finish_effect(&f.store, &intent, Value::Null).unwrap(),
            applied
        );
        assert_eq!(
            prior(&db, actor, "action", intent.digest()).unwrap(),
            Some(applied)
        );
        assert_eq!(
            code(prior(&db, actor, "action", "changed-digest").unwrap_err()),
            "action_conflict"
        );
        assert!(pending_effects(&f.store, 1).unwrap().is_empty());
        let view = owner_page(&f.store, &f.row.id, i64::MAX, 1).unwrap();
        assert_eq!(view["items"][0]["state"], "applied");
        assert!(view["items"][0]["lastError"].is_null());
    }

    #[test]
    fn owner_confirmation_freezes_target_and_expected_revision() {
        let mut f = Fixture::new();
        let request = f.request(Operation::Grants {
            grants: Grants {
                tier: Tier::Operational,
                ..Grants::default()
            },
        });
        let actor = f.row.session_id.as_deref().unwrap();
        let intent = intent_for(
            &f.row,
            actor,
            &request,
            f.source(),
            request.digest().unwrap(),
        )
        .unwrap();
        let proposal = Proposal {
            intent: intent.clone(),
            before: json!(f.row.grants),
            required_proof: OwnerProof::Confirmation,
        };
        let mut db = f.store.connection().unwrap();
        persist(
            &db,
            &intent,
            &SelfActionOutcome::NeedsOwner {
                proposal: proposal.clone(),
            },
        );
        assert!(verify_proposal(&f.store, &proposal).is_ok());
        let mut other = proposal.clone();
        other.intent.target.assistant_id = "pa-other".into();
        assert_eq!(
            code(verify_proposal(&f.store, &other).unwrap_err()),
            "action_conflict"
        );
        let tx = db.transaction().unwrap();
        f.row.revision += 1;
        Store::save(&tx, &f.row).unwrap();
        tx.commit().unwrap();
        assert_eq!(
            code(verify_proposal(&f.store, &proposal).unwrap_err()),
            "confirmation_stale"
        );
    }
}

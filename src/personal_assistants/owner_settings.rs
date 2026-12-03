//! Owner preferences shared by the desktop and assistant conversation tools.
use super::{fault, require, Store};
use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub const FEATURE: &str = "personal-assistants-owner-settings-v1";
pub const PATH: &str = "/v2/personal-assistants/owner-settings";
pub const CHANGED_EVENT: &str = "cutex/personalAssistant/ownerSettingsChanged";
const SCHEMA: &str = "cutex.personal-assistant-owner-settings.v1";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AssistantRef {
    pub instance_id: String,
    pub assistant_id: String,
}

impl AssistantRef {
    fn validate(&self) -> Result<()> {
        super::bounded(&self.instance_id, 100)?;
        super::bounded(&self.assistant_id, 180)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct View {
    pub schema: String,
    pub revision: u64,
    pub initialized: bool,
    pub default_assistant: Option<AssistantRef>,
    pub updated_at: Option<String>,
}

impl Default for View {
    fn default() -> Self {
        Self {
            schema: SCHEMA.into(),
            revision: 0,
            initialized: false,
            default_assistant: None,
            updated_at: None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Patch {
    pub action_id: String,
    pub expected_revision: u64,
    // Explicit null clears the preference; omission is a malformed patch.
    #[serde(deserialize_with = "explicit_default")]
    pub default_assistant: Option<AssistantRef>,
}

pub(super) fn explicit_default<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<AssistantRef>, D::Error> {
    Option::<AssistantRef>::deserialize(d)
}

pub(super) fn install_schema(db: &Connection) -> Result<()> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS pa_owner_settings (
        singleton INTEGER PRIMARY KEY CHECK(singleton=1), body TEXT NOT NULL
    );",
    )?;
    Ok(())
}

fn read_in(db: &Connection) -> Result<View> {
    let value: Option<String> = db
        .query_row(
            "SELECT body FROM pa_owner_settings WHERE singleton=1",
            [],
            |r| r.get(0),
        )
        .optional()?;
    let row = value
        .map(|s| serde_json::from_str::<View>(&s))
        .transpose()?
        .unwrap_or_default();
    require(
        row.schema == SCHEMA && row.initialized == (row.revision > 0),
        "invalid_owner_settings",
    )?;
    if let Some(reference) = &row.default_assistant {
        reference.validate()?;
    }
    Ok(row)
}

pub fn read(store: &Store) -> Result<View> {
    read_in(&store.connection()?)
}

pub fn patch_as_owner(
    store: &Store,
    _principal: &crate::management::control_plane::HumanManagementPrincipal,
    input: &Patch,
) -> Result<View> {
    require(
        crate::management::users::caller_is_owner(),
        "owner_required",
    )?;
    patch(store, "owner", input, None)
}

/// The caller and source are verified before reaching this own-record facade.
pub(crate) fn set_default_self(
    store: &Store,
    caller: &super::project_admin::VerifiedCaller,
    action_id: &str,
    expected_assistant_revision: u64,
    expected_settings_revision: u64,
    source: &super::owner_instruction::OwnerInstruction,
) -> Result<View> {
    caller.revalidate()?;
    let row = store.for_session(caller.session_id().as_str())?;
    row.require_active()?;
    require(
        row.revision == expected_assistant_revision,
        "revision_conflict",
    )?;
    require(
        source.session_id() == caller.session_id().as_str(),
        "owner_instruction_required",
    )?;
    let reference = AssistantRef {
        instance_id: row.config.home_instance_id.clone(),
        assistant_id: row.id.clone(),
    };
    patch(
        store,
        caller.session_id().as_str(),
        &Patch {
            action_id: action_id.into(),
            expected_revision: expected_settings_revision,
            default_assistant: Some(reference),
        },
        Some((caller, expected_assistant_revision, source)),
    )
}

fn patch(
    store: &Store,
    actor: &str,
    input: &Patch,
    own: Option<(
        &super::project_admin::VerifiedCaller,
        u64,
        &super::owner_instruction::OwnerInstruction,
    )>,
) -> Result<View> {
    super::bounded(&input.action_id, 160)?;
    require(
        input.expected_revision <= crate::role_revision::MAX_JSON_SAFE_INTEGER,
        "invalid_revision",
    )?;
    let reference = input.default_assistant.clone();
    if let Some(reference) = &reference {
        reference.validate()?;
    }
    let source = own.map(|(_, _, source)| source);
    let own_assistant_id = own
        .map(|_| store.for_session(actor).map(|row| row.id))
        .transpose()?;
    let digest = crate::approvals::request_digest(&json!([input, source]));
    let receipt_actor = format!("pa-owner-settings:{actor}");
    let mut db = store.connection()?;
    if let Some((prior_digest, reply)) = db
        .query_row(
            "SELECT digest,reply FROM pa_actions WHERE actor=?1 AND action=?2",
            rusqlite::params![receipt_actor, input.action_id],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )
        .optional()?
    {
        require(prior_digest == digest, "action_conflict")?;
        let recorded: Value = serde_json::from_str(&reply)?;
        return Ok(serde_json::from_value(recorded["view"].clone())?);
    }
    // Peer identity lookup occurs before taking a PA write transaction.
    require(
        read_in(&db)?.revision == input.expected_revision,
        "revision_conflict",
    )?;
    let resolved = super::default_target::resolve(store, input.default_assistant.as_ref())?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let prior: Option<(String, String)> = tx
        .query_row(
            "SELECT digest,reply FROM pa_actions WHERE actor=?1 AND action=?2",
            rusqlite::params![receipt_actor, input.action_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    if let Some((prior_digest, reply)) = prior {
        require(prior_digest == digest, "action_conflict")?;
        let recorded: Value = serde_json::from_str(&reply)?;
        return Ok(serde_json::from_value(recorded["view"].clone())?);
    }
    if let Some((caller, revision, _)) = own {
        caller.revalidate()?;
        let assistant = Store::read(
            &tx,
            own_assistant_id
                .as_deref()
                .ok_or_else(|| fault("assistant_required"))?,
        )?;
        assistant.require_active()?;
        require(
            assistant.session_id.as_deref() == Some(actor) && assistant.revision == revision,
            "revision_conflict",
        )?;
        require(
            reference.as_ref().is_some_and(|r| {
                r.assistant_id == assistant.id && r.instance_id == assistant.config.home_instance_id
            }),
            "assistant_required",
        )?;
    }
    resolved.recheck(&tx, reference.as_ref())?;
    let mut view = read_in(&tx)?;
    require(
        view.revision == input.expected_revision,
        "revision_conflict",
    )?;
    view.revision = view
        .revision
        .checked_add(1)
        .filter(|r| *r <= crate::role_revision::MAX_JSON_SAFE_INTEGER)
        .ok_or_else(|| fault("revision_conflict"))?;
    view.initialized = true;
    view.default_assistant = reference;
    view.updated_at = Some(chrono::Utc::now().to_rfc3339());
    tx.execute("INSERT INTO pa_owner_settings(singleton,body) VALUES (1,?1) ON CONFLICT(singleton) DO UPDATE SET body=excluded.body", [serde_json::to_string(&view)?])?;
    tx.execute(
        "INSERT INTO pa_actions(actor,action,digest,reply) VALUES (?1,?2,?3,?4)",
        rusqlite::params![
            receipt_actor,
            input.action_id,
            digest,
            serde_json::to_string(&json!({"view":view,"actor":actor,"source":source}))?
        ],
    )?;
    tx.commit()?;
    if store.publish_events() {
        crate::management::v2::documents::publish_host_event(
            CHANGED_EVENT,
            json!({"revision":view.revision,"areas":["defaultAssistant"]}),
        );
    }
    Ok(view)
}

/// Same preference record, CAS and receipt as owner PATCH, inside the PA's
/// self-action transaction so the preference and public result commit together.
pub(super) fn apply_local(
    tx: &rusqlite::Transaction<'_>,
    action: &super::self_actions::LocalAction<'_>,
    resolved: &super::default_target::Resolved,
) -> Result<Value> {
    let super::self_actions::Operation::Default {
        expected_settings_revision,
        default_assistant,
    } = action.operation()
    else {
        return Err(fault("invalid_arguments"));
    };
    resolved.recheck(tx, default_assistant.as_ref())?;
    let mut view = read_in(tx)?;
    require(
        view.revision == *expected_settings_revision,
        "revision_conflict",
    )?;
    view.revision = view
        .revision
        .checked_add(1)
        .filter(|r| *r <= crate::role_revision::MAX_JSON_SAFE_INTEGER)
        .ok_or_else(|| fault("revision_conflict"))?;
    view.initialized = true;
    view.default_assistant = default_assistant.clone();
    view.updated_at = Some(chrono::Utc::now().to_rfc3339());
    tx.execute("INSERT INTO pa_owner_settings(singleton,body) VALUES(1,?1) ON CONFLICT(singleton) DO UPDATE SET body=excluded.body",[serde_json::to_string(&view)?])?;
    Ok(json!(view))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_clear_is_initialized_and_migration_cas_cannot_overwrite_it() {
        let root = std::env::temp_dir().join(format!("pa-owner-settings-{}", uuid::Uuid::new_v4()));
        let store = Store::open(&root).unwrap();
        assert_eq!(read(&store).unwrap(), View::default());
        assert!(serde_json::from_value::<Patch>(
            json!({"actionId":"missing","expectedRevision":0})
        )
        .is_err());
        let clear = Patch {
            action_id: "clear".into(),
            expected_revision: 0,
            default_assistant: None,
        };
        let reply = patch(&store, "owner", &clear, None).unwrap();
        assert!(reply.initialized);
        assert_eq!(reply.revision, 1);
        let migration = Patch {
            action_id: "migrate".into(),
            expected_revision: 0,
            default_assistant: Some(AssistantRef {
                instance_id: "host-a".into(),
                assistant_id: "pa-a".into(),
            }),
        };
        assert!(patch(&store, "owner", &migration, None).is_err());
        assert_eq!(patch(&store, "owner", &clear, None).unwrap(), reply);
        let conflict = Patch {
            default_assistant: migration.default_assistant,
            ..clear
        };
        assert!(patch(&store, "owner", &conflict, None).is_err());
        assert_eq!(read(&store).unwrap(), reply);
    }
}

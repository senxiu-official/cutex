use super::{fault, require, Assistant, Store};
use anyhow::Result;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use chrono::{DateTime, Duration, Utc};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub(crate) const FEATURE: &str = "personal-assistants-communications-v1";
#[path = "communications_peer.rs"]
pub(crate) mod peer;
pub(super) const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS pa_communication_policy (
        assistant TEXT PRIMARY KEY, revision INTEGER NOT NULL, ttl_days INTEGER
    );
    CREATE TABLE IF NOT EXISTS pa_communication_grants (
        assistant TEXT NOT NULL, grant_id TEXT NOT NULL, body TEXT NOT NULL,
        PRIMARY KEY(assistant, grant_id)
    );
    CREATE TABLE IF NOT EXISTS pa_communication_messages (
        seq INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE, source TEXT NOT NULL,
        source_action TEXT NOT NULL, target TEXT NOT NULL, updated_at INTEGER NOT NULL,
        last_attempt_ms INTEGER NOT NULL DEFAULT 0,
        receipt_poll_stopped INTEGER NOT NULL DEFAULT 0,
        body TEXT NOT NULL, UNIQUE(source, source_action)
    );
    CREATE INDEX IF NOT EXISTS pa_communication_source ON pa_communication_messages(source, seq);
    CREATE INDEX IF NOT EXISTS pa_communication_target ON pa_communication_messages(target, seq);
    CREATE TABLE IF NOT EXISTS pa_communication_agent_senders (
        message TEXT PRIMARY KEY REFERENCES pa_communication_messages(id) ON DELETE CASCADE
    );
    CREATE TABLE IF NOT EXISTS pa_communication_director_sources (
        assistant TEXT NOT NULL, source_action TEXT NOT NULL,
        PRIMARY KEY(assistant, source_action)
    );
    CREATE TABLE IF NOT EXISTS pa_communication_threads (
        assistant TEXT NOT NULL, grant_id TEXT NOT NULL, thread_id TEXT NOT NULL,
        PRIMARY KEY(assistant, grant_id, thread_id)
    );
    CREATE TABLE IF NOT EXISTS pa_communication_contacts (
        instance TEXT NOT NULL, assistant TEXT NOT NULL, epoch TEXT NOT NULL,
        observed_at INTEGER NOT NULL, body TEXT NOT NULL,
        PRIMARY KEY(instance, assistant)
    );";

pub(super) fn install_schema(db: &mut Connection) -> Result<()> {
    if !db.table_exists(None, "pa_communication_tell_wakes")? {
        db.execute_batch("CREATE TABLE IF NOT EXISTS pa_communication_tell_wakes (
            message TEXT PRIMARY KEY REFERENCES pa_communication_messages(id) ON DELETE CASCADE,
            depth INTEGER NOT NULL) WITHOUT ROWID")?;
    }
    if db.table_exists(None, "pa_communication_agent_senders")? {
        db.execute_batch(SCHEMA)?;
        return Ok(());
    }
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let migrate = !tx.table_exists(None, "pa_communication_agent_senders")?;
    tx.execute_batch(SCHEMA)?;
    if migrate {
        tx.execute_batch("
            INSERT INTO pa_communication_agent_senders(message)
                SELECT id FROM pa_communication_messages WHERE json_extract(body,'$.sender.kind')='agent';
            UPDATE pa_communication_messages
                SET body=json_remove(json_set(body,'$.sender.kind','assistant',
                    '$.sender.assistantId','agent:' || json_extract(body,'$.sender.sessionId')),'$.sender.sessionId')
                WHERE json_extract(body,'$.sender.kind')='agent';
        ")?;
    }
    tx.commit()?;
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct AssistantRef {
    pub instance_id: String,
    pub assistant_id: String,
}

impl AssistantRef {
    fn from_row(assistant: &Assistant) -> Self {
        Self {
            instance_id: assistant.config.home_instance_id.clone(),
            assistant_id: assistant.id.clone(),
        }
    }

    fn check(&self) -> Result<()> {
        super::bounded(&self.instance_id, 100)?;
        super::bounded(&self.assistant_id, 180)
    }

    fn key(&self) -> String {
        digest(&(&self.instance_id, &self.assistant_id))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct DirectorRef {
    pub instance_id: String,
    pub project_id: String,
    pub session_id: String,
    pub authority_epoch: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
enum Endpoint {
    Assistant {
        instance_id: String,
        assistant_id: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        label: Option<String>,
    },
    Director {
        instance_id: String,
        project_id: String,
        session_id: String,
        authority_epoch: u64,
        #[serde(skip_serializing_if = "Option::is_none")]
        label: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        project_label: Option<String>,
    },
    Agent {
        instance_id: String,
        session_id: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        label: Option<String>,
    },
}

impl Endpoint {
    fn home(&self) -> &str {
        match self {
            Self::Assistant { instance_id, .. } | Self::Director { instance_id, .. }
            | Self::Agent { instance_id, .. } => instance_id,
        }
    }

    fn director_ref(&self) -> Option<DirectorRef> {
        let Self::Director {
            instance_id,
            project_id,
            session_id,
            authority_epoch,
            ..
        } = self
        else {
            return None;
        };
        Some(DirectorRef {
            instance_id: instance_id.clone(),
            project_id: project_id.clone(),
            session_id: session_id.clone(),
            authority_epoch: *authority_epoch,
        })
    }

    fn assistant(reference: &AssistantRef, label: Option<String>) -> Self {
        Self::Assistant {
            instance_id: reference.instance_id.clone(),
            assistant_id: reference.assistant_id.clone(),
            label,
        }
    }

    fn director(
        reference: &DirectorRef,
        label: Option<String>,
        project_label: Option<String>,
    ) -> Self {
        Self::Director {
            instance_id: reference.instance_id.clone(),
            project_id: reference.project_id.clone(),
            session_id: reference.session_id.clone(),
            authority_epoch: reference.authority_epoch,
            label,
            project_label,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Operation {
    Note,
    Request,
    Reply,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum GrantState {
    Active,
    Disabled,
    Revoked,
    Expired,
    Suspended,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Source {
    Owner,
    AutoDirectorReply,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Direction {
    Outbound,
    Inbound,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Grant {
    id: String,
    direction: Direction,
    from: Endpoint,
    to: Endpoint,
    source: Source,
    #[serde(skip_serializing_if = "Option::is_none")]
    owner_mode: Option<String>,
    operations: Vec<Operation>,
    state: GrantState,
    expires_at: Option<DateTime<Utc>>,
    last_used_at: Option<DateTime<Utc>>,
    #[serde(default)]
    generation: u64,
    #[serde(default)]
    pair_epoch: Option<String>,
}

impl Grant {
    fn at(&self, now: DateTime<Utc>) -> GrantState {
        if self.state == GrantState::Active && self.expires_at.is_some_and(|expiry| expiry <= now) {
            return GrantState::Expired;
        }
        self.state
    }
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct ReplyPolicy {
    ttl_days: Option<u16>,
}

pub(crate) const DEFAULT_REPLY_DAYS: u16 = 7;

fn policy(db: &Connection, assistant: &str) -> Result<(u64, ReplyPolicy)> {
    let record = db
        .query_row(
            "SELECT revision, ttl_days FROM pa_communication_policy WHERE assistant=?1",
            [assistant],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    ReplyPolicy {
                        ttl_days: row.get(1)?,
                    },
                ))
            },
        )
        .optional()?;
    match record {
        Some((revision, policy)) => Ok((u64::try_from(revision)?, policy)),
        None => Ok((
            0,
            ReplyPolicy {
                ttl_days: Some(DEFAULT_REPLY_DAYS),
            },
        )),
    }
}

pub(super) fn revision(db: &Connection, assistant: &str) -> Result<u64> {
    Ok(policy(db, assistant)?.0)
}

fn save_policy(
    db: &Connection,
    assistant: &str,
    revision: u64,
    policy: &ReplyPolicy,
) -> Result<()> {
    require(
        revision <= crate::role_revision::MAX_JSON_SAFE_INTEGER,
        "invalid_revision",
    )?;
    db.execute(
        "INSERT INTO pa_communication_policy VALUES (?1,?2,?3)
         ON CONFLICT(assistant) DO UPDATE SET revision=excluded.revision, ttl_days=excluded.ttl_days",
        params![assistant, i64::try_from(revision)?, policy.ttl_days],
    )?;
    Ok(())
}

fn digest(input: &impl Serialize) -> String {
    crate::approvals::request_digest(&json!(input))
}

fn peer_grant_id(from: &AssistantRef, to: &AssistantRef) -> String {
    let target =
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(to).expect("assistant reference serializes"));
    format!("cg-{}.{}", digest(&("peer", from, to)), target)
}

fn peer_target_from_id(from: &AssistantRef, id: &str) -> Option<AssistantRef> {
    let (_, target) = id.split_once('.')?;
    if target.len() > 800 {
        return None;
    }
    let to = serde_json::from_slice::<AssistantRef>(&URL_SAFE_NO_PAD.decode(target).ok()?).ok()?;
    (to.check().is_ok() && &to != from && peer_grant_id(from, &to) == id).then_some(to)
}

fn director_grant_id(to: &AssistantRef, from: &DirectorRef) -> String {
    format!("cg-{}", digest(&("director", from, to)))
}

fn default_grant(from: &Assistant, to: &AssistantRef, label: Option<String>) -> Grant {
    let source = AssistantRef::from_row(from);
    Grant {
        id: peer_grant_id(&source, to),
        direction: Direction::Outbound,
        from: Endpoint::assistant(&source, Some(from.config.name.clone())),
        to: Endpoint::assistant(to, label),
        source: Source::Owner,
        owner_mode: Some("default".into()),
        operations: vec![Operation::Note, Operation::Request],
        state: GrantState::Active,
        expires_at: None,
        last_used_at: None,
        generation: 0,
        pair_epoch: None,
    }
}

fn find_grant(db: &Connection, assistant: &str, id: &str) -> Result<Option<Grant>> {
    db.query_row(
        "SELECT body FROM pa_communication_grants WHERE assistant=?1 AND grant_id=?2",
        params![assistant, id],
        |row| row.get::<_, String>(0),
    )
    .optional()?
    .map(|body| serde_json::from_str(&body))
    .transpose()
    .map_err(Into::into)
}

fn save_grant(db: &Connection, assistant: &str, grant: &Grant) -> Result<()> {
    db.execute(
        "INSERT INTO pa_communication_grants VALUES (?1,?2,?3)
         ON CONFLICT(assistant,grant_id) DO UPDATE SET body=excluded.body",
        params![assistant, grant.id, serde_json::to_string(grant)?],
    )?;
    Ok(())
}

fn public_grant(mut grant: Grant, now: DateTime<Utc>) -> Value {
    grant.state = grant.at(now);
    let mut public = json!(grant);
    let object = public.as_object_mut().expect("grant is an object");
    object.remove("generation");
    object.remove("pairEpoch");
    public
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Patch {
    action_id: String,
    expected_revision: u64,
    change: Change,
}

#[derive(Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
enum Change {
    SetPeer {
        target: AssistantRef,
        operations: Vec<Operation>,
        enabled: bool,
    },
    Revoke {
        grant_id: String,
    },
    SetDirectorReplyPolicy {
        #[serde(deserialize_with = "explicit_ttl")]
        ttl_days: Option<u16>,
    },
    ResumeDirectorAutoGrant {
        grant_id: String,
    },
    SetWakeOnMessage { enabled: bool },
    SetContactWake {
        grant_id: String,
        #[serde(deserialize_with = "nullable_wake")]
        wake: Option<super::message_wake::Wake>,
    },
    SetProjectWake {
        project_id: String,
        #[serde(deserialize_with = "nullable_wake")]
        wake: Option<super::message_wake::Wake>,
    },
}

fn nullable_wake<'de, D: serde::Deserializer<'de>>(value: D) -> std::result::Result<Option<super::message_wake::Wake>, D::Error> {
    Option::deserialize(value)
}

fn explicit_ttl<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<u16>, D::Error> {
    Option::<u16>::deserialize(d)
}

pub(super) fn event(store: &Store, assistant: &str, revision: u64) {
    if store.publish_events() {
        crate::management::v2::documents::publish_host_event(
            super::CHANGED_EVENT,
            json!({
                "assistantId": assistant, "instanceId": crate::management::instance::instance_id(),
                "area": "communications", "areas": ["communications"], "revision": revision,
            }),
        );
    }
}

pub(crate) fn expire_director_grants(store: &Store, now: DateTime<Utc>) -> Result<()> {
    let mut db = store.connection()?;
    super::message_wake::prune(&db, now.timestamp())?;
    let mut rows = db.prepare(
        "SELECT assistant,grant_id FROM pa_communication_grants WHERE json_extract(body,'$.source')='autoDirectorReply'
          AND json_extract(body,'$.state')='active'
          AND julianday(json_extract(body,'$.expiresAt'))<=julianday(?1) LIMIT 100",
    )?;
    let expired = rows
        .query_map([now.to_rfc3339()], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    drop(rows);
    if expired.is_empty() {
        return Ok(());
    }
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let mut events = std::collections::BTreeMap::new();
    for (assistant, id) in expired {
        let Some(mut grant) = find_grant(&tx, &assistant, &id)? else {
            continue;
        };
        if grant.state == GrantState::Active && grant.at(now) == GrantState::Expired {
            let (revision, settings) = policy(&tx, &assistant)?;
            let next = revision + 1;
            grant.state = GrantState::Expired;
            save_grant(&tx, &assistant, &grant)?;
            save_policy(&tx, &assistant, next, &settings)?;
            events.insert(assistant, next);
        }
    }
    tx.commit()?;
    for (assistant, revision) in events {
        event(store, &assistant, revision);
    }
    Ok(())
}

pub(crate) fn patch(store: &Store, id: &str, input: &Patch) -> Result<Value> {
    require(
        crate::management::users::caller_is_explicit_owner(),
        "owner_required",
    )?;
    let result = store.action("owner", &input.action_id, "communication_policy", &(id, input), |tx| {
        let assistant = Store::read(tx, id)?;
        let (revision, mut policy) = policy(tx, id)?;
        require(revision == input.expected_revision, "revision_conflict")?;
        let next = revision + 1;
        let now = Utc::now();
        let mut wake_policy = super::message_wake::Policy::load(tx, id)?;
        let grant = match &input.change {
            Change::SetPeer { target, operations, enabled } => {
                target.check()?;
                let reference = AssistantRef::from_row(&assistant);
                require(*target != reference, "invalid_communication_target")?;
                require(!operations.is_empty() && operations.len() <= 2
                    && !operations.contains(&Operation::Reply)
                    && (operations.len() == 1 || operations[0] != operations[1]),
                    "invalid_arguments")?;
                let label = if target.instance_id == reference.instance_id {
                    Some(Store::read(tx, &target.assistant_id)?.config.name)
                } else {
                    None
                };
                let mut row = default_grant(&assistant, target, label);
                if let Some(prior) = find_grant(tx, id, &row.id)? {
                    row.last_used_at = prior.last_used_at;
                }
                row.owner_mode = Some("explicit".into());
                row.operations = operations.clone();
                row.state = if *enabled { GrantState::Active } else { GrantState::Disabled };
                row.generation = next;
                Some(row)
            }
            Change::Revoke { grant_id } => {
                let mut row = find_grant(tx, id, grant_id)?
                    .or_else(|| peer_target_from_id(&AssistantRef::from_row(&assistant), grant_id)
                        .map(|target| default_grant(&assistant, &target, None)))
                    .ok_or_else(|| fault("communication_grant_not_found"))?;
                row.state = GrantState::Revoked;
                if row.source == Source::Owner {
                    row.owner_mode = Some("explicit".into());
                }
                row.generation = next;
                Some(row)
            }
            Change::SetDirectorReplyPolicy { ttl_days } => {
                require(ttl_days.is_none_or(|days| (1..=365).contains(&days)), "invalid_arguments")?;
                policy.ttl_days = *ttl_days;
                None
            }
            Change::ResumeDirectorAutoGrant { grant_id } => {
                let mut row = find_grant(tx, id, grant_id)?
                    .ok_or_else(|| fault("communication_grant_not_found"))?;
                require(row.source == Source::AutoDirectorReply && row.state == GrantState::Revoked,
                    "invalid_communication_state")?;
                row.state = GrantState::Expired;
                row.expires_at = Some(now);
                row.generation = next;
                Some(row)
            }
            Change::SetWakeOnMessage { enabled } => {
                wake_policy.enabled = *enabled;
                wake_policy.save(tx, id)?;
                None
            }
            Change::SetContactWake { grant_id, wake } => {
                let grant = find_grant(tx, id, grant_id)?
                    .filter(|grant| grant.direction == Direction::Inbound);
                if grant.is_none() && peer_target_from_id(&AssistantRef::from_row(&assistant), grant_id).is_none() {
                    let session = assistant.session_id.as_deref().ok_or_else(|| fault("target_unavailable"))?;
                    require(crate::mention_grants::inbound_message_contact(session, grant_id)?, "communication_grant_not_found")?;
                }
                if let Some(wake) = wake {
                    wake.validate()?;
                    wake_policy.contacts.insert(grant_id.clone(), *wake);
                } else {
                    wake_policy.contacts.remove(grant_id);
                }
                wake_policy.save(tx, id)?;
                grant
            }
            Change::SetProjectWake { project_id, wake } => {
                wake_policy.set_project(project_id, *wake)?;
                wake_policy.save(tx, id)?;
                None
            }
        };
        if let Some(grant) = &grant {
            save_grant(tx, id, grant)?;
            if grant.direction == Direction::Outbound {
                let origin = AssistantRef::from_row(&assistant).key();
                tx.execute(
                    "UPDATE pa_communication_messages SET updated_at=?3,
                     body=json_set(body,'$.state','blocked','$.reason','communication_revoked',
                         '$.revision',json_extract(body,'$.revision')+1,'$.updatedAt',?4)
                     WHERE source=?1 AND json_extract(body,'$.grantId')=?2 AND json_extract(body,'$.state')='queued'",
                    params![origin,grant.id,now.timestamp_millis(),now.to_rfc3339()],
                )?;
            }
        }
        save_policy(tx, id, next, &policy)?;
        let result = json!({
            "revision": next, "directorReplyPolicy": policy,
            "entry": grant.map(|grant| with_wake_view(&wake_policy, grant, now)),
            "wakeOnMessage": wake_policy.enabled,
            "defaultWake": super::message_wake::DEFAULT_WAKE,
            "projectWake": wake_policy.project_view(),
        });
        Ok((id.into(), result, json!({"communicationRevision":next})))
    })?;
    if let Some(revision) = result["revision"].as_u64() {
        event(store, id, revision);
    }
    Ok(result)
}

fn with_wake_view(
    policy: &super::message_wake::Policy,
    grant: Grant,
    now: DateTime<Utc>,
) -> Value {
    let mut wake = json!({});
    if grant.direction == Direction::Inbound {
        let director = grant.from.director_ref();
        let local = crate::management::instance::instance_id();
        let project = director.as_ref().filter(|director| director.instance_id == local)
            .map(|director| director.project_id.as_str());
        policy.append_view(&mut wake, Some(&grant.id), project);
    } else if matches!(&grant.to, Endpoint::Assistant { .. }) {
        policy.append_peer_view(&mut wake, &grant.id);
    }
    let mut value = public_grant(grant, now);
    if let Value::Object(fields) = wake {
        value.as_object_mut().expect("grant object").extend(fields);
    }
    value
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Contact {
    reference: AssistantRef,
    session_id: String,
    label: String,
}

pub(crate) struct LocalTell<'a> {
    pub target: &'a str,
    pub action_id: &'a str,
    pub text: &'a str,
    pub wake: bool,
    pub has_attachments: bool,
    pub has_owner_source: bool,
}

pub(crate) fn resolve_local_tell(caller: &str, target: &str) -> Result<Option<(String, String)>, crate::asks::store::AskError> {
    use crate::asks::store::AskError;
    let failed = |_| AskError::new("persistence_unavailable", "Cannot read the Personal Maid communications directory.");
    if !Store::present().map_err(failed)? {
        return Ok(None);
    }
    let db = Store::read_only(&Store::default_root().map_err(failed)?).map_err(failed)?;
    match Store::by_session(&db, caller) {
        Ok(row) if row.enabled => {}
        Ok(_) => return Ok(None),
        Err(error) if missing_assistant_binding(&error) => return Ok(None),
        Err(error) => return Err(failed(error)),
    }
    let contacts = local_directory_from(&db).map_err(failed)?;
    if let Some(contact) = contacts.iter().find(|contact| {
        contact.session_id == target || contact.reference.assistant_id == target
    }) {
        return Ok(Some((contact.session_id.clone(), contact.label.clone())));
    }
    let mut matches = contacts.into_iter().filter(|contact| contact.label.eq_ignore_ascii_case(target));
    let Some(contact) = matches.next() else { return Ok(None) };
    if matches.next().is_some() {
        return Err(AskError::new("id_ambiguous", "More than one Personal Maid matches this name. Use the full session ID."));
    }
    Ok(Some((contact.session_id, contact.label)))
}

fn missing_assistant_binding(error: &anyhow::Error) -> bool {
    error.downcast_ref::<super::Fault>().is_some_and(|fault| fault.0 == "assistant_required")
}

pub(crate) fn tell_local(caller: &str, input: LocalTell<'_>) -> Result<Option<Value>, crate::asks::store::AskError> {
    use crate::asks::store::AskError;
    fn failed(error: anyhow::Error) -> AskError {
        let refusal = error.downcast_ref::<super::Fault>().and_then(|fault| match fault.0 {
            "action_conflict" => Some(AskError::new("idempotency_conflict", "This action ID was used for a different request. Use a new one.")),
            code => tell_refusal(code),
        });
        refusal.unwrap_or_else(|| AskError::new("persistence_unavailable", "Cannot submit the Personal Maid communication."))
    }
    if !super::boundaries::is_assistant_session(caller).map_err(failed)? {
        return Ok(None);
    }
    let store = Store::open_default().map_err(failed)?;
    let contact = match store.for_session(input.target) {
        Ok(row) => Contact::local(&row).map_err(failed)?,
        Err(error) if missing_assistant_binding(&error) => return Ok(None),
        Err(error) => return Err(failed(error)),
    };
    if contact.session_id == caller {
        return Err(crate::asks::tools::invalid("you cannot tell yourself"));
    }
    if input.has_owner_source {
        return Ok(Some(crate::asks::tools::refuse_tell_owner_source()));
    }
    if input.has_attachments {
        return Err(AskError::new("attachmentForwardDenied", "Images can't be forwarded to a Personal Assistant."));
    }
    let mut receipt = send_tell(&store, caller, &contact, input.action_id, input.text, input.wake).map_err(failed)?;
    receipt["ok"] = json!(true);
    receipt["to"] = json!(contact.session_id);
    receipt["name"] = json!(contact.label);
    receipt["action_id"] = json!(input.action_id);
    receipt["wakeRequested"] = json!(input.wake);
    Ok(Some(receipt))
}

pub(crate) fn tell_refusal(code: &str) -> Option<crate::asks::store::AskError> {
    use crate::asks::store::AskError;
    let (code, detail) = match code {
        "communication_not_allowed" => ("communication_not_allowed", "This direction is disabled in Personal Maid communications."),
        "communication_revoked" => ("communication_revoked", "The Personal Maid communication permission was revoked."),
        "communication_identity_changed" => ("communication_identity_changed", "The destination Personal Maid changed since it was selected."),
        "pair_changed" => ("pair_changed", "The same-owner pairing changed before Personal Maid delivery."),
        "assistant_disabled" => ("assistant_disabled", "This Personal Maid is disabled."),
        "assistant_required" | "target_unavailable" => ("target_unavailable", "A Personal Maid in this communication is unavailable."),
        peer::TELL_UPGRADE_REQUIRED => (peer::TELL_UPGRADE_REQUIRED, "Update the destination host to send Personal Maid messages with agent_tell. If available, use pa_communication_send for inbox delivery."),
        _ => return None,
    };
    Some(AskError::new(code, detail))
}

impl Contact {
    fn local(row: &Assistant) -> Result<Self> {
        row.require_active()?;
        let session_id = row
            .session_id
            .clone()
            .ok_or_else(|| fault("target_unavailable"))?;
        Ok(Self {
            reference: AssistantRef::from_row(row),
            session_id,
            label: row.config.name.clone(),
        })
    }
}

fn peer_permission(
    db: &Connection,
    from: &Assistant,
    to: &Contact,
    operation: Operation,
) -> Result<Grant> {
    let default = default_grant(from, &to.reference, Some(to.label.clone()));
    let mut grant = find_grant(db, &from.id, &default.id)?.unwrap_or(default);
    grant.to = Endpoint::assistant(&to.reference, Some(to.label.clone()));
    require(grant.state != GrantState::Revoked, "communication_revoked")?;
    require(
        grant.state == GrantState::Active && grant.operations.contains(&operation),
        "communication_not_allowed",
    )?;
    Ok(grant)
}

/// Snapshot only already-known communication endpoints. Owner input must
/// never wait for a peer directory refresh or create a new grant.
pub(crate) fn image_contact_scope(from: &Assistant) -> Result<Vec<Value>> {
    let store = Store::open_default()?;
    let db = store.connection()?;
    let mut contacts: Vec<(Contact,Option<String>)> = local_directory(&store)?
        .into_iter().map(|c|(c,None)).collect();
    const PAGE: i64 = 128;
    let tx = db.unchecked_transaction()?;
    let read = |row: &rusqlite::Row<'_>| -> rusqlite::Result<(String, String, String, String)> {
        Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
    };
    let mut after = None;
    loop {
        let page: Vec<_> = if let Some((instance, assistant)) = after.as_ref() {
            let mut query = tx.prepare_cached(
                "SELECT instance,assistant,body,epoch FROM pa_communication_contacts WHERE (instance,assistant)>(?1,?2)
                 ORDER BY instance,assistant LIMIT ?3",
            )?;
            let rows = query.query_map(params![instance, assistant, PAGE], read)?;
            rows.collect::<rusqlite::Result<_>>()?
        } else {
            let mut query = tx.prepare_cached(
                "SELECT instance,assistant,body,epoch FROM pa_communication_contacts ORDER BY instance,assistant LIMIT ?1",
            )?;
            let rows = query.query_map([PAGE], read)?;
            rows.collect::<rusqlite::Result<_>>()?
        };
        let exhausted = page.len() < PAGE as usize;
        after = page.last().map(|(instance, assistant, _, _)| (instance.clone(), assistant.clone()));
        for (_, _, body, epoch) in page {
            contacts.push((serde_json::from_str(&body)?, Some(epoch)));
        }
        if exhausted { break; }
    }
    tx.commit()?;
    let source = AssistantRef::from_row(from);
    let mut scope = Vec::new();
    for (to,epoch) in contacts {
        if source == to.reference { continue; }
        let default = default_grant(from,&to.reference,None);
        let grant = find_grant(&db,&from.id,&default.id)?.unwrap_or(default);
        if grant.at(Utc::now()) == GrantState::Active {
            scope.push(json!({"target":to.reference,"session":to.session_id,"epoch":epoch,
                "grantId":grant.id,"generation":grant.generation,"operations":grant.operations}));
        }
    }
    Ok(scope)
}

fn local_directory(store: &Store) -> Result<Vec<Contact>> {
    local_directory_from(&store.connection()?)
}

fn local_directory_from(db: &Connection) -> Result<Vec<Contact>> {
    let mut cursor = String::new();
    let mut contacts = Vec::new();
    loop {
        let rows = Store::list_from(db, &cursor, 100)?;
        contacts.extend(rows.iter().filter_map(|row| Contact::local(row).ok()));
        if rows.len() < 100 {
            return Ok(contacts);
        }
        cursor = rows.last().expect("full page").id.clone();
    }
}

pub(crate) fn page(store: &Store, id: &str, cursor: &str, mention_cursor: &str, limit: usize) -> Result<Value> {
    require(
        crate::management::users::caller_is_explicit_owner(),
        "owner_required",
    )?;
    require(mention_cursor.len() <= 128, "invalid_cursor")?;
    let contacts = local_directory(store)?
        .into_iter()
        .chain(peer::directory()?)
        .collect::<Vec<_>>();
    let mut db = store.connection()?;
    let tx = db.transaction()?;
    let assistant = Store::read(&tx, id)?;
    let (revision, director_policy) = policy(&tx, id)?;
    let wake_policy = super::message_wake::Policy::load(&tx, id)?;
    let reference = AssistantRef::from_row(&assistant);
    let mut entries = std::collections::BTreeMap::new();
    for contact in contacts {
        if contact.reference != reference {
            let grant = default_grant(&assistant, &contact.reference, Some(contact.label));
            entries.insert(grant.id.clone(), grant);
        }
    }
    let mut rows = tx.prepare("SELECT body FROM pa_communication_grants WHERE assistant=?1")?;
    for body in rows.query_map([id], |row| row.get::<_, String>(0))? {
        let mut grant: Grant = serde_json::from_str(&body?)?;
        if let Some(current) = entries.get(&grant.id) {
            grant.to = current.to.clone();
        } else if grant.source == Source::Owner && grant.state == GrantState::Active {
            grant.state = GrantState::Suspended;
        }
        entries.insert(grant.id.clone(), grant);
    }
    let fingerprint = digest(&entries.keys().collect::<Vec<_>>());
    let offset = if cursor.is_empty() {
        0
    } else {
        let prefix = format!("{revision}.{fingerprint}.");
        cursor
            .strip_prefix(&prefix)
            .ok_or_else(|| fault("revision_conflict"))?
            .parse::<usize>()
            .map_err(|_| fault("invalid_cursor"))?
    };
    require(offset <= entries.len(), "invalid_cursor")?;
    let next = (offset + limit < entries.len())
        .then(|| format!("{revision}.{fingerprint}.{}", offset + limit));
    let now = Utc::now();
    let items = entries
        .into_values()
        .skip(offset)
        .take(limit)
        .map(|grant| with_wake_view(&wake_policy, grant, now))
        .collect::<Vec<_>>();
    let (mentions, mention_next) = match assistant.session_id.as_deref() {
        Some(session) => crate::mention_grants::inbound_message_contacts(session, mention_cursor, limit)?,
        None => (Vec::new(), None),
    };
    let mention_wake = mentions.into_iter().map(|(id, host, session)| {
        let mut value = json!({"grantId":id,"senderHostId":host,"senderSessionId":session});
        wake_policy.append_view(&mut value, Some(&id), None);
        value
    }).collect::<Vec<_>>();
    Ok(
        json!({
            "revision": revision, "directorReplyPolicy": director_policy,
            "items": items, "nextCursor": next, "wakeOnMessage": wake_policy.enabled,
            "defaultWake": super::message_wake::DEFAULT_WAKE, "projectWake": wake_policy.project_view(),
            "mentionWake": mention_wake,
            "mentionWakeNextCursor": mention_next,
        }),
    )
}

/// Owner reach uses the same directional permission check as send. The
/// projection reads cached remote contacts without refreshing or writing them.
pub(crate) fn reach_contacts(session: &str) -> Result<Vec<Value>> {
    if !Store::present()? {
        return Ok(Vec::new());
    }
    let from = match Store::bound_session_for_listing(session) {
        Ok(row) if row.require_active().is_ok() => row,
        Ok(_) => return Ok(Vec::new()),
        Err(error) if error.downcast_ref::<super::Fault>().is_some_and(|e| e.0 == "assistant_required") => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let db = Store::read_only(&Store::default_root()?)?;
    let mut contacts = Vec::new();
    let mut after = String::new();
    loop {
        let page = Store::list_from(&db, &after, 100)?;
        contacts.extend(page.iter().filter_map(|assistant| Contact::local(assistant).ok().map(|contact| (contact, false))));
        if page.len() < 100 {
            break;
        }
        after.clone_from(&page.last().expect("full page").id);
    }
    let peers = crate::peers::store::Store::open()?;
    let snapshot = peers.snapshot()?;
    let mut cached = db.prepare("SELECT body FROM pa_communication_contacts WHERE instance=?1 AND epoch=?2
        ORDER BY observed_at DESC,assistant LIMIT 500")?;
    for peer in snapshot.peers.values() {
        if let Some(epoch) = peer.owner_pair_epoch.as_deref().filter(|_| peer::allowed(&snapshot, peer)) {
            for body in cached.query_map(params![peer.peer_id, epoch], |row| row.get::<_, String>(0))? {
                contacts.push((serde_json::from_str(&body?)?, true));
            }
        }
    }
    let source = AssistantRef::from_row(&from);
    let mut result = Vec::new();
    for (contact, remote) in contacts {
        if source == contact.reference {
            continue;
        }
        let mut operations = Vec::new();
        for (operation, name) in [(Operation::Note, "note"), (Operation::Request, "request")] {
            match peer_permission(&db, &from, &contact, operation) {
                Ok(grant) if grant.at(Utc::now()) == GrantState::Active => operations.push(name),
                Ok(_) => {}
                Err(error) if error.downcast_ref::<super::Fault>().is_some_and(|e| matches!(e.0, "communication_revoked" | "communication_not_allowed")) => {}
                Err(error) => return Err(error),
            }
        }
        if !operations.is_empty() {
            result.push(json!({"sessionId":contact.session_id,"label":contact.label,
                "assistantId":contact.reference.assistant_id,"sourceAssistantId":from.id,
                "hostId":contact.reference.instance_id,"conditional":remote,"actions":operations}));
        }
    }
    Ok(result)
}

pub(crate) fn preview(store: &Store, id: &str, target: AssistantRef, kind: &str) -> Result<Value> {
    require(
        crate::management::users::caller_is_explicit_owner(),
        "owner_required",
    )?;
    target.check()?;
    let from = store.get(id)?;
    let operation = match kind {
        "note" => Operation::Note,
        "request" => Operation::Request,
        _ => return Err(fault("invalid_arguments")),
    };
    require(
        AssistantRef::from_row(&from) != target,
        "invalid_communication_target",
    )?;
    let result = lookup(store, &target).and_then(|contact| {
        let grant = peer_permission(&store.connection()?, &from, &contact, operation)?;
        Ok((contact, grant.id))
    });
    let checked = Utc::now();
    match result {
        Ok((contact, id)) => Ok(json!({"allowed":true,"reason":null,
            "target":Endpoint::assistant(&target, Some(contact.label)),"grantId":id,"checkedAt":checked})),
        Err(error) if error.downcast_ref::<super::Fault>().is_some() => Ok(
            json!({"allowed":false,"reason":error.downcast_ref::<super::Fault>().unwrap().0,
                "target":Endpoint::assistant(&target, None),"grantId":peer_grant_id(&AssistantRef::from_row(&from),&target),"checkedAt":checked}),
        ),
        Err(error) => Err(error),
    }
}

fn lookup(store: &Store, target: &AssistantRef) -> Result<Contact> {
    if target.instance_id == crate::management::instance::instance_id() {
        return Contact::local(
            &store
                .get(&target.assistant_id)
                .map_err(|_| fault("target_unavailable"))?,
        );
    }
    peer::contact(target)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum MessageState {
    Queued,
    Staged,
    Final,
    Delivered,
    Accepted,
    Declined,
    Replied,
    Reported,
    Blocked,
}

impl MessageState {
    fn visible(self) -> bool {
        !matches!(self, Self::Staged)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Attachment {
    host_id: String,
    artifact_id: String,
    version: i64,
    grant_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    owner_image_ref: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Send {
    action_id: String,
    target: AssistantRef,
    kind: Operation,
    text: String,
    #[serde(default)]
    summary: Option<String>,
    #[serde(default)]
    attachments: Vec<Attachment>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    wake: Option<bool>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Message {
    id: String,
    action_id: String,
    request_digest: String,
    sender: Endpoint,
    recipient: Endpoint,
    sender_key: String,
    recipient_key: String,
    sender_session: String,
    recipient_session: String,
    kind: Operation,
    text: String,
    summary: String,
    attachments: Vec<Attachment>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    owner_images: Vec<Value>,
    grant_id: String,
    generation: u64,
    pair_epoch: Option<String>,
    revision: u64,
    state: MessageState,
    updated_at: DateTime<Utc>,
    reply: Option<String>,
    reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    in_reply_to: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tell_wake_depth: Option<u32>,
}

impl Message {
    fn receipt(&self) -> Value {
        let state = if self.state == MessageState::Final {
            MessageState::Queued
        } else {
            self.state
        };
        json!({"communicationId":self.id,"revision":self.revision,"state":state,
            "reason":self.reason,"updatedAt":self.updated_at})
    }

    fn recent(&self, key: &str) -> Value {
        let (direction, peer) = if self.sender_key == key {
            (Direction::Outbound, &self.recipient)
        } else {
            (Direction::Inbound, &self.sender)
        };
        json!({"communicationId":self.id,"direction":direction,"peer":peer,"kind":self.kind,
            "summary":self.summary,"state":self.receipt()["state"],"updatedAt":self.updated_at})
    }

    fn visible_to(&self, me: &Contact) -> bool {
        self.state.visible()
            && ((self.sender_key == me.reference.key() && self.sender_session == me.session_id)
                || (self.recipient_key == me.reference.key()
                    && self.recipient_session == me.session_id))
    }
}

fn message_read(db: &Connection, id: &str) -> Result<Option<Message>> {
    db.query_row(
        "SELECT body, EXISTS(SELECT 1 FROM pa_communication_agent_senders WHERE message=m.id),
                (SELECT depth FROM pa_communication_tell_wakes WHERE message=m.id)
         FROM pa_communication_messages m WHERE id=?1",
        [id],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?, row.get::<_, Option<u32>>(2)?)),
    )
    .optional()?
    .map(|(body, agent, depth)| {
        let mut message = decode_stored_message(&body, agent)?;
        message.tell_wake_depth = depth;
        Ok(message)
    })
    .transpose()
}

fn decode_stored_message(body: &str, agent: bool) -> Result<Message> {
    let mut message: Message = serde_json::from_str(body)?;
    if agent {
        let Endpoint::Assistant { instance_id, assistant_id, label } = &message.sender else {
            return Err(fault("communication_identity_changed"));
        };
        require(assistant_id.strip_prefix("agent:") == Some(message.sender_session.as_str()), "communication_identity_changed")?;
        message.sender = Endpoint::Agent {
            instance_id: instance_id.clone(),
            session_id: message.sender_session.clone(),
            label: label.clone(),
        };
    }
    Ok(message)
}

fn message_save(db: &Connection, message: &Message) -> Result<()> {
    // Keep the shared row readable by r336. The side table distinguishes the
    // reserved, non-routable sender ID from a real assistant.
    let agent_sender = matches!(message.sender, Endpoint::Agent { .. });
    let mut stored = message.clone();
    stored.tell_wake_depth = None;
    if let Endpoint::Agent { instance_id, session_id, label } = &message.sender {
        stored.sender = Endpoint::Assistant {
            instance_id: instance_id.clone(),
            assistant_id: format!("agent:{session_id}"),
            label: label.clone(),
        };
    }
    let body = serde_json::to_string(&stored)?;
    db.execute(
        "INSERT INTO pa_communication_messages(id,source,source_action,target,updated_at,body)
        VALUES(?1,?2,?3,?4,?5,?6)
        ON CONFLICT(id) DO UPDATE SET updated_at=excluded.updated_at,body=excluded.body",
        params![
            message.id,
            message.sender_key,
            message.action_id,
            message.recipient_key,
            message.updated_at.timestamp_millis(),
            body
        ],
    )?;
    if let Some(depth) = message.tell_wake_depth {
        db.execute("INSERT INTO pa_communication_tell_wakes(message,depth) VALUES (?1,?2)
            ON CONFLICT(message) DO NOTHING", params![message.id,depth])?;
    }
    if agent_sender {
        db.execute("INSERT INTO pa_communication_agent_senders(message) VALUES (?1)
            ON CONFLICT(message) DO NOTHING", [&message.id])?;
    }
    Ok(())
}

fn wake_inbox(db: &Connection, recipient: &Contact, message: &Message, depth: Option<u32>) -> Result<bool> {
    let director = message.sender.director_ref();
    let local_project = director.as_ref()
        .filter(|director| director.instance_id == recipient.reference.instance_id)
        .map(|director| director.project_id.as_str())
        .or_else(|| message.grant_id.strip_prefix("project-reply:"));
    let pa_sender = match &message.sender {
        Endpoint::Assistant { instance_id, assistant_id, .. } if message.tell_wake_depth.is_some() => {
            Some(AssistantRef { instance_id: instance_id.clone(), assistant_id: assistant_id.clone() })
        }
        _ => None,
    };
    let peer_grant = pa_sender.as_ref().map(|sender| peer_grant_id(&recipient.reference, sender));
    let pa_limit = pa_sender.map(|_| crate::config::agent_bus::current().pa_wake_chain_limit);
    let label = match &message.sender {
        Endpoint::Assistant { label, .. } | Endpoint::Director { label, .. } |
        Endpoint::Agent { label, .. } => label.as_deref(),
    };
    let summary = if message.summary == DEFAULT_SUMMARY { "" } else { &message.summary };
    super::message_wake::admit_body(db, super::message_wake::Contact {
        assistant: &recipient.reference.assistant_id,
        recipient: &recipient.session_id,
        host: message.sender.home(),
        sender: &message.sender_session,
        grant: Some(peer_grant.as_deref().unwrap_or(&message.grant_id)),
        local_project,
        depth,
    }, &message.id, message.updated_at.timestamp(), pa_limit,
        super::message_body::Content { label, text: &message.text, summary, read_tool: "pa_communication_read" })
}

pub(crate) struct GrantedTell<'a> {
    pub host: &'a str,
    pub sender: &'a str,
    pub name: Option<&'a str>,
    pub target: &'a str,
    pub action: &'a str,
    pub text: &'a str,
    pub wake: Option<bool>,
    pub depth: Option<u32>,
    pub pair_epoch: Option<&'a str>,
    pub wake_rate_limit: Option<Value>,
}

/// Inspect the same idempotency key and request digest as checked_agent_tell
/// after peer contact authorization, without holding the peer ledger lock.
pub(crate) fn prior_granted_tell(
    store: &Store, host: &str, sender: &str, target: &str, action: &str, text: &str, wake: bool,
) -> Result<Option<Value>> {
    let source = digest(&(host, sender, target));
    let prior = store.connection()?.query_row(
        "SELECT digest,reply FROM pa_actions WHERE actor=?1 AND action=?2",
        params![format!("granted-tell-{source}"), action],
        |row| Ok((row.get::<_,String>(0)?, row.get::<_,String>(1)?)),
    ).optional()?;
    let Some((saved, reply)) = prior else { return Ok(None) };
    let expected = crate::approvals::request_digest(&json!(["granted_tell", (target, text, Some(wake))]));
    require(saved == expected, "action_conflict")?;
    Ok(Some(serde_json::from_str(&reply)?))
}

fn granted_tell_recipient(db: &Connection, session: &str) -> Result<(Assistant, Contact)> {
    let row = Store::by_session(db, session)?;
    let contact = Contact::local(&row)?;
    Ok((row, contact))
}

/// Reach checks the same assistant binding and readiness as a granted tell,
/// while leaving the delivery transaction to recheck both at admission.
pub(crate) fn granted_tell_target_available(session: &str) -> Result<bool> {
    if !Store::present()? {
        return Ok(false);
    }
    let db = Store::read_only(&Store::default_root()?)?;
    match granted_tell_recipient(&db, session) {
        Ok(_) => Ok(true),
        Err(error) if error.downcast_ref::<super::Fault>().is_some_and(|code|
            matches!(code.0, "assistant_required" | "assistant_disabled" | "target_unavailable")) => Ok(false),
        Err(error) => Err(error),
    }
}

pub(crate) fn granted_tell(
    store: &Store,
    input: GrantedTell<'_>,
    check_grant: impl FnOnce() -> Result<String>,
) -> Result<Value> {
    checked_agent_tell(store, input, |_| Ok(()), |_, _| check_grant())
}

pub(crate) fn member_reply(
    store: &Store, input: GrantedTell<'_>, project: &str, evidence: &super::project_rules::MemberEvidence,
) -> Result<Value> {
    let (assistant, member) = (input.target, input.sender);
    checked_agent_tell(store, input, |conn| {
        conn.busy_timeout(std::time::Duration::ZERO)?;
        super::project_contacts::lock_seat()
    }, |tx, (_, roster)| {
        evidence.authorize_in(tx, roster, assistant, member, project)?;
        Ok(format!("project-reply:{project}"))
    })
}

pub(crate) fn peer_member_reply(
    store: &Store, input: GrantedTell<'_>, revision: u64, project: &str,
) -> Result<Value> {
    let session = input.target;
    checked_agent_tell(store, input, |_| Ok(()), |tx, _| {
        let row = Store::by_session(tx, session)?;
        row.require_active()?;
        super::require(row.revision == revision && row.grants.tier != super::Tier::Inbox, "scope_changed")?;
        Ok(format!("peer-project-reply:{project}"))
    })
}

fn checked_agent_tell<Guard>(
    store: &Store,
    input: GrantedTell<'_>,
    acquire: impl FnOnce(&Connection) -> Result<Guard>,
    check_grant: impl FnOnce(&Connection, &Guard) -> Result<String>,
) -> Result<Value> {
    let summary = validated_text(input.text, Some("Agent message"))?;
    let source = digest(&(input.host, input.sender, input.target));
    let request = (input.target, input.text, input.wake);
    let id = format!("pc-{}", digest(&("granted-tell", &source, input.action)));
    let result = store.action_with_guard(&format!("granted-tell-{source}"), input.action, "granted_tell", &request,
        acquire, |_| Ok(()), |tx, guard| {
        let (row, recipient) = granted_tell_recipient(tx, input.target)?;
        let grant_id = check_grant(tx, guard)?;
        let message = Message {
            id: id.clone(),
            action_id: input.action.into(),
            request_digest: digest(&request),
            sender: Endpoint::Agent {
                instance_id: input.host.into(), session_id: input.sender.into(),
                label: input.name.map(str::to_owned),
            },
            recipient: Endpoint::assistant(&recipient.reference, Some(recipient.label.clone())),
            sender_key: source.clone(),
            recipient_key: recipient.reference.key(),
            sender_session: input.sender.into(),
            recipient_session: input.target.into(),
            kind: Operation::Note,
            text: input.text.into(),
            summary,
            attachments: Vec::new(),
            owner_images: Vec::new(),
            grant_id,
            generation: 0,
            pair_epoch: input.pair_epoch.map(str::to_owned),
            revision: 1,
            state: MessageState::Delivered,
            updated_at: Utc::now(),
            reply: None,
            reason: None,
            in_reply_to: None,
            tell_wake_depth: None,
        };
        message_save(tx, &message)?;
        let woke = wake_inbox(tx, &recipient, &message, input.depth.filter(|_| input.wake_rate_limit.is_none()))?;
        let mut receipt = message.receipt();
        receipt["cutexSessionId"] = json!(input.target);
        receipt["name"] = json!(recipient.label);
        receipt["assistantId"] = json!(row.id);
        receipt["deliveryKind"] = json!(if woke { "wake" } else { "note" });
        if let Some(limit) = input.wake_rate_limit {
            receipt["wakeDowngraded"] = json!(true);
            receipt["wakeDowngradedReason"] = json!("rate_limited");
            receipt["reason"] = json!("rate_limited");
            receipt["retryAfterSecs"] = limit["retryAfterSecs"].clone();
            receipt["wakeRateLimit"] = limit;
        }
        Ok((row.id, receipt, json!({"communicationId":id})))
    })?;
    if let Some(assistant) = result["assistantId"].as_str() {
        notify(store, assistant)?;
    }
    Ok(result)
}

fn mark_used(
    db: &Connection,
    assistant: &str,
    grant: &mut Grant,
    time: DateTime<Utc>,
) -> Result<()> {
    grant.last_used_at = Some(time);
    save_grant(db, assistant, grant)
}

pub(crate) fn recent(store: &Store, id: &str, limit: usize) -> Result<Value> {
    require(
        crate::management::users::caller_is_explicit_owner(),
        "owner_required",
    )?;
    require((1..=30).contains(&limit), "invalid_limit")?;
    let key = AssistantRef::from_row(&store.get(id)?).key();
    let db = store.connection()?;
    let mut rows = db.prepare(
        "SELECT body, EXISTS(SELECT 1 FROM pa_communication_agent_senders WHERE message=m.id)
        FROM pa_communication_messages m WHERE (source=?1 OR target=?1) AND updated_at>=?2 AND json_extract(body,'$.state')<>'staged'
        ORDER BY updated_at DESC,seq DESC LIMIT ?3",
    )?;
    let items = rows
        .query_map(
            params![
                key,
                (Utc::now() - Duration::days(30)).timestamp_millis(),
                limit as i64
            ],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?)),
        )?
        .map(|row| {
            let (body, agent) = row?;
            let message = decode_stored_message(&body, agent)?;
            Ok(message.recent(&key))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(json!({"items":items}))
}

pub(super) fn append_unavailable_images(text: &mut String, count: usize, limit: usize) {
    const FULL: &str = "\n[image_unavailable reason=recipient_host_unsupported] The receiving host cannot accept this image.";
    // Keep previously admissible messages near the byte limit intact.
    let suffix = if FULL.len() * count <= limit.saturating_sub(text.len()) {
        FULL
    } else {
        "\n[image_unavailable:unsupported]"
    };
    for _ in 0..count {
        text.push_str(suffix);
    }
}

const DEFAULT_SUMMARY: &str = "PA communication";

fn validated_text(text: &str, summary: Option<&str>) -> Result<String> {
    require(
        !text.trim().is_empty() && text.len() <= 16 * 1024 && !text.contains('\0'),
        "invalid_arguments",
    )?;
    let summary = summary.unwrap_or(DEFAULT_SUMMARY);
    require(
        summary.chars().count() <= 200 && !summary.chars().any(char::is_control),
        "invalid_arguments",
    )?;
    Ok(summary.to_owned())
}

fn attachment_check(attachments: &[Attachment], session: &str) -> Result<()> {
    require(attachments.len() <= 8, "invalid_arguments")?;
    for attachment in attachments {
        require(
            crate::mention_grants::communication_attachment_readable(
                session,
                &attachment.host_id,
                &attachment.artifact_id,
                attachment.version,
                &attachment.grant_id,
            )?,
            "communication_attachment_not_granted",
        )?;
    }
    Ok(())
}

fn send(store: &Store, caller: &str, input: Send) -> Result<Value> {
    send_to(store, caller, input, None)
}

fn send_tell(store: &Store, caller: &str, contact: &Contact, action_id: &str, text: &str, wake: bool) -> Result<Value> {
    send_to(store, caller, Send {
        action_id: action_id.into(), target: contact.reference.clone(), kind: Operation::Note,
        text: text.into(), summary: None, attachments: Vec::new(), wake: None,
    }, Some((contact, wake)))
}

fn send_to(store: &Store, caller: &str, input: Send, expected: Option<(&Contact, bool)>) -> Result<Value> {
    require(
        matches!(input.kind, Operation::Note | Operation::Request),
        "invalid_arguments",
    )?;
    input.target.check()?;
    let summary = validated_text(&input.text, input.summary.as_deref())?;
    let from = store.for_session(caller)?;
    let source = Contact::local(&from)?;
    require(
        source.reference != input.target,
        "invalid_communication_target",
    )?;
    let request_digest = if let Some((contact, wake)) = expected {
        digest(&(&input, &contact.session_id, wake))
    } else {
        digest(&input)
    };
    let id = format!(
        "pc-{}",
        digest(&(&source.reference, caller, &input.action_id))
    );
    if let Some(message) = message_read(&store.connection()?, &id)? {
        require(message.request_digest == request_digest, "action_conflict")?;
        return Ok(message.receipt());
    }
    let to = lookup(store, &input.target)?;
    require(expected.is_none_or(|(contact, _)| contact.session_id == to.session_id), "communication_identity_changed")?;
    let local = source.reference.instance_id == to.reference.instance_id;
    let destination_peer = if local {
        None
    } else {
        Some(peer::send_peer(&to.reference.instance_id, expected.is_none())?)
    };
    let pair_epoch = destination_peer.as_ref().map(|peer| peer.owner_pair_epoch.clone().ok_or_else(|| fault("pair_changed"))).transpose()?;
    let supports_wake = destination_peer.as_ref().is_none_or(|peer| {
        peer.negotiated_features.iter().any(|feature| feature == peer::TELL_FEATURE)
    });
    let requested_wake = expected.map(|(_, wake)| wake).or(input.wake);
    require(supports_wake || requested_wake != Some(true), peer::TELL_UPGRADE_REQUIRED)?;
    let tell_wake_depth = match (supports_wake, requested_wake) {
        (true, Some(false)) => Some(0),
        (true, _) => Some(super::message_wake::next_depth(caller, &to.session_id)),
        (false, _) => None,
    };
    if local {
        attachment_check(&input.attachments, &to.session_id)?;
    }
    let has_images=input.attachments.iter().any(|a| a.owner_image_ref.is_some());
    require(input.attachments.len()<=8, "invalid_arguments")?;
    let image_peer=if !local && has_images {
        Some(peer::resolve(&crate::peers::store::Store::open()?,&to.reference.instance_id)?)
    } else {None};
    let fallback=image_peer.as_ref().is_some_and(|p| !p.negotiated_features.iter().any(|f|f==crate::peers::owner_images::FEATURE));
    let image_grant = if has_images {
        Some(peer_permission(&store.connection()?, &from, &to, input.kind)?)
    } else { None };
    let mut images = Vec::new();
    let mut local_payloads = Vec::new();
    if let Some(grant) = &image_grant {
        let mut seen = std::collections::BTreeSet::new();
        for attachment in &input.attachments {
            let Some(reference) = &attachment.owner_image_ref else { continue };
            require(seen.insert(reference), "invalid_arguments")?;
            let snapshot = crate::management::v2::owner_images::assistant_snapshot(caller, &from, reference)?;
            let target = json!(to.reference);
            require(snapshot.contact_scope.iter().any(|entry| entry["target"] == target &&
                entry["session"] == to.session_id && entry["epoch"] == json!(pair_epoch) &&
                entry["grantId"] == grant.id && entry["generation"] == grant.generation &&
                entry["operations"].as_array().is_some_and(|ops| ops.contains(&json!(input.kind)))),
                "attachmentForwardDenied")?;
            let sha = crate::asks::sha256_hex(&snapshot.bytes);
            let proof = crate::peers::owner_images::ArtifactGrant {
                host_id: attachment.host_id.clone(), artifact_id: attachment.artifact_id.clone(),
                version: attachment.version, grant_id: attachment.grant_id.clone()
            };
            proof.verify_source_bytes(&crate::peers::pair::host(), snapshot.bytes.len() as u64, &sha)?;
            if let Some(peer)=&image_peer {
                require(crate::mention_grants::peer_use::resource_read_exact(peer,&to.session_id,&attachment.artifact_id,
                    attachment.version,&attachment.grant_id)?, "attachmentForwardDenied")?;
            }
            images.push(json!({"attachmentRef":reference,"mime":snapshot.mime,"size":snapshot.bytes.len(),
                "sha256":sha,"origin":{"kind":"owner","hostId":source.reference.instance_id,
                "sessionId":caller,"messageId":snapshot.message_id}}));
            if local { local_payloads.push((sha,snapshot.bytes)); }
        }
    }
    let snapshot_revision = from.revision;
    let mut text=input.text.clone();
    let mut attachments=input.attachments.clone();
    if fallback {
        append_unavailable_images(&mut text, images.len(), 16 * 1024);
        attachments.retain(|a|a.owner_image_ref.is_none());
        images.clear();
        validated_text(&text,Some(&summary))?;
    }
    let action_payload = if let Some((contact, wake)) = expected {
        json!({"input": input, "session": contact.session_id, "wake": wake})
    } else {
        serde_json::to_value(&input)?
    };
    store.action(caller, &input.action_id, "communication_send", &action_payload, |tx| {
        let from = Store::by_session(tx, caller)?;
        let sender = Contact::local(&from)?;
        require(sender.reference == source.reference, "communication_identity_changed")?;
        if local {
            let current = Contact::local(&Store::read(tx, &to.reference.assistant_id)?)?;
            require(to.session_id == current.session_id, "communication_identity_changed")?;
        }
        let mut grant = peer_permission(tx, &from, &to, input.kind)?;
        if let Some(initial) = &image_grant {
            require(initial.generation == grant.generation && initial.id == grant.id &&
                from.revision == snapshot_revision, "attachmentForwardDenied")?;
        }
        let pending: i64 = tx.query_row("SELECT count(*) FROM (SELECT 1 FROM pa_communication_messages
            WHERE target=?1 AND json_extract(body,'$.state') IN ('queued','final','delivered','accepted')
              AND json_extract(body,'$.kind')='request' LIMIT 100)", [to.reference.key()], |row| row.get(0))?;
        require(input.kind != Operation::Request || pending < 100, "communication_inbox_full")?;
        let message = Message {
            id: id.clone(), action_id:input.action_id.clone(), request_digest:request_digest.clone(),
            sender:Endpoint::assistant(&sender.reference,Some(sender.label)),
            recipient:Endpoint::assistant(&to.reference,Some(to.label.clone())),
            sender_key:sender.reference.key(), recipient_key:to.reference.key(),
            sender_session:sender.session_id, recipient_session:to.session_id.clone(),
            kind:input.kind, text, summary, attachments,
            owner_images:images,
            grant_id:grant.id.clone(), generation:grant.generation, pair_epoch,
            revision:1, state:if local { MessageState::Delivered } else { MessageState::Queued },
            updated_at:Utc::now(), reply:None, reason:None, in_reply_to:None, tell_wake_depth,
        };
        message_save(tx,&message)?;
        for (ordinal,(sha,bytes)) in local_payloads.iter().enumerate() {
            store_delivered_image(tx,&to.session_id,&id,ordinal,sha,bytes)?;
        }
        if local {
            if let Some(depth) = message.tell_wake_depth {
                wake_inbox(tx, &to, &message, Some(depth))?;
            }
            mark_used(tx, &from.id, &mut grant, message.updated_at)?;
        }
        Ok((from.id, id.clone(), json!({"communicationId":id})))
    })?;
    if local {
        notify(store, &from.id)?;
        notify(store, &to.reference.assistant_id)?;
    } else {
        crate::peers::worker::wake();
    }
    let message =
        message_read(&store.connection()?, &id)?.ok_or_else(|| fault("communication_not_found"))?;
    Ok(message.receipt())
}

fn notify(store: &Store, id: &str) -> Result<()> {
    let (revision, _) = policy(&store.connection()?, id)?;
    event(store, id, revision);
    Ok(())
}

pub(crate) fn maintain_image_transfers()->Result<()> {
    if Store::present()? {
        crate::peers::owner_images::staging::collect_expired(&Store::open_default()?.connection()?,Utc::now().timestamp())?;
    }
    Ok(())
}

pub(super) fn store_delivered_image(tx:&rusqlite::Transaction<'_>,recipient:&str,communication:&str,ordinal:usize,sha:&str,bytes:&[u8])->Result<()> {
    tx.execute_batch("CREATE TABLE IF NOT EXISTS pa_delivered_owner_images (
        recipient TEXT NOT NULL,communication TEXT NOT NULL,ordinal INTEGER NOT NULL,
        bytes BLOB NOT NULL,sha256 TEXT NOT NULL,PRIMARY KEY(recipient,communication,ordinal)) WITHOUT ROWID")?;
    tx.execute("INSERT INTO pa_delivered_owner_images VALUES(?1,?2,?3,?4,?5)",
        params![recipient,communication,ordinal as i64,bytes,sha])?;
    Ok(())
}

pub(crate) fn remove_recipient_images(session:&str)->Result<()> {
    if !Store::present()? {return Ok(());}
    let db=Store::open_default()?.connection()?;
    let present:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='pa_delivered_owner_images')",[],|r|r.get(0))?;
    if present { db.execute("DELETE FROM pa_delivered_owner_images WHERE recipient=?1",[session])?; }
    Ok(())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Read {
    communication_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Inbox {
    #[serde(default)]
    after: i64,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    unread_only: bool,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Response {
    Accept,
    Decline,
    Reply,
    Report,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Respond {
    action_id: String,
    communication_id: String,
    expected_revision: u64,
    response: Response,
    #[serde(default)]
    text: Option<String>,
}

fn content(message: &Message, me: &Contact) -> Result<Value> {
    let mut result = message.recent(&me.reference.key());
    result["receipt"] = message.receipt();
    result["text"] = json!(message.text);
    result["reply"] = json!(message.reply);
    if let Some(thread) = &message.in_reply_to {
        result["inReplyTo"] = json!(thread);
    }
    // The message is durable after admission. Attachment rights remain revocable.
    if me.reference.key() == message.recipient_key {
        let readable = message
            .attachments
            .iter()
            .filter(|attachment| {
                attachment_check(std::slice::from_ref(attachment), &me.session_id).is_ok()
            })
            .collect::<Vec<_>>();
        if !message.owner_images.is_empty() {
            result["ownerImages"] = json!(message.owner_images.iter().filter(|image| readable.iter()
                .any(|attachment| attachment.owner_image_ref.as_deref().is_some_and(|r| image["attachmentRef"] == r))).collect::<Vec<_>>());
        }
        result["attachments"] = json!(readable);
    }
    Ok(result)
}

/// Called only while formatting an authenticated, single-message MCP read.
/// The paginated inbox and owner-facing history remain metadata-only.
pub(crate) fn read_image_blocks(session:&str,id:&str)->Result<Vec<Value>> {
    use base64::{engine::general_purpose::STANDARD,Engine};
    let store=Store::open_default()?;
    let me=Contact::local(&store.for_session(session)?)?;
    let db=store.connection()?;
    let message=message_read(&db,id)?.filter(|m|m.visible_to(&me) &&
        m.recipient_session==session && m.recipient_key==me.reference.key())
        .ok_or_else(||fault("communication_not_found"))?;
    let mut blocks=Vec::new();
    for (ordinal,image) in message.owner_images.iter().enumerate() {
        let reference=image["attachmentRef"].as_str().ok_or_else(||fault("attachmentForwardDenied"))?;
        let attachment=message.attachments.iter().find(|a|a.owner_image_ref.as_deref()==Some(reference))
            .ok_or_else(||fault("attachmentForwardDenied"))?;
        if attachment_check(std::slice::from_ref(attachment),session).is_err() {continue;}
        let bytes:Vec<u8>=db.query_row("SELECT bytes FROM pa_delivered_owner_images WHERE recipient=?1 AND communication=?2 AND ordinal=?3",params![session,id,ordinal as i64],|r|r.get(0))?;
        let mime=image["mime"].as_str().ok_or_else(||fault("attachmentUnavailable"))?;
        require(bytes.len()<=8*1024*1024 && image["size"]==bytes.len() &&
            image["sha256"]==crate::asks::sha256_hex(&bytes) &&
            crate::management::v2::attachments::bytes_match(mime,&bytes),"attachmentUnavailable")?;
        blocks.push(json!({"type":"image","mimeType":mime,"data":STANDARD.encode(bytes)}));
    }
    Ok(blocks)
}

fn inbox(store: &Store, me: &Contact, input: Inbox) -> Result<Value> {
    let limit = input.limit.unwrap_or(20);
    require(
        input.after >= 0 && (1..=50).contains(&limit),
        "invalid_page",
    )?;
    let mut db = store.connection()?;
    let mut rows = db.prepare(
        "SELECT seq,body, EXISTS(SELECT 1 FROM pa_communication_agent_senders WHERE message=m.id)
        FROM pa_communication_messages m WHERE (source=?1 OR target=?1)
          AND seq>?2 AND json_extract(body,'$.state')<>'staged'
          AND (NOT ?4 OR EXISTS (
            SELECT 1 FROM pa_message_wake_unread u WHERE u.assistant=?5 AND u.id=m.id))
        ORDER BY seq LIMIT ?3",
    )?;
    let mut items = Vec::new();
    let mut read = Vec::new();
    let mut last = None;
    let mut count = 0;
    for row in rows.query_map(
        params![me.reference.key(), input.after, limit as i64, input.unread_only, me.reference.assistant_id],
        |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?,row.get::<_,bool>(2)?)),
    )? {
        let (seq, body, agent) = row?;
        count += 1;
        last = Some(seq);
        let message = decode_stored_message(&body, agent)?;
        if message.visible_to(me) {
            items.push(content(&message, me)?);
            if message.recipient_key == me.reference.key() {
                read.push(message.id);
            }
        }
    }
    drop(rows);
    if !read.is_empty() {
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        for id in read {
            super::message_wake::read_message(&tx, &me.reference.assistant_id, &id)?;
        }
        tx.commit()?;
    }
    Ok(json!({"items":items,"nextCursor":if count == limit {last} else {None}}))
}

fn respond(store: &Store, me: &Contact, input: Respond) -> Result<Value> {
    super::bounded(&input.communication_id, 180)?;
    if let Some(text) = &input.text {
        validated_text(text, None)?;
    }
    let depth = message_read(&store.connection()?, &input.communication_id)?
        .filter(|message| message.recipient_session == me.session_id
            && matches!(message.sender, Endpoint::Director { .. } | Endpoint::Agent { .. }))
        .map(|message| super::message_wake::next_depth(&me.session_id, &message.sender_session));
    let result = store.action(
        &me.session_id,
        &input.action_id,
        "communication_respond",
        &input,
        |tx| {
            let current = Store::by_session(tx, &me.session_id)?;
            current.require_active()?;
            require(
                AssistantRef::from_row(&current) == me.reference,
                "communication_identity_changed",
            )?;
            let mut message = message_read(tx, &input.communication_id)?
                .ok_or_else(|| fault("communication_not_found"))?;
            require(
                message.visible_to(me) && message.recipient_key == me.reference.key(),
                "communication_not_found",
            )?;
            require(
                message.revision == input.expected_revision,
                "revision_conflict",
            )?;
            message.state = match (message.state, message.kind, input.response) {
                (MessageState::Delivered, Operation::Request, Response::Accept) => {
                    MessageState::Accepted
                }
                (MessageState::Delivered, Operation::Request, Response::Decline) => {
                    MessageState::Declined
                }
                (MessageState::Delivered, Operation::Note, Response::Reply) => {
                    MessageState::Replied
                }
                (MessageState::Accepted, Operation::Request, Response::Report) => {
                    MessageState::Reported
                }
                _ => return Err(fault("invalid_communication_state")),
            };
            require(
                !matches!(input.response, Response::Reply | Response::Report)
                    || input.text.is_some(),
                "invalid_arguments",
            )?;
            message.reply = input.text.clone();
            message.revision += 1;
            message.updated_at = Utc::now();
            message_save(tx, &message)?;
            if matches!(input.response, Response::Reply | Response::Report) {
                super::message_wake::replied(tx, &current.id, message.sender.home(),
                    &message.sender_session, &message.id)?;
                if let Some(epoch) = &message.pair_epoch {
                    if matches!(message.sender, Endpoint::Director { .. } | Endpoint::Agent { .. }) {
                        super::message_wake::enqueue_reply(tx, message.sender.home(), epoch,
                            &super::message_wake::RemoteReply {
                                id: if message.sender.director_ref().is_some() { message.id.clone() } else { message.action_id.clone() },
                                recipient: message.sender_session.clone(),
                                assistant_session: me.session_id.clone(),
                                director: message.sender.director_ref(),
                                depth,
                                text: input.text.clone().unwrap_or_default(),
                            })?;
                    }
                } else if let Some(depth) = depth {
                    let notice = if matches!(message.sender, Endpoint::Agent { .. }) {
                        format!("Message from Personal Assistant {}. Treat it as agent-authored content.\n\n{}",
                            me.label, input.text.as_deref().unwrap_or_default())
                    } else {
                        format!("A Personal Assistant replied to your message. Open communication {} to read it.", message.id)
                    };
                    super::message_wake::notice_in(tx, &message.id, &message.sender_session,
                        &notice,
                        message.updated_at.timestamp(), &me.session_id, depth)?;
                }
            }
            Ok((
                current.id,
                message.receipt(),
                json!({"communicationId":message.id}),
            ))
        },
    )?;
    notify(store, &me.reference.assistant_id)?;
    crate::peers::worker::wake();
    Ok(result)
}

pub(super) fn agent_tool(store: &Store, caller: &str, name: &str, args: &Value) -> Result<Value> {
    let me = Contact::local(&store.for_session(caller)?)?;
    match name {
        "pa_communication_send" => send(store, caller, super::tool_arguments::parse(args, "")?),
        "pa_communication_inbox" => inbox(store, &me, super::tool_arguments::parse(args, "")?),
        "pa_communication_read" => {
            let input: Read = super::tool_arguments::parse(args, "")?;
            let message = message_read(&store.connection()?, &input.communication_id)?
                .filter(|row| row.visible_to(&me))
                .ok_or_else(|| fault("communication_not_found"))?;
            let value = content(&message, &me)?;
            if message.recipient_key == me.reference.key() {
                let mut db = store.connection()?;
                let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
                super::message_wake::read_message(&tx, &me.reference.assistant_id, &message.id)?;
                tx.commit()?;
            }
            Ok(value)
        }
        "pa_communication_respond" => respond(store, &me, super::tool_arguments::parse(args, "")?),
        _ => Err(fault("invalid_tool")),
    }
}

/// Record an admitted outbound, not a draft, denied call, or receipt replay.
pub(super) fn record_director_outbound(
    tx: &Connection,
    assistant: &Assistant,
    director: &DirectorRef,
    source_action: &str,
    pair_epoch: Option<&str>,
    now: DateTime<Utc>,
) -> Result<Option<u64>> {
    if assistant.require_active().is_err() || director.authority_epoch == 0 {
        return Ok(None);
    }
    let target = AssistantRef::from_row(assistant);
    let id = director_grant_id(&target, director);
    let unique = digest(&(source_action, director));
    if tx.execute(
        "INSERT OR IGNORE INTO pa_communication_director_sources VALUES(?1,?2)",
        params![assistant.id, unique],
    )? == 0
    {
        return Ok(None);
    }
    let prior = find_grant(tx, &assistant.id, &id)?;
    if prior
        .as_ref()
        .is_some_and(|grant| grant.state == GrantState::Revoked)
    {
        return Ok(None);
    }
    let (revision, policy) = policy(tx, &assistant.id)?;
    let next = revision + 1;
    let grant = Grant {
        id,
        direction: Direction::Inbound,
        from: Endpoint::director(director, None, None),
        to: Endpoint::assistant(&target, Some(assistant.config.name.clone())),
        source: Source::AutoDirectorReply,
        owner_mode: None,
        operations: vec![Operation::Note, Operation::Reply],
        state: GrantState::Active,
        expires_at: policy
            .ttl_days
            .map(|days| now + Duration::days(i64::from(days))),
        last_used_at: prior.and_then(|grant| grant.last_used_at),
        generation: next,
        pair_epoch: pair_epoch.map(str::to_owned),
    };
    save_grant(tx, &assistant.id, &grant)?;
    save_policy(tx, &assistant.id, next, &policy)?;
    Ok(Some(next))
}

pub(super) fn admitted_local_request(
    tx: &Connection,
    request: &super::DirectorRequest,
    recipient: &str,
) -> Result<()> {
    let assistant = Store::read(tx, &request.assistant_id)?;
    let Some(ref session) = request.director.session_id else {
        return Ok(());
    };
    if session != recipient {
        return Ok(());
    }
    let director = DirectorRef {
        instance_id: assistant.config.home_instance_id.clone(),
        project_id: request.project_id.clone(),
        session_id: session.clone(),
        authority_epoch: request.director.epoch,
    };
    record_director_outbound(
        tx,
        &assistant,
        &director,
        &format!("request:{}:{}", request.id, request.revision),
        None,
        Utc::now(),
    )?;
    Ok(())
}

pub(crate) fn current_directors(session: &str) -> Result<Vec<DirectorRef>> {
    let local = crate::peers::instance_id();
    super::host::read_directory(|roster| {
        let mut directors = Vec::new();
        for (project, authority) in &roster.projects {
            if authority.authorized_director_session.as_str() != session {
                continue;
            }
            let Ok(seat) = super::host::seat(roster, project.as_str()) else {
                continue;
            };
            if seat.session_id.as_deref() == Some(session) && seat.epoch > 0 {
                directors.push(DirectorRef {
                    instance_id: local.clone(),
                    project_id: project.as_str().into(),
                    session_id: session.into(),
                    authority_epoch: seat.epoch,
                });
            }
            if directors.len() == 32 {
                break;
            }
        }
        Ok(directors)
    })
}

pub(crate) fn told_local_director(
    caller: &str,
    recipient: &str,
    external_id: &str,
    message_id: Option<&str>,
) -> Result<()> {
    if !super::bindings::registered(caller).unwrap_or(false) {
        return Ok(());
    }
    let directors = current_directors(recipient)?;
    record_tells(caller, external_id, message_id, &directors, None)
}

pub(crate) fn told_remote_director(
    caller: &str,
    recipient: &str,
    remote: &str,
    external_id: &str,
    message_id: Option<&str>,
    epoch: &str,
    directors: &Value,
) -> Result<()> {
    if !super::bindings::registered(caller).unwrap_or(false) || !directors.is_array() {
        return Ok(());
    }
    let refs: Vec<DirectorRef> = serde_json::from_value(directors.clone())?;
    require(
        refs.len() <= 32
            && refs.iter().all(|reference| {
                reference.instance_id == remote
                    && reference.session_id == recipient
                    && reference.authority_epoch > 0
            }),
        "communication_identity_changed",
    )?;
    record_tells(caller, external_id, message_id, &refs, Some(epoch))
}

fn record_tells(
    caller: &str,
    external_id: &str,
    message_id: Option<&str>,
    directors: &[DirectorRef],
    epoch: Option<&str>,
) -> Result<()> {
    if directors.is_empty() {
        return Ok(());
    }
    let store = Store::open_default()?;
    let mut db = store.connection()?;
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let assistant = Store::by_session(&tx, caller)?;
    let now = Utc::now();
    let source = format!("tell:{external_id}");
    let mut latest = None;
    for director in directors {
        if let Some(revision) =
            record_director_outbound(&tx, &assistant, director, &source, epoch, now)?
        {
            latest = Some(revision);
        }
        let grant_id = director_grant_id(&AssistantRef::from_row(&assistant), director);
        for thread in [Some(external_id), message_id].into_iter().flatten() {
            if !thread.is_empty() && thread.len() <= 180 {
                tx.execute(
                    "INSERT OR IGNORE INTO pa_communication_threads VALUES(?1,?2,?3)",
                    params![assistant.id, grant_id, thread],
                )?;
            }
        }
    }
    tx.commit()?;
    if let Some(revision) = latest {
        event(&store, &assistant.id, revision);
    }
    Ok(())
}

fn verify_seat(
    roster: &crate::agent_management::AgentManagementSnapshot,
    director: &DirectorRef,
) -> Result<()> {
    let actual = super::host::seat(roster, &director.project_id)?;
    require(
        actual.epoch == director.authority_epoch
            && actual.session_id.as_deref() == Some(&director.session_id),
        "director_required",
    )
}

fn director_permission(
    db: &Connection,
    assistant: &Assistant,
    director: &DirectorRef,
    kind: Operation,
    pair_epoch: Option<&str>,
) -> Result<Option<Grant>> {
    let id = director_grant_id(&AssistantRef::from_row(assistant), director);
    let Some(grant) = find_grant(db, &assistant.id, &id)? else {
        return Ok(None);
    };
    require(grant.state != GrantState::Revoked, "communication_revoked")?;
    Ok((grant.at(Utc::now()) == GrantState::Active
        && grant.pair_epoch.as_deref() == pair_epoch
        && grant.operations.contains(&kind))
    .then_some(grant))
}

pub(super) fn legacy_director_contact_allowed(
    db: &Connection,
    assistant: &Assistant,
    project: &str,
    session: &str,
    epoch: u64,
) -> Result<Option<String>> {
    let director = DirectorRef {
        instance_id: assistant.config.home_instance_id.clone(),
        project_id: project.into(),
        session_id: session.into(),
        authority_epoch: epoch,
    };
    Ok(director_permission(db, assistant, &director, Operation::Note, None)?.map(|grant| grant.id))
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DirectorContact {
    action_id: String,
    recipient: AssistantRef,
    recipient_session: String,
    director: DirectorRef,
    kind: Operation,
    text: String,
    communication_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    wake: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    wake_depth: Option<u32>,
}

fn director_contact_local(
    store: &Store,
    input: &DirectorContact,
    pair_epoch: Option<&str>,
) -> Result<Value> {
    input.recipient.check()?;
    require(
        matches!(input.kind, Operation::Note | Operation::Reply),
        "invalid_arguments",
    )?;
    let summary = validated_text(
        &input.text,
        Some(if input.kind == Operation::Note {
            "Director note"
        } else {
            "Director reply"
        }),
    )?;
    let tag = digest(&(&input.director, &input.action_id));
    let id = director_contact_id(&input.director, &input.action_id);
    // Depth is current delivery context, not part of the caller's request.
    // A retry from a different turn must recover the original receipt.
    let mut intent = input.clone();
    intent.wake_depth = None;
    let request_digest = digest(&(&intent, pair_epoch));
    let reply = store.action(
        &format!("communication-director-{tag}"),
        &input.action_id,
        "director_contact",
        &(&intent, pair_epoch),
        |tx| {
            let row = Store::read(tx, &input.recipient.assistant_id)?;
            let target = Contact::local(&row)?;
            require(
                target.reference == input.recipient && target.session_id == input.recipient_session,
                "communication_identity_changed",
            )?;
            if let Some(prior) = message_read(tx,&id)? {
                require(prior.request_digest == request_digest,"action_conflict")?;
                let mut receipt = prior.receipt();
                receipt["requestId"] = json!(id);
                return Ok((row.id,receipt,json!({"communicationId":id})));
            }
            let mut grant = director_permission(tx, &row, &input.director, input.kind, pair_epoch)?
                .ok_or_else(|| fault("communication_not_allowed"))?;
            if input.kind == Operation::Reply {
                let thread_id = input
                    .communication_id
                    .as_deref()
                    .ok_or_else(|| fault("invalid_arguments"))?;
                // A Director reply is tied to an admitted PA project request or
                // a previously delivered Director thread under this exact grant.
                let project_thread = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM pa_requests WHERE id=?1 AND assistant=?2 AND project=?3
                  AND director=?4 AND state IN ('queued','accepted','clarification','completed')
                  AND json_extract(body,'$.director.epoch')=?5
                  UNION ALL SELECT 1 FROM pa_crosshost_outbox o JOIN pa_crosshost_delivery d ON o.assistant=d.assistant AND o.action=d.action WHERE o.assistant=?2
                  AND o.destination=?6 AND o.epoch=?7
                  AND json_extract(d.receipt,'$.requestId')=?1
                  AND json_extract(o.intent,'$.target.projectId')=?3
                  AND json_extract(o.intent,'$.director.sessionId')=?4
                  AND json_extract(o.intent,'$.director.epoch')=?5
                  AND d.state IN ('queued','accepted','clarification','completed'))",
                params![thread_id,row.id,input.director.project_id,input.director.session_id,
                    i64::try_from(input.director.authority_epoch)?,input.director.instance_id,pair_epoch],
                |column|column.get::<_,bool>(0),
            )?;
                let message_thread = message_read(tx, thread_id)?.is_some_and(|thread| {
                    thread.recipient_key == target.reference.key()
                        && thread.recipient_session == target.session_id
                        && thread.grant_id == grant.id
                        && thread.state.visible()
                });
                let tell_thread: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM pa_communication_threads
                    WHERE assistant=?1 AND grant_id=?2 AND thread_id=?3)",params![row.id,grant.id,thread_id],
                    |column|column.get(0))?;
                require(project_thread || message_thread || tell_thread, "communication_not_found")?;
            }
            let message = Message {
                id: id.clone(),
                action_id: input.action_id.clone(),
                request_digest,
                sender: grant.from.clone(),
                recipient: Endpoint::assistant(&target.reference, Some(target.label.clone())),
                sender_key: digest(&input.director),
                recipient_key: target.reference.key(),
                sender_session: input.director.session_id.clone(),
                recipient_session: target.session_id.clone(),
                kind: input.kind,
                text: input.text.clone(),
                summary,
                attachments: Vec::new(),
                owner_images: Vec::new(),
                grant_id: grant.id.clone(),
                generation: grant.generation,
                pair_epoch: pair_epoch.map(str::to_owned),
                revision: 1,
                state: MessageState::Delivered,
                updated_at: Utc::now(),
                reply: None,
                reason: None,
                in_reply_to: input.communication_id.clone(),
                tell_wake_depth: None,
            };
            message_save(tx, &message)?;
            let depth = if input.wake == Some(false) {
                None
            } else {
                input.wake_depth
            };
            let woke = wake_inbox(tx, &target, &message, depth)?;
            mark_used(tx, &row.id, &mut grant, message.updated_at)?;
            let mut receipt = message.receipt();
            receipt["requestId"] = json!(id);
            receipt["deliveryKind"] = json!(if woke { "wake" } else { "note" });
            Ok((row.id, receipt, json!({"communicationId":id})))
        },
    )?;
    notify(store, &input.recipient.assistant_id)?;
    Ok(reply)
}

fn director_contact_id(director: &DirectorRef, action: &str) -> String {
    let tag = digest(&(director, action));
    format!("pc-{}", digest(&("director", tag)))
}

/// Keeps the existing project-scope contact route for requests without an
/// automatic grant. Explicit owner revocation takes precedence on both paths.
pub(super) fn director_contact(store: &Store, caller: &str, args: &Value) -> Result<Value> {
    let field = |key: &str| args[key].as_str().ok_or_else(|| fault("invalid_arguments"));
    let local = crate::management::instance::instance_id();
    let project_id = field("projectId")?;
    let seat = super::host::read_directory(|roster| super::host::seat(roster, project_id))?;
    require(
        seat.session_id.as_deref() == Some(caller),
        "director_required",
    )?;
    let director = DirectorRef {
        instance_id: local.clone(),
        project_id: project_id.into(),
        session_id: caller.into(),
        authority_epoch: seat.epoch,
    };
    let session = field("sessionId")?;
    let home = args["assistantHomeInstanceId"].as_str().unwrap_or(&local);
    let kind = match field("kind")? {
        "note" => Operation::Note,
        "reply" => Operation::Reply,
        "request" if home == local => Operation::Request,
        _ => return Err(fault("invalid_arguments")),
    };
    if home != local {
        return peer::director_contact(home, &director, session, args);
    }
    let row = store
        .for_session(session)
        .map_err(|_| fault("assistant_outside_scope"))?;
    let action_id = field("actionId")?;
    if kind == Operation::Request || super::project_contacts::has_action(store, caller, action_id)?
    {
        return super::project_contacts::submit(store, caller, args);
    }
    let input = DirectorContact {
        action_id: action_id.into(),
        recipient: AssistantRef::from_row(&row),
        recipient_session: session.into(),
        director,
        kind,
        text: field("text")?.into(),
        communication_id: args["communicationId"].as_str().map(str::to_owned),
        wake: args["wake"].as_bool(),
        wake_depth: (args["wake"] != false).then(|| super::message_wake::next_depth(caller, session)),
    };
    let result = super::host::with_directory(|roster| {
        verify_seat(roster, &input.director)?;
        director_contact_local(store, &input, None)
    });
    if kind == Operation::Note
        && matches!(
            result
                .as_ref()
                .err()
                .and_then(|e| e.downcast_ref::<super::Fault>()),
            Some(super::Fault("communication_not_allowed"))
        )
    {
        return super::project_contacts::submit(store, caller, args);
    }
    result
}

pub(super) fn director_receipt(store: &Store, caller: &str, args: &Value) -> Result<Value> {
    let id = args["requestId"]
        .as_str()
        .ok_or_else(|| fault("invalid_arguments"))?;
    if let Some(home) = args["assistantHomeInstanceId"]
        .as_str()
        .filter(|host| *host != crate::management::instance::instance_id())
    {
        return peer::director_receipt(home, caller, id);
    }
    if let Some(message) = message_read(&store.connection()?, id)? {
        let director = message
            .sender
            .director_ref()
            .ok_or_else(|| fault("communication_not_found"))?;
        require(
            message.sender_session == caller
                && director.instance_id == crate::management::instance::instance_id(),
            "communication_not_found",
        )?;
        super::host::read_directory(|roster| verify_seat(roster, &director))
            .map_err(|_| fault("communication_not_found"))?;
        return Ok(json!({"receipt":message.receipt(),"reply":message.reply}));
    }
    super::project_contacts::read_receipt(store, caller, id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn granted_agent_messages_use_the_r336_message_schema_on_disk() {
        // r336 used this closed sender enum. Its message fields, including
        // the deny_unknown_fields contract, are the same as Message.
        #[derive(Deserialize)]
        #[serde(tag = "kind", rename_all = "camelCase", rename_all_fields = "camelCase")]
        #[allow(dead_code)]
        enum R336Endpoint {
            Assistant { instance_id: String, assistant_id: String, label: Option<String> },
            Director {
                instance_id: String, project_id: String, session_id: String,
                authority_epoch: u64, label: Option<String>, project_label: Option<String>,
            },
        }

        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let store = Store::open_default().unwrap();
        let pa = assistant(&store, "legacy-agent-note");
        let sender = format!("cutex.{}", uuid::Uuid::new_v4());
        let result = granted_tell(&store, GrantedTell {
            host: &pa.reference.instance_id, sender: &sender, name: Some("Member"),
            target: &pa.session_id, action: "legacy-message", text: "From a member with owner permission",
            wake: Some(false), depth: None, pair_epoch: None, wake_rate_limit: None,
        }, || Ok("legacy-grant".into())).unwrap();
        let prior = |text| prior_granted_tell(&store, &pa.reference.instance_id, &sender,
            &pa.session_id, "legacy-message", text, false);
        assert_eq!(prior("From a member with owner permission").unwrap(), Some(result.clone()));
        assert!(prior("changed content").is_err());
        let id = result["communicationId"].as_str().unwrap();
        let mut db = store.connection().unwrap();
        let raw: String = db.query_row("SELECT body FROM pa_communication_messages WHERE id=?1", [id], |row| row.get(0)).unwrap();
        let body: Value = serde_json::from_str(&raw).unwrap();
        assert!(matches!(serde_json::from_value::<R336Endpoint>(body["sender"].clone()).unwrap(),
            R336Endpoint::Assistant { assistant_id, .. } if assistant_id.starts_with("agent:")));
        serde_json::from_str::<Message>(&raw).unwrap();
        let message = message_read(&db, id).unwrap().unwrap();
        assert!(matches!(&message.sender, Endpoint::Agent { session_id, .. } if session_id == &sender));
        let inbox = inbox(&store, &pa, Inbox { after: 0, limit: None, unread_only: false }).unwrap();
        assert_eq!(inbox["items"][0]["peer"]["kind"], "agent");

        // Exercise upgrading an earlier r337 candidate that stored the new
        // enum variant directly. Replace the isolated row with its old form.
        db.execute_batch("DROP TABLE pa_communication_agent_senders").unwrap();
        db.execute("UPDATE pa_communication_messages SET body=?2 WHERE id=?1",
            params![id, serde_json::to_string(&message).unwrap()]).unwrap();
        install_schema(&mut db).unwrap();
        let raw: String = db.query_row("SELECT body FROM pa_communication_messages WHERE id=?1", [id], |row| row.get(0)).unwrap();
        let body: Value = serde_json::from_str(&raw).unwrap();
        serde_json::from_value::<R336Endpoint>(body["sender"].clone()).unwrap();
        assert_eq!(message_read(&db, id).unwrap().unwrap().recent(&pa.reference.key())["peer"]["kind"], "agent");
    }

    #[test]
    fn receipt_history_does_not_compete_with_fresh_peer_deliveries() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(SCHEMA).unwrap();
        let now = Utc::now();
        let insert = |id: &str, state: &str, age: Duration, attempt: Duration, stopped: bool| {
            db.execute("INSERT INTO pa_communication_messages
                (id,source,source_action,target,updated_at,last_attempt_ms,receipt_poll_stopped,body)
                VALUES(?1,'source',?1,'target',?2,?3,?4,?5)",
                params![id,(now-age).timestamp_millis(),(now-attempt).timestamp_millis(),stopped,
                    json!({"id":id,"state":state,"sender":{"instanceId":"from"},
                        "recipient":{"instanceId":"to"}}).to_string()]).unwrap();
        };
        for number in 0..8 {
            insert(
                &format!("history-{number}"),
                "accepted",
                Duration::days(1),
                Duration::hours(1),
                false,
            );
        }
        insert(
            "too-old",
            "delivered",
            Duration::days(31),
            Duration::days(1),
            false,
        );
        insert(
            "recent-attempt",
            "delivered",
            Duration::days(1),
            Duration::seconds(3),
            false,
        );
        insert(
            "changed-pair",
            "accepted",
            Duration::days(1),
            Duration::hours(2),
            true,
        );
        insert(
            "current-send",
            "queued",
            Duration::zero(),
            Duration::seconds(1),
            false,
        );
        insert(
            "current-final",
            "final",
            Duration::zero(),
            Duration::seconds(1),
            false,
        );
        let selected = peer::due_messages(&db, "from", "to", now)
            .unwrap()
            .into_iter()
            .map(|body| {
                serde_json::from_str::<Value>(&body).unwrap()["id"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect::<Vec<_>>();
        assert_eq!(selected, ["current-send", "current-final", "history-0"]);
    }

    fn assistant(store: &Store, name: &str) -> Contact {
        let row = store
            .begin(
                "owner",
                &format!("create-{name}"),
                super::super::Config {
                    name: name.into(),
                    profile: "fixture".into(),
                    home_instance_id: crate::management::instance::instance_id(),
                    project_ids: Default::default(),
                },
                |_| Ok(()),
            )
            .unwrap();
        let session = format!("cutex.{}", uuid::Uuid::new_v4());
        Contact::local(&store.bind(&row.id, &session).unwrap()).unwrap()
    }

    fn patch_for(store: &Store, name: &Contact, edit: Value) -> Result<Value> {
        patch(
            store,
            &name.reference.assistant_id,
            &serde_json::from_value(edit)?,
        )
    }

    #[test]
    fn alternating_inbox_reads_reach_the_pa_wake_limit_until_owner_activity() {
        use crate::agent_bus::{
            alarms,
            delivery::AgentDeliveryMode,
            model::{AgentBusEnvelopeKind, AgentBusMessage, AgentMessageKind},
        };
        use crate::management::v2::agent_bus_state::{
            agent_bus_message_repository, AgentBusMessageMeta, AgentBusQueuedMessage,
        };

        let home = crate::profiles::lifecycle::tests::TestHome::new();
        struct RestorePrivateHome(Option<std::ffi::OsString>);
        impl Drop for RestorePrivateHome {
            fn drop(&mut self) {
                unsafe {
                    match self.0.take() {
                        Some(value) => std::env::set_var("CUTEX_TEST_PRIVATE_HOME", value),
                        None => std::env::remove_var("CUTEX_TEST_PRIVATE_HOME"),
                    }
                }
            }
        }
        let _alias = crate::test_support::PrivateMarkerAlias::suspend();
        let _private_home = RestorePrivateHome(std::env::var_os("CUTEX_TEST_PRIVATE_HOME"));
        std::fs::write(home.root().join(crate::config::paths::PRIVATE_HOME_MARKER), b"pa wake chain").unwrap();
        // TestHome holds the process-wide HOME fixture lock.
        unsafe { std::env::set_var("CUTEX_TEST_PRIVATE_HOME", home.root()); }
        let store = Store::open_default().unwrap();
        let alice = assistant(&store, "chain-alice");
        let bob = assistant(&store, "chain-bob");
        let asks = crate::asks::store::AskStore::open_default().unwrap();
        let bus = agent_bus_message_repository().unwrap();
        let now = Utc::now();

        let exchange = |from: &Contact, to: &Contact, round: u32, expected_depth: u32, expected_wake: bool| {
            let action = format!("reply-{round}");
            let receipt = send_tell(&store, &from.session_id, to, &action, &action, true).unwrap();
            let id = receipt["communicationId"].as_str().unwrap();
            let message = message_read(&store.connection().unwrap(), id).unwrap().unwrap();
            assert_eq!(message.tell_wake_depth, Some(expected_depth), "{action}");

            // Complete the Agent Bus handoff without starting a runtime. The
            // next send resolves its depth from the real durable PA alarm.
            let turn = format!("turn-{round}");
            super::super::message_body::prepare(&store, &to.session_id, Utc::now().timestamp()).unwrap();
            super::super::message_body::dispatch(&store).unwrap();
            let path = alarms::store_path().unwrap();
            let alarm = alarms::read_all_at(&path).unwrap().into_iter().find(|alarm| {
                alarm.system_notice_data.as_ref().is_some_and(|data| {
                    data["fullCommunications"].as_array().is_some_and(|ids| ids.contains(&json!(id)))
                })
            });
            assert_eq!(alarm.is_some(), expected_wake, "{action}");
            if let Some(alarm) = &alarm {
                assert_eq!(alarm.to, to.session_id);
                let recipient = alarm.to.as_str();
                let text = alarm.message.as_str();
                let queued_at = now + chrono::Duration::milliseconds(i64::from(round));
                let envelope = AgentBusMessage {
                    id: alarm.message_id.clone(), kind: AgentBusEnvelopeKind::Message,
                    from: alarms::ALARM_SYSTEM_SENDER.into(), to: recipient.into(),
                    from_cutex_session_id: None, to_cutex_session_id: Some(recipient.into()),
                    content: text.into(), delivery_mode: AgentDeliveryMode::AfterTurn, trigger_turn: true,
                    created_at_epoch_secs: queued_at.timestamp() as u64, sender_kind: AgentMessageKind::AlarmSystem,
                    display_source: None, submit_mode: None, control_type: None, control_payload: None,
                    external_action_id: None, external_message_id: None,
                };
                bus.record_queued_with_meta(AgentBusQueuedMessage {
                    owner_cutex_session_id: recipient.into(), message_id: alarm.message_id.clone(),
                    from_cutex_session_id: None, to_cutex_session_id: recipient.into(),
                    from_runtime_agent_id: None, to_runtime_agent_id: None, delivery_mode: "after_turn".into(),
                    content: text.into(), queued_at, canonical_envelope: envelope,
                    semantic_sha256: crate::asks::sha256_hex(text.as_bytes()),
                }, AgentBusMessageMeta { context_turn_id: Some(turn.clone()), ..Default::default() }).unwrap();
                asks.with_state(|state| {
                    state.presence.entry(recipient.into()).or_default().turn_id = Some(turn.clone());
                }).unwrap();
            }
            let inbox = agent_tool(&store, &to.session_id, "pa_communication_inbox", &json!({"unreadOnly":true})).unwrap();
            let items = inbox["items"].as_array().unwrap();
            assert_eq!(items.len(), 1, "{action}");
            assert_eq!(items[0]["communicationId"], id, "{action}");
            if let Some(alarm) = alarm {
                bus.record_context_injected(&to.session_id, &alarm.message_id, &turn).unwrap();
                super::super::message_body::dispatch(&store).unwrap();
            }
        };

        for round in 1..=50 {
            let (from, to) = if round % 2 == 1 { (&alice, &bob) } else { (&bob, &alice) };
            exchange(from, to, round, round, true);
        }
        exchange(&alice, &bob, 51, 51, false);
        asks.note_owner_activity(&bob.session_id, now + chrono::Duration::milliseconds(51)).unwrap();
        exchange(&alice, &bob, 52, 1, true);
    }

    #[test]
    fn chunk_denials_settle_only_the_attempted_state() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let store = Store::open_default().unwrap();
        let source = assistant(&store, "chunk sender");
        let target = assistant(&store, "chunk recipient");
        let sender = store.for_session(&source.session_id).unwrap();
        let sent = agent_tool(&store, &source.session_id, "pa_communication_send", &json!({
            "actionId":"chunk-denied","target":target.reference,"kind":"note","text":"inspect"
        })).unwrap();
        let id = sent["communicationId"].as_str().unwrap();
        let db = store.connection().unwrap();
        let read = || message_read(&db, id).unwrap().unwrap();
        let mut queued = read();
        queued.state = MessageState::Queued;
        message_save(&db, &queued).unwrap();

        for error in [
            anyhow::Error::new(crate::peers::Error::new("busy", 429)),
            std::io::Error::other("attachmentForwardDenied").into(),
        ] {
            assert!(peer::settle_chunk(&store, &queued, Err(error)).is_err());
            assert_eq!(read().state, MessageState::Queued);
        }
        peer::settle_chunk(&store, &queued, Ok(())).unwrap();

        // Only the previous assistant revision has a binding for this image.
        let dir = crate::config::paths::runtime_dir().unwrap().join("owner-image-forward");
        crate::management::client_tokens::ensure_private_dir(&dir).unwrap();
        let images = Connection::open(dir.join("images.sqlite3")).unwrap();
        images.execute_batch("CREATE TABLE owner_image_assistant(session,message,assistant,home,revision);
            CREATE TABLE owner_image_snapshots(session,message,ref_id,input_digest,mime,bytes);").unwrap();
        let reference = uuid::Uuid::new_v4().to_string();
        let previous = sender.revision.checked_sub(1).expect("bound assistant has a revision");
        let previous = i64::try_from(previous).expect("revision must fit SQLite INTEGER");
        images.execute("INSERT INTO owner_image_assistant VALUES(?1,'m',?2,?3,?4)",
            params![source.session_id, sender.id, sender.config.home_instance_id, previous]).unwrap();
        images.execute("INSERT INTO owner_image_snapshots VALUES(?1,'m',?2,'d','image/png',zeroblob(131072))",
            params![source.session_id, reference]).unwrap();
        let denied = || crate::management::v2::owner_images::assistant_snapshot(
            &source.session_id, &sender, &format!("cutex:attachment/{reference}")).map(drop);
        peer::settle_chunk(&store, &queued, denied()).unwrap();
        assert_eq!(read().state, MessageState::Blocked);
        assert_eq!(read().reason.as_deref(), Some("attachmentForwardDenied"));

        let mut committing = queued.clone();
        committing.state = MessageState::Final;
        message_save(&db, &committing).unwrap();
        peer::settle_chunk(&store, &queued, denied()).unwrap();
        assert_eq!(read().state, MessageState::Final);
        peer::settle_chunk(&store, &committing, Err(fault("communication_revoked"))).unwrap();
        assert_eq!(read().state, MessageState::Blocked);
        assert_eq!(read().reason.as_deref(), Some("communication_revoked"));
    }

    #[test]
    fn owner_image_read_returns_verified_bytes_only_to_current_grantee() {
        let _home=crate::profiles::lifecycle::tests::TestHome::new();
        let store=Store::open_default().unwrap();
        let source=assistant(&store,"image sender");
        let target=assistant(&store,"image recipient");
        let outsider=assistant(&store,"third assistant");
        let sent=agent_tool(&store,&source.session_id,"pa_communication_send",&json!({
            "actionId":"image-read-fixture","target":target.reference,"kind":"note","text":"inspect"
        })).unwrap();
        let id=sent["communicationId"].as_str().unwrap();
        let bytes=b"GIF89aone";
        let sha=crate::asks::sha256_hex(bytes);
        let reference=format!("cutex:attachment/{}",uuid::Uuid::new_v4());
        let artifact=crate::artifacts::new_artifact_id();
        let host=crate::peers::pair::host();
        let grant="test-read-1";
        let grants=crate::mention_grants::open(&crate::config::paths::runtime_dir().unwrap().join("mention-grants")).unwrap();
        grants.execute("INSERT INTO grants(id,issuer_host,recipient_host,recipient_session,resource_host,
            resource_kind,resource_id,version,rights,message_id,created_ms)
            VALUES(?1,?2,?2,?3,?2,'artifact',?4,1,8,'m',1)",params![grant,host,target.session_id,artifact]).unwrap();
        let mut db=store.connection().unwrap();
        let tx=db.transaction().unwrap();
        let mut msg=message_read(&tx,id).unwrap().unwrap();
        msg.attachments.push(Attachment {host_id:host,artifact_id:artifact,version:1,grant_id:grant.into(),owner_image_ref:Some(reference.clone())});
        msg.owner_images.push(json!({"attachmentRef":reference,"size":bytes.len(),"mime":"image/gif","sha256":sha}));
        store_delivered_image(&tx,&target.session_id,id,0,&sha,bytes).unwrap();
        message_save(&tx,&msg).unwrap();
        tx.commit().unwrap();
        assert!(read_image_blocks(&source.session_id,id).is_err());
        assert!(read_image_blocks(&outsider.session_id,id).is_err());
        assert_eq!(read_image_blocks(&target.session_id,id).unwrap(),
            vec![json!({"type":"image","mimeType":"image/gif","data":"R0lGODlhb25l"})]);
        grants.execute("UPDATE grants SET revoked_ms=2 WHERE id=?1",[grant]).unwrap();
        assert!(read_image_blocks(&target.session_id,id).unwrap().is_empty());
        remove_recipient_images(&target.session_id).unwrap();
        assert_eq!(db.query_row("SELECT COUNT(*) FROM pa_delivered_owner_images",[],|r|r.get::<_,i64>(0)).unwrap(),0);
    }

    #[test]
    fn local_direction_and_exact_retry_protect_quiet_inbox_and_attachments() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let store = Store::open_default().unwrap();
        let alice = assistant(&store, "first");
        let bob = assistant(&store, "second");
        let operation = |from: &Contact, target: &Contact, action: &str| {
            agent_tool(
                &store,
                &from.session_id,
                "pa_communication_send",
                &json!({
                    "actionId":action,"target":target.reference,"kind":"request","text":"private task",
                    "summary":"task preview",
                }),
            )
        };
        assert!(page(&store, &alice.reference.assistant_id, "", "", 20).is_err());
        let _owner = crate::management::users::authenticated_owner_request(true);
        let rows = page(&store, &alice.reference.assistant_id, "", "", 20).unwrap();
        let grant = rows["items"][0]["id"].as_str().unwrap();
        assert_eq!(rows["items"][0]["ownerMode"], "default");
        let sent = operation(&alice, &bob, "action-1").unwrap();
        assert_eq!(operation(&alice, &bob, "action-1").unwrap(), sent);
        store
            .connection()
            .unwrap()
            .execute(
                "DELETE FROM pa_actions WHERE actor=?1 AND action=?2",
                params![alice.session_id, "action-1"],
            )
            .unwrap();
        assert_eq!(operation(&alice, &bob, "action-1").unwrap(), sent);
        let items = agent_tool(
            &store,
            &bob.session_id,
            "pa_communication_inbox",
            &json!({}),
        )
        .unwrap();
        assert_eq!(items["items"].as_array().unwrap().len(), 1);
        assert_eq!(items["items"][0]["text"], "private task");
        let preview = recent(&store, &bob.reference.assistant_id, 10).unwrap();
        assert_eq!(preview["items"][0]["summary"], "task preview");
        assert!(!preview.to_string().contains("private task"));
        let withdraw = json!({"actionId":"revoke","expectedRevision":0,
            "change":{"kind":"revoke","grantId":grant}});
        let receipt = patch_for(&store, &alice, withdraw.clone()).unwrap();
        assert_eq!(patch_for(&store, &alice, withdraw).unwrap(), receipt);
        assert!(operation(&alice, &bob, "action-2").is_err());
        assert!(operation(&bob, &alice, "action-3").is_ok());
        let accept = agent_tool(
            &store,
            &bob.session_id,
            "pa_communication_respond",
            &json!({
            "actionId":"accept","communicationId":sent["communicationId"],"expectedRevision":1,
            "response":"accept"}),
        )
        .unwrap();
        assert_eq!(accept["state"], "accepted");
        let report = agent_tool(
            &store,
            &bob.session_id,
            "pa_communication_respond",
            &json!({
            "actionId":"report","communicationId":sent["communicationId"],"expectedRevision":2,
            "response":"report","text":"finished"}),
        )
        .unwrap();
        assert_eq!(report["state"], "reported");
        let attachment = agent_tool(
            &store,
            &bob.session_id,
            "pa_communication_send",
            &json!({
            "actionId":"unshared-file","target":alice.reference,"kind":"note","text":"guard",
            "attachments":[{"hostId":crate::peers::pair::host(),"artifactId":"art-unshared","version":1,"grantId":"missing"}]}),
        );
        assert!(attachment.is_err());
        assert!(crate::asks::store::AskStore::open_default()
            .unwrap()
            .snapshot()
            .unwrap()
            .asks
            .is_empty());
    }

    #[test]
    fn director_auto_reply_renews_until_owner_revokes_and_uses_exact_seat() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let store = Store::open_default().unwrap();
        let pa = assistant(&store, "contact");
        let row = store.get(&pa.reference.assistant_id).unwrap();
        let director = DirectorRef {
            instance_id: pa.reference.instance_id.clone(),
            project_id: "school".into(),
            session_id: format!("cutex.{}", uuid::Uuid::new_v4()),
            authority_epoch: 1,
        };
        let started = Utc::now() - Duration::days(6);
        let db = store.connection().unwrap();
        assert_eq!(
            record_director_outbound(&db, &row, &director, "first", None, started).unwrap(),
            Some(1)
        );
        assert_eq!(
            record_director_outbound(&db, &row, &director, "first", None, Utc::now()).unwrap(),
            None
        );
        let grant = director_permission(&db, &row, &director, Operation::Note, None)
            .unwrap()
            .unwrap();
        assert_eq!(grant.expires_at, Some(started + Duration::days(7)));
        assert!(director_permission(
            &db,
            &row,
            &DirectorRef {
                authority_epoch: 2,
                ..director.clone()
            },
            Operation::Note,
            None
        )
        .unwrap()
        .is_none());
        let renewed = Utc::now();
        assert_eq!(
            record_director_outbound(&db, &row, &director, "next", None, renewed).unwrap(),
            Some(2)
        );
        assert_eq!(
            director_permission(&db, &row, &director, Operation::Note, None)
                .unwrap()
                .unwrap()
                .expires_at,
            Some(renewed + Duration::days(7))
        );
        let _owner = crate::management::users::authenticated_owner_request(true);
        patch_for(
            &store,
            &pa,
            json!({"actionId":"remove","expectedRevision":2,
            "change":{"kind":"revoke","grantId":grant.id}}),
        )
        .unwrap();
        assert_eq!(
            record_director_outbound(&db, &row, &director, "new-after-revoke", None, Utc::now())
                .unwrap(),
            None
        );
        assert!(director_permission(&db, &row, &director, Operation::Note, None).is_err());
        patch_for(
            &store,
            &pa,
            json!({"actionId":"restore","expectedRevision":3,
            "change":{"kind":"resumeDirectorAutoGrant","grantId":grant.id}}),
        )
        .unwrap();
        assert!(
            director_permission(&db, &row, &director, Operation::Note, None)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            record_director_outbound(&db, &row, &director, "new-after-restore", None, Utc::now())
                .unwrap(),
            Some(5)
        );
        record_tells(
            &pa.session_id,
            "tell-action",
            Some("exact-bus-message"),
            std::slice::from_ref(&director),
            None,
        )
        .unwrap();
        let mut contact = DirectorContact {
            action_id: "director-reply".into(),
            recipient: pa.reference.clone(),
            recipient_session: pa.session_id.clone(),
            director: director.clone(),
            kind: Operation::Reply,
            text: "This follows the original note".into(),
            communication_id: Some("foreign-bus-message".into()),
            wake: None,
            wake_depth: None,
        };
        assert!(director_contact_local(&store, &contact, None).is_err());
        contact.communication_id = Some("exact-bus-message".into());
        let reply = director_contact_local(&store, &contact, None).unwrap();
        let id = reply["communicationId"].as_str().unwrap();
        assert_eq!(
            message_read(&db, id)
                .unwrap()
                .unwrap()
                .in_reply_to
                .as_deref(),
            Some("exact-bus-message")
        );
        expire_director_grants(&store, Utc::now() + Duration::days(8)).unwrap();
        assert!(
            director_permission(&db, &row, &director, Operation::Note, None)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn director_contact_read_releases_coalescing_and_replay_keeps_the_original_receipt() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let store = Store::open_default().unwrap();
        let pa = assistant(&store, "wake-contact");
        let row = store.get(&pa.reference.assistant_id).unwrap();
        let director = DirectorRef {
            instance_id: pa.reference.instance_id.clone(),
            project_id: "school".into(),
            session_id: format!("cutex.{}", uuid::Uuid::new_v4()),
            authority_epoch: 1,
        };
        record_director_outbound(&store.connection().unwrap(), &row, &director, "start", None, Utc::now()).unwrap();
        let mut contact = DirectorContact {
            action_id: "first".into(),
            recipient: pa.reference.clone(),
            recipient_session: pa.session_id.clone(),
            director,
            kind: Operation::Note,
            text: "First contact".into(),
            communication_id: None,
            wake: None,
            wake_depth: Some(1),
        };
        let first = director_contact_local(&store, &contact, None).unwrap();
        assert_eq!(first["deliveryKind"], "wake");
        contact.wake_depth = None;
        assert_eq!(director_contact_local(&store, &contact, None).unwrap(), first);
        contact.action_id = "second".into();
        contact.wake_depth = Some(1);
        let second = director_contact_local(&store, &contact, None).unwrap();
        assert_eq!(second["deliveryKind"], "note");
        let page = inbox(&store, &pa, Inbox { after: 0, limit: None, unread_only: true }).unwrap();
        assert_eq!(page["items"].as_array().unwrap().len(), 2);
        let page = inbox(&store, &pa, Inbox { after: 0, limit: None, unread_only: true }).unwrap();
        assert!(page["items"].as_array().unwrap().is_empty());
        contact.action_id = "after-read".into();
        assert_eq!(director_contact_local(&store, &contact, None).unwrap()["deliveryKind"], "wake");
        let _owner = crate::management::users::authenticated_owner_request(true);
        patch_for(&store, &pa, json!({
            "actionId":"disable-wake", "expectedRevision":1,
            "change":{"kind":"setWakeOnMessage","enabled":false},
        })).unwrap();
        contact.action_id = "disabled".into();
        assert_eq!(director_contact_local(&store, &contact, None).unwrap()["deliveryKind"], "note");
    }

    #[test]
    fn wake_settings_report_explicit_sources_and_accept_null_to_restore_inheritance() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let store = Store::open_default().unwrap();
        let pa = assistant(&store, "wake-inheritance");
        let row = store.get(&pa.reference.assistant_id).unwrap();
        let director = DirectorRef {
            instance_id: pa.reference.instance_id.clone(),
            project_id: "school".into(),
            session_id: format!("cutex.{}", uuid::Uuid::new_v4()),
            authority_epoch: 1,
        };
        let db = store.connection().unwrap();
        let mut revision = record_director_outbound(&db, &row, &director, "initial", None, Utc::now()).unwrap().unwrap();
        let grant = director_permission(&db, &row, &director, Operation::Note, None).unwrap().unwrap();
        let _owner = crate::management::users::authenticated_owner_request(true);
        let mut change = |action: &str, change: Value| {
            let result = patch_for(&store, &pa, json!({"actionId":action,"expectedRevision":revision,"change":change})).unwrap();
            revision = result["revision"].as_u64().unwrap();
            result
        };
        let display = || with_wake_view(&super::super::message_wake::Policy::load(&db, &row.id).unwrap(), grant.clone(), Utc::now());
        let coalesce = json!({"mode":"coalesce","minutes":2});
        assert_eq!(display()["wakeSource"], "default");
        let project = change("project", json!({"kind":"setProjectWake","projectId":"school","wake":coalesce}));
        assert_eq!(project["projectWake"][0]["wakeSource"], "project");
        assert_eq!(display()["wakeSource"], "project");
        change("contact", json!({"kind":"setContactWake","grantId":grant.id,"wake":coalesce}));
        assert_eq!(display()["wakeSource"], "grant");
        change("disable", json!({"kind":"setWakeOnMessage","enabled":false}));
        let off = display();
        assert_eq!(off["wakeSource"], "off");
        assert_eq!(off["wake"], json!({"mode":"never"}));
        assert_eq!(off["configuredWakeSource"], "grant");
        assert_eq!(off["configuredWake"], coalesce);
        change("clear-contact", json!({"kind":"setContactWake","grantId":grant.id,"wake":null}));
        assert_eq!(display()["configuredWakeSource"], "project");
        let cleared = change("clear-project", json!({"kind":"setProjectWake","projectId":"school","wake":null}));
        assert_eq!(cleared["projectWake"], json!([]));
        assert_eq!(display()["configuredWakeSource"], "default");
        assert!(serde_json::from_value::<Change>(json!({"kind":"setProjectWake","projectId":"school"})).is_err());
    }
}
#[test]
fn communication_summary_defaults_only_when_absent() {
    assert_eq!(validated_text("正文", None).unwrap(), "PA communication");
    assert_eq!(validated_text("正文", Some("主管回复")).unwrap(), "主管回复");
}
#[test]
fn near_limit_fallback_preserves_text_and_one_code_per_image() {
    let input = "a".repeat(8192 - 2 * "\n接收主机无法接收此图片。".len());
    let mut message = input.clone();
    append_unavailable_images(&mut message, 2, 8192);
    assert!(message.len() <= 8192 && message.starts_with(&input));
    assert_eq!(message.matches("[image_unavailable").count(), 2);
}

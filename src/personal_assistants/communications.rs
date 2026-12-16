use super::{fault, require, Assistant, Store};
use anyhow::Result;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use chrono::{DateTime, Duration, Utc};
use rusqlite::{params, Connection, OptionalExtension};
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
}

impl Endpoint {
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
            "entry": grant.map(|grant| public_grant(grant, now)),
        });
        Ok((id.into(), result, json!({"communicationRevision":next})))
    })?;
    if let Some(revision) = result["revision"].as_u64() {
        event(store, id, revision);
    }
    Ok(result)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Contact {
    reference: AssistantRef,
    session_id: String,
    label: String,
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
    let mut cursor = String::new();
    let mut contacts = Vec::new();
    loop {
        let rows = store.list(&cursor, 100)?;
        contacts.extend(rows.iter().filter_map(|row| Contact::local(row).ok()));
        if rows.len() < 100 {
            return Ok(contacts);
        }
        cursor = rows.last().expect("full page").id.clone();
    }
}

pub(crate) fn page(store: &Store, id: &str, cursor: &str, limit: usize) -> Result<Value> {
    require(
        crate::management::users::caller_is_explicit_owner(),
        "owner_required",
    )?;
    let contacts = local_directory(store)?
        .into_iter()
        .chain(peer::directory()?)
        .collect::<Vec<_>>();
    let mut db = store.connection()?;
    let tx = db.transaction()?;
    let assistant = Store::read(&tx, id)?;
    let (revision, director_policy) = policy(&tx, id)?;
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
        .map(|grant| public_grant(grant, now))
        .collect::<Vec<_>>();
    Ok(
        json!({ "revision": revision, "directorReplyPolicy": director_policy, "items": items, "nextCursor": next }),
    )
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
        "SELECT body FROM pa_communication_messages WHERE id=?1",
        [id],
        |row| row.get::<_, String>(0),
    )
    .optional()?
    .map(|body| serde_json::from_str(&body))
    .transpose()
    .map_err(Into::into)
}

fn message_save(db: &Connection, message: &Message) -> Result<()> {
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
            serde_json::to_string(message)?
        ],
    )?;
    Ok(())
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
        "SELECT body FROM pa_communication_messages WHERE (source=?1 OR target=?1) AND updated_at>=?2 AND json_extract(body,'$.state')<>'staged'
        ORDER BY updated_at DESC,seq DESC LIMIT ?3",
    )?;
    let items = rows
        .query_map(
            params![
                key,
                (Utc::now() - Duration::days(30)).timestamp_millis(),
                limit as i64
            ],
            |row| row.get::<_, String>(0),
        )?
        .map(|body| {
            let message: Message = serde_json::from_str(&body?)?;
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

fn validated_text(text: &str, summary: Option<&str>) -> Result<String> {
    require(
        !text.trim().is_empty() && text.len() <= 16 * 1024 && !text.contains('\0'),
        "invalid_arguments",
    )?;
    let summary = summary.unwrap_or("PA communication");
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
    let id = format!(
        "pc-{}",
        digest(&(&source.reference, caller, &input.action_id))
    );
    if let Some(message) = message_read(&store.connection()?, &id)? {
        require(message.request_digest == digest(&input), "action_conflict")?;
        return Ok(message.receipt());
    }
    let to = lookup(store, &input.target)?;
    let local = source.reference.instance_id == to.reference.instance_id;
    let pair_epoch = if local {
        None
    } else {
        Some(peer::epoch(&to.reference.instance_id)?)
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
    store.action(caller, &input.action_id, "communication_send", &input, |tx| {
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
            id: id.clone(), action_id:input.action_id.clone(), request_digest:digest(&input),
            sender:Endpoint::assistant(&sender.reference,Some(sender.label)),
            recipient:Endpoint::assistant(&to.reference,Some(to.label.clone())),
            sender_key:sender.reference.key(), recipient_key:to.reference.key(),
            sender_session:sender.session_id, recipient_session:to.session_id.clone(),
            kind:input.kind, text, summary, attachments,
            owner_images:images,
            grant_id:grant.id.clone(), generation:grant.generation, pair_epoch,
            revision:1, state:if local { MessageState::Delivered } else { MessageState::Queued },
            updated_at:Utc::now(), reply:None, reason:None, in_reply_to:None,
        };
        message_save(tx,&message)?;
        for (ordinal,(sha,bytes)) in local_payloads.iter().enumerate() {
            store_delivered_image(tx,&to.session_id,&id,ordinal,sha,bytes)?;
        }
        if local {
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
    let db = store.connection()?;
    let mut rows = db.prepare(
        "SELECT seq,body FROM pa_communication_messages WHERE (source=?1 OR target=?1) AND seq>?2 AND json_extract(body,'$.state')<>'staged'
        ORDER BY seq LIMIT ?3",
    )?;
    let mut items = Vec::new();
    let mut last = None;
    let mut count = 0;
    for row in rows.query_map(
        params![me.reference.key(), input.after, limit as i64],
        |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)),
    )? {
        let (seq, body) = row?;
        count += 1;
        last = Some(seq);
        let message: Message = serde_json::from_str(&body)?;
        if message.visible_to(me) {
            items.push(content(&message, me)?);
        }
    }
    Ok(json!({"items":items,"nextCursor":if count == limit {last} else {None}}))
}

fn respond(store: &Store, me: &Contact, input: Respond) -> Result<Value> {
    super::bounded(&input.communication_id, 180)?;
    if let Some(text) = &input.text {
        validated_text(text, None)?;
    }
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
            content(&message, &me)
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
    let local = crate::management::instance::instance_id();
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
) -> Result<()> {
    let director = DirectorRef {
        instance_id: assistant.config.home_instance_id.clone(),
        project_id: project.into(),
        session_id: session.into(),
        authority_epoch: epoch,
    };
    director_permission(db, assistant, &director, Operation::Note, None)?;
    Ok(())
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
    let id = format!("pc-{}", digest(&("director", &tag)));
    let request_digest = digest(&(input, pair_epoch));
    let reply = store.action(
        &format!("communication-director-{tag}"),
        &input.action_id,
        "director_contact",
        &(input, pair_epoch),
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
                recipient: Endpoint::assistant(&target.reference, Some(target.label)),
                sender_key: digest(&input.director),
                recipient_key: target.reference.key(),
                sender_session: input.director.session_id.clone(),
                recipient_session: target.session_id,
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
            };
            message_save(tx, &message)?;
            mark_used(tx, &row.id, &mut grant, message.updated_at)?;
            let mut receipt = message.receipt();
            receipt["requestId"] = json!(id);
            Ok((row.id, receipt, json!({"communicationId":id})))
        },
    )?;
    notify(store, &input.recipient.assistant_id)?;
    Ok(reply)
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
        assert!(page(&store, &alice.reference.assistant_id, "", 20).is_err());
        let _owner = crate::management::users::authenticated_owner_request(true);
        let rows = page(&store, &alice.reference.assistant_id, "", 20).unwrap();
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

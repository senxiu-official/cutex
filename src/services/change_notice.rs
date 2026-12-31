use super::store::{Caller, Registry, ServiceRecord, ServicesError, ServicesResult};
use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;
use std::cell::RefCell;

pub const SOURCE: &str = "cutex-services";
pub const CONTROL: &str = "cutex.services.changed.v1";
pub const EVENT: &str = "SERVICE_CHANGED";
const WINDOW: TimeDelta = TimeDelta::seconds(30);
/// Notices of one actor to one recipient for different services wait for
/// each other (each still has its own 30 s window), at most this long after
/// their first change, so a burst of edits reads as one message.
const MAX_HOLD: TimeDelta = TimeDelta::seconds(120);
/// At most this many service notices, and about this many bytes of changes,
/// in one merged message (schemaVersion 2).
const MERGE_MAX: usize = 8;
const MERGE_BYTES: usize = 32_000;
const MIN_SECRET_CHARS: usize = 6;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Actor {
    kind: ActorKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    name: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum ActorKind {
    Owner,
    Agent,
    PersonalAssistant,
}

thread_local! {
    static ACTOR: RefCell<Option<Actor>> = const { RefCell::new(None) };
}

pub(super) fn with_actor<T>(caller: &Caller, run: impl FnOnce() -> T) -> T {
    struct Restore(Option<Actor>);
    impl Drop for Restore {
        fn drop(&mut self) { ACTOR.with(|slot| *slot.borrow_mut() = self.0.take()); }
    }
    let actor = Actor::for_caller(caller);
    let _restore = Restore(ACTOR.with(|slot| slot.replace(Some(actor))));
    run()
}

impl Actor {
    pub(super) fn for_caller(caller: &Caller) -> Self {
        let Caller::Agent {
            cutex_session_id: id,
            ..
        } = caller
        else {
            return Self {
                kind: ActorKind::Owner,
                id: None,
                name: "Owner (UI)".into(),
            };
        };
        if let Some(actor) = ACTOR.with(|slot| slot.borrow().as_ref()
            .filter(|actor| actor.id.as_ref() == Some(id)).cloned()) {
            return actor;
        }
        let (kind, name) = crate::personal_assistants::Store::open_default()
            .ok()
            .and_then(|store| store.for_session(id).ok())
            .map(|pa| (ActorKind::PersonalAssistant, pa.config.name))
            .unwrap_or_else(|| {
                let name = crate::session::store::shared_session_row(id)
                    .ok()
                    .flatten()
                    .and_then(|row| {
                        row.formal_agent_name
                            .as_ref()
                            .or(row.display_name_hint.as_ref())
                            .or(row.thread_name.as_ref())
                            .cloned()
                    })
                    .unwrap_or_else(|| id.clone());
                (ActorKind::Agent, name)
            });
        Self {
            kind,
            id: Some(id.clone()),
            name,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Action {
    Update,
    Restart,
    Start,
    Stop,
    Wake,
    Unregister,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Change {
    pub action: Action,
    pub at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    authorization: Option<String>,
    before: Map<String, Value>,
    after: Map<String, Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    withheld_fields: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Service {
    slug: String,
    name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    project_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Notice {
    pub id: String,
    pub recipient: String,
    pub ready_at: DateTime<Utc>,
    registration: String,
    service: Service,
    actor: Actor,
    pub changes: Vec<Change>,
}

impl Notice {
    pub fn wake(&self) -> bool {
        false
    }

    pub fn payload(&self) -> Value {
        json!({"schemaVersion":1,"type":EVENT,"service":self.service,"actor":self.actor,"changes":self.changes})
    }
}

pub(crate) fn validate_reason(reason: Option<&str>) -> ServicesResult<()> {
    if reason
        .is_some_and(|reason| reason.chars().count() > 500 || reason.chars().any(char::is_control))
    {
        return Err(ServicesError::bad_request(
            "reason must be up to 500 visible characters",
        ));
    }
    Ok(())
}

pub(super) fn eligible(record: &ServiceRecord, caller: &Caller) -> bool {
    record.owner_cutex_session_id.as_deref().is_some_and(|id| {
        crate::agent_bus::routing::is_full_durable_cutex_session_id(id)
            && !matches!(caller, Caller::Agent { cutex_session_id, .. } if cutex_session_id == id)
    })
}

fn redact_token(value: &str, secret: &str) -> String {
    let token = |c: char| c.is_alphanumeric() || c == '_';
    let mut out = String::with_capacity(value.len());
    let mut copied = 0;
    for (start, matched) in value.match_indices(secret) {
        let end = start + matched.len();
        if !value[..start].chars().next_back().is_some_and(token)
            && !value[end..].chars().next().is_some_and(token)
        {
            out.push_str(&value[copied..start]);
            out.push_str("[redacted]");
            copied = end;
        }
    }
    out.push_str(&value[copied..]);
    out
}

fn redacted(mut value: String, before: &ServiceRecord, after: Option<&ServiceRecord>) -> String {
    let mut secrets: Vec<_> = std::iter::once(before)
        .chain(after)
        .flat_map(|record| record.env.values())
        .filter(|value| value.chars().count() >= MIN_SECRET_CHARS)
        .collect();
    secrets.sort_unstable_by_key(|value| std::cmp::Reverse(value.len()));
    for secret in secrets {
        value = redact_token(&value, secret);
    }
    value.chars().take(2048).collect()
}

fn recipient_may_manage(record: &ServiceRecord, recipient: &str) -> bool {
    super::store::may_manage(
        record,
        &Caller::Agent {
            cutex_session_id: recipient.to_owned(),
            project_id: if record.owner_scope == super::store::ServiceOwnerScope::Project {
                super::agent_api::caller_project(recipient)
            } else {
                None
            },
        },
    )
}

impl Change {
    fn withhold_launch_fields(&mut self) {
        for key in ["command", "cwd"] {
            let removed = self.before.remove(key).is_some() | self.after.remove(key).is_some();
            if removed {
                self.withheld_fields.push(key.into());
            }
        }
    }
}

fn changes(
    before: &ServiceRecord,
    after: Option<&ServiceRecord>,
    action: Action,
) -> (Map<String, Value>, Map<String, Value>) {
    let mut old = Map::new();
    let mut new = Map::new();
    let state = |record: &ServiceRecord| {
        if record.stopped {
            "stopped"
        } else if record.stopped_idle_at.is_some() {
            "stoppedIdle"
        } else {
            "enabled"
        }
    };
    if let Some(after) = after {
        let mut field = |name: &str, a: Value, b: Value| {
            if a != b {
                old.insert(name.into(), a);
                new.insert(name.into(), b);
            }
        };
        field("state", json!(state(before)), json!(state(after)));
        field(
            "displayName",
            json!(before.display_name),
            json!(after.display_name),
        );
        field("runtime", json!(before.runtime), json!(after.runtime));
        field("port", json!(before.port), json!(after.port));
        field("path", json!(before.path), json!(after.path));
        field("lifetime", json!(before.lifetime), json!(after.lifetime));
        field(
            "idleStopPreset",
            json!(before.idle_stop_preset),
            json!(after.idle_stop_preset),
        );
        field(
            "idleTtlMinutes",
            json!(before.idle_ttl_minutes),
            json!(after.idle_ttl_minutes),
        );
        field(
            "ownerScope",
            json!(before.owner_scope),
            json!(after.owner_scope),
        );
        field(
            "ownerCutexSessionId",
            json!(before.owner_cutex_session_id),
            json!(after.owner_cutex_session_id),
        );
        field(
            "projectId",
            json!(before.project_id),
            json!(after.project_id),
        );
        field("archived", json!(before.archived), json!(after.archived));
        field("command", json!(before.command), json!(after.command));
        field("cwd", json!(before.cwd), json!(after.cwd));
        let keys: BTreeSet<_> = before
            .env
            .keys()
            .chain(after.env.keys())
            .filter(|key| before.env.get(*key) != after.env.get(*key))
            .collect();
        if !keys.is_empty() {
            old.insert(
                "envKeys".into(),
                json!(
                    keys.iter()
                        .filter(|key| before.env.contains_key(**key))
                        .collect::<Vec<_>>()
                ),
            );
            new.insert(
                "envKeys".into(),
                json!(
                    keys.iter()
                        .filter(|key| after.env.contains_key(**key))
                        .collect::<Vec<_>>()
                ),
            );
        }
        for fields in [&mut old, &mut new] {
            for key in ["command", "cwd", "displayName", "path"] {
                if let Some(value) = fields.get_mut(key) {
                    redact_json(value, before, after);
                }
            }
        }
    } else if action == Action::Unregister {
        old.insert("registered".into(), json!(true));
        new.insert("registered".into(), json!(false));
    }
    (old, new)
}

fn redact_json(value: &mut Value, before: &ServiceRecord, after: &ServiceRecord) {
    match value {
        Value::String(text) => *text = redacted(std::mem::take(text), before, Some(after)),
        Value::Array(items) => items
            .iter_mut()
            .for_each(|value| redact_json(value, before, after)),
        _ => {}
    }
}

pub(super) fn record(
    registry: &mut Registry,
    before: &ServiceRecord,
    after: Option<&ServiceRecord>,
    actor: &Actor,
    action: Action,
    reason: Option<&str>,
    now: DateTime<Utc>,
    director: Option<&str>,
) {
    let Some(recipient) = before.owner_cutex_session_id.as_ref() else {
        return;
    };
    let (old, new) = changes(before, after, action);
    if action == Action::Update && old.is_empty() {
        return;
    }
    let mut change = Change {
        action,
        at: now,
        authorization: Some(match actor.kind {
            ActorKind::Owner => "owner",
            _ if actor.id.as_deref() == director => "director",
            ActorKind::PersonalAssistant => "personalAssistantTier",
            _ => "projectAuthority",
        }.into()),
        before: old,
        after: new,
        withheld_fields: Vec::new(),
        reason: reason.map(|text| redacted(text.to_owned(), before, after)),
    };
    if after.is_some_and(|after| before.env != after.env) {
        change.withhold_launch_fields();
    }
    for recipient in std::iter::once(recipient.as_str()).chain(director.filter(|id| {
        *id != recipient.as_str() && Some(*id) != actor.id.as_deref()
    })) {
        enqueue_notice(registry, before, after, actor, now, recipient, change.clone());
    }
}

fn enqueue_notice(registry: &mut Registry, before: &ServiceRecord, after: Option<&ServiceRecord>,
    actor: &Actor, now: DateTime<Utc>, recipient: &str, change: Change) {
    let action = change.action;
    if let Some(group) = registry
        .pending_service_notices
        .iter_mut()
        .rev()
        .find(|group| {
            group.ready_at > now
                && group.registration == before.created_at
                && group.service.slug == before.slug
                && group.recipient == *recipient
                && group.actor == *actor
                && group.changes.len() < 16
                && serde_json::to_vec(&group.changes).map_or(usize::MAX, |v| v.len()) < 20_000
        })
    {
        group.changes.push(change);
        if action == Action::Unregister {
            group.ready_at = now;
        }
        return;
    }
    registry.pending_service_notices.push(Notice {
        id: format!("service-change-{}", uuid::Uuid::new_v4()),
        recipient: recipient.into(),
        ready_at: if action == Action::Unregister {
            now
        } else {
            now + WINDOW
        },
        registration: before.created_at.clone(),
        service: Service {
            slug: before.slug.clone(),
            name: redacted(before.display_name.clone(), before, after),
            project_id: before.project_id.clone(),
        },
        actor: actor.clone(),
        changes: vec![change],
    });
    align_ready(&mut registry.pending_service_notices, recipient, actor, now);
}

/// One actor's changes to several services for one recipient become ready
/// together (the latest window among them, capped at MAX_HOLD after each
/// notice's first change), so `drain` merges them into one message. A
/// notice already due is never touched.
fn align_ready(notices: &mut [Notice], recipient: &str, actor: &Actor, now: DateTime<Utc>) {
    let waiting = |notice: &Notice| notice.recipient == recipient && notice.actor == *actor && notice.ready_at > now;
    let Some(latest) = notices.iter().filter(|notice| waiting(notice)).map(|notice| notice.ready_at).max() else {
        return;
    };
    for notice in notices.iter_mut().filter(|notice| waiting(notice)) {
        let first = notice.changes.first().map_or(now, |change| change.at);
        notice.ready_at = latest.min(first + MAX_HOLD).max(notice.ready_at);
    }
}

use crate::agent_bus::{
    delivery::AgentDeliveryMode,
    model::{AgentBusEnvelopeKind, AgentBusMessage, AgentMessageKind},
};
use crate::management::v2::agent_bus_state::{AgentBusMessageRepository, AgentBusQueuedMessage};

pub fn is_notice(message: &AgentBusMessage) -> bool {
    message.control_type.as_deref() == Some(CONTROL)
}

pub fn model_text(message: &AgentBusMessage) -> anyhow::Result<String> {
    anyhow::ensure!(
        is_notice(message)
            && message.from == SOURCE
            && message.from_cutex_session_id.is_none()
            && message.to_cutex_session_id.is_some()
            && message.kind == AgentBusEnvelopeKind::Message
            && message.sender_kind.is_agent()
            && message.external_message_id.as_deref() == Some(message.id.as_str())
            && message.id.starts_with("service-change-")
            && matches!(
                message.delivery_mode,
                AgentDeliveryMode::Passive | AgentDeliveryMode::AfterTurn
            ),
        "invalid service-change notice provenance"
    );
    let payload: Value = serde_json::from_str(&message.content)?;
    anyhow::ensure!(
        payload["type"] == EVENT
            && (payload["schemaVersion"] == 1
                || (payload["schemaVersion"] == 2 && payload["services"].is_array()))
            && message.control_payload.as_ref() == Some(&payload),
        "invalid service-change notice payload"
    );
    Ok(format!(
        "Message Type: {EVENT}\nSender: {SOURCE}\nPayload:\n{}",
        message.content
    ))
}

/// The payload of one or more notices of one actor to one recipient: a
/// single notice keeps schemaVersion 1; several (different services) become
/// schemaVersion 2 with `services: [{service, changes}]` and the merged
/// notice ids (a replay after a crash finds them through the first id).
fn group_payload(group: &[Notice]) -> Value {
    match group {
        [single] => single.payload(),
        _ => json!({
            "schemaVersion": 2,
            "type": EVENT,
            "actor": group[0].actor,
            "services": group.iter().map(|notice| json!({"service": notice.service, "changes": notice.changes})).collect::<Vec<_>>(),
            "noticeIds": group.iter().map(|notice| notice.id.as_str()).collect::<Vec<_>>(),
        }),
    }
}

/// The notice ids a recorded message carries (a merged one lists them).
fn recorded_ids(id: &str, content: &str) -> Vec<String> {
    serde_json::from_str::<Value>(content)
        .ok()
        .and_then(|payload| {
            payload["noticeIds"].as_array().map(|ids| {
                ids.iter().filter_map(Value::as_str).map(str::to_owned).collect::<Vec<_>>()
            })
        })
        .filter(|ids| ids.iter().any(|known| known == id))
        .unwrap_or_else(|| vec![id.to_owned()])
}

fn queued_group(group: &[Notice]) -> anyhow::Result<AgentBusQueuedMessage> {
    let first = group.first().ok_or_else(|| anyhow::anyhow!("empty service notice group"))?;
    anyhow::ensure!(
        group.iter().all(|notice| notice.recipient == first.recipient && notice.actor == first.actor),
        "a merged service notice has one recipient and one actor"
    );
    first.queued_with(group_payload(group))
}

impl Notice {
    fn queued_with(&self, payload: Value) -> anyhow::Result<AgentBusQueuedMessage> {
        let delivery_mode = if self.wake() {
            AgentDeliveryMode::AfterTurn
        } else {
            AgentDeliveryMode::Passive
        };
        let content = payload.to_string();
        let at = self
            .changes
            .first()
            .ok_or_else(|| anyhow::anyhow!("service notice has no changes"))?
            .at;
        let message = AgentBusMessage {
            id: self.id.clone(),
            kind: AgentBusEnvelopeKind::Message,
            from: SOURCE.into(),
            to: self.recipient.clone(),
            from_cutex_session_id: None,
            to_cutex_session_id: Some(self.recipient.clone()),
            content: content.clone(),
            trigger_turn: delivery_mode.trigger_turn(),
            delivery_mode,
            created_at_epoch_secs: at.timestamp().max(0) as u64,
            sender_kind: AgentMessageKind::Agent,
            display_source: Some(SOURCE.into()),
            submit_mode: None,
            control_type: Some(CONTROL.into()),
            control_payload: Some(payload),
            external_action_id: None,
            external_message_id: Some(self.id.clone()),
        };
        let params =
            crate::app_server::bus_bridge::inter_agent_params("", "", &self.recipient, &message)?;
        Ok(AgentBusQueuedMessage {
            owner_cutex_session_id: self.recipient.clone(),
            message_id: self.id.clone(),
            from_cutex_session_id: None,
            to_cutex_session_id: self.recipient.clone(),
            from_runtime_agent_id: None,
            to_runtime_agent_id: None,
            queued_at: at,
            content,
            delivery_mode: message.delivery_mode.event_label().into(),
            semantic_sha256: crate::app_server::bus_bridge::inter_agent_semantic_sha256(&params),
            canonical_envelope: message,
        })
    }
}

/// No runtime lookup is necessary. The durable inbox owns redelivery, even
/// while the registrant is offline or archived.
///
/// Ready notices of one actor to one recipient are merged into one message
/// (`group_payload`). The host's `agentBus.operationNotices.serviceChanges`
/// switch is read once per pass, outside the service store: off, a ready
/// notice is dropped instead of queued (decided when it becomes ready; one
/// already recorded on the Bus is never touched).
pub fn drain(
    store: &super::store::ServiceStore,
    repo: &AgentBusMessageRepository,
    now: DateTime<Utc>,
) -> anyhow::Result<usize> {
    drain_with(store, repo, now, crate::config::agent_bus::current().operation_notices.service_changes)
}

fn drain_with(
    store: &super::store::ServiceStore,
    repo: &AgentBusMessageRepository,
    now: DateTime<Utc>,
    send: bool,
) -> anyhow::Result<usize> {
    let registry = store.load()?;
    let ready: Vec<_> = registry
        .pending_service_notices
        .into_iter()
        .filter(|notice| notice.ready_at <= now)
        .take(64)
        .collect();
    let mut committed = BTreeSet::new();
    // A crash after the Bus commit can leave the outbox rows behind. Their
    // frozen payload must not be recomputed on replay: a recorded message
    // (merged or not) settles every notice it carries.
    for notice in &ready {
        if let Some(recorded) = repo.snapshot_by_message_id(&notice.id)? {
            committed.extend(recorded_ids(&notice.id, &recorded.content));
        }
    }
    let mut groups: Vec<Vec<Notice>> = Vec::new();
    for mut notice in ready.into_iter().filter(|notice| !committed.contains(&notice.id)) {
        if !registry
            .services
            .get(&notice.service.slug)
            .is_some_and(|record| {
                record.created_at == notice.registration
                    && recipient_may_manage(record, &notice.recipient)
            })
        {
            for change in &mut notice.changes {
                change.withhold_launch_fields();
            }
        }
        let size = serde_json::to_vec(&notice.changes).map_or(MERGE_BYTES, |bytes| bytes.len());
        let joins = groups.iter_mut().rev().find(|group| {
            group[0].recipient == notice.recipient
                && group[0].actor == notice.actor
                && group.len() < MERGE_MAX
                && group.iter().map(|other| serde_json::to_vec(&other.changes).map_or(MERGE_BYTES, |bytes| bytes.len())).sum::<usize>() + size <= MERGE_BYTES
        });
        match joins {
            Some(group) => group.push(notice),
            None => groups.push(vec![notice]),
        }
    }
    for group in groups {
        let ids = group.iter().map(|notice| notice.id.clone());
        if !send {
            committed.extend(ids);
            continue;
        }
        match queued_group(&group).and_then(|queued| repo.record_queued(queued)) {
            Ok(_) => committed.extend(ids),
            Err(error) => eprintln!("service notice {}: {error:#}", group[0].id),
        }
    }
    if !committed.is_empty() {
        store.mutate(|registry| {
            registry
                .pending_service_notices
                .retain(|notice| !committed.contains(&notice.id));
            Ok(())
        })?;
    }
    Ok(committed.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::store::{RegisterRequest, ServiceStore, UpdateRequest};

    const REGISTRANT: &str = "cutex.018e0000-0000-7000-8000-0000a0000aaa";
    const OTHER: &str = "cutex.018e0000-0000-7000-8000-0000a0000bbb";

    fn fixture() -> (crate::profiles::lifecycle::tests::TestHome, ServiceStore) {
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        let store = ServiceStore::open_default()
            .unwrap()
            .with_port_probe(|_| true);
        store.register(serde_json::from_value::<RegisterRequest>(json!({
            "slug":"notice-web","runtime":"managed","command":"fixture",
            "ownerCutexSessionId":REGISTRANT,"lifetime":"persistent","env":{"TOKEN":"old_fixture_secret"}
        })).unwrap(), &Caller::Owner).unwrap();
        (home, store)
    }

    #[test]
    fn owner_actions_and_env_changes_are_visible_only_to_the_offline_registrant() {
        let (_home, store) = fixture();
        store.update("notice-web", serde_json::from_value::<UpdateRequest>(json!({
            "command":"fixture new_fixture_secret","env":{"TOKEN":"new_fixture_secret","FEATURE":"enabled"},
            "port":18176,"projectId":"fixture-project","ownerScope":"project",
            "reason":"change old_fixture_secret to new_fixture_secret"
        })).unwrap(), &Caller::Owner).unwrap();
        store.set_stopped("notice-web", true).unwrap();
        store.set_stopped("notice-web", false).unwrap();
        store
            .request_restart_with_reason("notice-web", &Caller::Owner, Some("refresh"))
            .unwrap();
        store
            .remove_with_reason("notice-web", &Caller::Owner, Some("cleanup"))
            .unwrap();

        let pending = store.load().unwrap().pending_service_notices;
        assert_eq!(pending.len(), 1);
        let notice = &pending[0];
        assert_eq!(notice.recipient, REGISTRANT);
        let payload = notice.payload();
        assert_eq!(payload["actor"]["kind"], "owner");
        assert_eq!(payload["service"]["slug"], "notice-web");
        assert_eq!(payload["changes"][0]["after"]["ownerScope"], "project");
        assert_eq!(payload["changes"][0]["after"]["port"], 18176);
        assert_eq!(payload["changes"][0]["before"]["envKeys"], json!(["TOKEN"]));
        assert_eq!(
            payload["changes"][0]["after"]["envKeys"],
            json!(["FEATURE", "TOKEN"])
        );
        assert!(!payload.to_string().contains("_fixture_secret"));
        assert!(payload["changes"][0]["after"].get("command").is_none());
        assert_eq!(payload["changes"][0]["withheldFields"], json!(["command"]));
        assert_eq!(
            notice.changes.iter().map(|c| c.action).collect::<Vec<_>>(),
            [
                Action::Update,
                Action::Stop,
                Action::Start,
                Action::Restart,
                Action::Unregister
            ]
        );
        assert_eq!(payload["changes"][3]["reason"], "refresh");
        assert_eq!(payload["changes"][4]["reason"], "cleanup");

        let repo_path = store.dir().join("fixture-bus");
        let repo = AgentBusMessageRepository::open(&repo_path).unwrap();
        assert_eq!(drain(&store, &repo, Utc::now()).unwrap(), 1);
        assert_eq!(drain(&store, &repo, Utc::now()).unwrap(), 0);
        drop(repo);
        let reopened = AgentBusMessageRepository::open(&repo_path).unwrap();
        let snapshot = reopened
            .snapshot_by_message_id(&notice.id)
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.state, "pending");
        assert_eq!(snapshot.to_cutex_session_id, REGISTRANT);
        assert_eq!(snapshot.from_cutex_session_id, None);
        assert_eq!(snapshot.delivery_mode, "passive");
        assert_eq!(
            reopened
                .canonical_message(&notice.id)
                .unwrap()
                .control_payload,
            Some(payload)
        );
    }

    #[test]
    fn self_actions_noops_and_probes_are_quiet_and_restart_requests_are_passive() {
        let (_home, store) = fixture();
        let self_caller = Caller::Agent {
            cutex_session_id: REGISTRANT.into(),
            project_id: None,
        };
        store.request_restart("notice-web", &self_caller).unwrap();
        store
            .update(
                "notice-web",
                UpdateRequest {
                    display_name: Some("mine".into()),
                    ..Default::default()
                },
                &self_caller,
            )
            .unwrap();
        store
            .update(
                "notice-web",
                UpdateRequest {
                    display_name: Some("mine".into()),
                    ..Default::default()
                },
                &Caller::Owner,
            )
            .unwrap();
        store.get("notice-web").unwrap();
        assert!(store.load().unwrap().pending_service_notices.is_empty());
        store.request_restart("notice-web", &Caller::Owner).unwrap();
        let notice = store.load().unwrap().pending_service_notices.remove(0);
        assert!(!notice.wake());
        assert_eq!(queued_group(std::slice::from_ref(&notice)).unwrap().delivery_mode, "passive");
    }

    #[test]
    fn personal_assistant_actor_is_resolved_from_its_authenticated_session() {
        let (_home, _services) = fixture();
        let store = crate::personal_assistants::Store::open_default().unwrap();
        let pa = store
            .begin(
                "owner",
                "change-notice-pa",
                crate::personal_assistants::Config {
                    name: "Desk helper".into(),
                    profile: "fixture".into(),
                    home_instance_id: crate::management::instance::instance_id(),
                    project_ids: Default::default(),
                },
                |_| Ok(()),
            )
            .unwrap();
        store.bind(&pa.id, OTHER).unwrap();
        let agent = |id: &str| Caller::Agent {
            cutex_session_id: id.into(),
            project_id: None,
        };
        assert_eq!(
            Actor::for_caller(&agent(OTHER)),
            Actor {
                kind: ActorKind::PersonalAssistant,
                id: Some(OTHER.into()),
                name: "Desk helper".into(),
            }
        );
        assert_eq!(Actor::for_caller(&agent(REGISTRANT)).kind, ActorKind::Agent);
    }

    #[test]
    fn redaction_respects_tokens_and_ignores_short_environment_values() {
        let (_home, store) = fixture();
        let mut before = store.get("notice-web").unwrap();
        before.env.insert("MODE".into(), "dev".into());
        assert_eq!(
            redacted(
                "dev old_fixture_secret (old_fixture_secret) old_fixture_secret_suffix".into(),
                &before,
                None
            ),
            "dev [redacted] ([redacted]) old_fixture_secret_suffix"
        );
    }

    #[test]
    fn launch_fields_are_withheld_if_the_registrant_loses_management_before_bus_commit() {
        let (_home, store) = fixture();
        store
            .update(
                "notice-web",
                serde_json::from_value::<UpdateRequest>(json!({
                    "command":"changed-launch fixture"
                }))
                .unwrap(),
                &Caller::Owner,
            )
            .unwrap();
        let notice = store.load().unwrap().pending_service_notices.remove(0);
        assert_eq!(
            notice.payload()["changes"][0]["after"]["command"],
            "changed-launch fixture"
        );
        store
            .update(
                "notice-web",
                UpdateRequest {
                    owner_cutex_session_id: Some(Some(OTHER.into())),
                    ..Default::default()
                },
                &Caller::Owner,
            )
            .unwrap();
        let repo = AgentBusMessageRepository::open(&store.dir().join("fixture-bus")).unwrap();
        assert_eq!(drain(&store, &repo, Utc::now() + WINDOW).unwrap(), 1);
        let message = repo.canonical_message(&notice.id).unwrap();
        let payload = message.control_payload.unwrap();
        assert!(payload["changes"][0]["after"].get("command").is_none());
        assert_eq!(payload["changes"][0]["withheldFields"], json!(["command"]));
        assert_eq!(message.to_cutex_session_id.as_deref(), Some(REGISTRANT));
    }

    #[test]
    fn actors_and_windows_coalesce_by_registration_without_delaying_the_first_change() {
        let (_home, store) = fixture();
        let before = store.get("notice-web").unwrap();
        let actor = Actor {
            id: Some(OTHER.into()),
            kind: ActorKind::Agent,
            name: "Director".into(),
        };
        let pa = Actor {
            id: Some(REGISTRANT.into()),
            kind: ActorKind::PersonalAssistant,
            name: "Desk PA".into(),
        };
        let first = Utc::now();
        let mut registry = Registry::default();
        record(
            &mut registry,
            &before,
            Some(&before),
            &actor,
            Action::Restart,
            None,
            first,
            None,
        );
        record(
            &mut registry,
            &before,
            Some(&before),
            &actor,
            Action::Wake,
            None,
            first + TimeDelta::seconds(29),
            None,
        );
        record(
            &mut registry,
            &before,
            Some(&before),
            &actor,
            Action::Restart,
            None,
            first + WINDOW,
            None,
        );
        record(
            &mut registry,
            &before,
            Some(&before),
            &pa,
            Action::Restart,
            None,
            first + WINDOW,
            None,
        );
        assert_eq!(registry.pending_service_notices.len(), 3);
        let groups = &registry.pending_service_notices;
        assert_eq!(groups[0].ready_at, first + WINDOW);
        assert_eq!(groups[0].changes.len(), 2);
        assert_eq!(groups[0].payload()["actor"]["name"], "Director");
        assert_eq!(groups[2].payload()["actor"]["kind"], "personalAssistant");
        assert_eq!(groups[2].payload()["actor"]["name"], "Desk PA");
        assert!(groups.iter().all(|notice| !notice.wake()));
    }

    fn register_api(store: &ServiceStore) {
        store.register(serde_json::from_value::<RegisterRequest>(json!({
            "slug":"notice-api","runtime":"managed","command":"fixture",
            "ownerCutexSessionId":REGISTRANT,"lifetime":"persistent"
        })).unwrap(), &Caller::Owner).unwrap();
    }

    fn owner() -> Actor {
        Actor { kind: ActorKind::Owner, id: None, name: "Owner (UI)".into() }
    }

    /// The owner edits two services 20 s apart: they become ready together.
    fn two_service_edits(store: &ServiceStore, first: DateTime<Utc>) {
        let web = store.get("notice-web").unwrap();
        let api = store.get("notice-api").unwrap();
        let mut web_after = web.clone();
        web_after.port = 18177;
        let mut api_after = api.clone();
        api_after.port = 18178;
        store.mutate(|registry| {
            record(registry, &web, Some(&web_after), &owner(), Action::Update, None, first, None);
            record(registry, &api, Some(&api_after), &owner(), Action::Update, None, first + TimeDelta::seconds(20), None);
            Ok(())
        }).unwrap();
    }

    #[test]
    fn one_actors_edits_to_several_services_merge_and_a_replay_sends_nothing_twice() {
        let (_home, store) = fixture();
        register_api(&store);
        store.mutate(|registry| { registry.pending_service_notices.clear(); Ok(()) }).unwrap();
        let first = Utc::now();
        two_service_edits(&store, first);
        let pending = store.load().unwrap().pending_service_notices;
        assert_eq!(pending.len(), 2);
        // Both wait for the later window (each still within MAX_HOLD of its first change).
        assert!(pending.iter().all(|notice| notice.ready_at == first + TimeDelta::seconds(20) + WINDOW), "{pending:?}");
        let repo = AgentBusMessageRepository::open(&store.dir().join("fixture-bus")).unwrap();
        assert_eq!(drain_with(&store, &repo, first + WINDOW, true).unwrap(), 0, "not ready before the aligned window");
        assert_eq!(drain_with(&store, &repo, first + TimeDelta::seconds(20) + WINDOW, true).unwrap(), 2);
        let message = repo.canonical_message(&pending[0].id).unwrap();
        assert!(repo.snapshot_by_message_id(&pending[1].id).unwrap().is_none(), "one message for both");
        let payload = message.control_payload.clone().unwrap();
        assert_eq!(payload["schemaVersion"], 2);
        assert_eq!(payload["type"], EVENT);
        assert_eq!(payload["actor"]["kind"], "owner");
        assert_eq!(payload["services"].as_array().unwrap().len(), 2);
        assert_eq!(payload["services"][0]["service"]["slug"], "notice-web");
        assert_eq!(payload["services"][1]["service"]["slug"], "notice-api");
        assert_eq!(payload["services"][1]["changes"][0]["after"]["port"], 18178);
        assert_eq!(payload["noticeIds"], json!([pending[0].id, pending[1].id]));
        assert!(model_text(&message).unwrap().starts_with("Message Type: SERVICE_CHANGED\n"));
        // A crash after the Bus commit: both notices are back in the outbox; nothing is sent twice.
        store.mutate(|registry| { registry.pending_service_notices = pending.clone(); Ok(()) }).unwrap();
        assert_eq!(drain_with(&store, &repo, first + TimeDelta::minutes(5), true).unwrap(), 2);
        assert!(store.load().unwrap().pending_service_notices.is_empty());
        assert!(repo.snapshot_by_message_id(&pending[1].id).unwrap().is_none());
        // A notice already due is never held back for a later one, and the hold is capped.
        let mut notices = pending.clone();
        notices[0].ready_at = first;
        notices[1].ready_at = first + TimeDelta::seconds(50);
        align_ready(&mut notices, REGISTRANT, &owner(), first);
        assert_eq!(notices[0].ready_at, first);
        let mut late = pending.clone();
        late[0].ready_at = first + WINDOW;
        late[1].ready_at = first + TimeDelta::minutes(10);
        align_ready(&mut late, REGISTRANT, &owner(), first);
        assert_eq!(late[0].ready_at, first + MAX_HOLD);
    }

    #[test]
    fn service_changes_switch_off_drops_ready_notices_and_keeps_later_ones() {
        let (_home, store) = fixture();
        register_api(&store);
        store.mutate(|registry| { registry.pending_service_notices.clear(); Ok(()) }).unwrap();
        let first = Utc::now();
        two_service_edits(&store, first);
        let pending = store.load().unwrap().pending_service_notices;
        let repo = AgentBusMessageRepository::open(&store.dir().join("fixture-bus")).unwrap();
        // Not ready yet: the switch has not decided anything.
        assert_eq!(drain_with(&store, &repo, first, false).unwrap(), 0);
        assert_eq!(store.load().unwrap().pending_service_notices.len(), 2);
        // Ready while off: dropped, nothing on the Bus.
        assert_eq!(drain_with(&store, &repo, first + TimeDelta::minutes(5), false).unwrap(), 2);
        assert!(store.load().unwrap().pending_service_notices.is_empty());
        assert!(pending.iter().all(|notice| repo.snapshot_by_message_id(&notice.id).unwrap().is_none()));
        // On again: the next change is sent as before (one service: schemaVersion 1).
        let web = store.get("notice-web").unwrap();
        let mut after = web.clone();
        after.port = 18179;
        store.mutate(|registry| {
            record(registry, &web, Some(&after), &owner(), Action::Update, None, first + TimeDelta::minutes(6), None);
            Ok(())
        }).unwrap();
        let next = store.load().unwrap().pending_service_notices.remove(0);
        assert_eq!(drain_with(&store, &repo, first + TimeDelta::minutes(7), true).unwrap(), 1);
        let payload = repo.canonical_message(&next.id).unwrap().control_payload.unwrap();
        assert_eq!(payload["schemaVersion"], 1);
        assert_eq!(payload["service"]["slug"], "notice-web");
    }

    mod merge_tests {
        include!("change_notice/merge_tests.rs");
    }
}

//! Message wake preferences are subordinate to contact authorization.
use super::{fault, require};
use anyhow::Result;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;

pub(crate) const FEATURE: &str = "pa-message-wake-v1";

pub(super) const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS pa_message_wake_policy (
    assistant TEXT PRIMARY KEY, body TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS pa_message_wake_window (
    assistant TEXT NOT NULL, host TEXT NOT NULL, sender TEXT NOT NULL, woke_at INTEGER NOT NULL,
    PRIMARY KEY(assistant,host,sender)
);
CREATE TABLE IF NOT EXISTS pa_message_wake_unread (
    assistant TEXT NOT NULL, id TEXT NOT NULL, host TEXT NOT NULL, sender TEXT NOT NULL, created_at INTEGER NOT NULL,
    PRIMARY KEY(assistant,id)
);
CREATE INDEX IF NOT EXISTS pa_message_wake_unread_sender
    ON pa_message_wake_unread(assistant,host,sender);
CREATE TABLE IF NOT EXISTS pa_contact_reply_origins (
    peer TEXT NOT NULL, id TEXT NOT NULL, epoch TEXT NOT NULL,
    sender TEXT NOT NULL, assistant_session TEXT NOT NULL, director TEXT, created_at INTEGER NOT NULL,
    PRIMARY KEY(peer,id)
);
CREATE TABLE IF NOT EXISTS pa_contact_reply_outbox (
    peer TEXT NOT NULL, id TEXT NOT NULL, epoch TEXT NOT NULL, body TEXT NOT NULL, retry_at INTEGER NOT NULL,
    PRIMARY KEY(peer,id)
);
CREATE INDEX IF NOT EXISTS pa_contact_reply_due ON pa_contact_reply_outbox(peer,retry_at);";

const RETENTION_SCHEMA: &str = "CREATE INDEX IF NOT EXISTS pa_message_wake_unread_age ON pa_message_wake_unread(created_at);
CREATE INDEX IF NOT EXISTS pa_contact_reply_origins_age ON pa_contact_reply_origins(created_at);";
const RETENTION_DAYS: i64 = 30;
const PRUNE_BATCH: i64 = 128;

pub(super) fn install_schema(db: &mut Connection) -> Result<()> {
    db.execute_batch(SCHEMA)?;
    let ready = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='pa_contact_reply_origins_age')",
        [], |row| row.get::<_, bool>(0))?;
    if !ready {
        let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let now = chrono::Utc::now().timestamp();
        for table in ["pa_message_wake_unread", "pa_contact_reply_origins"] {
            let has_timestamp = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info(?1) WHERE name='created_at')",
                [table], |row| row.get::<_, bool>(0),
            )?;
            if !has_timestamp {
                tx.execute_batch(&format!("ALTER TABLE {table} ADD COLUMN created_at INTEGER NOT NULL DEFAULT 0"))?;
                tx.execute(&format!("UPDATE {table} SET created_at=?1 WHERE created_at=0"), [now])?;
            }
        }
        tx.execute_batch(RETENTION_SCHEMA)?;
        tx.commit()?;
    }
    Ok(())
}

pub(super) fn prune(db: &Connection, now: i64) -> Result<()> {
    let cutoff = now.saturating_sub(RETENTION_DAYS * 86_400);
    db.execute("DELETE FROM pa_message_wake_unread WHERE rowid IN (
        SELECT rowid FROM pa_message_wake_unread WHERE created_at<=?1 ORDER BY created_at LIMIT ?2)",
        params![cutoff, PRUNE_BATCH])?;
    db.execute("DELETE FROM pa_contact_reply_origins WHERE rowid IN (
        SELECT rowid FROM pa_contact_reply_origins WHERE created_at<=?1 ORDER BY created_at LIMIT ?2)",
        params![cutoff, PRUNE_BATCH])?;
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "mode", rename_all = "camelCase", deny_unknown_fields)]
pub(super) enum Wake {
    Always,
    Coalesce { minutes: u16 },
    Never,
}

pub(super) struct Contact<'a> {
    pub assistant: &'a str,
    pub recipient: &'a str,
    pub host: &'a str,
    pub sender: &'a str,
    pub grant: Option<&'a str>,
    pub local_project: Option<&'a str>,
    pub depth: Option<u32>,
}

const NOTICE_SCHEMA: &str = "cutex/pa-contact-wake/v1";

pub(crate) fn next_depth(sender: &str, recipient: &str) -> u32 {
    let previous = || -> Option<u32> {
        let store = crate::asks::store::AskStore::open_default().ok()?;
        let turn = store.project_snapshot(|state| {
            state.presence.get(sender).and_then(|presence| presence.turn_id.clone())
        }).ok()??;
        let owner_activity = store.latest_pair_owner_activity(recipient, sender).ok()?;
        crate::management::v2::agent_bus_state::agent_bus_message_repository().ok()?
            .wake_into_turn(recipient, sender, &turn, owner_activity).ok()?
    };
    previous().unwrap_or(0).saturating_add(1)
}

pub(crate) fn delivered_depth(data: &Value, sender: &str) -> Option<u32> {
    if data["schema"] == super::message_body::SCHEMA_ID {
        return u32::try_from(data["depthBySender"][sender].as_u64()?).ok();
    }
    (data["schema"] == NOTICE_SCHEMA && data["sender"] == sender)
        .then(|| u32::try_from(data["depth"].as_u64()?).ok()).flatten()
}

/// Record the unread message and its wake in the transaction which admitted
/// the message. Relay retries reuse the same communication and notice IDs.
pub(super) fn admit(
    db: &Connection,
    contact: Contact<'_>,
    id: &str,
    notice: &str,
    now: i64,
) -> Result<bool> {
    admit_with_policy(db, contact, id, notice, now, None)
}

pub(super) fn admit_with_policy(
    db: &Connection, contact: Contact<'_>, id: &str, notice: &str, now: i64, pa_limit: Option<u32>,
) -> Result<bool> {
    admit_inner(db, contact, id, notice, now, pa_limit, None)
}

pub(super) fn admit_body(
    db: &Connection, contact: Contact<'_>, id: &str, now: i64, pa_limit: Option<u32>,
    content: super::message_body::Content<'_>,
) -> Result<bool> {
    admit_inner(db, contact, id, "", now, pa_limit, Some(content))
}

fn admit_inner(
    db: &Connection, contact: Contact<'_>, id: &str, notice: &str, now: i64, pa_limit: Option<u32>,
    content: Option<super::message_body::Content<'_>>,
) -> Result<bool> {
    db.execute(
        "INSERT INTO pa_message_wake_unread (assistant,id,host,sender,created_at) VALUES (?1,?2,?3,?4,?5)",
        params![contact.assistant, id, contact.host, contact.sender, now],
    )?;
    let policy = Policy::load(db, contact.assistant)?;
    let Some(depth) = contact.depth.filter(|depth| *depth > 0) else {
        return Ok(false);
    };
    if !policy.enabled || pa_limit.is_some_and(|limit| depth > limit) {
        return Ok(false);
    }
    let mut due = now;
    match policy.preference(contact.grant, contact.local_project) {
        (Wake::Never, _) => return Ok(false),
        (Wake::Always, _) => {}
        (Wake::Coalesce { .. }, "default") if pa_limit.is_some() => {}
        (Wake::Coalesce { minutes }, _) => {
            let window = db.execute(
                "INSERT INTO pa_message_wake_window (assistant,host,sender,woke_at) VALUES (?1,?2,?3,?4)
                 ON CONFLICT(assistant,host,sender) DO UPDATE SET woke_at=excluded.woke_at
                 WHERE pa_message_wake_window.woke_at<=?5",
                params![contact.assistant, contact.host, contact.sender, now, now.saturating_sub(i64::from(minutes) * 60)],
            )?;
            if window != 1 {
                if content.is_none() {
                    return Ok(false);
                }
                let last: i64 = db.query_row(
                    "SELECT woke_at FROM pa_message_wake_window WHERE assistant=?1 AND host=?2 AND sender=?3",
                    params![contact.assistant, contact.host, contact.sender], |row| row.get(0),
                )?;
                due = last.saturating_add(i64::from(minutes) * 60);
            }
        }
    }
    if let Some(content) = content {
        super::message_body::enqueue(db, &contact, id, depth, due, content)?;
        return Ok(due == now);
    }
    notice_in(db, id, contact.recipient, notice, now, contact.sender, depth)?;
    db.execute(
        "UPDATE pa_notice_data SET body=json_set(body,'$.assistant',?2,'$.communication',?3,'$.grant',?4,'$.project',?5) WHERE notice=?1",
        params![format!("contact-wake:{}:{id}", contact.recipient), contact.assistant, id, contact.grant, contact.local_project],
    )?;
    Ok(true)
}

pub(super) fn pending(db: &Connection, data: Option<&Value>) -> Result<bool> {
    let Some(data) = data.filter(|data| data["schema"] == NOTICE_SCHEMA) else {
        return Ok(true);
    };
    let (Some(assistant), Some(id)) = (data["assistant"].as_str(), data["communication"].as_str()) else {
        return Ok(true);
    };
    still_unread_and_allowed(db, assistant, id, data["grant"].as_str(), data["project"].as_str())
}

pub(super) fn still_unread_and_allowed(
    db: &Connection, assistant: &str, id: &str, grant: Option<&str>, project: Option<&str>,
) -> Result<bool> {
    let policy = Policy::load(db, assistant)?;
    if !policy.enabled || policy.preference(grant, project).0 == Wake::Never {
        return Ok(false);
    }
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM pa_message_wake_unread WHERE assistant=?1 AND id=?2)",
        params![assistant, id], |row| row.get(0),
    )?)
}

pub(super) fn notice_in(
    db: &Connection, id: &str, recipient: &str, notice: &str, now: i64,
    sender: &str, depth: u32,
) -> Result<()> {
    let id = format!("contact-wake:{recipient}:{id}");
    if db.execute(
        "INSERT INTO pa_notices (id,recipient,message,retry_at) VALUES (?1,?2,?3,?4)
         ON CONFLICT(id) DO NOTHING",
        params![id, recipient, notice, now],
    )? == 1 {
        db.execute(
            "INSERT INTO pa_notice_data (notice,body) VALUES (?1,?2)",
            params![id, serde_json::to_string(&json!({"schema":NOTICE_SCHEMA,"sender":sender,"depth":depth}))?],
        )?;
    }
    Ok(())
}

/// Reading one page only clears a sender's window if the page includes that
/// sender's last unread message. Either inbox can hold unread messages.
pub(super) fn read_message(db: &Connection, assistant: &str, id: &str) -> Result<()> {
    let contact = db.query_row(
        "DELETE FROM pa_message_wake_unread WHERE assistant=?1 AND id=?2 RETURNING host,sender",
        params![assistant,id],
        |row| Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?)),
    ).optional()?;
    if let Some((host, sender)) = contact {
        db.execute(
            "DELETE FROM pa_message_wake_window WHERE assistant=?1 AND host=?2 AND sender=?3
             AND NOT EXISTS (SELECT 1 FROM pa_message_wake_unread WHERE assistant=?1 AND host=?2 AND sender=?3)",
            params![assistant,host,sender],
        )?;
    }
    Ok(())
}

pub(super) fn replied(db: &Connection, assistant: &str, host: &str, sender: &str, id: &str) -> Result<()> {
    read_message(db, assistant, id)?;
    db.execute(
        "DELETE FROM pa_message_wake_window WHERE assistant=?1 AND host=?2 AND sender=?3",
        params![assistant, host, sender],
    )?;
    Ok(())
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct RemoteReply {
    pub(super) id: String,
    pub(super) recipient: String,
    pub(super) assistant_session: String,
    pub(super) depth: Option<u32>,
    pub(super) director: Option<super::communications::DirectorRef>,
    pub(super) text: String,
}

pub(super) fn enqueue_reply(db: &Connection, host: &str, epoch: &str, reply: &RemoteReply) -> Result<()> {
    db.execute(
        "INSERT INTO pa_contact_reply_outbox(peer,id,epoch,body,retry_at) VALUES (?1,?2,?3,?4,?5)
         ON CONFLICT(peer,id) DO NOTHING",
        params![host, reply.id, epoch, serde_json::to_string(reply)?, chrono::Utc::now().timestamp()],
    )?;
    Ok(())
}

pub(crate) fn record_origin(
    peer: &str, epoch: &str, operation: &str, sender: &str, assistant_session: &str,
    director: Option<&super::communications::DirectorRef>,
) -> Result<()> {
    let store = super::Store::open_default()?;
    let db = store.connection()?;
    db.execute(
        "INSERT INTO pa_contact_reply_origins(peer,id,epoch,sender,assistant_session,director,created_at)
         VALUES (?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(peer,id) DO NOTHING",
        params![peer, operation, epoch, sender, assistant_session, director.map(serde_json::to_string).transpose()?, chrono::Utc::now().timestamp()],
    )?;
    require(origin_matches(&db, peer, epoch, operation, sender, assistant_session, director)?,
        "communication_identity_changed")
}

pub(super) fn origin_matches(
    db: &Connection, peer: &str, epoch: &str, id: &str, sender: &str, assistant_session: &str,
    director: Option<&super::communications::DirectorRef>,
) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM pa_contact_reply_origins
          WHERE peer=?1 AND id=?2 AND epoch=?3 AND sender=?4 AND assistant_session=?5 AND director IS ?6)",
        params![peer, id, epoch, sender, assistant_session, director.map(serde_json::to_string).transpose()?], |row| row.get(0),
    )?)
}

impl Wake {
    pub(super) fn validate(self) -> Result<()> {
        require(
            !matches!(self, Self::Coalesce { minutes } if !(1..=1440).contains(&minutes)),
            "invalid_arguments",
        )
    }
}

pub(super) const DEFAULT_WAKE: Wake = Wake::Coalesce { minutes: 2 };

#[derive(Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct Policy {
    pub(super) enabled: bool,
    pub(super) contacts: BTreeMap<String, Wake>,
    pub(super) projects: BTreeMap<String, Wake>,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            enabled: true,
            contacts: BTreeMap::new(),
            projects: BTreeMap::new(),
        }
    }
}

impl Policy {
    pub(super) fn load(db: &Connection, assistant: &str) -> Result<Self> {
        db.query_row(
            "SELECT body FROM pa_message_wake_policy WHERE assistant=?1",
            [assistant],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .map(|body| serde_json::from_str(&body).map_err(Into::into))
        .transpose()
        .map(Option::unwrap_or_default)
    }

    pub(super) fn save(&self, db: &Connection, assistant: &str) -> Result<()> {
        db.execute(
            "INSERT INTO pa_message_wake_policy (assistant,body) VALUES (?1,?2)
             ON CONFLICT(assistant) DO UPDATE SET body=excluded.body",
            params![assistant, serde_json::to_string(self)?],
        )?;
        Ok(())
    }

    /// Returns the preference without the global gate so the owner can see
    /// and edit their saved contact rules while message wakes are disabled.
    fn preference(&self, grant: Option<&str>, project: Option<&str>) -> (Wake, &'static str) {
        if let Some(wake) = grant.and_then(|id| self.contacts.get(id)) {
            (*wake, "grant")
        } else if let Some(wake) = project.and_then(|id| self.projects.get(id)) {
            (*wake, "project")
        } else {
            (DEFAULT_WAKE, "default")
        }
    }

    pub(super) fn append_view(&self, value: &mut Value, grant: Option<&str>, project: Option<&str>) {
        self.append_preference(value, self.preference(grant, project));
    }

    pub(super) fn append_peer_view(&self, value: &mut Value, grant: &str) {
        let preference = self.contacts.get(grant).map_or((Wake::Always, "default"), |wake| (*wake, "grant"));
        self.append_preference(value, preference);
    }

    fn append_preference(&self, value: &mut Value, (configured, source): (Wake, &'static str)) {
        let (effective, effective_source) = if self.enabled { (configured, source) } else { (Wake::Never, "off") };
        value["wake"] = json!(effective);
        value["wakeSource"] = json!(effective_source);
        value["configuredWake"] = json!(configured);
        value["configuredWakeSource"] = json!(source);
    }

    pub(super) fn set_project(&mut self, id: &str, wake: Option<Wake>) -> Result<()> {
        crate::agent_management::ProjectId::new(id).map_err(|_| fault("invalid_project_id"))?;
        if let Some(wake) = wake {
            wake.validate()?;
            self.projects.insert(id.into(), wake);
        } else {
            self.projects.remove(id);
        }
        Ok(())
    }

    pub(super) fn project_view(&self) -> Vec<Value> {
        self.projects.keys().map(|project| {
            let mut value = json!({"projectId":project});
            self.append_view(&mut value, None, Some(project));
            value
        }).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn db() -> Connection {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(SCHEMA).unwrap();
        db.execute_batch("CREATE TABLE pa_notices(id TEXT PRIMARY KEY, recipient TEXT, message TEXT, retry_at INTEGER);
            CREATE TABLE pa_notice_data(notice TEXT PRIMARY KEY, body TEXT);").unwrap();
        db
    }

    #[test]
    fn prune_keeps_recent_metadata_and_removes_a_bounded_page() {
        let mut db = db();
        install_schema(&mut db).unwrap();
        let now = 5_000_000;
        let old = now - RETENTION_DAYS * 86_400;
        for index in 0..=PRUNE_BATCH {
            let id = index.to_string();
            db.execute("INSERT INTO pa_message_wake_unread VALUES ('pa',?1,'host','agent',?2)", params![id, old]).unwrap();
            db.execute("INSERT INTO pa_contact_reply_origins VALUES ('peer',?1,'epoch','agent','pa',NULL,?2)", params![id, old]).unwrap();
        }
        db.execute("INSERT INTO pa_message_wake_unread VALUES ('pa','recent','host','agent',?1)", [now]).unwrap();
        db.execute("INSERT INTO pa_contact_reply_origins VALUES ('peer','recent','epoch','agent','pa',NULL,?1)", [now]).unwrap();
        let counts = || {
            (db.query_row("SELECT COUNT(*) FROM pa_message_wake_unread", [], |row| row.get::<_, i64>(0)).unwrap(),
             db.query_row("SELECT COUNT(*) FROM pa_contact_reply_origins", [], |row| row.get::<_, i64>(0)).unwrap())
        };
        prune(&db, now).unwrap();
        assert_eq!(counts(), (2, 2));
        prune(&db, now).unwrap();
        assert_eq!(counts(), (1, 1));
        assert!(origin_matches(&db, "peer", "epoch", "recent", "agent", "pa", None).unwrap());
    }

    fn send(db: &Connection, sender: &str, id: &str, now: i64) -> bool {
        admit(db, Contact {
            assistant: "assistant", recipient: "recipient", host: "host", sender,
            grant: Some("grant"), local_project: Some("project"), depth: Some(1),
        }, id, "unread", now).unwrap()
    }

    #[test]
    fn coalesces_per_sender_until_the_last_unread_or_reply() {
        let db = db();
        assert!(send(&db, "first", "a1", 1_000));
        assert!(!send(&db, "first", "a2", 1_001));
        assert!(send(&db, "second", "b1", 1_001));
        read_message(&db, "assistant", "a1").unwrap();
        assert!(!send(&db, "first", "a3", 1_002));
        read_message(&db, "assistant", "a2").unwrap();
        read_message(&db, "assistant", "a3").unwrap();
        assert!(send(&db, "first", "a4", 1_003));
        assert!(!send(&db, "first", "a5", 1_004));
        replied(&db, "assistant", "host", "first", "a4").unwrap();
        assert!(send(&db, "first", "a6", 1_005));
        assert!(!send(&db, "second", "b2", 1_005));
        assert!(send(&db, "second", "b3", 1_121));
    }

    #[test]
    fn body_respects_contact_window_never_and_quiet_intent() {
        let db = db();
        db.execute_batch(super::super::message_body::SCHEMA).unwrap();
        let mut policy = Policy::default();
        policy.contacts.insert("grant".into(), Wake::Coalesce { minutes: 4 });
        policy.save(&db, "assistant").unwrap();
        let send = |id, depth, now| admit_body(&db, Contact {
            assistant: "assistant", recipient: "recipient", host: "host", sender: "agent",
            grant: Some("grant"), local_project: None, depth,
        }, id, now, Some(50), super::super::message_body::Content {
            label: Some("Agent"), text: "Correspondence", summary: "", read_tool: "pa_communication_read",
        }).unwrap();
        assert!(send("first", Some(1), 1000));
        assert!(!send("second", Some(1), 1001));
        assert!(!send("quiet", Some(0), 1002));
        assert!(!send("over-limit", Some(51), 1003));
        policy.contacts.insert("grant".into(), Wake::Never);
        policy.save(&db, "assistant").unwrap();
        assert!(!send("never", Some(1), 1241));
        assert!(!still_unread_and_allowed(&db, "assistant", "first", Some("grant"), None).unwrap());
        let mut jobs = db.prepare("SELECT id,due FROM pa_contact_body ORDER BY due").unwrap();
        let jobs = jobs.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)))
            .unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
        assert_eq!(jobs, [("first".into(), 1000), ("second".into(), 1240)]);
        assert_eq!(db.query_row("SELECT COUNT(*) FROM pa_message_wake_unread", [], |row| row.get::<_, i64>(0)).unwrap(), 5);
    }

    #[test]
    fn grant_overrides_project_but_global_off_overrides_both() {
        let db = db();
        let mut policy = Policy::default();
        policy.projects.insert("project".into(), Wake::Never);
        policy.save(&db, "assistant").unwrap();
        assert!(!send(&db, "first", "a1", 1_000));
        policy.contacts.insert("grant".into(), Wake::Always);
        policy.save(&db, "assistant").unwrap();
        assert!(send(&db, "first", "a2", 1_001));
        assert!(send(&db, "first", "a3", 1_001));
        policy.enabled = false;
        policy.save(&db, "assistant").unwrap();
        assert!(!send(&db, "first", "a4", 1_002));
        assert!(Wake::Coalesce { minutes: 0 }.validate().is_err());
        assert!(Wake::Coalesce { minutes: 1441 }.validate().is_err());
    }

    #[test]
    fn pa_chain_limit_keeps_messages_unread_and_accepts_a_configured_limit() {
        let db = db();
        let send = |assistant, recipient, sender, id, depth, limit| {
            admit_with_policy(&db, Contact {
                assistant, recipient, host: "host", sender, grant: None,
                local_project: None, depth: Some(depth),
            }, id, "unread", 1000, Some(limit)).unwrap()
        };
        let limit = crate::config::agent_bus::DEFAULT_PA_WAKE_CHAIN_LIMIT;
        assert_eq!(limit, 50);
        assert!(send("alice", "a", "b", "at-limit", 50, limit));
        assert!(!send("alice", "a", "b", "over-limit", 51, limit));
        assert!(send("bob", "b", "a", "from-other-side", 50, limit));
        assert!(send("other", "outside", "a", "other-pair", 3, 3));
        assert!(!send("other", "outside", "a", "custom-limit", 4, 3));
        let unread: i64 = db.query_row("SELECT count(*) FROM pa_message_wake_unread", [], |row| row.get(0)).unwrap();
        assert_eq!(unread, 5);
    }
}

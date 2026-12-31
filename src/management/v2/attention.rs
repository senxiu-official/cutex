//! Durable, viewer-specific attention projected from the host summary.
use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::model::{EventEnvelope, EventSource, NativeMessageKind};
use super::summary::PendingSummaryEvent;

pub(super) const CHANGED: &str = "cutex/summary/attentionChanged";
pub(super) const FENCE: &str = "attentionSourceFence";
pub(super) const UNLISTED: &str = "attentionUnlistedNeeds";
pub(super) const OWNER_BACKFILL: &str = "attentionOwnerBackfill";
pub(super) const SNAPSHOT_PATH: &str = "/v2/attention";
pub(super) const READ_PATH: &str = "/v2/attention/read";
pub(super) const DISMISS_PATH: &str = "/v2/attention/dismiss";
const TURN_LIMIT: i64 = 512;
const OWNER_BACKFILL_LIMIT: i64 = 64;
const DISMISS_LIMIT: i64 = 2_000;
const RETAIN_SECONDS: i64 = 7 * 24 * 3600;
const BATCH_LIMIT: usize = 100;
const BODY_LIMIT: usize = 64 * 1024;

/// Paired owner devices can keep their own UI state in sync at any device scope.
pub(super) fn allows_narrowed_device(
    token: &crate::management::client_tokens::VerifiedClientToken,
) -> bool {
    token.principal.is_owner()
        && token.issued_via == crate::management::client_tokens::IssuedVia::Pairing
}

pub(super) fn is_path(path: &str) -> bool {
    matches!(path, SNAPSHOT_PATH | READ_PATH | DISMISS_PATH)
}

pub(super) fn initialize(db: &Connection) -> anyhow::Result<()> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS attention_session(agent TEXT PRIMARY KEY, epoch TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS attention_turn(
             seq INTEGER PRIMARY KEY AUTOINCREMENT, agent TEXT NOT NULL, thread TEXT NOT NULL,
             turn TEXT NOT NULL, token TEXT UNIQUE NOT NULL, status TEXT NOT NULL, ended_at TEXT NOT NULL,
             UNIQUE(agent, thread, turn)
         );
         CREATE INDEX IF NOT EXISTS attention_turn_agent ON attention_turn(agent, seq);
         CREATE INDEX IF NOT EXISTS attention_turn_agent_id ON attention_turn(agent, turn);
         CREATE TABLE IF NOT EXISTS attention_owner_turn(
             seq INTEGER PRIMARY KEY, agent TEXT NOT NULL, turn TEXT NOT NULL, UNIQUE(agent,turn)
         );
         CREATE INDEX IF NOT EXISTS attention_owner_turn_agent ON attention_owner_turn(agent,seq);
         CREATE TABLE IF NOT EXISTS attention_read(
             person TEXT NOT NULL, agent TEXT NOT NULL, through INTEGER NOT NULL,
             PRIMARY KEY(person, agent)
         );
         CREATE TABLE IF NOT EXISTS attention_dismiss(
             person TEXT NOT NULL, agent TEXT NOT NULL, item TEXT NOT NULL, gone_at INTEGER,
             PRIMARY KEY(person, agent, item)
         );",
    )?;
    Ok(())
}

pub(super) enum SourceChange {
    OwnerInput { agent: String, turn: String },
    Ended {
        agent: String,
        thread: String,
        turn: String,
        status: String,
        at: String,
    },
    Reverted {
        agent: String,
        thread: Option<String>,
        removed: Vec<String>,
    },
}

#[derive(Default)]
pub(super) struct OwnerEvidence {
    turns: BTreeMap<(String, String), BTreeSet<String>>,
}

impl OwnerEvidence {
    pub(super) fn turn(&mut self, agent: &str, turn: &str) {
        self.turns.entry((agent.into(), turn.into())).or_default();
    }

    pub(super) fn lease(&mut self, event: &EventEnvelope) {
        let Some(cutex) = &event.cutex else { return };
        if event.source != EventSource::Cutex || cutex.method != super::input_ledger::DELIVERY_CHANGED_EVENT
            || cutex.params["cutexSessionId"] != event.cutex_session_id
        {
            return;
        }
        let lease = &cutex.params["delivery"]["lease"];
        if let (Some(turn), Some(ids)) = (lease["turnId"].as_str(), lease["inputIds"].as_array()) {
            self.turns.entry((event.cutex_session_id.clone(), turn.into())).or_default()
                .extend(ids.iter().filter_map(Value::as_str).map(str::to_owned));
        }
    }

    pub(super) fn resolve(self) -> anyhow::Result<Vec<SourceChange>> {
        use super::input_ledger;
        if self.turns.is_empty() {
            return Ok(Vec::new());
        }
        let path = crate::config::paths::runtime_dir()?.join("management-v2").join(input_ledger::DATABASE_FILE);
        if !path.try_exists()? {
            return Ok(Vec::new());
        }
        Ok(input_ledger::default_ledger()?.owner_turn_evidence(&self.turns)?
            .into_iter().map(|(agent, turn)| SourceChange::OwnerInput { agent, turn }).collect())
    }
}

pub(super) fn source_change(event: &EventEnvelope) -> Option<SourceChange> {
    let agent = event.cutex_session_id.clone();
    if agent == super::services::HOST_EVENT_SESSION_ID {
        return None;
    }
    if let Some(cutex) = &event.cutex {
        if event.source == EventSource::Cutex && cutex.method == super::input_ledger::STATE_CHANGED_EVENT {
            let record = &cutex.params["record"];
            let turn = record["turnId"].as_str().filter(|turn| !turn.is_empty())?;
            if record["kind"] == "owner" && record["cutexSessionId"] == agent
                && matches!(record["state"].as_str(), Some("accepted" | "inContext"))
            {
                return Some(SourceChange::OwnerInput { agent, turn: turn.into() });
            }
            return None;
        }
        if event.source == EventSource::Cutex && cutex.method == super::history_revert::EVENT {
            return Some(SourceChange::Reverted {
                agent,
                thread: cutex.params["threadId"].as_str().map(str::to_owned),
                removed: cutex.params["removedTurnIds"]
                    .as_array()?
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect(),
            });
        }
    }
    let native = event.native.as_ref()?;
    if event.source != EventSource::AppServer
        || native.kind != NativeMessageKind::Notification
        || native.message["method"] != "turn/completed"
        || agent == super::services::HOST_EVENT_SESSION_ID
    {
        return None;
    }
    let params = &native.message["params"];
    let status = params.pointer("/turn/status")?.as_str()?;
    if !matches!(status, "completed" | "failed") {
        return None;
    }
    let thread = params["threadId"]
        .as_str()
        .or(event.correlation.thread_id.as_deref())?;
    if event
        .correlation
        .thread_id
        .as_deref()
        .is_some_and(|bound| bound != thread)
    {
        return None;
    }
    let turn = params
        .pointer("/turn/id")
        .and_then(Value::as_str)
        .or(event.correlation.turn_id.as_deref())?;
    if thread.is_empty() || turn.is_empty() {
        return None;
    }
    Some(SourceChange::Ended {
        agent,
        thread: thread.into(),
        turn: turn.into(),
        status: status.into(),
        at: crate::management::instance::normalize_utc(&event.received_at),
    })
}

pub(super) fn project(
    tx: &Transaction<'_>,
    changes: &[SourceChange],
) -> anyhow::Result<BTreeSet<String>> {
    let mut changed = BTreeSet::new();
    for change in changes {
        match change {
            SourceChange::OwnerInput { agent, turn } => {
                tx.execute("INSERT OR IGNORE INTO attention_session VALUES(?,lower(hex(randomblob(16))))", [agent])?;
                if tx.execute("INSERT OR IGNORE INTO attention_owner_turn(agent,turn) VALUES(?,?)", params![agent, turn])? > 0 {
                    tx.execute(
                        "DELETE FROM attention_owner_turn WHERE agent=?1 AND seq <= (
                            SELECT seq FROM attention_owner_turn WHERE agent=?1 ORDER BY seq DESC LIMIT 1 OFFSET ?2
                         ) AND NOT EXISTS (
                            SELECT 1 FROM attention_turn WHERE agent=?1 AND turn=attention_owner_turn.turn
                         ) AND NOT EXISTS (
                            SELECT 1 FROM agents WHERE id=?1
                                AND json_extract(row,'$.attentionRunning.turnId')=attention_owner_turn.turn
                         )", params![agent, TURN_LIMIT],
                    )?;
                    changed.insert(agent.clone());
                }
            }
            SourceChange::Ended {
                agent,
                thread,
                turn,
                status,
                at,
            } => {
                tx.execute(
                    "INSERT OR IGNORE INTO attention_session VALUES(?, lower(hex(randomblob(16))))",
                    [agent],
                )?;
                let inserted = tx.execute(
                    "INSERT INTO attention_turn(agent,thread,turn,token,status,ended_at)
                     VALUES(?,?,?,lower(hex(randomblob(16))),?,?) ON CONFLICT(agent,thread,turn) DO NOTHING",
                    params![agent, thread, turn, status, at],
                )?;
                if inserted > 0 {
                    tx.execute(
                        "DELETE FROM attention_turn WHERE agent=? AND seq <= (
                             SELECT seq FROM attention_turn WHERE agent=? ORDER BY seq DESC LIMIT 1 OFFSET ?
                         )",
                        params![agent, agent, TURN_LIMIT],
                    )?;
                    changed.insert(agent.clone());
                }
            }
            SourceChange::Reverted {
                agent,
                thread,
                removed,
            } => {
                if let Some(thread) = thread {
                    let mut delete = tx.prepare(
                        "DELETE FROM attention_turn WHERE agent=? AND thread=? AND turn=?",
                    )?;
                    for turn in removed {
                        delete.execute(params![agent, thread, turn])?;
                    }
                } else if !removed.is_empty() {
                    let mut delete =
                        tx.prepare("DELETE FROM attention_turn WHERE agent=? AND turn=?")?;
                    for turn in removed {
                        delete.execute(params![agent, turn])?;
                    }
                }
                let mut owner = tx.prepare("DELETE FROM attention_owner_turn WHERE agent=?1 AND turn=?2
                    AND NOT EXISTS(SELECT 1 FROM attention_turn WHERE agent=?1 AND turn=?2)")?;
                for turn in removed {
                    owner.execute(params![agent, turn])?;
                }
                if tx.execute(
                    "UPDATE attention_session SET epoch=lower(hex(randomblob(16))) WHERE agent=?",
                    [agent],
                )? > 0
                {
                    changed.insert(agent.clone());
                }
            }
        }
    }
    Ok(changed)
}

/// Backfill only the retained attention window, in pages read outside the
/// ledger lock. Ordinary event processing also records newer owner evidence.
pub(super) fn owner_backfill_page(db: &Connection, after: i64) -> anyhow::Result<Vec<(i64, String, String)>> {
    let mut query = db.prepare("SELECT seq,agent,turn FROM attention_turn WHERE seq>? ORDER BY seq LIMIT ?")?;
    let rows = query.query_map(params![after, OWNER_BACKFILL_LIMIT], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
    Ok(rows.collect::<Result<_, _>>()?)
}

/// Wire identity hashes the source occurrence and leaves display fields on the need.
pub(super) fn stamp_needs(agent: &str, needs: &[Value], generation: Option<u64>) -> Vec<Value> {
    needs
        .iter()
        .cloned()
        .map(|mut need| {
            let native = need["id"]
                .as_str()
                .is_some_and(|id| id.starts_with("native:"));
            let mut occurrence = need
                .as_object_mut()
                .and_then(|value| value.remove("_attentionOccurrence"));
            if native {
                occurrence = Some(json!([generation, occurrence]));
            }
            let identity = if need["kind"] == "runtimeError" {
                json!([agent, need["kind"], need["id"], occurrence])
            } else {
                json!([agent, need["kind"], need["id"], need["at"], occurrence])
            };
            let digest = Sha256::digest(identity.to_string().as_bytes());
            need["itemKey"] = json!(format!("{digest:x}"));
            need
        })
        .collect()
}

pub(super) fn event(agent_ids: &BTreeSet<String>, audience: Option<&str>) -> PendingSummaryEvent {
    let mut data = if agent_ids.len() <= BATCH_LIMIT {
        json!({"agentIds": agent_ids})
    } else {
        json!({"resync": true})
    };
    if let Some(audience) = audience {
        data["_attentionAudience"] = json!(audience);
    }
    (CHANGED.into(), data)
}

pub(super) fn visible(data: &Value, person: Option<&str>) -> bool {
    person.is_some_and(|person| {
        data["_attentionAudience"].is_null() || data["_attentionAudience"] == person
    })
}

pub(super) fn prune_removed_sessions(
    tx: &Transaction<'_>,
    sessions: &crate::session::model::CutexSessionStore,
) -> anyhow::Result<()> {
    let mut known = tx.prepare("SELECT agent FROM attention_session")?;
    let existing = known
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    for agent in existing
        .iter()
        .filter(|agent| !sessions.sessions.contains_key(*agent))
    {
        tx.execute("DELETE FROM attention_read WHERE agent=?", [agent])?;
        tx.execute("DELETE FROM attention_turn WHERE agent=?", [agent])?;
        tx.execute("DELETE FROM attention_owner_turn WHERE agent=?", [agent])?;
        tx.execute("DELETE FROM attention_session WHERE agent=?", [agent])?;
    }
    Ok(())
}

pub(super) fn settle_dismissals(tx: &Transaction<'_>, now: i64) -> anyhow::Result<()> {
    tx.execute(
        "DELETE FROM attention_dismiss WHERE gone_at <= ?",
        [now - RETAIN_SECONDS],
    )?;
    // An absent occurrence starts a retention window. A transiently absent
    // source can reappear and keep its exact dismissal before that expires.
    tx.execute(
        "WITH needs(agent, item) AS MATERIALIZED (
             SELECT a.id, json_extract(n.value,'$.itemKey') FROM agents a, json_each(a.row,'$.needs') n
             UNION ALL
             SELECT a.id, json_extract(a.row,'$.attentionRuntimeError.itemKey') FROM agents a
                 WHERE json_type(a.row,'$.attentionRuntimeError') = 'object'
             UNION ALL
             SELECT json_extract(g.value,'$.agentId'), json_extract(n.value,'$.itemKey')
             FROM meta m, json_each(m.value) g, json_each(g.value,'$.needs') n WHERE m.key=?
         )
         UPDATE attention_dismiss AS d SET gone_at=CASE
             WHEN EXISTS(SELECT 1 FROM needs n WHERE n.agent=d.agent AND n.item=d.item) THEN NULL
             ELSE coalesce(gone_at,?) END",
        params![UNLISTED, now],
    )?;
    Ok(())
}

fn row_needs(row: &Value) -> impl Iterator<Item = &Value> {
    row["needs"].as_array().into_iter().flatten().chain(
        row.get("attentionRuntimeError")
            .filter(|need| need.is_object()),
    )
}

pub(super) fn visible_needs(
    db: &Connection,
    person: &str,
    rows: &BTreeMap<String, Value>,
    unlisted: &[Value],
) -> anyhow::Result<(Vec<Value>, Vec<Value>, usize)> {
    let mut turns = db.prepare(
        "SELECT s.agent,s.epoch,t.turn,t.status,t.ended_at,t.token,
             (SELECT count(*) FROM attention_turn x WHERE x.agent=s.agent AND x.seq>coalesce(r.through,0)),
             (SELECT count(*) FROM attention_turn x JOIN attention_owner_turn o ON o.agent=x.agent AND o.turn=x.turn WHERE x.agent=s.agent AND x.seq>coalesce(r.through,0)),
             EXISTS(SELECT 1 FROM attention_owner_turn WHERE agent=s.agent AND turn=t.turn)
         FROM attention_session s JOIN attention_turn t ON t.seq=(
             SELECT max(seq) FROM attention_turn WHERE agent=s.agent
         ) LEFT JOIN attention_read r ON r.agent=s.agent AND r.person=?",
    )?;
    let turns: BTreeMap<String, (i64, i64, Value)> = turns
        .query_map([person], |row| {
            let epoch: String = row.get(1)?;
            let token: String = row.get(5)?;
            Ok((
                row.get(0)?,
                (
                    row.get(6)?,
                    row.get(7)?,
                    json!({
                        "turnId": row.get::<_, String>(2)?, "status": row.get::<_, String>(3)?,
                        "endedAt": row.get::<_, String>(4)?, "through": format!("{epoch}/{token}"),
                        "ownerInput": row.get::<_, bool>(8)?,
                    }),
                ),
            ))
        })?
        .collect::<Result<_, _>>()?;
    let mut dismissed = db.prepare("SELECT item FROM attention_dismiss WHERE person=?")?;
    let dismissed: BTreeSet<String> = dismissed
        .query_map([person], |row| row.get(0))?
        .collect::<Result<_, _>>()?;
    let visible = |need: &&Value| {
        need["itemKey"]
            .as_str()
            .is_some_and(|key| !dismissed.contains(key))
    };
    let mut count = 0;
    let mut owner_running = db.prepare("SELECT EXISTS(SELECT 1 FROM attention_owner_turn WHERE agent=? AND turn=?)")?;
    let agents = rows
        .iter()
        .map(|(id, row)| {
            let needs: Vec<_> = row_needs(row).filter(visible).cloned().collect();
            count += usize::from(!needs.is_empty());
            let (unread, owner_unread, latest) = turns.get(id).cloned().unwrap_or((0, 0, Value::Null));
            let mut running = row["attentionRunning"].clone();
            if let Some(turn) = running["turnId"].as_str() {
                let owner: bool = owner_running.query_row(params![id, turn], |row| row.get(0))?;
                running["ownerInput"] = json!(owner);
            }
            Ok::<_, rusqlite::Error>(json!({
                "agentId": id, "unreadTurns": unread, "unreadOwnerTurns": owner_unread, "latest": latest,
                "running": running, "lastTurnStartedAt": row["attentionLastTurnStartedAt"],
                "needs": needs,
            }))
        })
        .collect::<Result<_, _>>()?;
    let unlisted = unlisted
        .iter()
        .filter_map(|group| {
            let needs: Vec<_> = row_needs(group).filter(visible).cloned().collect();
            if needs.is_empty() {
                return None;
            }
            count += 1;
            Some(json!({"agentId": group["agentId"], "needs": needs}))
        })
        .collect();
    Ok((agents, unlisted, count))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Read {
    agent_id: String,
    through: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Dismiss {
    agent_id: String,
    item_key: String,
}

pub(super) enum Mutation {
    Read(Vec<Read>),
    Dismiss(Vec<Dismiss>),
}

#[derive(Debug)]
pub(super) enum MutationError {
    Database(anyhow::Error),
    Stale,
    Limit,
}

impl From<rusqlite::Error> for MutationError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Database(error.into())
    }
}

impl Mutation {
    pub(super) fn parse(path: &str, body: &[u8]) -> Option<Self> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Reads {
            reads: Vec<Read>,
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Items {
            items: Vec<Dismiss>,
        }
        if body.len() > BODY_LIMIT {
            return None;
        }
        let agent = |id: &str| !id.is_empty() && id.len() <= 200;
        let hex = |value: &str, length| {
            value.len() == length
                && value
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        };
        match path {
            READ_PATH => {
                let values: Reads = serde_json::from_slice(body).ok()?;
                (!values.reads.is_empty()
                    && values.reads.len() <= BATCH_LIMIT
                    && values.reads.iter().all(|read| {
                        agent(&read.agent_id)
                            && read
                                .through
                                .split_once('/')
                                .is_some_and(|(a, b)| hex(a, 32) && hex(b, 32))
                    }))
                .then_some(Self::Read(values.reads))
            }
            DISMISS_PATH => {
                let values: Items = serde_json::from_slice(body).ok()?;
                (!values.items.is_empty()
                    && values.items.len() <= BATCH_LIMIT
                    && values
                        .items
                        .iter()
                        .all(|item| agent(&item.agent_id) && hex(&item.item_key, 64)))
                .then_some(Self::Dismiss(values.items))
            }
            _ => None,
        }
    }

    pub(super) fn apply(
        &self,
        tx: &Transaction<'_>,
        person: &str,
        rows: &BTreeMap<String, Value>,
        unlisted: &[Value],
    ) -> Result<(usize, BTreeSet<String>), MutationError> {
        let mut affected = BTreeSet::new();
        let mut changed = 0;
        match self {
            Self::Read(reads) => {
                for read in reads {
                    if !rows.contains_key(&read.agent_id) {
                        return Err(MutationError::Stale);
                    }
                    let (epoch, token) =
                        read.through.split_once('/').ok_or(MutationError::Stale)?;
                    let seq: i64 = tx.query_row(
                    "SELECT t.seq FROM attention_turn t JOIN attention_session s ON s.agent=t.agent
                     WHERE t.agent=? AND t.token=? AND s.epoch=?",
                    params![read.agent_id, token, epoch], |row| row.get(0),
                ).optional()?.ok_or(MutationError::Stale)?;
                    let written = tx.execute(
                    "INSERT INTO attention_read VALUES(?,?,?) ON CONFLICT(person,agent)
                     DO UPDATE SET through=excluded.through WHERE attention_read.through<excluded.through",
                    params![person, read.agent_id, seq],
                )?;
                    changed += written;
                    if written != 0 {
                        affected.insert(read.agent_id.clone());
                    }
                }
            }
            Self::Dismiss(items) => {
                for item in items {
                    let row = rows
                        .get(&item.agent_id)
                        .or_else(|| unlisted.iter().find(|g| g["agentId"] == item.agent_id));
                    let current = row
                        .into_iter()
                        .flat_map(row_needs)
                        .any(|need| need["itemKey"] == item.item_key);
                    if !current {
                        continue;
                    }
                    let written = tx.execute(
                        "INSERT OR IGNORE INTO attention_dismiss(person,agent,item) VALUES(?,?,?)",
                        params![person, item.agent_id, item.item_key],
                    )?;
                    changed += written;
                    if written != 0 {
                        affected.insert(item.agent_id.clone());
                    }
                }
                let count: i64 = tx.query_row(
                    "SELECT count(*) FROM attention_dismiss WHERE person=?",
                    [person],
                    |row| row.get(0),
                )?;
                if changed != 0 && count > DISMISS_LIMIT {
                    return Err(MutationError::Limit);
                }
            }
        }
        Ok((changed, affected))
    }
}

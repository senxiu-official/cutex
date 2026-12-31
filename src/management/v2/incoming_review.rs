//! The recipient host owns review decisions and the replay outbox.
//!
//! Source admission lanes call `capture` before handing an item to a runtime.
//! A retained source is blocked by its original logical identity even after a
//! release. Only the new replay input may bypass the gate.

use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

const REVIEW_TIMEOUT: Duration = Duration::from_secs(5);
const SCHEMA: &str = include_str!("incoming_review.sql");
pub(super) const CAPABILITY: &str = "incoming-review-v1";
pub(super) const ITEM_METHOD: &str = "cutex/input/reviewIncoming";
pub(super) const RULE_METHOD: &str = "cutex/input/setIncomingHold";
pub(super) const EVENT: &str = "cutex/input/incomingReviewChanged";

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Sender {
    pub host_id: String,
    pub subject_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SourceSender {
    #[serde(flatten)]
    pub identity: Sender,
    pub display_name: String,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Mode {
    Off,
    Sender,
    All,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Hold {
    pub revision: String,
    pub mode: Mode,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sender: Option<Sender>,
}

impl Default for Hold {
    fn default() -> Self {
        Self { revision: "0".into(), mode: Mode::Off, sender: None }
    }
}

impl Hold {
    fn matches(&self, sender: Option<&SourceSender>) -> bool {
        match self.mode {
            Mode::Off => false,
            Mode::Sender => sender.is_some_and(|sender| self.sender.as_ref() == Some(&sender.identity)),
            Mode::All => true,
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Origin {
    RevertPause,
    RevertedHistory,
    IncomingHold,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum ReadEvidence {
    Unclaimed,
    EnteredContext,
    Uncertain,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Status {
    Pending,
    PossiblyRead,
    Released,
    Abandoned,
}

impl Status {
    fn visible(self) -> bool {
        matches!(self, Self::Pending | Self::PossiblyRead)
    }

    fn blocks_original(self) -> bool {
        self != Self::PossiblyRead
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Source {
    pub input_id: String,
    pub sender: Option<SourceSender>,
    pub kind: String,
    pub received_at: String,
    pub summary: String,
    /// Only durable source addressees and public provenance fields go here.
    pub source: Value,
    pub read_evidence: ReadEvidence,
    /// Host-originated rendering. This field is never returned by the review list.
    pub content: Option<String>,
    /// Read the original answer at release time, with the recipient's access.
    #[serde(default)]
    pub answer_artifact: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Item {
    #[serde(flatten)]
    pub source: Source,
    pub revision: String,
    pub origin: Origin,
    pub status: Status,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub released_input_id: Option<String>,
}

impl Item {
    pub fn view(&self) -> Value {
        let reason = match self.status {
            Status::Pending => None,
            Status::PossiblyRead => Some("possiblyRead"),
            Status::Released | Status::Abandoned => Some("alreadyDecided"),
        };
        let available = self.source.content.is_some() || self.source.answer_artifact.is_some();
        let release = reason.or_else(|| (!available).then_some("contentUnavailable"));
        json!({
            "inputId": self.source.input_id, "revision": self.revision, "origin": self.origin,
            "kind": self.source.kind, "status": self.status, "sender": self.source.sender,
            "receivedAt": self.source.received_at, "summary": self.source.summary,
            "contentAvailable": available, "source": self.source.source,
            "readEvidence": self.source.read_evidence, "releasedInputId": self.released_input_id,
            "actions": {
                "release": action(release),
                "abandon": action(reason),
                "retain": action(Some("alreadyListed"))
            }
        })
    }
}

fn action(reason: Option<&str>) -> Value {
    reason.map_or_else(|| json!({"allowed": true}), |why| json!({"allowed": false, "reason": why}))
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Decision {
    Release,
    Abandon,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ItemRequest {
    pub input_id: String,
    pub expected_revision: String,
    pub action_id: String,
    pub decision: Decision,
    pub owner_note: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HoldRequest {
    pub mode: Mode,
    pub sender: Option<Sender>,
    pub expected_revision: String,
    pub action_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NoteAuthor {
    pub kind: String,
    pub display_name: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Replay {
    pub input_id: String,
    pub source_input_id: String,
    pub origin: Origin,
    #[serde(default)]
    pub released_at: i64,
    pub source: Value,
    pub sender: Option<SourceSender>,
    pub content: String,
    pub note: Option<ReplayNote>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplayNote {
    pub author: NoteAuthor,
    pub text: String,
}

#[derive(Debug)]
pub struct ReviewError {
    pub code: &'static str,
    pub details: Value,
}

impl std::fmt::Display for ReviewError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.code)
    }
}

impl std::error::Error for ReviewError {}

fn refusal(code: &'static str, details: Value) -> anyhow::Error {
    ReviewError { code, details }.into()
}

fn revision() -> String {
    uuid::Uuid::new_v4().to_string()
}

pub struct Store {
    path: PathBuf,
}

impl Store {
    pub fn open_default() -> anyhow::Result<Self> {
        #[cfg(test)]
        if let Some(store) = turn_note_tests::private_store() {
            return Ok(store);
        }
        Ok(Self::at(crate::config::paths::config_dir()?.join(crate::store::domain::INCOMING_REVIEW.path)))
    }

    pub fn at(path: PathBuf) -> Self {
        Self { path }
    }

    fn connect(&self, create: bool) -> anyhow::Result<Option<Connection>> {
        if !create && !self.path.try_exists()? {
            return Ok(None);
        }
        let existed = self.path.try_exists()?;
        if create {
            let parent = self.path.parent().unwrap_or_else(|| Path::new("."));
            std::fs::create_dir_all(parent)?;
        }
        let mut flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        if create {
            flags |= OpenFlags::SQLITE_OPEN_CREATE;
        }
        let mut connection = Connection::open_with_flags(&self.path, flags)?;
        connection.busy_timeout(REVIEW_TIMEOUT)?;
        #[cfg(test)]
        turn_note_tests::watch_writer(&mut connection)?;
        connection.execute_batch("PRAGMA synchronous=FULL;")?;
        if !existed {
            connection.execute_batch("PRAGMA journal_mode=WAL;")?;
        }
        let version: u32 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if version < 3 {
            let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.execute_batch(SCHEMA)?;
            tx.commit()?;
        } else {
            anyhow::ensure!(version == 3, "unsupported incoming review store version");
        }
        Ok(Some(connection))
    }

    pub fn hold(&self, session: &str) -> anyhow::Result<Hold> {
        self.connect(false)?.map(|db| read_hold(&db, session)).transpose().map(Option::unwrap_or_default)
    }

    pub fn set_hold(&self, session: &str, request: &HoldRequest) -> anyhow::Result<Value> {
        if (request.mode == Mode::Sender) != request.sender.is_some()
            || request.sender.as_ref().is_some_and(|sender| {
                !valid_id(&sender.host_id) || !valid_id(&sender.subject_id)
            })
        {
            return Err(refusal("invalid_params", json!({"field": "sender"})));
        }
        self.action(session, RULE_METHOD, &request.action_id, request, |tx| {
            let prior = read_hold(tx, session)?;
            expect_revision(&request.expected_revision, &prior.revision)?;
            let hold = Hold { revision: revision(), mode: request.mode, sender: request.sender.clone() };
            tx.execute("INSERT INTO incoming_hold(session, body) VALUES(?1,?2)
                ON CONFLICT(session) DO UPDATE SET body=excluded.body",
                params![session, serde_json::to_string(&hold)?])?;
            Ok(json!({"hold": hold}))
        })
    }

    /// Run in the source's delivery lock, before the claimant can read the payload.
    /// A caller with an already submitted source passes uncertain evidence.
    pub fn capture(&self, session: &str, source: Source) -> anyhow::Result<bool> {
        self.capture_with_claim(session, source, false)
    }

    fn capture_with_claim(&self, session: &str, source: Source, claim: bool) -> anyhow::Result<bool> {
        let Some(mut db) = self.connect(false)? else {
            return Ok(false);
        };
        let is_bus = source.source["messageId"].as_str() == Some(source.input_id.as_str());
        if claim && is_bus {
            let item = read_item(&db, session, &source.input_id)?;
            if item.as_ref().is_some_and(|item| item.status.blocks_original()) {
                return Ok(true);
            }
            if bus_id_claimed(&db, session, &source.input_id)?
                && (item.is_some() || holding_origin(&db, session, source.sender.as_ref())?.is_none())
            {
                return Ok(false);
            }
        }
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        Self::capture_in_tx(tx, session, source, claim, is_bus)
    }

    // Only contention while acquiring the transaction permits reselection.
    // An error after BEGIN must reach the caller, including commit failures.
    fn try_capture_turn_note(
        db: &mut Connection, session: &str, source: Source,
    ) -> anyhow::Result<Option<bool>> {
        let tx = match db.transaction_with_behavior(TransactionBehavior::Immediate) {
            Ok(tx) => tx,
            Err(error) if error.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy) => {
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        };
        Store::capture_in_tx(tx, session, source, false, true).map(Some)
    }

    fn wait_for_turn_note_writer(db: &mut Connection, remaining: Duration) -> anyhow::Result<()> {
        db.busy_timeout(remaining)?;
        #[cfg(test)]
        turn_note_tests::watch_writer(db)?;
        db.transaction_with_behavior(TransactionBehavior::Immediate)?.rollback()?;
        db.busy_timeout(Duration::ZERO)?;
        Ok(())
    }

    fn capture_in_tx(
        tx: Transaction<'_>, session: &str, mut source: Source, claim: bool, is_bus: bool,
    ) -> anyhow::Result<bool> {
        let was_claimed = is_bus && bus_id_claimed(&tx, session, &source.input_id)?;
        if was_claimed {
            source.read_evidence = ReadEvidence::Uncertain;
        }
        let existing = read_item(&tx, session, &source.input_id)?;
        if let Some(item) = existing {
            if item.status == Status::PossiblyRead && source.read_evidence == ReadEvidence::Unclaimed {
                let item = Item { source, status: Status::Pending, revision: revision(), ..item };
                tx.execute("UPDATE incoming_item SET body=?3 WHERE session=?1 AND input_id=?2",
                    params![session, item.source.input_id, serde_json::to_string(&item)?])?;
                tx.commit()?;
                api::queue_item_change(session, &item.source.input_id);
                return Ok(true);
            }
            if claim && !was_claimed && !item.status.blocks_original() {
                claim_bus_id(&tx, session, &item.source.input_id)?;
                tx.commit()?;
            }
            return Ok(item.status.blocks_original());
        }
        let Some(origin) = holding_origin(&tx, session, source.sender.as_ref())? else {
            if claim && !was_claimed {
                claim_bus_id(&tx, session, &source.input_id)?;
                tx.commit()?;
            }
            return Ok(false);
        };
        let status = if source.read_evidence == ReadEvidence::Unclaimed {
            Status::Pending
        } else {
            Status::PossiblyRead
        };
        let item = Item { source, origin, status, revision: revision(), released_input_id: None };
        insert_item(&tx, session, &item)?;
        if claim && !was_claimed && !status.blocks_original() {
            claim_bus_id(&tx, session, &item.source.input_id)?;
        }
        tx.commit()?;
        api::queue_item_change(session, &item.source.input_id);
        Ok(status.blocks_original())
    }

    fn would_hold(&self, session: &str, source: &Source) -> anyhow::Result<bool> {
        let Some(db) = self.connect(false)? else { return Ok(false) };
        if let Some(item) = read_item(&db, session, &source.input_id)? {
            return Ok(item.status.blocks_original());
        }
        Ok(source.read_evidence == ReadEvidence::Unclaimed
            && holding_origin(&db, session, source.sender.as_ref())?.is_some())
    }

    /// Only for deliveries already frozen as QueuedAsEvent. The caller
    /// captures unclaimed inputs first. For a frozen item would_hold sees
    /// Uncertain evidence, so only its existing decision can block it.
    /// Straddle the pure Ask/roster check with one connection's data_version.
    /// No review read, open or migration runs under either fence.
    pub(crate) fn with_visible_event(
        &self, session: &str, ids: &[String], check: impl FnOnce() -> anyhow::Result<bool>,
    ) -> anyhow::Result<bool> {
        let version = |db: &Connection| -> rusqlite::Result<i64> {
            db.pragma_query_value(None, "data_version", |row| row.get(0))
        };
        if !self.path.try_exists()? {
            return Ok(check()? && !self.path.try_exists()?);
        }
        let prepare = || -> anyhow::Result<Option<_>> {
            let db = Connection::open_with_flags(&self.path,
                OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX)?;
            db.busy_timeout(Duration::ZERO)?;
            let before = version(&db)?;
            let schema: u32 = db.pragma_query_value(None, "user_version", |row| row.get(0))?;
            if schema != 3 { return Ok(None); }
            for id in ids {
                if read_item(&db, session, id)?.is_some_and(|item| item.status.blocks_original()) {
                    return Ok(None);
                }
            }
            Ok(Some((db, before)))
        };
        let Ok(Some((db, before))) = prepare() else { return Ok(false) };
        Ok(check()? && version(&db).ok() == Some(before))
    }

    pub fn is_blocked(&self, session: &str, input_id: &str) -> anyhow::Result<bool> {
        let Some(db) = self.connect(false)? else { return Ok(false) };
        Ok(read_item(&db, session, input_id)?.is_some_and(|item| item.status.blocks_original()))
    }

    pub fn abandoned_delivery(&self, input_id: &str) -> anyhow::Result<bool> {
        let Some(db) = self.connect(false)? else { return Ok(false) };
        Ok(db.query_row("SELECT 1 FROM incoming_item WHERE input_id=?1
            AND json_extract(body, '$.status')='abandoned' AND json_extract(body, '$.source.deliveryId')=?1 LIMIT 1",
            [input_id], |_| Ok(())).optional()?.is_some())
    }

    pub fn decide(&self, session: &str, request: &ItemRequest, author: &NoteAuthor) -> anyhow::Result<Value> {
        let answer = self.resolve_decision_answer(session, request)?;
        self.decide_with_answer(session, request, author, answer)
    }

    fn resolve_decision_answer(&self, session: &str, request: &ItemRequest) -> anyhow::Result<Option<(String, String)>> {
        if matches!(request.decision, Decision::Release) {
            self.resolve_answer(session, &request.input_id)
        } else {
            Ok(None)
        }
    }

    fn decide_with_answer(&self, session: &str, request: &ItemRequest, author: &NoteAuthor,
        resolved_answer: Option<(String, String)>,
    ) -> anyhow::Result<Value> {
        if !valid_id(&request.input_id)
            || request.owner_note.as_ref().is_some_and(|note| note.len() > 4096)
            || matches!(request.decision, Decision::Abandon) && request.owner_note.is_some()
        {
            return Err(refusal("invalid_params", json!({"field": "inputId or ownerNote"})));
        }
        self.action(session, ITEM_METHOD, &request.action_id, request, |tx| {
            let mut item = read_item(tx, session, &request.input_id)?
                .ok_or_else(|| refusal("incoming_review_not_found", json!({"inputId": request.input_id})))?;
            expect_revision(&request.expected_revision, &item.revision)?;
            match item.status {
                Status::PossiblyRead => return Err(refusal("incoming_review_possibly_read", item.view())),
                Status::Released | Status::Abandoned => return Err(refusal("incoming_review_already_decided", item.view())),
                Status::Pending => {}
            }
            item.revision = revision();
            match request.decision {
                Decision::Release => {
                    let content = item.source.content.clone().or_else(|| resolved_answer
                        .filter(|(artifact_id, _)| item.source.answer_artifact.as_ref() == Some(artifact_id))
                        .map(|(_, text)| text)).ok_or_else(||
                            refusal("incoming_review_content_unavailable", item.view()))?;
                    let replay = Replay {
                        input_id: format!("incoming-review-{}", revision()),
                        source_input_id: item.source.input_id.clone(),
                        origin: item.origin,
                        released_at: chrono::Utc::now().timestamp(),
                        source: item.source.source.clone(),
                        sender: item.source.sender.clone(),
                        content,
                        note: request.owner_note.as_ref().map(|text| ReplayNote {
                            author: author.clone(), text: text.clone()
                        }),
                    };
                    tx.execute("INSERT INTO incoming_replay(session,input_id,body) VALUES(?1,?2,?3)",
                        params![session, replay.input_id, serde_json::to_string(&replay)?])?;
                    item.status = Status::Released;
                    item.released_input_id = Some(replay.input_id);
                }
                Decision::Abandon => item.status = Status::Abandoned,
            }
            tx.execute("UPDATE incoming_item SET body=?3, visible=?4 WHERE session=?1 AND input_id=?2",
                params![session, request.input_id, serde_json::to_string(&item)?, item.status.visible()])?;
            Ok(json!({"item": item.view()}))
        })
    }

    fn resolve_answer(&self, session: &str, input_id: &str) -> anyhow::Result<Option<(String, String)>> {
        let Some(db) = self.connect(false)? else { return Ok(None) };
        let artifact = read_item(&db, session, input_id)?
            .filter(|item| item.status == Status::Pending && item.source.content.is_none())
            .and_then(|item| item.source.answer_artifact);
        drop(db);
        let Some(artifact) = artifact else { return Ok(None) };
        let ask_store = crate::asks::store::AskStore::open_default()?;
        Ok(ask_store.read_artifact(&artifact, Some(session))?
            .map(|(_, raw)| (artifact, String::from_utf8_lossy(&raw).into_owned())))
    }

    pub fn page(&self, session: &str, after: i64, limit: usize) -> anyhow::Result<(Vec<Value>, Option<i64>)> {
        self.page_with_status(session, after, limit, "waiting")
    }

    pub fn page_with_status(&self, session: &str, after: i64, limit: usize, status: &str) -> anyhow::Result<(Vec<Value>, Option<i64>)> {
        let Some(db) = self.connect(false)? else { return Ok((Vec::new(), None)) };
        let limit = limit.clamp(1, 100);
        let default = status == "waiting";
        let sql = if default {
            "SELECT seq,body FROM incoming_item WHERE session=?1 AND visible=1 AND seq>?2 ORDER BY seq LIMIT ?3"
        } else {
            "SELECT seq,body FROM incoming_item WHERE session=?1 AND seq>?2
                AND (?4='all' OR json_extract(body, '$.status')=?4) ORDER BY seq LIMIT ?3"
        };
        let mut query = db.prepare_cached(sql)?;
        let mut rows = if default {
            query.query(params![session, after, limit as i64 + 1])?
        } else {
            query.query(params![session, after, limit as i64 + 1, status])?
        };
        let mut items = Vec::with_capacity(limit);
        let mut last = None;
        while let Some(row) = rows.next()? {
            if items.len() == limit {
                return Ok((items, last));
            }
            let item: Item = serde_json::from_str(&row.get::<_, String>(1)?)?;
            items.push(item.view());
            last = Some(row.get(0)?);
        }
        Ok((items, None))
    }

    pub fn pending_count(&self, session: &str) -> anyhow::Result<u64> {
        let Some(db) = self.connect(false)? else { return Ok(0) };
        let count: i64 = db.query_row("SELECT count(*) FROM incoming_item
            WHERE session=?1 AND visible=1 AND json_extract(body, '$.status')='pending'",
            [session], |row| row.get(0))?;
        Ok(count.try_into()?)
    }

    pub fn replay_queue(&self, session: &str, limit: usize) -> anyhow::Result<Vec<Replay>> {
        let Some(db) = self.connect(false)? else { return Ok(Vec::new()) };
        let mut query = db.prepare_cached("SELECT body FROM incoming_replay WHERE session=?1
            AND accepted=0 ORDER BY seq LIMIT ?2")?;
        let mut rows = query.query(params![session, limit.clamp(1, 100) as i64])?;
        let mut results = Vec::new();
        while let Some(row) = rows.next()? {
            results.push(serde_json::from_str(&row.get::<_, String>(0)?)?);
        }
        Ok(results)
    }

    pub fn ack_replay(&self, session: &str, input_id: &str) -> anyhow::Result<()> {
        if let Some(db) = self.connect(false)? {
            db.execute("UPDATE incoming_replay SET accepted=1 WHERE session=?1 AND input_id=?2",
                params![session, input_id])?;
        }
        Ok(())
    }

    fn action(
        &self, session: &str, method: &str, action_id: &str, request: &impl Serialize,
        apply: impl FnOnce(&Transaction<'_>) -> anyhow::Result<Value>,
    ) -> anyhow::Result<Value> {
        self.action_with_fresh(session, method, action_id, request, apply).map(|(value, _)| value)
    }

    fn action_with_fresh(
        &self, session: &str, method: &str, action_id: &str, request: &impl Serialize,
        apply: impl FnOnce(&Transaction<'_>) -> anyhow::Result<Value>,
    ) -> anyhow::Result<(Value, bool)> {
        if !valid_id(action_id) {
            return Err(refusal("invalid_params", json!({"field": "actionId"})));
        }
        let request = serde_json::to_string(request)?;
        let mut db = self.connect(true)?.expect("create opens store");
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let prior: Option<(String, String, String)> = tx.query_row(
            "SELECT method,request,response FROM incoming_action WHERE session=?1 AND action_id=?2",
            params![session, action_id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        ).optional()?;
        if let Some((prior_method, prior_request, prior_response)) = prior {
            if prior_method == method && prior_request == request {
                return Ok((serde_json::from_str(&prior_response)?, false));
            }
            return Err(refusal("incoming_review_action_id_conflict", json!({"actionId": action_id})));
        }
        let result = apply(&tx)?;
        tx.execute("INSERT INTO incoming_action(session,action_id,method,request,response) VALUES(?1,?2,?3,?4,?5)",
            params![session, action_id, method, request, serde_json::to_string(&result)?])?;
        tx.commit()?;
        Ok((result, true))
    }
}

fn claim_bus_id(tx: &Transaction<'_>, session: &str, input_id: &str) -> anyhow::Result<()> {
    tx.execute("INSERT OR IGNORE INTO incoming_bus_claim(session,input_id) VALUES (?1,?2)", params![session, input_id])?;
    Ok(())
}

fn bus_id_claimed(db: &Connection, session: &str, input_id: &str) -> anyhow::Result<bool> {
    Ok(db.query_row("SELECT 1 FROM incoming_bus_claim WHERE session=?1 AND input_id=?2",
        params![session, input_id], |_| Ok(())).optional()?.is_some())
}

fn holding_origin(db: &Connection, session: &str, sender: Option<&SourceSender>) -> anyhow::Result<Option<Origin>> {
    let active = db.query_row("SELECT 1 FROM revert_review WHERE session=?1 AND active=1",
        [session], |_| Ok(())).optional()?.is_some();
    if active {
        return Ok(Some(Origin::RevertPause));
    }
    Ok(read_hold(db, session)?.matches(sender).then_some(Origin::IncomingHold))
}

fn read_hold(db: &Connection, session: &str) -> anyhow::Result<Hold> {
    let body: Option<String> = db.query_row("SELECT body FROM incoming_hold WHERE session=?1",
        [session], |row| row.get(0)).optional()?;
    body.map(|body| serde_json::from_str(&body)).transpose().map(Option::unwrap_or_default).map_err(Into::into)
}

fn read_item(db: &Connection, session: &str, input_id: &str) -> anyhow::Result<Option<Item>> {
    let body: Option<String> = db.query_row("SELECT body FROM incoming_item WHERE session=?1 AND input_id=?2",
        params![session, input_id], |row| row.get(0)).optional()?;
    body.map(|body| serde_json::from_str(&body)).transpose().map_err(Into::into)
}

fn insert_item(db: &Connection, session: &str, item: &Item) -> anyhow::Result<()> {
    db.execute("INSERT INTO incoming_item(session,input_id,body,visible) VALUES(?1,?2,?3,?4)",
        params![session, item.source.input_id, serde_json::to_string(item)?, item.status.visible()])?;
    Ok(())
}

fn expect_revision(expected: &str, actual: &str) -> anyhow::Result<()> {
    if expected == actual {
        Ok(())
    } else {
        Err(refusal("incoming_review_revision_conflict", json!({"revision": actual})))
    }
}

fn valid_id(id: &str) -> bool {
    !id.trim().is_empty() && id.len() <= 512
}

mod revert;
pub use revert::*;
mod transport;
pub use transport::*;
pub(in crate::management::v2) mod api;
pub(super) mod preview;
mod replay;
mod recovery;
pub(super) use recovery::reconcile_startup;
pub use replay::{drain_replays, is_replay, order_redriven_replays, replay_model_text, replay_projection, REPLAY_EVENT, REPLAY_SOURCE, REPLAY_VIEW};

/// Keep prior-poll evidence until the canonical source is terminal. A
/// transport ACK alone does not fence a source that can be queued again.
pub fn prune_bus_claims(repo: &super::agent_bus_state::AgentBusMessageRepository, cursor: &mut i64) -> anyhow::Result<()> {
    Store::open_default()?.prune_bus_claims(repo, cursor)
}

impl Store {
    fn prune_bus_claims(&self, repo: &super::agent_bus_state::AgentBusMessageRepository, cursor: &mut i64) -> anyhow::Result<()> {
        const LIMIT: usize = 128;
        let Some(mut db) = self.connect(false)? else { return Ok(()) };
        let rows: Vec<(i64, String, String)> = {
            let mut query = db.prepare_cached(
                "SELECT rowid,session,input_id FROM incoming_bus_claim WHERE rowid>?1 ORDER BY rowid LIMIT ?2",
            )?;
            let mapped = query.query_map(params![*cursor, LIMIT as i64], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
            mapped.collect::<Result<_, _>>()?
        };
        if !rows.is_empty() {
            let ids = rows.iter().map(|(_, _, id)| id.clone()).collect::<Vec<_>>();
            let terminal = repo.terminal_incoming_claims(&ids)?;
            if !terminal.is_empty() {
                let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
                for (rowid, session, id) in &rows {
                    if terminal.contains(id) {
                        tx.execute("DELETE FROM incoming_bus_claim WHERE rowid=?1 AND session=?2 AND input_id=?3",
                            params![rowid, session, id])?;
                    }
                }
                tx.commit()?;
            }
        }
        *cursor = if rows.len() == LIMIT { rows.last().expect("full page").0 } else { 0 };
        Ok(())
    }
}

#[cfg(test)]
mod turn_note_tests;
#[cfg(test)]
mod tests;

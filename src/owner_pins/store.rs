//! The owner pins database (`runtime/owner-pins/owner-pins.sqlite3`): one
//! bounded immediate transaction per call, so limits, key de-duplication and
//! action-id replays hold across daemon processes. Every list is bounded
//! (open pins are capped per host; resolved ones are paged).

use super::*;
use chrono::{DateTime, Duration as ChronoDuration, SecondsFormat, Utc};
use rusqlite::{params, Connection, OptionalExtension, Row, Transaction, TransactionBehavior};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

#[cfg(test)]
#[test]
#[ignore = "requires an explicitly marked release business copy"]
fn release_data_copy_owner_pins_validate_and_reopen() {
    let home = PathBuf::from(crate::config::env::var_os("CUTEX_RELEASE_DATA_COPY").expect("explicit copy"));
    assert!(home.is_absolute() && home.join(".cutex-release-data-copy").is_file());
    assert_eq!(crate::config::paths::config_dir().unwrap().canonicalize().unwrap(), home.canonicalize().unwrap());
    let root = home.join("runtime/owner-pins");
    if !root.join(DB_FILE).exists() { eprintln!("RELEASE DATA COPY owner pins absent"); return; }
    for pass in 0..2 {
        let store = OwnerPinsStore::open(&root).unwrap();
        let connection = store.connection().unwrap();
        let mut statement = connection.prepare(&format!("SELECT {COLUMNS} FROM pins")).unwrap();
        let count = statement.query_map([], read_pin).unwrap().map(|row| row.unwrap()).count();
        let mut actions = connection.prepare("SELECT result FROM pin_actions").unwrap();
        for result in actions.query_map([], |row| row.get::<_, String>(0)).unwrap() {
            let _: Value = serde_json::from_str(&result.unwrap()).unwrap();
        }
        eprintln!("RELEASE DATA COPY owner pins pass={pass} pins={count}");
    }
}

const DB_FILE: &str = "owner-pins.sqlite3";
const SCHEMA_VERSION: i64 = 1;
pub(crate) struct MemoWriter(Connection);
pub(crate) struct MemoWrite<'a>(Transaction<'a>);

impl MemoWriter {
    /// Only a busy BEGIN is retryable. Never retry an attempted mutation.
    pub(crate) fn try_begin(&mut self) -> PinResult<Option<MemoWrite<'_>>> {
        use rusqlite::ErrorCode;
        match self.0.transaction_with_behavior(TransactionBehavior::Immediate) {
            Ok(tx) => Ok(Some(MemoWrite(tx))),
            Err(error) if matches!(error.sqlite_error_code(),
                Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    /// Probe outside PA authority and restore zero wait before reauthorization.
    pub(crate) fn wait(&mut self, timeout: Duration) -> PinResult<()> {
        self.0.busy_timeout(timeout)?;
        let probe = self.0.transaction_with_behavior(TransactionBehavior::Immediate)
            .and_then(Transaction::rollback);
        self.0.busy_timeout(Duration::ZERO)?;
        Ok(probe?)
    }

    #[cfg(test)]
    pub(crate) fn test_connection(&mut self) -> &mut Connection {
        &mut self.0
    }
}

pub(crate) const WRITE_BUSY_TIMEOUT: Duration = Duration::from_secs(5);
/// Idempotency receipts of agent calls (not owner data) are kept this long.
const ACTION_RETENTION_DAYS: i64 = 7;
const OWNER_CREATE_HISTORY: i64 = 512;
const COLUMNS: &str = "pin_id, pin_key, author, agent_id, agent_name, kind, title, detail, links, turn_id, state, resolved_by, resolution, created_at, updated_at, resolved_at, revision, decision";

/// What an agent asked for (already validated by the tool).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AgentRequest {
    pub pin_id: Option<String>,
    pub key: Option<String>,
    pub kind: Option<Kind>,
    pub title: Option<String>,
    pub detail: Option<String>,
    pub links: Option<Vec<Link>>,
    /// done / dropped: resolve the addressed pin.
    pub resolve: Option<State>,
    pub note: Option<String>,
    pub options: Option<Vec<DecisionOption>>,
    pub allow_custom: Option<bool>,
}

/// An exact, revision-checked memo change from the PA tool.
pub(crate) enum MemoChange {
    Update(AgentRequest),
    Resolve { state: State, note: Option<String> },
    Answer(AnswerInput),
}

pub enum AnswerInput {
    Option { index: usize, note: Option<String> },
    Custom { text: String, note: Option<String> },
}

#[derive(Debug)]
pub(crate) struct PendingReply {
    pub pin_id: String,
    pub message_id: String,
    pub agent_id: String,
    pub text: String,
    pub attempts: u32,
}

/// What a reopen revoked: a reply that may already have been handed to
/// delivery. The reopen records it durably (`pin_reply_revocations`); the
/// caller and the reply worker ask the input pipeline to drop it
/// (`input_disposal`) and then forget it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RevokedReply {
    pub agent_id: String,
    pub message_id: String,
}

/// Page size for draining `pin_reply_revocations`.
pub(crate) const REVOCATION_PAGE: usize = 32;

/// This process's prefix for claim tokens: `pid@started_at#`. A claim is
/// exclusive while the process that made it is alive (same pid and start
/// time); a claim left by a dead process may be taken over.
fn claim_prefix() -> &'static str {
    static PREFIX: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    PREFIX.get_or_init(|| {
        let pid = std::process::id();
        let started = crate::platform::process::process_started_at(pid).map(|at| at.to_rfc3339()).unwrap_or_default();
        format!("{pid}@{started}#")
    })
}

/// Whether the process that made this claim may still be alive. A token that
/// does not parse names no live process. A running pid counts as dead only
/// when its start time was read and differs (pid reuse); an unreadable start
/// time keeps the claim.
fn claimant_alive(token: &str) -> bool {
    claimant_alive_with(token, crate::platform::process::process_is_running, crate::platform::process::process_started_at)
}

fn claimant_alive_with(token: &str, running: impl Fn(u32) -> bool, started_at: impl Fn(u32) -> anyhow::Result<DateTime<Utc>>) -> bool {
    let Some((process, _)) = token.split_once('#') else { return false };
    let Some((pid, started)) = process.split_once('@') else { return false };
    let Ok(pid) = pid.parse::<u32>() else { return false };
    if !running(pid) { return false; }
    started.is_empty() || started_at(pid).map_or(true, |at| at.to_rfc3339() == started)
}

/// An exclusive claim on one generation of one reply. Every result is a
/// single statement conditioned on this claim's token, so a result after a
/// reopen, a re-answer or a takeover changes nothing. Dropped without a
/// result (error or panic), the claim is released and the reply stays due.
pub(crate) struct ReplyClaim<'a> {
    store: &'a OwnerPinsStore,
    pin_id: String,
    attempts: u32,
    token: String,
    settled: bool,
}

impl ReplyClaim<'_> {
    /// One statement; only a recorded result keeps the claim from being released.
    fn settle(&mut self, sql: &str, extra: Option<&dyn rusqlite::ToSql>) -> PinResult<()> {
        let db = self.store.connection()?;
        match extra {
            Some(value) => db.execute(sql, params![self.pin_id, self.token, value])?,
            None => db.execute(sql, params![self.pin_id, self.token])?,
        };
        self.settled = true;
        Ok(())
    }

    pub(crate) fn finish(mut self) -> PinResult<()> {
        self.settle("DELETE FROM pin_reply_outbox WHERE pin_id=?1 AND claim_token=?2", None)
    }

    pub(crate) fn postpone(mut self, now: DateTime<Utc>) -> PinResult<()> {
        let seconds = (5 * (1_i64 << self.attempts.min(9))).min(1800);
        self.settle("UPDATE pin_reply_outbox SET retry_at=?3,attempts=MIN(attempts+1,1000000),claim_token=NULL
            WHERE pin_id=?1 AND claim_token=?2", Some(&stamp(now + ChronoDuration::seconds(seconds))))
    }

    pub(crate) fn terminate(mut self, reason: &str) -> PinResult<()> {
        // The pin retains the answer. The outbox only needs the terminal reason.
        self.settle("UPDATE pin_reply_outbox SET terminal_reason=?3,text='',claim_token=NULL WHERE pin_id=?1 AND claim_token=?2",
            Some(&reason))
    }
}

impl Drop for ReplyClaim<'_> {
    fn drop(&mut self) {
        if self.settled { return; }
        // Best effort; if the store is unusable the claim ends with the process.
        if let Ok(db) = self.store.connection() {
            let _ = db.execute("UPDATE pin_reply_outbox SET claim_token=NULL WHERE pin_id=?1 AND claim_token=?2", params![self.pin_id, self.token]);
        }
    }
}

fn ensure_column(db: &Connection, table: &str, column: &str, definition: &str) -> PinResult<()> {
    let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info(?1) WHERE name=?2)",
        params![table,column], |row| row.get(0))?;
    if !exists { db.execute_batch(&format!("ALTER TABLE {table} ADD COLUMN {column} {definition}"))?; }
    Ok(())
}

/// The caller as the bus knows it.
#[derive(Clone, Debug)]
pub struct AgentCaller {
    pub agent_id: String,
    pub agent_name: Option<String>,
    pub turn_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OwnerPinList {
    pub pins: Vec<OwnerPin>,
    /// Open pins on this host (all agents), whatever the filter.
    pub open_count: usize,
}

#[derive(Clone, Debug)]
pub struct OwnerPinsStore {
    root: PathBuf,
}

fn stamp(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Millis, true)
}

impl OwnerPinsStore {
    pub(crate) fn export_r298(home:&Path,displaced:&Path)->anyhow::Result<bool> {
        let root=home.join("runtime/owner-pins");
        if !root.join(DB_FILE).try_exists()? {return Ok(false)}
        let store=Self::open(root).map_err(|e|anyhow::anyhow!("{}",e.code().1))?;
        let mut conn=store.connection().map_err(|e|anyhow::anyhow!("{}",e.code().1))?;
        let tx=conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let originals={let mut q=tx.prepare(&format!("SELECT {COLUMNS} FROM pins WHERE author='owner' AND agent_id<>'owner' ORDER BY pin_id"))?;
            let rows=q.query_map([],read_pin)?.collect::<rusqlite::Result<Vec<_>>>()?;rows};
        if originals.is_empty(){return Ok(false)}
        let snapshot=displaced.join("older-stores/r299-owner-notes.json");
        if snapshot.try_exists()? {anyhow::ensure!(serde_json::from_slice::<Vec<OwnerPin>>(&std::fs::read(&snapshot)?)?==originals,"owner note snapshot differs");}
        else{crate::config::atomic::write_private_pretty_json_atomic(&snapshot,&originals,"r299 owner note addressing snapshot")?;}
        // r298 does not distinguish author in its agent mutation predicate.
        // Keep notes visible to the owner, addressed to the unassigned sentinel.
        for pin in &originals {tx.execute("UPDATE pins SET agent_id='owner',agent_name=NULL,revision=revision+1 WHERE pin_id=?1",[&pin.pin_id])?;}
        tx.commit()?;Ok(true)
    }
    pub fn open_default() -> PinResult<Self> {
        Self::open(crate::config::paths::runtime_dir()?.join("owner-pins"))
    }

    pub fn open(root: impl Into<PathBuf>) -> PinResult<Self> {
        let root = root.into();
        crate::management::client_tokens::ensure_private_dir(&root)?;
        // SQLite NOFOLLOW rejects symlinked ancestors too. Resolve only the
        // private directory, never the database file or its sidecars.
        #[cfg(unix)]
        let root = root.canonicalize().map_err(anyhow::Error::from)?;
        let store = Self { root };
        let mut connection = store.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let version: i64 = transaction.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if version > SCHEMA_VERSION {
            return Err(PinError::Storage(anyhow::anyhow!("owner pins database requires a newer cutex")));
        }
        if version == 0 {
            transaction.execute_batch(
                "CREATE TABLE IF NOT EXISTS pins (
                   pin_id TEXT PRIMARY KEY, pin_key TEXT, author TEXT NOT NULL,
                   agent_id TEXT NOT NULL, agent_name TEXT, kind TEXT NOT NULL,
                   title TEXT NOT NULL, detail TEXT, links TEXT NOT NULL, turn_id TEXT,
                   state TEXT NOT NULL, resolved_by TEXT, resolution TEXT,
                   created_at TEXT NOT NULL, updated_at TEXT NOT NULL, resolved_at TEXT,
                   revision INTEGER NOT NULL CHECK (revision > 0)
                 );
                 CREATE INDEX IF NOT EXISTS pins_state_time ON pins(state, created_at DESC);
                 CREATE INDEX IF NOT EXISTS pins_agent_state ON pins(agent_id, state, created_at DESC);
                 CREATE INDEX IF NOT EXISTS pins_resolved ON pins(state, resolved_at DESC);
                 CREATE UNIQUE INDEX IF NOT EXISTS pins_open_key ON pins(agent_id, pin_key) WHERE state = 'open' AND pin_key IS NOT NULL;
                 CREATE TABLE IF NOT EXISTS pin_actions (
                   agent_id TEXT NOT NULL, action_id TEXT NOT NULL, digest TEXT NOT NULL,
                   result TEXT NOT NULL, at TEXT NOT NULL, PRIMARY KEY(agent_id, action_id)
                 );
                 CREATE INDEX IF NOT EXISTS pin_actions_time ON pin_actions(agent_id, at);",
            )?;
            transaction.pragma_update(None, "user_version", SCHEMA_VERSION)?;
        }
        transaction.execute_batch("CREATE TABLE IF NOT EXISTS owner_create_actions (action_id TEXT PRIMARY KEY,digest TEXT NOT NULL,result TEXT NOT NULL);")?;
        transaction.execute_batch("CREATE INDEX IF NOT EXISTS pins_owner_notes ON pins(agent_id,author,state,pin_id);")?;
        ensure_column(&transaction, "pins", "decision", "TEXT")?;
        transaction.execute_batch("CREATE TABLE IF NOT EXISTS pin_reply_outbox (
            pin_id TEXT PRIMARY KEY, agent_id TEXT NOT NULL, text TEXT NOT NULL, retry_at TEXT NOT NULL DEFAULT '',
            message_id TEXT, attempts INTEGER NOT NULL DEFAULT 0, terminal_reason TEXT
        );")?;
        ensure_column(&transaction, "pin_reply_outbox", "message_id", "TEXT")?;
        ensure_column(&transaction, "pin_reply_outbox", "attempts", "INTEGER NOT NULL DEFAULT 0")?;
        ensure_column(&transaction, "pin_reply_outbox", "terminal_reason", "TEXT")?;
        // Set when the worker claims the reply for delivery; never cleared, so a
        // reopen knows the reply may be in flight (also across a crash).
        ensure_column(&transaction, "pin_reply_outbox", "handed_off", "INTEGER NOT NULL DEFAULT 0")?;
        // The current exclusive claim (`claim_prefix` + unique id), cleared by
        // a retry, a terminal result or a release.
        ensure_column(&transaction, "pin_reply_outbox", "claim_token", "TEXT")?;
        // Revoked handed-off replies whose disposal was not yet requested:
        // written in the reopen transaction, drained by the caller and worker.
        transaction.execute_batch("CREATE TABLE IF NOT EXISTS pin_reply_revocations (
            agent_id TEXT NOT NULL, message_id TEXT NOT NULL, PRIMARY KEY(agent_id,message_id)
        );")?;
        transaction.execute_batch("CREATE INDEX IF NOT EXISTS pin_reply_due ON pin_reply_outbox(retry_at,pin_id) WHERE terminal_reason IS NULL;")?;
        transaction.commit()?;
        Ok(store)
    }

    fn connection(&self) -> PinResult<Connection> {
        let path = self.root.join(DB_FILE);
        secure_file(&path, true)?;
        self.secure_files()?;
        #[cfg(unix)]
        let connection = Connection::open_with_flags(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        #[cfg(not(unix))]
        let connection = Connection::open(path)?;
        connection.busy_timeout(WRITE_BUSY_TIMEOUT)?;
        enable_wal(&connection)?;
        connection.pragma_update(None, "synchronous", "FULL")?;
        // On Unix, SQLite inherits the secured database mode for new sidecars.
        #[cfg(not(unix))]
        self.secure_files()?;
        Ok(connection)
    }

    /// Prepare the connection before acquiring any PA authority lock.
    pub(crate) fn memo_write_connection(&self) -> PinResult<MemoWriter> {
        let connection = self.connection()?;
        connection.busy_timeout(Duration::ZERO)?;
        Ok(MemoWriter(connection))
    }

    fn secure_files(&self) -> PinResult<()> {
        for name in [DB_FILE.to_string(), format!("{DB_FILE}-wal"), format!("{DB_FILE}-shm")] {
            let path = self.root.join(name);
            match std::fs::symlink_metadata(&path) {
                Ok(_) => secure_file(&path, false)?,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
                Err(error) => return Err(PinError::Storage(error.into())),
            }
        }
        Ok(())
    }

    /// Only the authenticated Management owner path calls this method.
    pub fn owner_create_note(&self, action:&str, title:&str, detail:Option<&str>, agent:Option<&str>, now:DateTime<Utc>) -> PinResult<OwnerPin> {
        let _=text(action,"actionId",160,false)?;
        let checked_title=text(title,"title",MAX_TITLE_CHARS,false)?;
        let checked_detail=detail.map(|d|text(d,"detail",MAX_DETAIL_CHARS,true)).transpose()?;
        if agent.is_some_and(|id|!crate::agent_bus::routing::is_full_durable_cutex_session_id(id)) {return Err(invalid("agentId must be a full Cutex session id"));}
        let digest=crate::approvals::request_digest(&json!([title,detail,agent]));
        let mut conn=self.connection()?; let tx=conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some((old,result))=tx.query_row("SELECT digest,result FROM owner_create_actions WHERE action_id=?1",[action],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?))).optional()? {
            if old!=digest {return Err(PinError::IdempotencyConflict)}
            return Ok(serde_json::from_str(&result)?);
        }
        let count:i64=tx.query_row("SELECT COUNT(*) FROM pins WHERE state='open'",[],|r|r.get(0))?;
        if count>=MAX_OPEN_PER_HOST as i64 {return Err(PinError::HostFull)}
        let at=stamp(now);
        let pin=OwnerPin {pin_id:format!("pin-{}",uuid::Uuid::new_v4()),key:None,author:"owner".into(),agent_id:agent.unwrap_or("owner").into(),agent_name:None,kind:Kind::Note,title:checked_title,detail:checked_detail,links:vec![],turn_id:None,state:State::Open,resolved_by:None,resolution:None,created_at:at.clone(),updated_at:at,resolved_at:None,revision:1,decision:None};
        insert_pin(&tx,&pin)?;
        tx.execute("INSERT INTO owner_create_actions(action_id,digest,result) VALUES(?1,?2,?3)",params![action,digest,serde_json::to_string(&pin)?])?;
        tx.execute("DELETE FROM owner_create_actions WHERE rowid IN (SELECT rowid FROM owner_create_actions ORDER BY rowid DESC LIMIT -1 OFFSET ?1)",[OWNER_CREATE_HISTORY])?;
        tx.commit()?;Ok(pin)
    }
    /// `owner_pin`: create, update (by pin id or key) or resolve one of the
    /// caller's pins. Returns the tool result and the changed pin (to publish).
    pub fn agent_write(&self, caller: &AgentCaller, request: AgentRequest, action_id: &str, digest: &str, now: DateTime<Utc>) -> PinResult<(Value, Option<OwnerPin>)> {
        self.agent_write_with_origin(caller, request, action_id, digest, now, None)
    }

    pub(crate) fn pa_self_memo_receipt(intent:&crate::personal_assistants::self_actions::EffectIntent)->anyhow::Result<Option<Value>> {
        use crate::personal_assistants::{self_actions::Operation,Fault};
        anyhow::ensure!(matches!(intent.operation()?,Operation::WriteMemo{..}),Fault("invalid_arguments"));
        let path=crate::config::paths::runtime_dir()?.join("owner-pins").join(DB_FILE);
        if !path.try_exists()? {return Ok(None);}
        let db=Connection::open_with_flags(path,rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        db.busy_timeout(Duration::ZERO)?;
        let exists:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='pin_actions')",[],|r|r.get(0))?;
        if !exists {return Ok(None);}
        let prior:Option<(String,String)>=db.query_row("SELECT digest,result FROM pin_actions WHERE agent_id=?1 AND action_id=?2",params![intent.target().actor_session(),intent.effect_action_id()],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        prior.map(|(digest,result)| {
            anyhow::ensure!(digest==intent.digest(),Fault("action_conflict"));
            Ok(serde_json::from_str(&result)?)
        }).transpose()
    }

    pub(crate) fn pa_self_memo(&self,pa:&crate::personal_assistants::Store,intent:&crate::personal_assistants::self_actions::EffectIntent)->anyhow::Result<Value> {
        let actor=intent.target().actor_session();
        let db=self.connection().map_err(|e|anyhow::anyhow!("{}",e.code().1))?;
        let prior:Option<(String,String)>=db.query_row("SELECT digest,result FROM pin_actions WHERE agent_id=?1 AND action_id=?2",params![actor,intent.effect_action_id()],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        if let Some((digest,result))=prior {
            anyhow::ensure!(digest==intent.digest(),"PA memo action conflict");
            return Ok(serde_json::from_str(&result)?);
        }
        let crate::personal_assistants::self_actions::Operation::WriteMemo{key,title,detail}=intent.operation()? else {anyhow::bail!("PA memo operation required");};
        let request=super::tool::request(json!({"kind":"note","key":key,"title":title,"detail":detail})).map_err(|e|anyhow::anyhow!("{}",e.code().1))?;
        let origin=json!({"origin":"ownerInstruction","source":intent.source()});
        let (reply,changed)=crate::personal_assistants::self_actions::with_verified_effect(pa,intent,|row| {
            let caller=AgentCaller{agent_id:actor.into(),agent_name:Some(row.config.name.clone()),turn_id:intent.source().turn_id().map(str::to_owned)};
            self.agent_write_with_origin(&caller,request,intent.effect_action_id(),intent.digest(),Utc::now(),Some(&origin))
                .map_err(|e|anyhow::anyhow!("{}",e.code().1))
        })?;
        if let Some(pin)=changed {super::publish_pin(&pin);}
        Ok(reply)
    }

    pub(crate) fn pa_create(
        MemoWrite(tx): MemoWrite<'_>,
        caller: &AgentCaller,
        request: AgentRequest,
        action_id: &str,
        digest: &str,
        now: DateTime<Utc>,
    ) -> PinResult<(Value, Option<OwnerPin>)> {
        if request.pin_id.is_some() || request.key.is_some() || request.resolve.is_some() {
            return Err(invalid("create requires a new memo"));
        }
        Self::agent_write_in(tx, caller, request, action_id, digest, now, None, true)
    }

    fn write_with_receipt(
        tx: Transaction<'_>,
        agent: &str,
        action_id: &str,
        digest: &str,
        now: DateTime<Utc>,
        enforce_rate_limit: bool,
        apply: impl FnOnce(&Connection, &str) -> PinResult<(Value, Option<OwnerPin>)>,
    ) -> PinResult<(Value, Option<OwnerPin>)> {
        if let Some(receipt) = prior_receipt(&tx, agent, action_id, digest)? {
            return Ok((receipt, None));
        }
        if enforce_rate_limit {
            let hour_ago = stamp(now - ChronoDuration::hours(1));
            // Only the owner-approved delete transaction writes this receipt
            // flag. IDs and other caller input do not control the exemption.
            let recent: i64 = tx.query_row(
                "SELECT COUNT(*) FROM pin_actions WHERE agent_id=?1 AND at>?2
                 AND (CASE WHEN json_valid(result) THEN json_extract(result, '$.deleted') END) IS NOT 1",
                params![agent, hour_ago], |row| row.get(0),
            )?;
            if recent as usize >= MAX_WRITES_PER_HOUR {
                return Err(PinError::RateLimited);
            }
        }
        let at = stamp(now);
        let (result, changed) = apply(&tx, &at)?;
        remember(&tx, agent, action_id, digest, &result, &at)?;
        tx.execute("DELETE FROM pin_actions WHERE agent_id=?1 AND at<?2 AND action_id NOT LIKE 'pa-self-%'", params![agent, stamp(now - ChronoDuration::days(ACTION_RETENTION_DAYS))])?;
        tx.commit()?;
        Ok((result, changed))
    }

    fn agent_write_with_origin(
        &self,
        caller: &AgentCaller,
        request: AgentRequest,
        action_id: &str,
        digest: &str,
        now: DateTime<Utc>,
        origin: Option<&Value>,
    ) -> PinResult<(Value, Option<OwnerPin>)> {
        let mut connection = self.connection()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        Self::agent_write_in(tx, caller, request, action_id, digest, now, origin, false)
    }

    fn agent_write_in(
        tx: Transaction<'_>,
        caller: &AgentCaller,
        request: AgentRequest,
        action_id: &str,
        digest: &str,
        now: DateTime<Utc>,
        origin: Option<&Value>,
        memo_receipt: bool,
    ) -> PinResult<(Value, Option<OwnerPin>)> {
        let agent = caller.agent_id.as_str();
        Self::write_with_receipt(tx, agent, action_id, digest, now, true, |tx, at| {
            // Address: an explicit pin id (any state, own only), else the open pin with this key.
            let addressed = match (&request.pin_id, &request.key) {
                (Some(id), _) => Some(get_own(tx, agent, id)?.ok_or(PinError::NotFound)?),
                (None, Some(key)) => tx
                    .query_row(&format!("SELECT {COLUMNS} FROM pins WHERE agent_id=?1 AND author='agent' AND pin_key=?2 AND state='open'"), params![agent, key], read_pin)
                    .optional()?,
                (None, None) => None,
            };
            let (pin, created) = if let Some(state) = request.resolve {
                let mut pin = addressed.ok_or_else(|| if request.pin_id.is_none() && request.key.is_none() { invalid("state: give pin_id or key of the pin to resolve") } else { PinError::NotFound })?;
                resolve_open(&mut pin, state, request.note, "agent", at)?;
                write_pin(tx, &pin)?;
                (pin, false)
            } else if let Some(mut pin) = addressed {
                update_open(&mut pin, request, caller.agent_name.as_deref(), at)?;
                write_pin(tx, &pin)?;
                (pin, false)
            } else {
                if request.pin_id.is_some() {
                    return Err(PinError::NotFound);
                }
                let (Some(kind), Some(title)) = (request.kind, request.title.clone()) else {
                    return Err(invalid("a new pin needs kind and title"));
                };
                let decision = update_decision(kind, None, &request)?;
                // The same open title from the same agent is the same pin.
                if let Some(existing) = tx
                    .query_row(&format!("SELECT {COLUMNS} FROM pins WHERE agent_id=?1 AND author='agent' AND state='open' AND title=?2 LIMIT 1"), params![agent, title], read_pin)
                    .optional()?
                {
                    return Ok((tool_result(&existing, false, origin, memo_receipt), None));
                }
                let open_mine: i64 = tx.query_row("SELECT COUNT(*) FROM pins WHERE agent_id=?1 AND state='open'", [agent], |row| row.get(0))?;
                if open_mine as usize >= MAX_OPEN_PER_AGENT {
                    return Err(PinError::TooManyOpen(open_mine as usize));
                }
                let open_all: i64 = tx.query_row("SELECT COUNT(*) FROM pins WHERE state='open'", [], |row| row.get(0))?;
                if open_all as usize >= MAX_OPEN_PER_HOST {
                    return Err(PinError::HostFull);
                }
                let pin = OwnerPin {
                    pin_id: format!("pin-{}", uuid::Uuid::new_v4()),
                    key: request.key.clone(),
                    author: "agent".into(),
                    agent_id: agent.to_string(),
                    agent_name: caller.agent_name.clone(),
                    kind,
                    title,
                    detail: request.detail.clone(),
                    links: request.links.clone().unwrap_or_default(),
                    turn_id: caller.turn_id.clone(),
                    state: State::Open,
                    resolved_by: None,
                    resolution: None,
                    created_at: at.to_owned(),
                    updated_at: at.to_owned(),
                    resolved_at: None,
                    revision: 1,
                    decision,
                };
                insert_pin(tx, &pin)?;
                (pin, true)
            };
            Ok((tool_result(&pin, created, origin, memo_receipt), Some(pin)))
        })
    }

    pub(crate) fn pa_change(
        MemoWrite(tx): MemoWrite<'_>,
        actor: &str,
        pin_id: &str,
        expected_revision: u64,
        change: MemoChange,
        action_id: &str,
        digest: &str,
        now: DateTime<Utc>,
    ) -> PinResult<(Value, Option<OwnerPin>)> {
        Self::write_with_receipt(tx, actor, action_id, digest, now, true, |tx, at| {
            let mut pin = get_pin(tx, pin_id)?;
            if matches!(&change, MemoChange::Update(_)) {
                if pin.author == "owner" {
                    return Err(PinError::OwnerNoteImmutable);
                }
                if pin.author != "agent" || pin.agent_id != actor {
                    return Err(PinError::NotAuthor);
                }
            }
            check_revision(&pin, expected_revision)?;
            match change {
                MemoChange::Update(request) => update_open(&mut pin, request, None, at)?,
                MemoChange::Resolve { state, note } => {
                    resolve_open(&mut pin, state, note, "personalAssistant", at)?;
                }
                MemoChange::Answer(answer) => {
                    apply_answer(&mut pin, answer, at, Some(actor))?;
                }
            }
            write_pin(tx, &pin)?;
            Ok((tool_result(&pin, false, None, true), Some(pin)))
        })
    }

    /// Read an existing board without initializing storage for an empty host.
    /// Older boards may need the same on-open schema upgrade as Management.
    pub(crate) fn existing_for_memos() -> PinResult<Option<Self>> {
        let root = crate::config::paths::runtime_dir()?.join("owner-pins");
        if !root.join(DB_FILE).try_exists().map_err(anyhow::Error::from)? {
            return Ok(None);
        }
        match Self::existing_at(root.clone())? {
            Some(store) => Ok(Some(store)),
            None => Self::open(root).map(Some),
        }
    }

    pub(crate) fn read_memo(&self, pin_id: &str) -> PinResult<OwnerPin> {
        get_pin(&self.connection()?, pin_id)
    }

    /// `owner_pins`: the caller's own pins, open first then newest resolved.
    pub fn agent_list(&self, agent_id: &str, all: bool) -> PinResult<Vec<OwnerPin>> {
        let connection = self.connection()?;
        let sql = if all {
            format!("SELECT {COLUMNS} FROM pins WHERE agent_id=?1 ORDER BY state='open' DESC, updated_at DESC LIMIT ?2")
        } else {
            format!("SELECT {COLUMNS} FROM pins WHERE agent_id=?1 AND state='open' ORDER BY created_at DESC LIMIT ?2")
        };
        let mut statement = connection.prepare(&sql)?;
        let rows = statement.query_map(params![agent_id, AGENT_LIST_LIMIT as i64], read_pin)?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    pub fn owner_notes_for_agent(&self,agent:&str,after:&str,limit:usize)->PinResult<(Vec<OwnerPin>,Option<String>)> {
        if after.len()>80 || !(1..=100).contains(&limit) {return Err(invalid("invalid note cursor or limit"))}
        let conn=self.connection()?;
        let mut q=conn.prepare(&format!("SELECT {COLUMNS} FROM pins WHERE agent_id=?1 AND author='owner' AND state='open' AND pin_id>?2 ORDER BY pin_id LIMIT ?3"))?;
        let mut notes=q.query_map(params![agent,after,(limit+1) as i64],read_pin)?.collect::<rusqlite::Result<Vec<_>>>()?;
        let more=notes.len()>limit;notes.truncate(limit);
        let next=more.then(||notes.last().unwrap().pin_id.clone());Ok((notes,next))
    }

    /// The owner's view: every open pin (bounded by the host cap), plus up to
    /// `resolved` resolved ones newest first when `all`; optionally one agent's.
    pub fn owner_list(&self, all: bool, agent_id: Option<&str>, resolved: usize) -> PinResult<OwnerPinList> {
        let connection = self.connection()?;
        let agent = agent_id.unwrap_or("");
        let mut pins: Vec<OwnerPin> = {
            let mut statement = connection.prepare(&format!("SELECT {COLUMNS} FROM pins WHERE state='open' AND (?1='' OR agent_id=?1) ORDER BY created_at DESC LIMIT ?2"))?;
            let rows = statement.query_map(params![agent, (MAX_OPEN_PER_HOST * 2) as i64], read_pin)?;
            rows.collect::<Result<_, _>>()?
        };
        if all && resolved > 0 {
            let mut statement = connection.prepare(&format!("SELECT {COLUMNS} FROM pins WHERE state<>'open' AND (?1='' OR agent_id=?1) ORDER BY resolved_at DESC, updated_at DESC LIMIT ?2"))?;
            let rows = statement.query_map(params![agent, resolved as i64], read_pin)?;
            for row in rows {
                pins.push(row?);
            }
        }
        let open_count: i64 = connection.query_row("SELECT COUNT(*) FROM pins WHERE state='open'", [], |row| row.get(0))?;
        Ok(OwnerPinList { pins, open_count: open_count as usize })
    }

    /// The owner resolves (done / dropped) or reopens any pin. Reopening is
    /// not limited: the owner decides.
    pub fn owner_set_state(&self, pin_id: &str, state: State, expected_revision: Option<u64>, now: DateTime<Utc>) -> PinResult<OwnerPin> {
        self.set_state_for_client(pin_id, state, expected_revision, now, true).map(|(pin, _)| pin)
    }

    /// A reopen that clears an answer deletes its outbox entry in the same
    /// transaction; the worker's claim and results are conditioned on that
    /// entry, so nothing is sent after the reopen commits. An entry already
    /// claimed (`handed_off`) is recorded in `pin_reply_revocations` in the
    /// same transaction and returned, so the caller (or, after a crash, the
    /// worker) disposes of it in the input pipeline; content already in
    /// flight may still be read (`input_disposal::EFFECT`).
    pub(crate) fn set_state_for_client(&self, pin_id: &str, state: State, expected_revision: Option<u64>, now: DateTime<Utc>, reply_authorized: bool) -> PinResult<(OwnerPin, Option<RevokedReply>)> {
        let mut connection = self.connection()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut pin = get_pin(&tx, pin_id)?;
        if let Some(expected) = expected_revision {
            check_revision(&pin, expected)?;
        }
        let clear_answer = state == State::Open && pin.decision.as_ref().is_some_and(|decision| {
            decision.answer.is_some() && (reply_authorized || decision.answered_by == Some(AnswerActor::PersonalAssistant))
        });
        if pin.state == state && !clear_answer {
            return Ok((pin, None));
        }
        let mut revoked = None;
        if clear_answer {
            if let Some(decision) = &mut pin.decision {
                decision.answer = None;
                decision.answered_by = None;
                decision.answered_by_session_id = None;
            }
            revoked = tx.query_row("SELECT agent_id,COALESCE(message_id,'owner-pin-reply-'||pin_id) FROM pin_reply_outbox WHERE pin_id=?1
                AND handed_off<>0 AND terminal_reason IS NULL", [pin_id],
                |row| Ok(RevokedReply { agent_id: row.get(0)?, message_id: row.get(1)? })).optional()?;
            if let Some(revoked) = &revoked {
                tx.execute("INSERT OR IGNORE INTO pin_reply_revocations(agent_id,message_id) VALUES (?1,?2)",
                    params![revoked.agent_id, revoked.message_id])?;
            }
            tx.execute("DELETE FROM pin_reply_outbox WHERE pin_id=?1", [pin_id])?;
        }
        let mut enqueue_reply = false;
        if reply_authorized && pin.state == State::Open && state == State::Done && pin.author == "agent" {
            if let Some(decision) = &mut pin.decision {
                if decision.answer.is_none() {
                    decision.answer = Some(Answer::None { answered_at: stamp(now) });
                    decision.answered_by = Some(AnswerActor::Owner);
                    decision.answered_by_session_id = None;
                    enqueue_reply = true;
                }
            }
        }
        if state == State::Open && pin.key.is_some() {
            // Keys are unique among open pins: a reopened pin whose key is taken drops its key.
            let taken: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM pins WHERE agent_id=?1 AND author='agent' AND pin_key=?2 AND state='open' AND pin_id<>?3)", params![pin.agent_id, pin.key, pin.pin_id], |row| row.get(0))?;
            if taken {
                pin.key = None;
            }
        }
        let at = stamp(now);
        pin.state = state;
        if state == State::Open {
            pin.resolved_by = None;
            pin.resolved_at = None;
            pin.resolution = None;
        } else {
            pin.resolved_by = Some("owner".into());
            pin.resolved_at = Some(at.clone());
        }
        pin.updated_at = at;
        pin.revision += 1;
        write_pin(&tx, &pin)?;
        if enqueue_reply { queue_reply(&tx, &pin)?; }
        tx.commit()?;
        Ok((pin, revoked))
    }

    pub fn owner_answer(&self, pin_id: &str, revision: u64, answer: AnswerInput, now: DateTime<Utc>) -> PinResult<OwnerPin> {
        let mut connection = self.connection()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut pin = get_pin(&tx, pin_id)?;
        let decision = answerable(&pin)?;
        if let Some(previous) = &decision.answer {
            return if decision.answered_by == Some(AnswerActor::Owner) && answer.matches(previous) {
                Ok(pin)
            } else {
                Err(PinError::AnswerConflict)
            };
        }
        if pin.state != State::Open { return Err(PinError::NotOpen); }
        check_revision(&pin, revision)?;
        apply_answer(&mut pin, answer, &stamp(now), None)?;
        write_pin(&tx, &pin)?;
        queue_reply(&tx, &pin)?;
        tx.commit()?;
        Ok(pin)
    }

    pub(crate) fn existing() -> PinResult<Option<Self>> {
        Self::existing_at(crate::config::paths::runtime_dir()?.join("owner-pins"))
    }

    fn existing_at(root: PathBuf) -> PinResult<Option<Self>> {
        let path = root.join(DB_FILE);
        if !path.try_exists().map_err(anyhow::Error::from)? { return Ok(None); }
        #[cfg(unix)]
        let root = root.canonicalize().map_err(anyhow::Error::from)?;
        #[cfg(unix)]
        let path = root.join(DB_FILE);
        let db = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NOFOLLOW)?;
        let ready: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('pin_reply_outbox') WHERE name='claim_token')
            AND EXISTS(SELECT 1 FROM sqlite_schema WHERE name='pin_reply_revocations' AND type='table')", [], |row| row.get(0))?;
        if ready { return Ok(Some(Self { root })); }
        let needs_upgrade: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='pin_reply_outbox' AND type='table')", [], |row| row.get(0))?;
        drop(db);
        if needs_upgrade { Self::open(root).map(Some) } else { Ok(None) }
    }

    pub(crate) fn pending_replies(&self, now: DateTime<Utc>) -> PinResult<Vec<PendingReply>> {
        let db = Connection::open_with_flags(self.root.join(DB_FILE), rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NOFOLLOW)?;
        db.busy_timeout(Duration::from_secs(5))?;
        let mut statement = db.prepare("SELECT pin_id,COALESCE(message_id,'owner-pin-reply-'||pin_id),agent_id,text,attempts
            FROM pin_reply_outbox WHERE terminal_reason IS NULL AND retry_at<=?1 ORDER BY retry_at,pin_id LIMIT 8")?;
        let rows = statement.query_map([stamp(now)], |row| Ok(PendingReply {
            pin_id: row.get(0)?, message_id: row.get(1)?, agent_id: row.get(2)?, text: row.get(3)?, attempts: row.get(4)?
        }))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Claims a due reply for delivery. None when a reopen, a result or a
    /// live claim (this process or another live daemon) got there first. The
    /// write is one compare-and-set statement on the observed claim, so of
    /// two concurrent workers only one hands the reply off, and a concurrent
    /// reopen either sees the claim (and revokes it) or the claim finds
    /// nothing. A claim left by a dead process is taken over. The listed
    /// attempt count and the due time are part of the compare-and-set, so a
    /// stale listing cannot claim a reply another worker has postponed.
    pub(crate) fn claim_reply(&self, reply: &PendingReply, now: DateTime<Utc>) -> PinResult<Option<ReplyClaim<'_>>> {
        let db = self.connection()?;
        let Some(held): Option<Option<String>> = db.query_row("SELECT claim_token FROM pin_reply_outbox WHERE pin_id=?1
            AND terminal_reason IS NULL AND COALESCE(message_id,'owner-pin-reply-'||pin_id)=?2 AND attempts=?3 AND retry_at<=?4",
            params![reply.pin_id, reply.message_id, reply.attempts, stamp(now)], |row| row.get(0)).optional()? else { return Ok(None) };
        if held.as_deref().is_some_and(claimant_alive) { return Ok(None); }
        let token = format!("{}{}", claim_prefix(), uuid::Uuid::new_v4());
        let claimed = db.execute("UPDATE pin_reply_outbox SET handed_off=1,claim_token=?3
            WHERE pin_id=?1 AND terminal_reason IS NULL AND COALESCE(message_id,'owner-pin-reply-'||pin_id)=?2
            AND attempts=?5 AND retry_at<=?6 AND claim_token IS ?4", params![reply.pin_id, reply.message_id, token, held, reply.attempts, stamp(now)])? == 1;
        Ok(claimed.then(|| ReplyClaim { store: self, pin_id: reply.pin_id.clone(),
            attempts: reply.attempts, token, settled: false }))
    }

    #[cfg(test)]
    pub(crate) fn reply_is_pending(&self, reply: &PendingReply) -> PinResult<bool> {
        Ok(self.connection()?.query_row("SELECT EXISTS(SELECT 1 FROM pin_reply_outbox WHERE pin_id=?1 AND terminal_reason IS NULL AND COALESCE(message_id,'owner-pin-reply-'||pin_id)=?2)",
            params![reply.pin_id,reply.message_id], |row| row.get(0))?)
    }

    /// One bounded page of revoked replies still awaiting their disposal
    /// request, in key order after `after`. Callers walk the pages, so entries
    /// whose disposal keeps failing never starve the ones after them.
    pub(crate) fn pending_revocations(&self, after: Option<&RevokedReply>) -> PinResult<Vec<RevokedReply>> {
        let db = self.connection()?;
        let (agent, message) = after.map_or(("", ""), |r| (r.agent_id.as_str(), r.message_id.as_str()));
        let mut statement = db.prepare("SELECT agent_id,message_id FROM pin_reply_revocations WHERE (agent_id,message_id)>(?1,?2)
            ORDER BY agent_id,message_id LIMIT ?3")?;
        let rows = statement.query_map(params![agent, message, REVOCATION_PAGE as i64], |row| Ok(RevokedReply { agent_id: row.get(0)?, message_id: row.get(1)? }))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Called only after the disposal request is durable.
    pub(crate) fn forget_revocation(&self, revoked: &RevokedReply) -> PinResult<()> {
        self.connection()?.execute("DELETE FROM pin_reply_revocations WHERE agent_id=?1 AND message_id=?2",
            params![revoked.agent_id, revoked.message_id])?;
        Ok(())
    }

    pub fn owner_delete(&self, pin_id: &str) -> PinResult<()> {
        let mut connection = self.connection()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        delete_pin(&tx, pin_id)?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn replay_memo_delete(
        &self,
        actor: &str,
        action_id: &str,
        digest: &str,
    ) -> PinResult<Option<Value>> {
        prior_receipt(&self.connection()?, actor, action_id, digest)
    }

    /// Execute only after verifying the owner approved the exact ID and revision.
    pub(crate) fn owner_delete_at_revision(
        MemoWrite(tx): MemoWrite<'_>,
        actor: &str,
        pin_id: &str,
        expected_revision: u64,
        action_id: &str,
        digest: &str,
        now: DateTime<Utc>,
    ) -> PinResult<(Value, bool)> {
        Self::write_with_receipt(tx, actor, action_id, digest, now, false, |tx, _| {
            let pin = get_pin(tx, pin_id)?;
            check_revision(&pin, expected_revision)?;
            delete_pin(tx, pin_id)?;
            Ok((json!({"pinId": pin_id, "deleted": true}), Some(pin)))
        }).map(|(receipt, removed)| (receipt, removed.is_some()))
    }
}

fn delete_pin(tx: &Connection, pin_id: &str) -> PinResult<()> {
    if tx.execute("DELETE FROM pins WHERE pin_id=?1", [pin_id])? == 0 {
        return Err(PinError::NotFound);
    }
    tx.execute("DELETE FROM pin_reply_outbox WHERE pin_id=?1 AND terminal_reason IS NOT NULL", [pin_id])?;
    Ok(())
}

fn get_pin(tx: &Connection, pin_id: &str) -> PinResult<OwnerPin> {
    tx.query_row(&format!("SELECT {COLUMNS} FROM pins WHERE pin_id=?1"), [pin_id], read_pin)
        .optional()?.ok_or(PinError::NotFound)
}

fn check_revision(pin: &OwnerPin, expected: u64) -> PinResult<()> {
    if expected != pin.revision {
        return Err(PinError::RevisionConflict(pin.revision));
    }
    Ok(())
}

fn update_open(pin: &mut OwnerPin, request: AgentRequest, agent_name: Option<&str>, at: &str) -> PinResult<()> {
    if pin.state != State::Open {
        return Err(PinError::NotOpen);
    }
    if let Some(kind) = request.kind {
        pin.kind = kind;
    }
    pin.decision = update_decision(pin.kind, pin.decision.take(), &request)?;
    if let Some(title) = request.title {
        pin.title = title;
    }
    if request.detail.is_some() {
        pin.detail = request.detail;
    }
    if let Some(links) = request.links {
        pin.links = links;
    }
    if pin.key.is_none() {
        pin.key = request.key;
    }
    if let Some(name) = agent_name {
        pin.agent_name = Some(name.to_owned());
    }
    pin.updated_at = at.to_owned();
    pin.revision += 1;
    Ok(())
}

fn resolve_open(pin: &mut OwnerPin, state: State, note: Option<String>, actor: &str, at: &str) -> PinResult<()> {
    if pin.state != State::Open {
        return Err(PinError::NotOpen);
    }
    pin.state = state;
    pin.resolved_by = Some(actor.to_owned());
    pin.resolution = note;
    pin.resolved_at = Some(at.to_owned());
    pin.updated_at = at.to_owned();
    pin.revision += 1;
    Ok(())
}

fn answerable(pin: &OwnerPin) -> PinResult<&Decision> {
    pin.decision.as_ref().filter(|_| pin.author == "agent").ok_or(PinError::NotDecision)
}

fn apply_answer(pin: &mut OwnerPin, answer: AnswerInput, at: &str, assistant: Option<&str>) -> PinResult<()> {
    let decision = answerable(pin)?;
    if decision.answer.is_some() {
        return Err(PinError::AnswerConflict);
    }
    if pin.state != State::Open {
        return Err(PinError::NotOpen);
    }
    let answer = answer.into_answer(decision, at)?;
    let resolution = pin.resolution.take();
    let actor = if assistant.is_some() { "personalAssistant" } else { "owner" };
    resolve_open(pin, State::Done, resolution, actor, at)?;
    if let Some(decision) = &mut pin.decision {
        decision.answer = Some(answer);
        decision.answered_by = Some(if assistant.is_some() {
            AnswerActor::PersonalAssistant
        } else {
            AnswerActor::Owner
        });
        decision.answered_by_session_id = assistant.map(str::to_owned);
    }
    Ok(())
}

fn update_decision(kind: Kind, previous: Option<Decision>, request: &AgentRequest) -> PinResult<Option<Decision>> {
    let editing_choices = request.options.is_some() || request.allow_custom.is_some();
    if previous.as_ref().is_some_and(|d| d.answer.is_some()) && (kind != Kind::Decide || editing_choices) {
        return Err(PinError::AnswerConflict);
    }
    if kind != Kind::Decide {
        return if editing_choices { Err(PinError::OptionsRequireDecision) } else { Ok(None) };
    }
    let mut decision = previous.unwrap_or_default();
    if let Some(options) = &request.options { decision.options = options.clone(); }
    if let Some(allow_custom) = request.allow_custom { decision.allow_custom = allow_custom; }
    if !decision.allow_custom && decision.options.is_empty() {
        return Err(invalid("allowCustom: false requires options"));
    }
    Ok(Some(decision))
}

impl AnswerInput {
    pub(crate) fn from_fields(index: Option<usize>, answer: Option<&str>, note: Option<&str>) -> PinResult<Self> {
        let note = note.filter(|note| !note.trim().is_empty())
            .map(|note| text(note, "note", MAX_NOTE_CHARS, true)).transpose()?;
        match (index, answer) {
            (Some(index), None) => Ok(Self::Option { index, note }),
            (None, Some(answer)) => Ok(Self::Custom { text: text(answer, "text", MAX_ANSWER_TEXT, true)?, note }),
            _ => Err(invalid("give exactly one of optionIndex and text")),
        }
    }

    fn matches(&self, previous: &Answer) -> bool {
        match (self, previous) {
            (Self::Option { index, note }, Answer::Option { option_index, note: old, .. }) => index == option_index && note == old,
            (Self::Custom { text, note }, Answer::Custom { text: old_text, note: old, .. }) => text == old_text && note == old,
            _ => false,
        }
    }

    fn into_answer(self, decision: &Decision, at: &str) -> PinResult<Answer> {
        match self {
            Self::Option { index, note } => {
                let label = decision.options.get(index).ok_or_else(|| invalid("optionIndex: choose an offered option"))?.label.clone();
                Ok(Answer::Option { option_index: index, label, note, answered_at: at.into() })
            }
            Self::Custom { text, note } if decision.allow_custom => Ok(Answer::Custom { text, note, answered_at: at.into() }),
            Self::Custom { .. } => Err(PinError::CustomDisabled),
        }
    }
}

fn queue_reply(tx: &Connection, pin: &OwnerPin) -> PinResult<()> {
    let Some(answer) = pin.decision.as_ref()
        .filter(|decision| decision.answered_by == Some(AnswerActor::Owner))
        .and_then(|decision| decision.answer.as_ref())
    else { return Ok(()); };
    let address = pin.key.as_ref().map(|key| format!("key: {key}, ")).unwrap_or_default();
    let mut text = format!("Owner reply to your owner_pin {} ({}\"{}\", revision {}):\n", pin.pin_id, address, pin.title, pin.revision);
    let (answer, note) = match answer {
        Answer::Option { label, note, .. } => (Some(label), note.as_ref()),
        Answer::Custom { text, note, .. } => (Some(text), note.as_ref()),
        Answer::None { .. } => (None, None),
    };
    if let Some(answer) = answer { text.push_str(&format!("Answer: {answer}")); }
    else { text.push_str("Marked done by the owner without an answer."); }
    if let Some(note) = note { text.push_str(&format!("\nNote: {note}")); }
    let message_id = format!("owner-pin-reply-{}-r{}", pin.pin_id, pin.revision);
    tx.execute("INSERT INTO pin_reply_outbox(pin_id,agent_id,text,message_id) VALUES (?1,?2,?3,?4)",
        params![pin.pin_id,pin.agent_id,text,message_id])?;
    Ok(())
}

fn get_own(tx: &Connection, agent: &str, pin_id: &str) -> PinResult<Option<OwnerPin>> {
    Ok(tx
        .query_row(&format!("SELECT {COLUMNS} FROM pins WHERE pin_id=?1 AND agent_id=?2 AND author='agent'"), params![pin_id, agent], read_pin)
        .optional()?)
}

fn tool_result(pin: &OwnerPin, created: bool, origin: Option<&Value>, memo_receipt: bool) -> Value {
    let mut result = json!({"ok": true, "pinId": pin.pin_id, "created": created, "state": pin.state.as_str(), "title": pin.title, "kind": pin.kind.as_str(), "key": pin.key});
    if let Some(origin) = origin {
        result["origin"] = origin["origin"].clone();
        result["source"] = origin["source"].clone();
    }
    if memo_receipt {
        result["revision"] = json!(pin.revision);
        result["resolvedBy"] = json!(pin.resolved_by);
        if let Some(actor) = pin.decision.as_ref().and_then(|decision| decision.answered_by_session_id.as_deref()) {
            result["answeredBySessionId"] = json!(actor);
        }
    }
    result
}

fn prior_receipt(tx: &Connection, agent: &str, action_id: &str, digest: &str) -> PinResult<Option<Value>> {
    let prior = tx.query_row(
        "SELECT digest,result FROM pin_actions WHERE agent_id=?1 AND action_id=?2",
        params![agent, action_id],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
    ).optional()?;
    match prior {
        Some((old_digest, _)) if old_digest != digest => Err(PinError::IdempotencyConflict),
        Some((_, result)) => Ok(Some(serde_json::from_str(&result)?)),
        None => Ok(None),
    }
}

fn remember(tx: &Connection, agent: &str, action_id: &str, digest: &str, result: &Value, at: &str) -> PinResult<()> {
    tx.execute(
        "INSERT INTO pin_actions(agent_id, action_id, digest, result, at) VALUES (?1, ?2, ?3, ?4, ?5)",
        params![agent, action_id, digest, serde_json::to_string(result)?, at],
    )?;
    Ok(())
}

fn insert_pin(tx: &Connection, pin: &OwnerPin) -> PinResult<()> {
    tx.execute(
        &format!("INSERT INTO pins({COLUMNS}) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)"),
        params![
            pin.pin_id, pin.key, pin.author, pin.agent_id, pin.agent_name, pin.kind.as_str(), pin.title, pin.detail,
            serde_json::to_string(&pin.links)?, pin.turn_id, pin.state.as_str(), pin.resolved_by, pin.resolution,
            pin.created_at, pin.updated_at, pin.resolved_at, pin.revision as i64, pin.decision.as_ref().map(serde_json::to_string).transpose()?
        ],
    )?;
    Ok(())
}

fn write_pin(tx: &Connection, pin: &OwnerPin) -> PinResult<()> {
    tx.execute(
        "UPDATE pins SET pin_key=?2, agent_name=?3, kind=?4, title=?5, detail=?6, links=?7, state=?8, resolved_by=?9, resolution=?10, updated_at=?11, resolved_at=?12, revision=?13, decision=?14 WHERE pin_id=?1",
        params![
            pin.pin_id, pin.key, pin.agent_name, pin.kind.as_str(), pin.title, pin.detail, serde_json::to_string(&pin.links)?,
            pin.state.as_str(), pin.resolved_by, pin.resolution, pin.updated_at, pin.resolved_at, pin.revision as i64, pin.decision.as_ref().map(serde_json::to_string).transpose()?
        ],
    )?;
    Ok(())
}

fn read_pin(row: &Row<'_>) -> rusqlite::Result<OwnerPin> {
    let kind: String = row.get(5)?;
    let state: String = row.get(10)?;
    let links: String = row.get(8)?;
    let bad = |index, what: &str| rusqlite::Error::FromSqlConversionFailure(index, rusqlite::types::Type::Text, anyhow::anyhow!("bad {what}").into());
    let kind = Kind::parse(&kind).ok_or_else(|| bad(5, "kind"))?;
    let resolved_by: Option<String> = row.get(11)?;
    let mut decision: Option<Decision> = row.get::<_, Option<String>>(17)?.as_deref()
        .map(serde_json::from_str).transpose().map_err(|_| bad(17, "decision"))?;
    if let Some(decision) = &mut decision {
        // Older PA answers carried the session ID but no actor kind. An older
        // resolver can also leave the PA marker on the pin without that ID.
        decision.answered_by = decision.answer.as_ref().map(|_| {
            if decision.answered_by_session_id.is_some()
                || (decision.answered_by.is_none() && resolved_by.as_deref() == Some("personalAssistant"))
            {
                AnswerActor::PersonalAssistant
            } else {
                decision.answered_by.unwrap_or(AnswerActor::Owner)
            }
        });
        if decision.answered_by != Some(AnswerActor::PersonalAssistant) {
            decision.answered_by_session_id = None;
        }
    }
    Ok(OwnerPin {
        pin_id: row.get(0)?,
        key: row.get(1)?,
        author: row.get(2)?,
        agent_id: row.get(3)?,
        agent_name: row.get(4)?,
        kind,
        title: row.get(6)?,
        detail: row.get(7)?,
        links: serde_json::from_str(&links).map_err(|_| bad(8, "links"))?,
        turn_id: row.get(9)?,
        state: State::parse(&state).ok_or_else(|| bad(10, "state"))?,
        resolved_by,
        resolution: row.get(12)?,
        created_at: row.get(13)?,
        updated_at: row.get(14)?,
        resolved_at: row.get(15)?,
        revision: row.get::<_, i64>(16)? as u64,
        decision: decision.or_else(|| (kind == Kind::Decide).then(Decision::default)),
    })
}

fn enable_wal(connection: &Connection) -> PinResult<()> {
    // Concurrent first opens may get SQLITE_BUSY from journal_mode even with a
    // busy timeout; retry only this idempotent initialization.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match connection.query_row("PRAGMA journal_mode=WAL", [], |row| row.get::<_, String>(0)) {
            Ok(mode) if mode.eq_ignore_ascii_case("wal") => return Ok(()),
            Ok(_) => return Err(PinError::Storage(anyhow::anyhow!("owner pins database requires WAL mode"))),
            Err(rusqlite::Error::SqliteFailure(error, _))
                if matches!(error.code, rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked) && Instant::now() < deadline =>
            {
                std::thread::sleep(Duration::from_millis(10))
            }
            Err(error) => return Err(error.into()),
        }
    }
}

fn secure_file(path: &Path, create: bool) -> PinResult<()> {
    #[cfg(windows)]
    {
        match crate::platform::private_fs::open_private_file_path(path, create, true) {
            Ok(_) => (),
            Err(error) if !create && error.io_kind() == std::io::ErrorKind::NotFound => (),
            Err(error) => return Err(PinError::Storage(error.into())),
        }
    }
    #[cfg(unix)]
    crate::platform::sqlite_file::secure(path, create)
        .map_err(|error| PinError::Storage(error.into()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store() -> (OwnerPinsStore, PathBuf) {
        let dir = super::test_root("owner-pins-test");
        (OwnerPinsStore::open(dir.join("owner-pins")).unwrap(), dir)
    }
    #[cfg(unix)]
    #[test]
    fn reopen_preserves_sqlite_write_lock() {
        let (store, _dir) = store();
        crate::platform::sqlite_lock_tests::assert_write_lock(&store.root.join(DB_FILE), || {
            store.connection().unwrap()
        });
    }
    #[cfg(unix)]
    #[test]
    fn pins_accept_linked_ancestor_but_reject_linked_database() {
        use std::os::unix::fs::{symlink, PermissionsExt};
        let (_, dir) = store();
        let link = dir.join("alias");
        symlink(&dir, &link).unwrap();
        let path = link.join("nested");
        let pins = OwnerPinsStore::open(&path).unwrap();
        let pin = pins.owner_create_note("test", "title", None, None, now()).unwrap();
        drop(pins);
        let reopened = OwnerPinsStore::open(&path).unwrap();
        assert_eq!(pin, reopened.owner_create_note("test", "title", None, None, now()).unwrap());
        assert!(reopened.pending_replies(now()).unwrap().is_empty());
        let bad = dir.join("bad");
        std::fs::create_dir(&bad).unwrap();
        let target = path.join(DB_FILE);
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o644)).unwrap();
        symlink(&target, bad.join(DB_FILE)).unwrap();
        assert!(OwnerPinsStore::open(&bad).is_err());
        assert_eq!(std::fs::metadata(target).unwrap().permissions().mode() & 0o777, 0o644);
        std::fs::remove_dir_all(dir).unwrap();
    }
    fn caller(id: &str) -> AgentCaller {
        AgentCaller { agent_id: id.into(), agent_name: Some("Alden".into()), turn_id: Some("t1".into()) }
    }
    fn new(kind: Kind, title: &str) -> AgentRequest {
        AgentRequest { kind: Some(kind), title: Some(title.into()), ..Default::default() }
    }
    fn now() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-11-10T08:00:00Z").unwrap().with_timezone(&Utc)
    }

    /// The claim is exclusive within a process and is taken over only from an
    /// earlier process; the handoff marker and the revocation are durable, so
    /// a crash after claiming or after a reopen still ends in disposal; an
    /// older store gains the new columns and table before use.
    #[test]
    fn a_claimed_reply_is_exclusive_and_stays_revocable_across_restart_and_upgrade() {
        let (store, root) = store();
        let agent = caller("cutex.restart");
        let pin = store.agent_write(&agent, super::super::tool::request(json!({"kind":"decide","title":"Go?"})).unwrap(),
            "go", "d", now()).unwrap().1.unwrap();
        store.owner_answer(&pin.pin_id, 1, AnswerInput::Custom { text: "Yes".into(), note: None }, now()).unwrap();
        let reply = store.pending_replies(now()).unwrap().pop().unwrap();
        let claim = store.claim_reply(&reply, now()).unwrap().expect("first claim");
        assert!(store.claim_reply(&reply, now()).unwrap().is_none(), "a second worker in this process cannot claim the same reply");
        drop(claim);
        let claim = store.claim_reply(&reply, now()).unwrap().expect("a released claim (error or panic) leaves the reply due");
        // The daemon dies holding the claim.
        std::mem::forget(claim);
        drop(store);
        let path = root.join("owner-pins");
        let raw = || Connection::open(path.join(DB_FILE)).unwrap();
        let (marker, token): (i64, Option<String>) = raw().query_row("SELECT handed_off,claim_token FROM pin_reply_outbox WHERE pin_id=?1",
            [&pin.pin_id], |row| Ok((row.get(0)?, row.get(1)?))).unwrap();
        assert_eq!(marker, 1);
        assert!(token.unwrap().starts_with(claim_prefix()));
        // Use a known live process. PID 1 is not portable to Windows.
        let pid = std::process::id();
        let live_other = format!("{pid}@{}#x", crate::platform::process::process_started_at(pid).map(|at| at.to_rfc3339()).unwrap_or_default());
        raw().execute("UPDATE pin_reply_outbox SET claim_token=?2 WHERE pin_id=?1", [&pin.pin_id, &live_other]).unwrap();
        let store = OwnerPinsStore::existing_at(path.clone()).unwrap().expect("existing store");
        assert!(store.claim_reply(&reply, now()).unwrap().is_none(), "a live process's claim is exclusive");
        // The claimant died (a pid that is not running): the claim is taken over.
        raw().execute("UPDATE pin_reply_outbox SET claim_token='4194303@#dead' WHERE pin_id=?1", [&pin.pin_id]).unwrap();
        assert!(!crate::platform::process::process_is_running(4194303));
        let taken = store.claim_reply(&reply, now()).unwrap().expect("a claim from a dead process is taken over");
        assert!(store.claim_reply(&reply, now()).unwrap().is_none());
        // The owner reopens while the taken-over claim is in flight; the daemon
        // dies before requesting disposal.
        let (_, revoked) = store.set_state_for_client(&pin.pin_id, State::Open, None, now(), true).unwrap();
        let expected = RevokedReply { agent_id: agent.agent_id.clone(), message_id: reply.message_id.clone() };
        assert_eq!(revoked.as_ref(), Some(&expected));
        taken.finish().unwrap();
        assert!(store.pending_replies(now()).unwrap().is_empty());
        drop(store);
        let store = OwnerPinsStore::existing_at(path.clone()).unwrap().expect("existing store");
        assert_eq!(store.pending_revocations(None).unwrap(), vec![expected.clone()], "the revocation survives the crash");
        store.forget_revocation(&expected).unwrap();
        assert!(store.pending_revocations(None).unwrap().is_empty());

        // An older daemon's store has neither the columns nor the table: the
        // read-only probe upgrades it before any claim.
        let second = store.agent_write(&agent, super::super::tool::request(json!({"kind":"decide","title":"Again?"})).unwrap(),
            "again", "d2", now()).unwrap().1.unwrap();
        store.owner_answer(&second.pin_id, 1, AnswerInput::Custom { text: "Yes".into(), note: None }, now()).unwrap();
        drop(store);
        raw().execute_batch("ALTER TABLE pin_reply_outbox DROP COLUMN claim_token; ALTER TABLE pin_reply_outbox DROP COLUMN handed_off;
            DROP TABLE pin_reply_revocations;").unwrap();
        let store = OwnerPinsStore::existing_at(path.clone()).unwrap().expect("upgraded store");
        let reply = store.pending_replies(now()).unwrap().pop().unwrap();
        assert_eq!(reply.pin_id, second.pin_id);
        let claim = store.claim_reply(&reply, now()).unwrap().expect("claim after upgrade");
        let (_, revoked) = store.set_state_for_client(&second.pin_id, State::Open, None, now(), true).unwrap();
        assert_eq!(revoked.map(|r| r.message_id), Some(reply.message_id));
        claim.finish().unwrap();
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Revocations are read in bounded pages; walking the pages reaches every
    /// entry even when the first page's disposals keep failing.
    #[test]
    fn revocation_pages_are_bounded_and_reach_entries_behind_failing_ones() {
        let (store, root) = store();
        let db = store.connection().unwrap();
        let total = REVOCATION_PAGE * 2 + 3;
        for n in 0..total {
            db.execute("INSERT INTO pin_reply_revocations(agent_id,message_id) VALUES ('cutex.a',?1)", [format!("m{n:03}")]).unwrap();
        }
        let first = store.pending_revocations(None).unwrap();
        assert_eq!(first.len(), REVOCATION_PAGE);
        // Nothing on the first page is ever forgotten (its disposals fail).
        let mut seen = first.clone();
        let mut after = first.last().cloned();
        while let Some(last) = after {
            let page = store.pending_revocations(Some(&last)).unwrap();
            assert!(page.len() <= REVOCATION_PAGE);
            for revoked in &page { store.forget_revocation(revoked).unwrap(); }
            seen.extend(page.iter().cloned());
            after = (page.len() == REVOCATION_PAGE).then(|| page.last().cloned()).flatten();
        }
        assert_eq!(seen.len(), total);
        assert_eq!(store.pending_revocations(None).unwrap(), first, "only the failing page remains");
        drop(db);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A running pid keeps its claim unless its start time was read and differs.
    #[test]
    fn a_claim_is_taken_over_only_from_a_provably_dead_claimant() {
        let at = |s: &str| DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc);
        let started = at("2026-12-27T10:00:00Z").to_rfc3339();
        let token = format!("42@{started}#c");
        assert!(claimant_alive_with(&token, |_| true, |_| Ok(at("2026-12-27T10:00:00Z"))), "same process");
        assert!(claimant_alive_with(&token, |_| true, |_| anyhow::bail!("unreadable")), "unreadable start time is not proof of death");
        assert!(!claimant_alive_with(&token, |_| true, |_| Ok(at("2026-12-27T11:00:00Z"))), "pid reused by another process");
        assert!(!claimant_alive_with(&token, |_| false, |_| Ok(at("2026-12-27T10:00:00Z"))), "not running");
        assert!(claimant_alive_with("42@#c", |_| true, |_| anyhow::bail!("unreadable")), "no recorded start time: running is alive");
        assert!(!claimant_alive_with("garbage", |_| true, |_| Ok(at("2026-12-27T10:00:00Z"))));
    }

    #[test]
    fn decision_answers_and_legacy_completion_commit_one_durable_reply_each() {
        let (store, root) = store();
        let agent = caller("cutex.decisions");
        let choice = super::super::tool::request(json!({"kind":"decide","key":"release","title":"Release date",
            "options":[{"label":"Friday","description":"Recommended"},{"label":"Monday"}],"allowCustom":false})).unwrap();
        let pin = store.agent_write(&agent, choice, "choice", "d1", now()).unwrap().1.unwrap();
        let select = || AnswerInput::Option { index: 0, note: Some("EVA first".into()) };
        assert!(matches!(store.owner_answer(&pin.pin_id, 99, select(), now()), Err(PinError::RevisionConflict(1))));
        assert!(matches!(store.owner_answer(&pin.pin_id, 1, AnswerInput::Custom { text: "Tuesday".into(), note: None }, now()), Err(PinError::CustomDisabled)));
        let answered = store.owner_answer(&pin.pin_id, 1, select(), now()).unwrap();
        assert_eq!(answered.state, State::Done);
        assert_eq!(store.owner_answer(&pin.pin_id, 1, select(), now()).unwrap(), answered);
        assert!(matches!(store.owner_answer(&pin.pin_id, 2, AnswerInput::Option { index: 1, note: None }, now()), Err(PinError::AnswerConflict)));
        let legacy = store.agent_write(&agent, new(Kind::Decide, "Approve the draft?"), "legacy", "d2", now()).unwrap().1.unwrap();
        let done = store.owner_set_state(&legacy.pin_id, State::Done, Some(1), now()).unwrap();
        assert!(matches!(done.decision.unwrap().answer, Some(Answer::None { .. })));
        let store = OwnerPinsStore::open(root.join("owner-pins")).unwrap();
        let replies = store.pending_replies(now()).unwrap();
        assert_eq!(replies.len(), 2);
        assert!(replies.iter().all(|reply| reply.agent_id == agent.agent_id));
        let selected = replies.iter().find(|reply| reply.pin_id == pin.pin_id).unwrap();
        assert!(selected.text.contains("key: release, \"Release date\""));
        assert!(selected.text.ends_with("Answer: Friday\nNote: EVA first"));
        assert!(replies.iter().any(|reply| reply.text.ends_with("Marked done by the owner without an answer.")));
        store.claim_reply(selected, now()).unwrap().unwrap().finish().unwrap();
        assert_eq!(store.owner_answer(&pin.pin_id, 1, select(), now()).unwrap(), answered);
        assert_eq!(store.pending_replies(now()).unwrap().len(), 1);
        let listed = super::super::tool::handle_with(&store, &agent, true, "owner_pins", json!({"state":"all"}), "list", now());
        assert!(listed["pins"].as_array().unwrap().iter().any(|row| row["pinId"] == pin.pin_id && row["answer"]["label"] == "Friday"));
        let previous = replies.iter().find(|reply| reply.pin_id == legacy.pin_id).unwrap();
        // A worker still holds the previous generation when the owner reopens.
        let stale = store.claim_reply(previous, now()).unwrap().unwrap();
        let reopened = store.owner_set_state(&legacy.pin_id, State::Open, Some(2), now()).unwrap();
        assert_eq!(reopened.state, State::Open);
        assert!(reopened.decision.unwrap().answer.is_none());
        assert!(store.pending_replies(now()).unwrap().is_empty());
        store.owner_answer(&legacy.pin_id, 3, AnswerInput::Custom { text: "Approved".into(), note: None }, now()).unwrap();
        let updated = store.pending_replies(now()).unwrap();
        assert_eq!(updated.len(), 1);
        assert_ne!(updated[0].message_id, previous.message_id);
        assert!(updated[0].text.ends_with("revision 4):\nAnswer: Approved"));
        stale.finish().unwrap();
        assert_eq!(store.pending_replies(now()).unwrap().len(), 1, "stale acknowledgement cannot remove the new generation");
        assert_eq!(store.pending_revocations(None).unwrap().len(), 1, "the reopen revoked the held generation");
        // Two workers listed the same due reply; the first postpones it. The
        // second's stale listing (old attempt count) cannot bypass the backoff,
        // neither now nor once the new due time has come.
        store.claim_reply(&updated[0], now()).unwrap().unwrap().postpone(now()).unwrap();
        assert!(store.claim_reply(&updated[0], now()).unwrap().is_none(), "stale listing before the retry time");
        assert!(store.claim_reply(&updated[0], now() + ChronoDuration::seconds(5)).unwrap().is_none(), "stale listing after the retry time");
        assert!(store.pending_replies(now() + ChronoDuration::seconds(4)).unwrap().is_empty());
        let deferred = store.pending_replies(now() + ChronoDuration::seconds(5)).unwrap();
        assert_eq!(deferred[0].attempts, 1);
        assert!(store.claim_reply(&deferred[0], now()).unwrap().is_none(), "not due yet");
        store.claim_reply(&deferred[0], now() + ChronoDuration::seconds(5)).unwrap().unwrap().terminate("recipient_deleted").unwrap();
        assert!(store.pending_replies(now() + ChronoDuration::days(1)).unwrap().is_empty());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn owner_pin_legacy_answers_preserve_their_distinct_actors() {
        let (store, root) = store();
        let author = caller("cutex.memo-author");
        let assistant = "cutex.assistant";
        let answer = || AnswerInput::Custom { text: "Answer".into(), note: None };

        let (_, pin) = store.agent_write(&author, new(Kind::Decide, "Legacy owner answer"),
            "owner-answer-seed", "o", now()).unwrap();
        let owner_pin = pin.unwrap();
        store.owner_answer(&owner_pin.pin_id, 1, answer(), now()).unwrap();

        let (_, pin) = store.agent_write(&author, new(Kind::Decide, "Legacy PA answer"),
            "pa-answer-seed", "p", now()).unwrap();
        let pa_pin = pin.unwrap();
        {
            let mut connection = store.memo_write_connection().unwrap();
            let tx = connection.try_begin().unwrap().unwrap();
            OwnerPinsStore::pa_change(tx, assistant, &pa_pin.pin_id, 1, MemoChange::Answer(answer()),
                "pa-answer", "answer", now()).unwrap();
        }

        let db = store.connection().unwrap();
        db.execute("UPDATE pins SET decision=json_remove(decision,'$.answeredBy') WHERE pin_id IN (?1,?2)",
            params![owner_pin.pin_id, pa_pin.pin_id]).unwrap();
        let listed = |id: &str| json!(store.read_memo(id).unwrap());
        assert_eq!(listed(&owner_pin.pin_id)["answeredBy"], "owner");
        assert!(listed(&owner_pin.pin_id).get("answeredBySessionId").is_none());
        assert_eq!(listed(&pa_pin.pin_id)["answeredBy"], "personalAssistant");
        assert_eq!(listed(&pa_pin.pin_id)["answeredBySessionId"], assistant);

        db.execute("UPDATE pins SET decision=json_remove(decision,'$.answeredBySessionId') WHERE pin_id=?1",
            [&pa_pin.pin_id]).unwrap();
        assert_eq!(listed(&pa_pin.pin_id)["answeredBy"], "personalAssistant");
        assert!(listed(&pa_pin.pin_id).get("answeredBySessionId").is_none());
        assert!(matches!(store.owner_answer(&pa_pin.pin_id, 1, answer(), now()), Err(PinError::AnswerConflict)));
        assert_eq!(store.pending_replies(now()).unwrap().len(), 1);
        drop(db);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn owner_create_receipts_are_bounded_without_deleting_notes_and_recent_retries_replay() {
        let (s,dir) = store();
        let old = s.owner_create_note("old","Retained note",None,None,now()).unwrap();
        {
            let mut conn = s.connection().unwrap();
            let tx = conn.transaction().unwrap();
            for n in 1..OWNER_CREATE_HISTORY {
                tx.execute("INSERT INTO owner_create_actions(action_id,digest,result) VALUES(?1,'fixture','{}')",[format!("seed-{n}")]).unwrap();
            }
            tx.commit().unwrap();
        }
        let newest = s.owner_create_note("new","Recent note",Some("detail"),None,now()).unwrap();
        let conn = s.connection().unwrap();
        assert_eq!(conn.query_row("SELECT count(*) FROM owner_create_actions",[],|r|r.get::<_,i64>(0)).unwrap(),OWNER_CREATE_HISTORY);
        assert_eq!(conn.query_row("SELECT count(*) FROM owner_create_actions WHERE action_id='old'",[],|r|r.get::<_,i64>(0)).unwrap(),0);
        assert_eq!(conn.query_row("SELECT title FROM pins WHERE pin_id=?1",[old.pin_id],|r|r.get::<_,String>(0)).unwrap(),"Retained note");
        assert_eq!(s.owner_create_note("new","Recent note",Some("detail"),None,now()).unwrap(),newest);
        assert!(matches!(s.owner_create_note("new","Changed note",None,None,now()),Err(PinError::IdempotencyConflict)));
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn create_update_by_key_resolve_and_replay() {
        let (s, dir) = store();
        let a = caller("cutex.a");
        let (r, pin) = s.agent_write(&a, AgentRequest { key: Some("k".into()), ..new(Kind::Decide, "pick 4?") }, "x1", "d1", now()).unwrap();
        assert_eq!(r["created"], true);
        let pin = pin.unwrap();
        assert_eq!((pin.turn_id.as_deref(), pin.revision), (Some("t1"), 1));
        // Same action id replays the first result; a different request under it is refused.
        assert_eq!(s.agent_write(&a, new(Kind::Todo, "other"), "x1", "d1", now()).unwrap().0, r);
        assert!(matches!(s.agent_write(&a, new(Kind::Todo, "other"), "x1", "d2", now()), Err(PinError::IdempotencyConflict)));
        // Same key updates the open pin in place.
        let (r2, p2) = s.agent_write(&a, AgentRequest { key: Some("k".into()), title: Some("pick 4 or auto?".into()), ..Default::default() }, "x2", "d3", now()).unwrap();
        assert_eq!((r2["created"].clone(), r2["pinId"].clone()), (json!(false), r["pinId"].clone()));
        assert_eq!(p2.unwrap().revision, 2);
        // Same title again = the same pin, nothing new.
        let (r3, p3) = s.agent_write(&a, new(Kind::Decide, "pick 4 or auto?"), "x3", "d4", now()).unwrap();
        assert!(p3.is_none());
        assert_eq!(r3["pinId"], r["pinId"]);
        // Another agent cannot address it.
        let id = r["pinId"].as_str().unwrap().to_string();
        assert!(matches!(s.agent_write(&caller("cutex.b"), AgentRequest { pin_id: Some(id.clone()), resolve: Some(State::Done), ..Default::default() }, "y", "e", now()), Err(PinError::NotFound)));
        let (_, done) = s.agent_write(&a, AgentRequest { key: Some("k".into()), resolve: Some(State::Dropped), note: Some("you chose in chat".into()), ..Default::default() }, "x4", "d5", now()).unwrap();
        let done = done.unwrap();
        assert_eq!((done.state, done.resolved_by.as_deref(), done.resolution.as_deref()), (State::Dropped, Some("agent"), Some("you chose in chat")));
        assert!(matches!(s.agent_write(&a, AgentRequest { pin_id: Some(id), resolve: Some(State::Done), ..Default::default() }, "x5", "d6", now()), Err(PinError::NotOpen)));
        // A key is free again once its pin is resolved.
        assert_eq!(s.agent_write(&a, AgentRequest { key: Some("k".into()), ..new(Kind::Todo, "next") }, "x6", "d7", now()).unwrap().0["created"], true);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn limits_hold() {
        let (s, dir) = store();
        let a = caller("cutex.a");
        for i in 0..MAX_OPEN_PER_AGENT {
            s.agent_write(&a, new(Kind::Note, &format!("n{i}")), &format!("a{i}"), "d", now()).unwrap();
        }
        assert!(matches!(s.agent_write(&a, new(Kind::Note, "one more"), "over", "d", now()), Err(PinError::TooManyOpen(20))));
        // Writes per hour: 20 creates so far (the refused one is not counted); updates fill the rest.
        let list = s.agent_list("cutex.a", false).unwrap();
        let mut writes = MAX_OPEN_PER_AGENT;
        for (i, pin) in list.iter().enumerate() {
            if writes >= MAX_WRITES_PER_HOUR {
                break;
            }
            s.agent_write(&a, AgentRequest { pin_id: Some(pin.pin_id.clone()), detail: Some("more".into()), ..Default::default() }, &format!("u{i}"), "d", now()).unwrap();
            writes += 1;
        }
        assert!(matches!(s.agent_write(&a, AgentRequest { pin_id: Some(list[0].pin_id.clone()), resolve: Some(State::Done), ..Default::default() }, "late", "d", now()), Err(PinError::RateLimited)));
        // An hour later it works again.
        assert!(s.agent_write(&a, AgentRequest { pin_id: Some(list[0].pin_id.clone()), resolve: Some(State::Done), ..Default::default() }, "later", "d", now() + ChronoDuration::minutes(61)).is_ok());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn owner_resolves_reopens_and_deletes_any_pin() {
        let (s, dir) = store();
        let (r, _) = s.agent_write(&caller("cutex.a"), new(Kind::Todo, "plug the phone in"), "x", "d", now()).unwrap();
        let id = r["pinId"].as_str().unwrap();
        let done = s.owner_set_state(id, State::Done, Some(1), now()).unwrap();
        assert_eq!((done.state, done.resolved_by.as_deref(), done.revision), (State::Done, Some("owner"), 2));
        assert!(matches!(s.owner_set_state(id, State::Open, Some(1), now()), Err(PinError::RevisionConflict(2))));
        let list = s.owner_list(true, None, 10).unwrap();
        assert_eq!((list.pins.len(), list.open_count), (1, 0));
        assert_eq!(s.owner_list(false, None, 10).unwrap().pins.len(), 0);
        assert_eq!(s.owner_set_state(id, State::Open, None, now()).unwrap().resolved_by, None);
        assert_eq!(s.owner_list(false, Some("cutex.a"), 0).unwrap().pins.len(), 1);
        assert_eq!(s.owner_list(false, Some("cutex.b"), 0).unwrap().pins.len(), 0);
        s.owner_delete(id).unwrap();
        assert!(matches!(s.owner_delete(id), Err(PinError::NotFound)));
        let _ = std::fs::remove_dir_all(dir);
    }
}

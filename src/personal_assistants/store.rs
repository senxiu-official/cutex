use super::*;
use anyhow::{ensure, Context, Result};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};

#[cfg(test)]
#[path = "store_wal_tests.rs"]
mod wal_tests;

pub(super) const DB: &str = "assistants-v1.sqlite3";
const SCHEMA: &str = include_str!("schema.sql");
const CLOSED_SCHEDULE_INDEX: &str="CREATE INDEX IF NOT EXISTS pa_closed_schedule
    ON pa_requests(assistant,json_extract(body,'$.occurrence.scheduleId'),seq)
    WHERE state IN ('completed','declined','cancelled') AND json_extract(body,'$.occurrence.scheduleId') IS NOT NULL;";
const SCHEMA_V2: &str = include_str!("schema-v2.sql");
const SCHEMA_V3: &str = include_str!("schema-v3.sql");
pub(super) const HISTORY_LIMIT: i64 = 512;
const KEY_PAGE_SIZE: usize = 100;

// All three maintenance cursors use immutable, nonempty IDs. Finish reading
// each page before callbacks can delete work or open another write transaction.
fn visit_keys(
    conn: &Connection,
    sql: &str,
    mut visit: impl FnMut(String) -> Result<()>,
) -> Result<()> {
    let mut q = conn.prepare(sql)?;
    let mut after = String::new();
    loop {
        let keys = q
            .query_map(params![after, KEY_PAGE_SIZE as i64], |r| {
                r.get::<_, String>(0)
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let last_page = keys.len() < KEY_PAGE_SIZE;
        if let Some(last) = keys.last() {
            after.clone_from(last);
        }
        for key in keys {
            visit(key)?;
        }
        if last_page {
            return Ok(());
        }
    }
}

// Keep the generated fields of the initial prepare reply with its request.
// The retry supplies the original draft, checked against its digest. Unlike
// revision-checked edits, preparing and creating have no revision to prevent
// an old client retry from creating a second object. Create and bind each
// occupy at most one permanent receipt per assistant.
pub(super) fn trim_history(tx: &Transaction<'_>, assistant: &str, owner_action: bool) -> Result<()> {
    let cutoff: Option<i64> = tx
        .query_row(
            "SELECT seq FROM pa_audit WHERE assistant=?1 AND owner_action=?2 ORDER BY seq DESC LIMIT 1 OFFSET ?3",
            params![assistant, owner_action, HISTORY_LIMIT],
            |r| r.get(0),
        )
        .optional()?;
    let Some(cutoff) = cutoff else { return Ok(()) };
    tx.execute(
        "UPDATE pa_requests SET prepare_actor=p.actor, prepare_action=p.action,
             prepare_digest=p.digest,
             prepare_origin=json_remove(p.reply,'$.projectId','$.outcome','$.constraints','$.sourceRef')
         FROM pa_audit a JOIN pa_actions p ON (p.actor,p.action)=(a.actor,a.action)
         WHERE a.assistant=?1 AND a.seq<=?2 AND a.owner_action=?3 AND a.verb='prepare'
             AND pa_requests.id=json_extract(a.detail,'$.requestId')",
        params![assistant, cutoff, owner_action],
    )?;
    // The runtime settlement path must retain the canonical configuration
    // receipt and its before image for as long as this transition owns the row.
    tx.execute(
        "DELETE FROM pa_actions WHERE (actor,action) IN
             (SELECT actor,action FROM pa_audit WHERE assistant=?1 AND seq<=?2
                 AND owner_action=?3 AND verb NOT IN ('create','bind','runtimeComplete')
                 AND NOT (verb='configure' AND action IS
                     (SELECT json_extract(body,'$.runtimeTransition.action') FROM pa_assistants WHERE id=?1)))",
        params![assistant, cutoff, owner_action],
    )?;
    tx.execute(
        "DELETE FROM pa_audit WHERE assistant=?1 AND seq<=?2 AND owner_action=?3
         AND NOT (verb='configure' AND action IS
             (SELECT json_extract(body,'$.runtimeTransition.action') FROM pa_assistants WHERE id=?1))",
        params![assistant, cutoff, owner_action],
    )?;
    Ok(())
}

// One active PA home per process. A different home or replacement file must
// pass the entire installer again, even at the same user_version.
#[derive(Clone, PartialEq, Eq)]
struct Database {
    path: PathBuf,
    file: (u64, u64),
}

impl Database {
    fn at(path: PathBuf) -> Result<Self> {
        // Never open/close a second raw fd on Unix: close can release SQLite's
        // process-wide POSIX locks on this inode.
        #[cfg(unix)]
        let file = {
            use std::os::unix::fs::MetadataExt;
            let meta = std::fs::metadata(&path)?;
            (meta.dev(), meta.ino())
        };
        #[cfg(windows)]
        let file = crate::platform::private_fs::identity(&std::fs::File::open(&path)?)?.publication_key();
        Ok(Self { path, file })
    }
}

struct Schema {
    db: Database,
    installed: once_cell::sync::OnceCell<(i64, i64)>,
}

static SCHEMA_CACHE: Mutex<Option<Arc<Schema>>> = Mutex::new(None);

impl Schema {
    fn version(conn: &Connection) -> Result<(i64, i64)> {
        Ok((
            conn.pragma_query_value(None, "user_version", |r| r.get(0))?,
            conn.pragma_query_value(None, "schema_version", |r| r.get(0))?,
        ))
    }

    fn ensure(db: Database, conn: &mut Connection) -> Result<Arc<Self>> {
        loop {
            let entry = {
                let mut slot = SCHEMA_CACHE.lock().unwrap();
                if slot.as_ref().is_none_or(|s| s.db != db) {
                    *slot = Some(Arc::new(Self { db: db.clone(), installed: Default::default() }));
                }
                slot.as_ref().unwrap().clone()
            };
            // No global mutex across SQLite. Failed migrations remain retryable.
            let mut initialized_here = false;
            let installed = entry.installed.get_or_try_init(|| {
                Store::install_schema(conn)?;
                initialized_here = true;
                Self::version(conn)
            })?;
            // Reading after init also joins this handle to the WAL when a
            // different opener ran the installer. Do not retain a snapshot.
            if initialized_here || Self::version(conn)? == *installed {
                return Ok(entry);
            }
            // Revalidate an in-place schema change once across racing openers.
            let mut slot = SCHEMA_CACHE.lock().unwrap();
            if slot.as_ref().is_some_and(|s| Arc::ptr_eq(s, &entry)) {
                *slot = None;
            }
        }
    }
}

// The CLI owns the only long-lived strong reference. No statements or read
// transaction stay open, so SQLite can still checkpoint and truncate the WAL.
type Keeper = Mutex<Option<(Arc<Schema>, Connection)>>;
static DAEMON: Mutex<Weak<Keeper>> = Mutex::new(Weak::new());

#[derive(Clone)]
pub struct Store {
    root: PathBuf,
    publish_host_events: bool,
}

pub(super) fn enqueue_crosshost_notice(
    tx: &Transaction<'_>,
    id: &str,
    recipient: &str,
    message: &Value,
    source: super::crosshost_notice::Source<'_>,
    text: Option<&str>,
) -> Result<()> {
    let body = super::crosshost_notice::notice_body(id, recipient, message, source, text)?;
    if tx.execute(
        "INSERT OR IGNORE INTO pa_notices(id,recipient,message,retry_at) VALUES(?1,?2,?3,?4)",
        params![
            id,
            recipient,
            message.to_string(),
            chrono::Utc::now().timestamp()
        ],
    )? == 1
    {
        tx.execute(
            "INSERT INTO pa_notice_data(notice,body) VALUES(?1,?2)",
            params![id, body],
        )?;
    }
    Ok(())
}

#[cfg(test)]
pub(super) fn test_notice_rows(
    id: &str,
    to: &str,
    first: (&Value, super::crosshost_notice::Source<'_>, Option<&str>),
    replay: (&Value, super::crosshost_notice::Source<'_>, Option<&str>),
) -> (String, String) {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE pa_notices(id TEXT PRIMARY KEY,recipient TEXT,message TEXT,retry_at INTEGER);
            CREATE TABLE pa_notice_data(notice TEXT PRIMARY KEY,body TEXT)").unwrap();
    let tx = db.transaction().unwrap();
    for (message, source, text) in [first, replay] {
        enqueue_crosshost_notice(&tx, id, to, message, source, text).unwrap();
    }
    tx.commit().unwrap();
    db.query_row(
        "SELECT n.message,d.body FROM pa_notices n JOIN pa_notice_data d ON d.notice=n.id WHERE n.id=?1",
        [id], |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap()
}

/// PA authorization scoped to the caller's current store operation.
pub(super) struct GrantSnapshot<'a> {
    pub(super) conn: &'a Connection,
}

impl GrantSnapshot<'_> {
    pub(super) fn require(&self, caller: &project_admin::VerifiedCaller, key: &str) -> Result<Assistant> {
        caller.revalidate()?;
        self.require_bound(caller, key)
    }

    fn require_bound(&self, caller: &project_admin::VerifiedCaller, key: &str) -> Result<Assistant> {
        let conn = self.conn;
        let row = Store::by_session(conn, caller.session_id().as_str())?;
        require(
            row.id == caller.assistant_id() && row.session_id.as_deref() == Some(caller.session_id().as_str()),
            "assistant_required",
        )?;
        row.require_active()?;
        super::lifecycle::ensure_configurable(conn, &row.id)?;
        require(row.runtime_transition.is_none(), "assistant_runtime_migration_pending")?;
        row.parity.require(key)?;
        Ok(row)
    }
}

/// Open before taking roster authority. Each prepared pause attempt takes
/// a fresh zero-wait reservation and keeps it through the AskStore commit.
pub(super) struct PauseGrants(Connection);

pub(super) struct PauseReservation<'a> {
    _transaction: Transaction<'a>,
}

impl PauseGrants {
    pub(super) fn reserve(
        &self,
        caller: &project_admin::VerifiedCaller,
        key: &str,
        roster: &crate::agent_management::AgentManagementSnapshot,
        check: impl FnOnce(GrantSnapshot<'_>, &Assistant) -> Result<()>,
    ) -> Result<PauseReservation<'_>> {
        let tx = Transaction::new_unchecked(&self.0, TransactionBehavior::Immediate)?;
        caller.revalidate_in(roster)?;
        let grant = GrantSnapshot { conn: &tx };
        let row = grant.require_bound(caller, key)?;
        check(grant, &row)?;
        Ok(PauseReservation { _transaction: tx })
    }
}

/// Open before taking roster authority. Reserve only inside the schedule
/// commit callback, or when revalidating a replay under the same authority.
pub(super) struct ScheduleGrants(Connection);

impl ScheduleGrants {
    pub(super) fn reserve<T>(&self, run: impl FnOnce(GrantSnapshot<'_>) -> Result<T>) -> Result<T> {
        let tx = Transaction::new_unchecked(&self.0, TransactionBehavior::Immediate)?;
        run(GrantSnapshot { conn: &tx })
    }
}

impl Store {
    pub(super) fn schedule_grants(&self, project: bool) -> Result<ScheduleGrants> {
        let conn = self.connection()?;
        if project {
            conn.busy_timeout(std::time::Duration::ZERO)?;
        }
        Ok(ScheduleGrants(conn))
    }
}

impl Store {
    pub(super) fn pause_grants(&self) -> Result<PauseGrants> {
        let conn = self.connection()?;
        conn.busy_timeout(std::time::Duration::ZERO)?;
        Ok(PauseGrants(conn))
    }

    #[cfg(test)]
    pub(super) fn assert_pause_writer_available(&self) {
        let mut conn = self.connection().unwrap();
        conn.busy_timeout(std::time::Duration::ZERO).unwrap();
        let _writer = conn.transaction_with_behavior(TransactionBehavior::Immediate).unwrap();
    }

    pub(super) fn inspect_grant<T>(&self, run: impl FnOnce(GrantSnapshot<'_>) -> Result<T>) -> Result<T> {
        let conn = self.connection()?;
        run(GrantSnapshot { conn: &conn })
    }

    pub(super) fn read_grant<T>(&self, run: impl FnOnce(GrantSnapshot<'_>) -> Result<T>) -> Result<T> {
        let mut conn = self.connection()?;
        let tx = conn.transaction()?;
        run(GrantSnapshot { conn: &tx })
    }

    /// Keep revocation ordered against another store's commit. Nothing is
    /// written to this database, so release the reservation by dropping it.
    pub(super) fn reserve_grant<T>(&self, run: impl FnOnce(GrantSnapshot<'_>) -> Result<T>) -> Result<T> {
        let mut conn = self.connection()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        run(GrantSnapshot { conn: &tx })
    }

    pub(super) fn commit_grant<T>(&self, run: impl FnOnce(GrantSnapshot<'_>) -> Result<T>) -> Result<T> {
        let mut conn = self.connection()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let result = run(GrantSnapshot { conn: &tx })?;
        tx.commit()?;
        Ok(result)
    }

    #[cfg(test)]
    pub(super) fn save_test_assistant(&self, row: &Assistant) -> Result<()> {
        let mut conn = self.connection()?;
        let tx = conn.transaction()?;
        Self::save(&tx, row)?;
        tx.commit()?;
        Ok(())
    }
}

impl Store {
    pub(super) fn root(&self) -> &Path { &self.root }
    pub(crate) fn bubble_pack_root(&self) -> PathBuf { self.root.join("chat-bubbles") }
    pub(crate) fn publish_events(&self) -> bool { self.publish_host_events }
    pub(super) fn publish_brief_changed(&self, id: &str) {
        if self.publish_host_events {
            crate::management::v2::documents::publish_host_event(super::CHANGED_EVENT, json!({"assistantId":id,"areas":["brief"]}));
        }
    }
    pub fn default_root() -> Result<PathBuf> {
        Ok(crate::config::paths::runtime_dir()?.join("personal-assistants"))
    }
    pub fn open_default() -> Result<Self> {
        let keeper = DAEMON.lock().unwrap().upgrade();
        let mut store = Self::open_in(&Self::default_root()?, keeper)?;
        store.publish_host_events = true;
        Ok(store)
    }
    /// Queue callbacks must neither run migrations nor join a migration
    /// already in progress. A cold cache is warmed after releasing the writer.
    pub(super) fn ingress_store(session: &str) -> Result<Self> {
        use crate::management::v2::user_input::QueueDependency;
        let root = Self::default_root()?;
        crate::management::client_tokens::ensure_private_dir(&root)?;
        let db = Database::at(root.join(DB))?;
        let installed = SCHEMA_CACHE.lock().unwrap().as_ref()
            .filter(|schema| schema.db == db)
            .and_then(|schema| schema.installed.get().copied())
            .ok_or(QueueDependency::ColdAssistant)?;
        let blocked = |e| QueueDependency::Writer(
            db.path.clone(), std::time::Duration::from_secs(3),
        ).before_write(e);
        let conn = Self::read_only(&root).map_err(blocked)?;
        if Schema::version(&conn).map_err(blocked)? != installed {
            return Err(QueueDependency::ColdAssistant.into());
        }
        Self::by_session(&conn, session).map_err(blocked)?;
        Ok(Self { root, publish_host_events: true })
    }

    /// Retain a warmed connection before starting background readers. On a
    /// fresh home the first successful open_default supplies it instead.
    #[must_use]
    pub fn keep_daemon_wal_open() -> impl Send {
        let keeper = Arc::new(Keeper::default());
        *DAEMON.lock().unwrap() = Arc::downgrade(&keeper);
        if let Err(error) = Self::present().and_then(|exists| {
            if exists { Self::open_default()?; }
            Ok(())
        }) {
            eprintln!("PA store warm-up failed, will retry on next open: {error:#}");
        }
        keeper
    }
    pub fn open(root: &Path) -> Result<Self> {
        Self::open_in(root, None)
    }
    fn open_in(root: &Path, keeper: Option<Arc<Keeper>>) -> Result<Self> {
        crate::management::client_tokens::ensure_private_dir(root)?;
        let store = Self {
            root: root.into(),
            publish_host_events: false,
        };
        let mut conn = store.connection()?;
        let schema = Schema::ensure(Database::at(root.join(DB))?, &mut conn)?;
        if let Some(keeper) = keeper {
            let mut slot = keeper.lock().unwrap();
            if slot.as_ref().is_none_or(|(entry, _)| entry.db != schema.db) {
                let old = slot.replace((schema, conn));
                drop(slot);
                drop(old);
            }
        }
        Ok(store)
    }
    fn install_schema(conn: &mut Connection) -> Result<()> {
        #[cfg(test)]
        wal_tests::INSTALLS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        conn.execute_batch(super::project_scope::SCHEMA)?;
        conn.execute_batch(super::project_contacts::SCHEMA)?;
        super::communications::install_schema(conn)?;
        super::message_wake::install_schema(conn)?;
        conn.execute_batch(super::message_body::SCHEMA)?;
        conn.execute_batch(super::owner_rule_edits::SCHEMA)?;
        conn.execute_batch(super::crosshost_outbox::SCHEMA)?;
        conn.execute_batch(super::crosshost_requests::SCHEMA)?;
        super::lifecycle::install_schema(conn)?;
        super::owner_settings::install_schema(conn)?;
        super::owner_instruction::install_schema(conn)?;
        super::project_admin::creation::install_schema(conn)?;
        conn.execute_batch(super::recurring_health::SCHEMA)?;
        conn.execute_batch(super::brief_submission::SCHEMA)?;
        conn.execute_batch(super::calendar_subscription::SCHEMA)?;
        if !conn.table_exists(None, "pa_notice_data")? {
            conn.execute_batch(super::request_notice::NOTICE_DATA_SCHEMA)?;
        }
        if conn.pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))? == 4 {
            if conn.query_row("SELECT count(*) FROM sqlite_schema WHERE name IN ('pa_requests_stop_recipient','pa_requests_stop_unassigned')",[],|r|r.get::<_,i64>(0))? != 2 {
                conn.execute_batch(super::request_stop::INDEX)?;
            }
            if !conn.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='pa_requests_passive_pending')", [], |r|r.get::<_,bool>(0))? {
                conn.execute_batch(super::request_staleness::INDEX)?;
            }
            if !conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='pa_closed_schedule')",
                [],
                |r| r.get::<_, bool>(0),
            )? {
                conn.execute_batch(CLOSED_SCHEDULE_INDEX)?;
            }
            return crate::chat_bubbles::install_schema(conn);
        }
        conn.pragma_update(None, "journal_mode", "WAL")?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let version: i64 = tx.pragma_query_value(None, "user_version", |r| r.get(0))?;
        ensure!(
            version <= 4,
            "personal assistant state needs a newer daemon"
        );
        if version == 0 {
            tx.execute_batch(SCHEMA)?;
        }
        if version < 2 {
            tx.execute_batch(SCHEMA_V2)?;
        }
        if version < 3 {
            tx.execute_batch(SCHEMA_V3)?;
            visit_keys(
                &tx,
                "SELECT id FROM pa_assistants WHERE id>?1 ORDER BY id LIMIT ?2",
                |id| {
                    trim_history(&tx, &id, false)?;
                    trim_history(&tx, &id, true)
                },
            )?;
        }
        if version < 4 {
            tx.execute_batch(include_str!("schema-v4.sql"))?;
        }
        tx.execute_batch(CLOSED_SCHEDULE_INDEX)?;
        tx.execute_batch(super::request_staleness::INDEX)?;
        tx.execute_batch(super::request_stop::INDEX)?;
        tx.commit()?;
        crate::chat_bubbles::install_schema(conn)
    }
    pub fn present() -> Result<bool> {
        Ok(Self::default_root()?.join(DB).try_exists()?)
    }
    pub(crate) fn prune_closed_schedule(&self, assistant: &str, schedule: &str) -> Result<usize> {
        let mut conn = self.connection()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let count = Self::prune_closed_in(&tx, assistant, schedule)?;
        tx.commit()?;
        if count > 0 && self.publish_host_events {
            crate::management::v2::documents::publish_host_event(
                super::CHANGED_EVENT,
                json!({"assistantId":assistant,"areas":["requests","audit"]}),
            );
        }
        Ok(count)
    }
    pub(super) fn prune_closed_in(
        tx: &Transaction<'_>,
        assistant: &str,
        schedule: &str,
    ) -> Result<usize> {
        // A schedule has at most one unacknowledged occurrence. Retaining the newest closed
        // admissions also retains that receipt if the scheduler crashed after inbox commit.
        let count=tx.execute("DELETE FROM pa_requests WHERE seq IN (
            SELECT seq FROM pa_requests WHERE assistant=?1 AND json_extract(body,'$.occurrence.scheduleId')=?2
            AND state IN ('completed','declined','cancelled') ORDER BY seq DESC LIMIT ?3 OFFSET ?4)",
            params![assistant,schedule,crate::schedules::PRUNE_BATCH,crate::schedules::TEMPLATE_HISTORY_KEEP])?;
        if count > 0 {
            tx.execute("INSERT INTO pa_audit(assistant,actor,action,verb,at,detail) VALUES(?1,'system',?2,'pruneScheduledRequests',?3,?4)",
                params![assistant,id("prune"),crate::management::instance::now_utc(),
                    json!({"scheduleId":schedule,"deleted":count,"keep":crate::schedules::TEMPLATE_HISTORY_KEEP}).to_string()])?;
            trim_history(tx, assistant, true)?;
        }
        Ok(count)
    }
    pub(super) fn read_only(root: &Path) -> Result<Connection> {
        // Alarm and authority rechecks use this opener under locks. They must
        // fail closed rather than wait for a concurrent SQLite writer.
        Self::read_only_with_timeout(root, std::time::Duration::ZERO)
    }

    pub(super) fn read_only_with_timeout(root: &Path, timeout: std::time::Duration) -> Result<Connection> {
        let conn =
            Connection::open_with_flags(
                root.join(DB),
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_URI,
            )?;
        conn.busy_timeout(timeout)?;
        Ok(conn)
    }
    pub(super) fn visit_bound_sessions(root: &Path, mut visit: impl FnMut(String)) -> Result<()> {
        let mut conn = Self::read_only(root)?;
        let snapshot = conn.transaction()?;
        visit_keys(
            &snapshot,
            "SELECT session FROM pa_assistants WHERE session>?1 ORDER BY session LIMIT ?2",
            |session| {
                visit(session);
                Ok(())
            },
        )?;
        snapshot.commit()?;
        Ok(())
    }

    pub(super) fn reminders_disabled(session: &str) -> Result<bool> {
        let conn = Self::read_only(&Self::default_root()?)?;
        Ok(!Self::by_session(&conn, session)?.enabled)
    }
    pub(crate) fn connection(&self) -> Result<Connection> {
        self.connection_with_timeout(std::time::Duration::from_secs(3))
    }

    pub(super) fn connection_with_timeout(&self, timeout: std::time::Duration) -> Result<Connection> {
        let conn = Connection::open(self.root.join(DB))?;
        conn.busy_timeout(timeout)?;
        conn.pragma_update(None, "foreign_keys", true)?;
        Ok(conn)
    }
    pub(super) fn action<T: Serialize + serde::de::DeserializeOwned>(
        &self,
        actor: &str,
        action: &str,
        verb: &str,
        input: &impl Serialize,
        change: impl FnOnce(&Transaction<'_>) -> Result<(String, T, Value)>,
    ) -> Result<T> {
        self.guarded_action(actor, action, verb, input, |_| Ok(()), change)
    }
    pub(super) fn guarded_action<T: Serialize + serde::de::DeserializeOwned>(
        &self,
        actor: &str,
        action: &str,
        verb: &str,
        input: &impl Serialize,
        authorize: impl FnOnce(&Transaction<'_>) -> Result<()>,
        change: impl FnOnce(&Transaction<'_>) -> Result<(String, T, Value)>,
    ) -> Result<T> {
        self.action_with_guard(actor, action, verb, input, |_| Ok(()), authorize, |tx, ()| change(tx))
    }

    pub(super) fn action_with_guard<T: Serialize + serde::de::DeserializeOwned, Guard>(
        &self, actor: &str, action: &str, verb: &str, input: &impl Serialize,
        acquire: impl FnOnce(&Connection) -> Result<Guard>,
        authorize: impl FnOnce(&Transaction<'_>) -> Result<()>,
        change: impl FnOnce(&Transaction<'_>, &Guard) -> Result<(String, T, Value)>,
    ) -> Result<T> {
        bounded(action, 160)?;
        let digest = crate::approvals::request_digest(&json!([verb, input]));
        let mut conn = self.connection()?;
        let guard = acquire(&conn)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        authorize(&tx)?;
        let prior = tx
            .query_row(
                "SELECT digest,reply,0 FROM pa_actions WHERE actor=?1 AND action=?2
                 UNION ALL
                 SELECT prepare_digest,prepare_origin,1 FROM pa_requests WHERE prepare_actor=?1 AND prepare_action=?2
                 LIMIT 1",
                params![actor, action],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, bool>(2)?,
                    ))
                },
            )
            .optional()?;
        if let Some((prior_digest, reply, compact_prepare)) = prior {
            require(digest == prior_digest, "action_conflict")?;
            let mut value = if compact_prepare {
                let mut draft = serde_json::to_value(input)?;
                draft
                    .as_object_mut()
                    .context("expected the original Director request draft")?
                    .extend(serde_json::from_str::<serde_json::Map<String, Value>>(
                        &reply,
                    )?);
                draft
            } else {
                serde_json::from_str(&reply)?
            };
            // Qualify historic local receipts at read time, preserving the recorded consent and digest.
            if let (Some(id), Some(project)) =
                (value["assistantId"].as_str(), value["projectId"].as_str())
            {
                if value["projectRef"].is_null() {
                    value["projectRef"] = json!(Self::read(&tx, id)?.config.project_ref(project));
                }
            }
            if let (Some(home), Some(project)) = (
                value
                    .pointer("/config/homeInstanceId")
                    .and_then(Value::as_str),
                value["coordinationProjectId"].as_str(),
            ) {
                if value["coordinationProjectRef"].is_null() {
                    value["coordinationProjectRef"] =
                        json!({"instanceId":home,"projectId":project});
                }
            }
            return Ok(serde_json::from_value(value)?);
        }
        let (assistant, reply, details) = change(&tx, &guard)?;
        // This gate is in the same transaction as every owner mutation. Work
        // already accepted by a Director and explicit cancellations may finish.
        // Project-rule rollback checks for Active or Archived inside its transaction.
        if !matches!(verb, "create" | "directorResponse" | "cancel" | "requestStopReceipt" | "projectRulesRollback") {
            super::lifecycle::ensure_configurable(&tx, &assistant)?;
        }
        tx.execute(
            "INSERT INTO pa_actions(actor,action,digest,reply) VALUES (?1,?2,?3,?4)",
            params![actor, action, digest, serde_json::to_string(&reply)?],
        )?;
        let owner_action = tx.query_row(
            "INSERT INTO pa_audit(assistant,actor,action,verb,at,detail) VALUES (?1,?2,?3,?4,?5,?6) RETURNING owner_action",
            params![assistant,actor,action,verb,crate::management::instance::now_utc(),serde_json::to_string(&details)?],
            |r| r.get(0),
        )?;
        trim_history(&tx, &assistant, owner_action)?;
        tx.commit()?;
        drop(guard);
        if verb == "configure" && details["chatBubblePackRetired"] == true {
            crate::chat_bubbles::finish_retirement(self);
        }
        if self.publish_host_events {
            // Only new commits invalidate owner views. Event replay carries identifiers only.
            let area = match verb {
                "create" | "bind" | "configure" | "runtimeComplete" => "assistant",
                "memoryWrite" => "notes",
                "scopeRules" => "assistant",
                "briefSchedule" | "briefWrite" => "brief",
                "reminderCreate" => "agenda",
                "projectScope" => "projectScope",
                "projectRules" | "projectRulesRollback" => "projectRules",
                "calendarSnapshot" => "calendar",
                "communication_policy" | "communication_send" | "communication_respond" | "director_contact" => "communications",
                _ => "requests",
            };
            let mut event = json!({"assistantId":assistant, "areas":[area,"audit"]});
            if verb == "projectRulesRollback" {
                event["areas"] = json!([area,"assistant","requests","agenda","audit","selfActions"]);
            } else if matches!(verb, "projectScope" | "projectRules" | "configure" | "scopeRules") {
                event["areas"] = if area=="assistant" {json!(["assistant","nameSync","requests","agenda","audit"])}else{json!([area,"assistant","requests","agenda","audit"])};
            } else if matches!(verb, "calendarSnapshot" | "briefSchedule") {
                event["areas"] = json!([area,"agenda","audit"]);
            }
            if let Some(request) = details.get("requestId") {
                event["requestId"] = request.clone();
                if let Ok(revision) = super::communications::revision(&conn,&assistant) {
                    super::communications::event(self,&assistant,revision);
                }
            }
            if verb == "configure" && details["chatBubbleChanged"] == true {
                crate::chat_bubbles::publish_assistant(&assistant);
            }
            crate::management::v2::documents::publish_host_event(super::CHANGED_EVENT, event);
        }
        Ok(reply)
    }
    pub(super) fn read(conn: &Connection, id: &str) -> Result<Assistant> {
        let data: String = conn
            .query_row("SELECT body FROM pa_assistants WHERE id=?1", [id], |r| {
                r.get(0)
            })
            .optional()?
            .ok_or_else(|| fault("assistant_not_found"))?;
        Self::parse(conn, &data)
    }
    /// A registry body plus the additive tables it does not carry.
    fn parse(conn: &Connection, body: &str) -> Result<Assistant> {
        let mut row: Assistant = serde_json::from_str(body)?;
        super::profile_access::load_excluded(conn, &mut row)?;
        Ok(row)
    }
    pub(super) fn save(tx: &Transaction<'_>, row: &Assistant) -> Result<()> {
        // Quota exclusions live in pa_profile_access_excluded (written only by
        // the owner's profile access edits), so a body rewrite by any release
        // cannot drop them.
        let body = if row.profile_access_excluded.is_empty() {
            serde_json::to_string(row)?
        } else {
            let mut body = row.clone();
            body.profile_access_excluded.clear();
            serde_json::to_string(&body)?
        };
        // Keep newer keys in the stored object. Only settings understood by
        // this version are serialized into the replacement row.
        tx.execute(
            "INSERT INTO pa_assistants(id,session,body) VALUES(?1,?2,?3)
            ON CONFLICT(id) DO UPDATE SET
                session=excluded.session,
                body=json_set(excluded.body, '$.parity', json_patch(
                    coalesce(json_extract(pa_assistants.body, '$.parity'), '{}'),
                    json_extract(excluded.body, '$.parity')
                ))",
            params![row.id, row.session_id, body],
        )?;
        Ok(())
    }

    pub(crate) fn record_bubble_upgrade(tx: &Transaction<'_>, id: &str, from: &str, to: &str, at: &str) -> Result<()> {
        let mut row = Self::read(tx, id)?;
        row.revision = row.revision.checked_add(1).ok_or_else(|| crate::chat_bubbles::error(409, "revision_conflict"))?;
        Self::save(tx, &row)?;
        tx.execute(
            "INSERT INTO pa_audit(assistant,actor,action,verb,at,detail) VALUES (?1,'system',?2,'chatBubbleUpgrade',?3,?4)",
            params![id, format!("chat-bubble-upgrade-{id}-{}", row.revision), at,
                json!({"uploadedBy": "owner", "beforeSha256": from, "afterSha256": to}).to_string()],
        )?;
        trim_history(tx, id, true)
    }

    pub(super) fn runtime_configuration_audit(
        tx: &Transaction<'_>,
        assistant: &str,
        actor: &str,
        action: &str,
        revision: u64,
        policy: &super::runtime_policy::AgentRuntime,
    ) -> Result<(Assistant, Assistant)> {
        let (digest, reply, detail): (String, String, String) = tx
            .query_row(
                "SELECT p.digest,p.reply,a.detail FROM pa_actions p JOIN pa_audit a ON (a.actor,a.action)=(p.actor,p.action) WHERE p.actor=?1 AND p.action=?2 AND a.assistant=?3 AND a.verb='configure'",
                params![actor, action, assistant],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?
            .ok_or_else(|| fault("action_conflict"))?;
        let change = Update::Runtime { policy: policy.clone() };
        let expected = crate::approvals::request_digest(
            &json!(["configure", (assistant, revision, change)]),
        );
        let detail: Value = serde_json::from_str(&detail)?;
        let after: Value = serde_json::from_str(&reply)?;
        require(
            digest == expected && after == detail["after"],
            "action_conflict",
        )?;
        Ok((
            serde_json::from_value(detail["before"].clone())?,
            serde_json::from_value(after)?,
        ))
    }

    pub(super) fn audit_owner_runtime_cancellation(
        tx: &Transaction<'_>,
        assistant: &str,
        action: &str,
        detail: &Value,
    ) -> Result<()> {
        tx.execute(
            "INSERT INTO pa_audit(assistant,actor,action,verb,at,detail) VALUES (?1,'owner',?2,'cancel',?3,?4)",
            params![assistant, action, crate::management::instance::now_utc(), serde_json::to_string(detail)?],
        )?;
        trim_history(tx, assistant, true)
    }
    pub fn get(&self, id: &str) -> Result<Assistant> {
        Self::read(&self.connection()?, id)
    }
    pub fn list(&self, after: &str, limit: usize) -> Result<Vec<Assistant>> {
        Self::list_from(&self.connection()?, after, limit)
    }

    pub(crate) fn revoke_profile_for_cleanup(&self, id: &str, revision: u64, profile: &str, action: &str) -> Result<()> {
        self.action("owner", action, "revokeProfileForCleanup", &(id, revision, profile), |tx| {
            let mut row = Self::read(tx, id)?;
            require(row.revision == revision, "revision_conflict")?;
            if row.profile_access.as_mut().is_some_and(|policy| policy.revoke(profile)) {
                row.revision += 1;
                Self::save(tx, &row)?;
            }
            Ok((id.into(), row, json!({"revokedProfileId":profile})))
        }).map(drop)
    }

    pub(super) fn list_from(conn: &Connection, after: &str, limit: usize) -> Result<Vec<Assistant>> {
        require((1..=100).contains(&limit), "invalid_limit")?;
        let mut q =
            conn.prepare("SELECT body FROM pa_assistants WHERE id>?1 ORDER BY id LIMIT ?2")?;
        let rows = q.query_map(params![after, limit as i64], |r| r.get::<_, String>(0))?;
        rows.map(|r| Self::parse(conn, &r?)).collect()
    }
    pub(super) fn by_session(conn: &Connection, session: &str) -> Result<Assistant> {
        let id: String = conn
            .query_row(
                "SELECT id FROM pa_assistants WHERE session=?1",
                [session],
                |r| r.get(0),
            )
            .optional()?
            .ok_or_else(|| fault("assistant_required"))?;
        Self::read(conn, &id)
    }
    pub fn for_coordination_project(&self, project: &str) -> Result<Option<Assistant>> {
        let conn=self.connection()?;
        let mut query=conn.prepare("SELECT body FROM pa_assistants WHERE json_extract(body,'$.coordinationProjectId')=?1 LIMIT 2")?;
        let rows=query.query_map([project],|r|r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
        require(rows.len()<=1,"binding_conflict")?;
        rows.first().map(|s|Self::parse(&conn,s)).transpose()
    }
    /// Tool discovery reads the existing binding without running store migrations.
    pub(crate) fn bound_session_for_listing(session: &str) -> Result<Assistant> {
        let conn = Self::read_only(&Self::default_root()?)?;
        Self::by_session(&conn, session)
    }
    pub fn for_session(&self, session: &str) -> Result<Assistant> {
        Self::by_session(&self.connection()?, session)
    }
    /// Serialize a self-reminder mutation with owner revocation. The alarm
    /// store uses its own stable alarm ID for retry after an interrupted call.
    pub(super) fn while_active<T>(
        &self,
        session: &str,
        write: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let mut conn = self.connection()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        Self::by_session(&tx, session)?.require_active()?;
        let result = write()?;
        tx.commit()?;
        Ok(result)
    }
    pub fn begin(
        &self,
        actor: &str,
        action: &str,
        cfg: Config,
        validate: impl FnOnce(&Config) -> Result<()>,
    ) -> Result<Assistant> {
        self.begin_runtime(actor, action, cfg, None, None, None, None, validate)
    }
    pub fn begin_agent(
        &self, actor: &str, action: &str, cfg: Config,
        mode: Option<super::runtime_policy::PermissionMode>,
        validate: impl FnOnce(&Config) -> Result<()>,
    ) -> Result<Assistant> {
        self.begin_agent_with_rules(actor,action,cfg,mode,None,validate)
    }
    pub fn begin_agent_with_rules(
        &self, actor:&str, action:&str, cfg:Config,
        mode:Option<super::runtime_policy::PermissionMode>,
        approval_rules:Option<super::creation_rules::Choices>,
        validate:impl FnOnce(&Config)->Result<()>,
    )->Result<Assistant> {
        self.begin_agent_with_creation_options(actor, action, cfg, mode, approval_rules, None, validate)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn begin_agent_with_creation_options(
        &self, actor: &str, action: &str, cfg: Config,
        mode: Option<super::runtime_policy::PermissionMode>,
        approval_rules: Option<super::creation_rules::Choices>,
        project_creation: Option<super::project_admin::PreparedCreationPolicy>,
        validate: impl FnOnce(&Config) -> Result<()>,
    ) -> Result<Assistant> {
        self.begin_runtime(actor, action, cfg,
            Some(super::runtime_policy::AgentRuntime::new(mode.unwrap_or_default())),
            mode, approval_rules, project_creation, validate)
    }
    #[allow(clippy::too_many_arguments)]
    fn begin_runtime(
        &self, actor: &str, action: &str, cfg: Config,
        runtime_policy: Option<super::runtime_policy::AgentRuntime>,
        requested_mode: Option<super::runtime_policy::PermissionMode>,
        requested_rules: Option<super::creation_rules::Choices>,
        requested_project_creation: Option<super::project_admin::PreparedCreationPolicy>,
        validate: impl FnOnce(&Config) -> Result<()>,
    ) -> Result<Assistant> {
        cfg.validate()?;
        // Stable r295 creation digest. The qualified local IDs are derived from these fields.
        let mut original = json!({"name":cfg.name,"profile":cfg.profile,"homeInstanceId":cfg.home_instance_id,"projectIds":cfg.project_ids});
        // Omitted mode preserves the historical action digest. A replay of an
        // old receipt stays legacy; only a new owner creation opts into Agent.
        if let Some(mode) = requested_mode { original["permissionMode"] = json!(mode); }
        if let Some(rules)=&requested_rules { original["approvalRules"]=json!(rules); }
        if let Some(project_creation) = &requested_project_creation {
            original["projectCreation"] = json!(project_creation.input);
        }
        let choices=super::creation_rules::resolved(requested_rules.as_ref())?;
        self.action(actor, action, "create", &original, |tx| {
            validate(&cfg)?;
            let project_creation = requested_project_creation.map(|prepared| prepared.policy).transpose()?;
            let mut cfg=cfg.clone();cfg.name=cfg.name.trim().into();
            let id = id("pa");
            let coordination_project_id = format!("{id}-home");
            let scope_rules=runtime_policy.as_ref().map(|_|super::creation_rules::initial_roles());
            let row = Assistant {
                coordination_project_ref: Some(cfg.project_ref(&coordination_project_id)),
                coordination_project_id,
                id: id.clone(),
                revision: 1,
                config: cfg.clone(),
                grants: Grants::default(),
                scope_revisions: Vec::new(),
                session_id: None,
                enabled: true,
                runtime_policy,
                runtime_transition: None,
                scope_rules,
                brief: None,
                project_scope: None,
                project_rules: None,
                project_creation,
                auto_confirm_project_role_changes: false,
                standalone_agents: None,
                profile_access: None,
                profile_access_excluded: BTreeSet::new(),
                parity: super::parity::Settings::default(),
            };
            Self::save(tx, &row)?;
            if row.runtime_policy.is_some() {super::creation_rules::save_plan(tx,&id,&choices)?;}
            let detail=json!({"state":"provisioning","defaultProjectRole":row.scope_rules.as_ref().map(|_|super::phase1::Role::Coordinate)});
            Ok((id, row, detail))
        })
    }
    pub fn bind(&self, id: &str, session: &str) -> Result<Assistant> {
        bounded(session, 180)?;
        let row = self.action(
            "system",
            &format!("bind-{id}"),
            "bind",
            &(id, session),
            |tx| {
                let mut row = Self::read(tx, id)?;
                require(row.session_id.is_none() && row.enabled, "binding_conflict")?;
                let taken: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM pa_assistants WHERE session=?1)",
                    [session],
                    |r| r.get(0),
                )?;
                require(!taken, "binding_conflict")?;
                row.session_id = Some(session.into());
                row.revision += 1;
                Self::save(tx, &row)?;
                super::creation_rules::forget_plan(tx,id)?;
                Ok((id.into(), row, json!({"sessionId":session})))
            },
        )?;
        super::bindings::remember(&self.root, session);
        Ok(row)
    }
    pub fn provisioning_lock(&self, id: &str) -> Result<std::fs::File> {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.root.join(format!("provision-{id}.lock")))?;
        match fs2::FileExt::try_lock_exclusive(&file) {
            Ok(()) => {}
            Err(e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.raw_os_error() == fs2::lock_contended_error().raw_os_error() =>
            {
                return Err(fault("provisioning_in_progress"));
            }
            Err(e) => return Err(e.into()),
        }
        Ok(file)
    }
    pub fn configure(
        &self,
        actor: &str,
        id: &str,
        action: &str,
        revision: u64,
        change: &Update,
        validate: impl FnOnce(&Config) -> Result<()>,
    ) -> Result<Assistant> {
        self.configure_named(actor,id,action,revision,change,None,validate)
    }

    pub(crate) fn configure_named(
        &self,actor:&str,id:&str,action:&str,revision:u64,change:&Update,
        intent:Option<&super::naming::RenameIntent>,
        validate:impl FnOnce(&Config)->Result<()>,
    )->Result<Assistant> {
        let row = self.prepare_configuration(actor, id, action, revision, change, intent, validate, |_| Ok(()))?;
        if matches!(change, Update::Enabled { enabled: false }) {
            if let Some(session) = row.session_id.as_deref() {
                // Disable is durable even if the alarm file is busy. The worker
                // retries the intent, and re-enable consumes it before new writes.
                if let Err(e) = self.cancel_reminders_for(session) {
                    eprintln!(
                        "Personal Assistant reminder cancellation pending for {session}: {e}"
                    );
                }
            }
        }
        if let Update::Runtime {policy}=change {
            let pending_action=row.runtime_transition.as_ref().map_or(action,|t|t.action.as_str());
            return self.complete_runtime_with(actor,id,pending_action,policy,super::runtime_policy::apply_owner_settings);
        }
        Ok(row)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn prepare_configuration(
        &self, actor: &str, id: &str, action: &str, revision: u64, change: &Update,
        intent: Option<&super::naming::RenameIntent>, validate: impl FnOnce(&Config) -> Result<()>,
        authorize_first: impl FnOnce(&Transaction<'_>) -> Result<()>,
    ) -> Result<Assistant> {
        if matches!(change, Update::Grants { grants } if grants.full_owner) {
            return Err(fault("full_owner_native_confirmation_required"));
        }
        let mut profile_admission = None;
        self.action(actor, action, "configure", &(id, revision, change), |tx| {
            authorize_first(tx)?;
            super::lifecycle::ensure_configurable(tx,id)?;
            let mut row = Self::read(tx, id)?;
            require(row.revision == revision, "revision_conflict")?;
            require(
                row.session_id.is_some() || matches!(change, Update::Enabled { .. }),
                "provisioning_in_progress",
            )?;
            let prior = row.clone();
            if let Update::ProfileAccess { policy } = change {
                let added = policy.profile_ids.iter().filter(|id| {
                    !prior.profile_access.as_ref().is_some_and(|old| old.contains(id))
                }).cloned();
                profile_admission = Some(crate::profiles::cleanup_admission::admit(added)?);
            }
            if let Some(transition)=&prior.runtime_transition {
                if matches!(change,Update::Runtime{policy} if prior.runtime_policy.as_ref()==Some(policy)) {
                    return Ok((id.into(),prior.clone(),json!({"resumesRuntimeAction":transition.action})));
                }
                require(matches!(change,Update::Enabled{enabled:false}),"assistant_runtime_migration_pending")?;
            }
            change.apply(&mut row)?;
            if matches!(change, Update::ProfileAccess { .. } | Update::ProfileAccessAll { .. }) {
                super::profile_access::save_excluded(tx, id, &row.profile_access_excluded)?;
            }
            let retired_bubble_pack = if let Update::ChatBubble { chat_bubble } = change {
                crate::chat_bubbles::set_assistant(tx, id, chat_bubble.as_ref())?
            } else {
                false
            };
            if prior.project_rules.is_some() {
                require(row.config.project_ids == prior.config.project_ids, "project_rules_upgrade_required")?;
            }
            if prior.project_scope.is_some() {
                require(row.config.project_ids==prior.config.project_ids,"project_scope_rules_required")?;
                let mut checked=row.config.clone();checked.project_ids.clear();checked.validate()?;
            } else {row.config.validate()?;}
            validate(&row.config)?;
            if let Update::Runtime { policy } = change {
                policy.validate()?;
                super::runtime_policy::validate_owner_settings(&prior)?;
                row.runtime_transition=Some(super::runtime_policy::RuntimeTransition{action:action.into(),from_legacy:prior.runtime_policy.is_none()});
            }
            if let Some(session) = row.session_id.as_deref() {
                if prior.enabled && !row.enabled {
                    if let Some(brief)=row.brief.as_mut() {brief.pending=None;}
                    tx.execute(
                        "INSERT OR IGNORE INTO pa_reminder_cancellations(session) VALUES(?1)",
                        [session],
                    )?;
                } else if !prior.enabled && row.enabled {
                    Self::finish_reminder_cancellation(tx, session)?;
                }
            }
            row.revision += 1;
            row.track_scope_change(&prior);
            Self::save(tx, &row)?;
            if let Some(notice_actor) = crate::agent_bus::operation_notices::Actor::current()
                .or((actor == "owner").then_some(crate::agent_bus::operation_notices::Actor::Owner)) {
                super::operation_notices::changed(|fact| crate::agent_bus::operation_notices::append(tx, fact), &prior, &row, notice_actor)?;
            }
            if let Some(intent)=intent {super::naming_host::save_prepared(tx,intent)?;}
            let mut details = json!({"before":prior,"after":row});
            if matches!(change, Update::ChatBubble { .. }) {
                details["chatBubbleChanged"] = json!(true);
            }
            if retired_bubble_pack {
                details["chatBubblePackRetired"] = json!(true);
            }
            Ok((id.into(), row.clone(), details))
        })
    }

    pub(super) fn complete_runtime_with(&self,actor:&str,id:&str,action:&str,policy:&super::runtime_policy::AgentRuntime,apply:impl FnOnce(&Assistant,&super::runtime_policy::AgentRuntime)->Result<()>) -> Result<Assistant> {
        self.complete_runtime_with_tx(actor, id, action, policy, |tx, row, policy| {
            require(!super::self_runtime::owns_transition(tx, action)?, "assistant_runtime_migration_pending")?;
            apply(row, policy)
        })
    }

    pub(super) fn complete_runtime_with_tx(
        &self, actor: &str, id: &str, action: &str, policy: &super::runtime_policy::AgentRuntime,
        apply: impl FnOnce(&Transaction<'_>, &Assistant, &super::runtime_policy::AgentRuntime) -> Result<()>,
    ) -> Result<Assistant> {
        let completion=format!("runtime-complete-{}",crate::approvals::request_digest(&json!([actor,action])));
        self.action(actor,&completion,"runtimeComplete",&(id,action,policy),|tx| {
            super::lifecycle::ensure_configurable(tx,id)?;
            let mut row=Self::read(tx,id)?;
            require(row.runtime_policy.as_ref()==Some(policy) && row.runtime_transition.as_ref().is_some_and(|t|t.action==action),"assistant_runtime_migration_pending")?;
            apply(tx,&row,policy)?;
            row.runtime_transition=None;
            Self::save(tx,&row)?;
            Ok((id.into(),row,json!({"configurationAction":action})))
        })
    }

    fn finish_reminder_cancellation(tx: &Transaction<'_>, session: &str) -> Result<()> {
        if tx.execute(
            "DELETE FROM pa_reminder_cancellations WHERE session=?1",
            [session],
        )? != 0
        {
            crate::agent_bus::alarms::cancel_pending_self_reminders(session)?;
        }
        Ok(())
    }

    fn cancel_reminders_for(&self, session: &str) -> Result<()> {
        let mut conn = self.connection()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        Self::finish_reminder_cancellation(&tx, session)?;
        tx.commit()?;
        Ok(())
    }

    pub(super) fn retry_reminder_cancellations(&self) -> Result<()> {
        let conn = self.connection()?;
        visit_keys(
            &conn,
            "SELECT session FROM pa_reminder_cancellations WHERE session>?1 ORDER BY session LIMIT ?2",
            |session| self.cancel_reminders_for(&session),
        )
    }
    pub fn replace_calendar(
        &self,
        id: &str,
        action: &str,
        revision: u64,
        snapshot: Option<&calendar::Snapshot>,
    ) -> Result<Value> {
        if let Some(s) = snapshot {
            s.validate()?;
        }
        self.action("owner", action, "calendarSnapshot", &(id, revision, snapshot), |tx| {
            let prior = calendar_info(tx, id)?;
            let current = super::self_local::calendar_in(tx, id, revision, snapshot)?;
            let audit = json!({"before":prior,"after":current,"eventCount":snapshot.map_or(0,|s|s.events.len())});
            Ok((id.into(), current, audit))
        })
    }
    pub fn calendar_info(&self, id: &str) -> Result<Value> {
        let conn = self.connection()?;
        Self::read(&conn, id)?;
        calendar_info(&conn, id)
    }
    pub(super) fn calendar_day(
        &self,
        id: &str,
        start: i64,
        end: i64,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Value> {
        let mut conn = self.connection()?;
        let tx = conn.transaction()?;
        let mut source = calendar_info(&tx, id)?;
        let revision = source["revision"].as_u64().context("calendar revision")?;
        let (after_ms, after_id) = match after {
            None => (i64::MIN, ""),
            Some(value) => {
                let mut parts = value.splitn(3, '|');
                let rev = parts
                    .next()
                    .and_then(|s| s.parse::<u64>().ok())
                    .ok_or_else(|| fault("invalid_cursor"))?;
                require(rev == revision, "calendar_changed")?;
                (
                    parts
                        .next()
                        .and_then(|s| s.parse().ok())
                        .ok_or_else(|| fault("invalid_cursor"))?,
                    parts.next().ok_or_else(|| fault("invalid_cursor"))?,
                )
            }
        };
        let mut q=tx.prepare("SELECT start_ms,event_id,body FROM pa_calendar_events WHERE assistant=?1 AND start_ms<?2 AND end_ms>?3
            AND (start_ms,event_id)>(?4,?5) ORDER BY start_ms,event_id LIMIT ?6")?;
        let mut rows = q.query(params![
            id,
            end,
            start,
            after_ms,
            after_id,
            limit as i64 + 1
        ])?;
        let mut items = Vec::new();
        let mut last = String::new();
        let mut next = None;
        while let Some(r) = rows.next()? {
            if items.len() == limit {
                next = Some(last);
                break;
            }
            last = format!(
                "{}|{}|{}",
                revision,
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?
            );
            items.push(serde_json::from_str::<calendar::Event>(
                &r.get::<_, String>(2)?,
            )?);
        }
        source["items"] = json!(items);
        source["nextCursor"] = json!(next);
        Ok(source)
    }
    pub fn overlap(&self, row: &Assistant) -> Result<Vec<Value>> {
        let conn = self.connection()?;
        let mut query = conn.prepare(
            "SELECT a.id, json_extract(a.body,'$.config.name'), p.value
             FROM pa_assistants AS a, json_each(a.body,'$.config.projectIds') AS p
             WHERE a.id<>?1 AND json_extract(a.body,'$.enabled')=1 AND json_extract(a.body,'$.config.homeInstanceId')=?3
               AND p.value IN (SELECT value FROM json_each(?2)) ORDER BY a.id,p.value LIMIT 101",
        )?;
        let rows = query.query_map(params![row.id,serde_json::to_string(&row.config.project_ids)?,row.config.home_instance_id],
            |r| { let project=r.get::<_,String>(2)?; Ok(json!({"assistantId":r.get::<_,String>(0)?,"name":r.get::<_,String>(1)?,"projectId":project,"projectRef":row.config.project_ref(&project)})) })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }
    pub(super) fn completed_director_runtime(&self, actor: &str, action: &str) -> Result<Option<Value>> {
        let prior: Option<String> = self.connection()?.query_row(
            "SELECT p.reply
             FROM pa_actions p JOIN pa_audit a USING(actor,action)
             WHERE p.actor=?1 AND p.action=?2 AND a.verb='directorRuntimeResult'",
            params![actor, action],
            |row| row.get(0),
        ).optional()?;
        prior.map(|reply| serde_json::from_str(&reply).map_err(Into::into)).transpose()
    }

    pub fn audit(&self, id: &str, before: i64, limit: usize) -> Result<Vec<Value>> {
        require((1..=100).contains(&limit), "invalid_limit")?;
        let conn = self.connection()?;
        let mut q = conn.prepare("SELECT seq,actor,action,verb,at,detail FROM pa_audit WHERE assistant=?1 AND seq<?2 ORDER BY seq DESC LIMIT ?3")?;
        let rows = q.query_map(params![id, before, limit as i64], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
            ))
        })?;
        rows.map(|r| {
            let (seq, actor, action, verb, at, data) = r?;
            Ok(json!({"seq":seq,"actor":actor,"actionId":action,
            "verb":verb,"at":at,"detail":serde_json::from_str::<Value>(&data)?}))
        })
        .collect()
    }
    pub fn deliver_notices(&self, send: impl FnMut(&str, &str, &str) -> Result<()>) -> Result<()> {
        self.deliver_notices_at(chrono::Utc::now().timestamp(), send)
    }

    pub(super) fn deliver_notices_at(
        &self,
        now: i64,
        mut send: impl FnMut(&str, &str, &str) -> Result<()>,
    ) -> Result<()> {
        self.deliver_notices_with_data_at(now, |id, to, message, _| send(id, to, message))
    }

    pub(super) fn deliver_notices_with_data(
        &self,
        send: impl FnMut(&str, &str, &str, Option<&Value>) -> Result<()>,
    ) -> Result<()> {
        self.deliver_notices_with_data_at(chrono::Utc::now().timestamp(), send)
    }

    fn deliver_notices_with_data_at(
        &self,
        now: i64,
        mut send: impl FnMut(&str, &str, &str, Option<&Value>) -> Result<()>,
    ) -> Result<()> {
        let conn = self.connection()?;
        let rows = {
            let mut query = conn.prepare(
                "SELECT n.id,n.recipient,n.message,n.attempts,d.body
                 FROM pa_notices n LEFT JOIN pa_notice_data d ON d.notice=n.id
                 WHERE n.retry_at<=?1 ORDER BY n.retry_at,n.seq LIMIT 32",
            )?;
            let mut rows = query.query([now])?;
            let mut page = Vec::<(String, String, String, u32, Option<String>)>::new();
            while let Some(r) = rows.next()? {
                page.push((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?));
            }
            page
        };
        for (id, recipient, message, attempts, data) in rows {
            // Acknowledge only a confirmed obsolete notice or a durable handoff.
            // The alarm store deduplicates by transition ID if the handoff
            // commits before this outbox acknowledgement can be recorded.
            match data.as_deref().map(serde_json::from_str).transpose().map_err(anyhow::Error::from)
                .and_then(|data: Option<Value>| {
                    if super::message_wake::pending(&conn, data.as_ref())?
                        && super::request_notice::still_deliverable(self, &id, &recipient, &message)?
                        && super::request_notice::current_creation_notice(self, &message, &recipient)?
                    {
                        send(&id, &recipient, &message, data.as_ref())?;
                    }
                    Ok(())
                }) {
                Ok(()) => {
                    conn.execute("DELETE FROM pa_notices WHERE id=?1", [id])?;
                }
                Err(e) => {
                    // Keep outstanding requests for recovery even when the
                    // Director's session is missing from the current catalog.
                    if !super::request_notice::is_request_notice(&message)
                        && host::notice_recipient_gone(&recipient, u64::from(attempts) + 1)
                    {
                        if conn.execute(
                            "DELETE FROM pa_notices WHERE id=?1 AND attempts=?2",
                            params![id, attempts],
                        )? == 1
                        {
                            eprintln!("Dropped Personal Assistant notice {id} after repeated delivery failure: recipient {recipient} no longer exists");
                        }
                        continue;
                    }
                    conn.execute(
                        "UPDATE pa_notices SET retry_at=?2+min(3600,5*(1<<min(attempts,10))),
                             attempts=min(attempts+1,10) WHERE id=?1 AND attempts=?3",
                        params![id, now, attempts],
                    )?;
                    eprintln!("Personal Assistant notice {id} deferred: {e}");
                }
            }
        }
        Ok(())
    }
}

pub(super) fn calendar_info(conn: &Connection, id: &str) -> Result<Value> {
    let (rev, source, at) = conn
        .query_row(
            "SELECT revision,source,observed_at FROM pa_calendar_sources WHERE assistant=?1",
            [id],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, Option<String>>(2)?,
                ))
            },
        )
        .optional()?
        .unwrap_or_default();
    Ok(
        json!({"revision":rev,"status":if source.is_some() {"ready"} else {"disconnected"},"source":source,"observedAt":at}),
    )
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
pub enum Update {
    Name { name: String },
    Runtime { policy: super::runtime_policy::AgentRuntime },
    Settings {
        name: String,
        #[serde(rename = "projectIds")]
        project_ids: BTreeSet<String>,
    },
    ScopedSettings {
        name: String,
        #[serde(rename = "projectRefs")]
        project_refs: BTreeSet<ProjectRef>,
    },
    Grants {
        grants: Grants,
    },
    ProjectCreation {
        policy: super::project_admin::ProjectCreationPolicyInput,
    },
    ProjectRoles {
        #[serde(rename = "autoConfirm")]
        auto_confirm: bool,
    },
    StandaloneAgents {
        policy: super::standalone::Policy,
    },
    ProfileAccess {
        policy: super::profile_access::PolicyInput,
    },
    /// Every local account except the listed ones (the default scope).
    ProfileAccessAll {
        #[serde(rename = "excludedProfileIds", default)]
        excluded_profile_ids: BTreeSet<String>,
    },
    Parity {
        parity: super::parity::Settings,
    },
    ChatBubble {
        #[serde(rename = "chatBubble", deserialize_with = "crate::chat_bubbles::required_selection")]
        chat_bubble: Option<super::ChatBubbleSelection>,
    },
    Enabled {
        enabled: bool,
    },
}
impl Update {
    fn apply(&self, row: &mut Assistant) -> Result<()> {
        match self {
            Self::Runtime { policy } => row.runtime_policy = Some(policy.clone()),
            Self::Name {name} => row.config.name=name.trim().into(),
            Self::Settings { name, project_ids } => {
                row.config.name=name.trim().into();
                row.config.project_ids.clone_from(project_ids);
            }
            Self::ScopedSettings { name, project_refs } => {
                require(
                    project_refs
                        .iter()
                        .all(|r| r.instance_id == row.config.home_instance_id),
                    "destination_scope_required",
                )?;
                row.config.name=name.trim().into();
                row.config.project_ids =
                    project_refs.iter().map(|r| r.project_id.clone()).collect();
            }
            Self::Grants { grants } => row.grants.clone_from(grants),
            Self::ProjectCreation { policy } => row.project_creation = Some(policy.canonicalized()?),
            Self::ProjectRoles { auto_confirm } => row.auto_confirm_project_role_changes = *auto_confirm,
            Self::StandaloneAgents { policy } => {
                policy.validate()?;
                row.standalone_agents = Some(policy.clone());
            }
            Self::ProfileAccess { policy } => {
                row.profile_access = Some(policy.snapshot()?);
                row.profile_access_excluded.clear();
            }
            Self::ProfileAccessAll { excluded_profile_ids } => {
                super::profile_access::validate_excluded(excluded_profile_ids)?;
                row.profile_access = None;
                row.profile_access_excluded.clone_from(excluded_profile_ids);
            }
            Self::Parity { parity } => row.parity.clone_from(parity),
            Self::ChatBubble { .. } => {}
            Self::Enabled { enabled } => row.enabled = *enabled,
        }
        Ok(())
    }
}

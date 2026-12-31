//! Additive v1 indexes and a transactional, bounded cross-process change feed.
//! Triggers deliberately cover previous-build writers too (R0).
use super::*;
use crate::store::metrics::{note, OpCounts};
use crate::store::{ChangeCursor, Epoch, PageBudget, Scope, StoreHead};
use rusqlite::{OptionalExtension, Transaction};

const STORE: &str = "session-store";
const CACHE_BYTES: usize = 8 * 1024 * 1024;
const CACHE_ROWS: usize = 1024;

/// Cleanup authority only: no transcripts, usage, identity metadata or receipts.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize)]
pub(crate) struct RuntimeReferences {
    pub archived: bool,
    pub explicit_launch: Option<crate::agent_management::ExplicitLaunchContract>,
    pub claude_session: Option<ClaudeReferences>,
    pub dsh_session: Option<crate::runtime::dsh::DshSession>,
    pub cwd: String,
    pub profile_binding: Option<crate::profiles::runtime_variants::ProfileLaunchBinding>,
    /// Display name only, so cleanup can say which agent keeps a version.
    #[serde(default)]
    pub name: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize)]
pub(crate) struct ClaudeReferences {
    pub deployment: crate::runtime::claude::ClaudeDeployment,
    pub state_dir: PathBuf,
}
pub(crate) type RuntimeReferenceSnapshot = std::collections::BTreeMap<String, RuntimeReferences>;

#[cfg(test)]
pub(crate) fn runtime_references_from_store(store: &CutexSessionStore) -> RuntimeReferenceSnapshot {
    store.sessions.iter().map(|(key, row)| (key.clone(), RuntimeReferences {
        archived: row.is_retired(),
        explicit_launch: row.explicit_launch.clone(),
        claude_session: row.claude_session.as_ref().map(|row| ClaudeReferences {
            deployment: row.deployment.clone(), state_dir: row.state_dir.clone(),
        }),
        dsh_session: row.dsh_session.clone(), cwd: row.cwd.clone(),
        profile_binding: row.profile_binding.clone(),
        name: row.formal_agent_name.clone().or_else(|| row.thread_name.clone()),
    })).collect()
}

/// One consistent read transaction, fetching bounded key pages and projecting
/// only fields consumed by runtime cleanup. Includes hidden/retired/orphan rows.
pub(crate) fn runtime_references_at(path: &Path) -> anyhow::Result<RuntimeReferenceSnapshot> {
    runtime_references(path, false)
}

pub(crate) fn runtime_references_locked_at(path: &Path) -> anyhow::Result<RuntimeReferenceSnapshot> {
    runtime_references(path, true)
}

fn runtime_references(path: &Path, locked: bool) -> anyhow::Result<RuntimeReferenceSnapshot> {
    let Some(db) = ensure_ready(path, false, locked)? else { return Ok(Default::default()); };
    with_connection(&db, |connection| {
        let tx = connection.transaction_with_behavior(TransactionBehavior::Deferred)?;
        let mut result = RuntimeReferenceSnapshot::new();
        let mut after: Option<String> = None;
        {
            let mut statement = tx.prepare_cached(
                "SELECT key, json_object(
                    'archived',json(CASE WHEN archive_state='retired' THEN 'true' ELSE 'false' END),
                    'explicit_launch',json_extract(record_json,'$.explicit_launch'),
                    'claude_session',CASE WHEN json_type(record_json,'$.claude_session')='object'
                        THEN json_object('deployment',json_extract(record_json,'$.claude_session.deployment'),
                            'state_dir',json_extract(record_json,'$.claude_session.state_dir')) ELSE NULL END,
                    'dsh_session',json_extract(record_json,'$.dsh_session'),
                    'cwd',json_extract(record_json,'$.cwd'),
                    'profile_binding',json_extract(record_json,'$.profile_binding'),
                    'name',coalesce(json_extract(record_json,'$.formal_agent_name'),json_extract(record_json,'$.thread_name')))
                 FROM sessions WHERE key >= coalesce(?1,'') AND (?1 IS NULL OR key != ?1)
                 ORDER BY key LIMIT 256"
            )?;
            loop {
                let mut rows = statement.query(params![after])?;
                let mut count = 0;
                while let Some(row) = rows.next()? {
                    let key: String = row.get(0)?;
                    let json: String = row.get(1)?;
                    let refs = serde_json::from_str(&json)
                        .with_context(|| format!("invalid runtime references for session {key}"))?;
                    after = Some(key.clone());
                    result.insert(key, refs);
                    count += 1;
                }
                if count < 256 { break; }
            }
        }
        tx.commit()?;
        Ok(result)
    })
}

#[path = "indexed_repository.rs"]
mod repository;
pub use repository::{SessionFilter, SessionRepository};

// Existing homes already have session_query_v1. Install these independently
// to preserve their change feed and to support older writers on rollback.
pub(super) fn install_stock_evidence_indexes(connection: &mut Connection) -> anyhow::Result<()> {
    let installed: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM meta WHERE key='stock_evidence_indexes_v1')",
        [],
        |row| row.get(0),
    )?;
    if installed {
        return Ok(());
    }
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute_batch("
        CREATE INDEX IF NOT EXISTS receipts_launch_subject_kind
            ON receipts(json_extract(json,'$.receipt.review.subject.cutex_session_id'),json_extract(json,'$.kind'))
            WHERE map='explicit_launch';
        CREATE INDEX IF NOT EXISTS sessions_display_name_hint
            ON sessions(json_extract(record_json,'$.display_name_hint'));
        CREATE INDEX IF NOT EXISTS sessions_thread_name
            ON sessions(json_extract(record_json,'$.thread_name'));
        INSERT OR IGNORE INTO meta VALUES('stock_evidence_indexes_v1','1');
    ")?;
    tx.commit()?;
    Ok(())
}

// Expression indexes are maintained by SQLite, including writes after a
// rollback to a build that knows only the original row schema.
pub(super) fn install_registration_indexes(connection: &mut Connection) -> anyhow::Result<()> {
    let installed: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM meta WHERE key='registration_indexes_v1')", [], |row| row.get(0),
    )?;
    if installed {
        return Ok(());
    }
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute_batch("
        CREATE INDEX IF NOT EXISTS sessions_registration_current ON sessions(json_extract(record_json,'$.current_runtime_agent_id'));
        CREATE INDEX IF NOT EXISTS sessions_registration_last ON sessions(json_extract(record_json,'$.last_runtime_agent_id'));
        CREATE INDEX IF NOT EXISTS sessions_registration_dsh ON sessions(json_extract(record_json,'$.dsh_session.thread_id'));
        CREATE INDEX IF NOT EXISTS sessions_registration_claude ON sessions(json_extract(record_json,'$.claude_session.thread_id'));
        CREATE INDEX IF NOT EXISTS sessions_registration_reviewed_unbound ON sessions(codex_session_id)
            WHERE codex_session_id IS NULL AND json_type(record_json,'$.explicit_launch')='object';
        CREATE INDEX IF NOT EXISTS receipts_registration_runtime ON receipts(json_extract(json,'$.receipt.runtime_agent_id'))
            WHERE map='explicit_launch' AND json_extract(json,'$.kind')='runtime';
        INSERT OR IGNORE INTO meta VALUES('registration_indexes_v1','1');
    ")?;
    tx.commit()?;
    Ok(())
}

pub(super) fn install(connection: &mut Connection) -> anyhow::Result<()> {
    let installed: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM meta WHERE key='session_query_v1')",
        [],
        |r| r.get(0),
    )?;
    if installed {
        return Ok(());
    }
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    // Another process may have finished while we waited for the writer slot.
    // Recheck after acquiring it so cold concurrent readers build once.
    let installed: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM meta WHERE key='session_query_v1')",
        [],
        |r| r.get(0),
    )?;
    if installed {
        tx.finish()?;
        return Ok(());
    }
    let retention = crate::store::manifest::spec(STORE).change_retention;
    let retained_rows = i64::try_from(retention.max_rows)?;
    let retained_bytes = i64::try_from(retention.max_bytes)?;
    tx.execute_batch("
        CREATE TABLE IF NOT EXISTS store_instance (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1), instance_id TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS session_query_head (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1), instance TEXT NOT NULL,
            seq INTEGER NOT NULL, low_water INTEGER NOT NULL, total_bytes INTEGER NOT NULL,
            low_revision INTEGER NOT NULL, session_low_water INTEGER NOT NULL,
            low_bytes INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS session_changes (
            seq INTEGER PRIMARY KEY, map TEXT NOT NULL, key TEXT NOT NULL,
            deleted INTEGER NOT NULL, rev INTEGER NOT NULL, end_bytes INTEGER NOT NULL,
            commit_revision INTEGER NOT NULL, session_id TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS session_catalog_index (
            key TEXT PRIMARY KEY, session_id TEXT NOT NULL, archive_state TEXT NOT NULL,
            host_id TEXT NOT NULL, eligible INTEGER NOT NULL,
            display_override TEXT, base_name TEXT NOT NULL, change_seq INTEGER NOT NULL);
        CREATE INDEX IF NOT EXISTS session_catalog_active ON session_catalog_index(session_id,key)
            WHERE archive_state='active' AND eligible=1;
        CREATE INDEX IF NOT EXISTS session_changes_map ON session_changes(map, seq);
        CREATE INDEX IF NOT EXISTS session_changes_bytes ON session_changes(end_bytes);
        CREATE INDEX IF NOT EXISTS session_changes_revision ON session_changes(map,commit_revision);
        CREATE INDEX IF NOT EXISTS session_changes_subject ON session_changes(map,session_id,seq);
        CREATE INDEX IF NOT EXISTS sessions_id ON sessions(cutex_session_id, key);
        CREATE INDEX IF NOT EXISTS sessions_lifecycle_page ON sessions(archive_state, cutex_session_id, key);
        CREATE INDEX IF NOT EXISTS sessions_lifecycle_key ON sessions(archive_state, key);
        CREATE INDEX IF NOT EXISTS sessions_active_key ON sessions(key) WHERE archive_state='active';
        CREATE INDEX IF NOT EXISTS sessions_active_id ON sessions(cutex_session_id,key) WHERE archive_state='active';
        CREATE INDEX IF NOT EXISTS receipts_map_rev ON receipts(map, rev);
        CREATE INDEX IF NOT EXISTS receipts_prepared_session
            ON receipts(json_extract(json,'$.receipt.review.subject.cutex_session_id'))
            WHERE map='explicit_launch' AND json_extract(json,'$.kind')='runtime'
                AND json_extract(json,'$.receipt.stage')='prepared';
    ")?;
    tx.execute(
        "INSERT OR IGNORE INTO store_instance VALUES(1,?1)",
        [uuid::Uuid::new_v4().to_string()],
    )?;
    tx.execute("INSERT OR IGNORE INTO session_query_head SELECT 1,instance_id,0,0,0,0,0,0 FROM store_instance WHERE singleton=1",[])?;
    for (table, map, key, rev) in [
        ("sessions", "''", "key", "rev"),
        ("receipts", "NEW.map", "key", "rev"),
    ] {
        for (operation, row, deleted) in [
            ("INSERT", "NEW", 0),
            ("UPDATE", "NEW", 0),
            ("DELETE", "OLD", 1),
        ] {
            let map = if table == "receipts" {
                format!("{row}.map")
            } else {
                map.to_owned()
            };
            let session_id = if table == "sessions" {
                format!("{row}.cutex_session_id")
            } else {
                "''".to_owned()
            };
            let index_sql = if table != "sessions" {
                String::new()
            } else if deleted == 1 {
                "DELETE FROM session_catalog_index WHERE key=OLD.key;".to_owned()
            } else {
                format!("INSERT INTO session_catalog_index {} ON CONFLICT(key) DO UPDATE SET
                    session_id=excluded.session_id,archive_state=excluded.archive_state,host_id=excluded.host_id,
                    eligible=excluded.eligible,display_override=excluded.display_override,base_name=excluded.base_name,change_seq=excluded.change_seq;",
                    catalog_projection("NEW",""))
            };
            let event_rev = if deleted == 1 {
                "CAST((SELECT value FROM meta WHERE key='store_revision') AS INTEGER)+1".to_owned()
            } else {
                format!("{row}.{rev}")
            };
            // Cumulative bytes make both retention cuts indexed. No COUNT or
            // full-log scan on a commit; only physically expired feed rows go.
            tx.execute_batch(&format!("
                CREATE TRIGGER IF NOT EXISTS s3_{table}_{operation} AFTER {operation} ON {table} BEGIN
                    {index_sql}
                    UPDATE session_query_head SET seq=seq+1,
                        total_bytes=total_bytes+length(CAST({row}.{key} AS BLOB))+length(CAST({map} AS BLOB))+length(CAST({session_id} AS BLOB))+64
                        WHERE singleton=1;
                    INSERT INTO session_changes
                        SELECT seq,{map},{row}.{key},{deleted},{event_rev},total_bytes,
                            CAST((SELECT value FROM meta WHERE key='store_revision') AS INTEGER)+1,{session_id}
                        FROM session_query_head WHERE singleton=1;
                    UPDATE session_query_head SET low_water=MAX(low_water,seq-{retained_rows},
                        COALESCE((SELECT seq FROM session_changes WHERE total_bytes-low_bytes>{retained_bytes} AND end_bytes>=total_bytes-{retained_bytes} ORDER BY end_bytes ASC LIMIT 1),0))
                        WHERE singleton=1;
                    UPDATE session_query_head SET low_revision=MAX(low_revision,
                        COALESCE((SELECT MAX(commit_revision) FROM session_changes WHERE seq<=low_water),0)),
                        session_low_water=MAX(session_low_water,
                        COALESCE((SELECT MAX(seq) FROM session_changes WHERE map='' AND seq<=low_water),0)),
                        low_bytes=COALESCE((SELECT end_bytes FROM session_changes WHERE seq=low_water),low_bytes)
                        WHERE singleton=1;
                    DELETE FROM session_changes WHERE seq<=(SELECT low_water FROM session_query_head WHERE singleton=1);
                END;
            "))?;
        }
    }
    // One bounded-memory SQL index build on the existing canonical rows;
    // no receipt rows or business bodies are copied into the read model.
    tx.execute_batch(&format!(
        "INSERT OR REPLACE INTO session_catalog_index {}",
        catalog_projection("s", "FROM sessions AS s")
    ))?;
    tx.execute(
        "INSERT OR IGNORE INTO meta VALUES('session_query_v1','1')",
        [],
    )?;
    tx.commit()?;
    Ok(())
}

fn catalog_projection(row: &str, from: &str) -> String {
    let sequence = if row == "NEW" {
        "(SELECT seq+1 FROM session_query_head WHERE singleton=1)"
    } else {
        "0"
    };
    format!("SELECT {row}.key,{row}.cutex_session_id,{row}.archive_state,
        coalesce(json_extract({row}.record_json,'$.host_id'),''),
        coalesce(coalesce(json_extract({row}.record_json,'$.agent_enabled'),0)=1 OR
            (coalesce(json_extract({row}.record_json,'$.registration_class'),'local_only')='local_only'
             AND {row}.formal_agent_name IS NULL AND
             (json_type({row}.record_json,'$.explicit_launch')='object' OR
              json_extract({row}.record_json,'$.runtime_backend') IN ('claude_subscription','dsh','kimi'))),0),
        json_extract({row}.record_json,'$.display_name_override'),
        coalesce({row}.formal_agent_name,json_extract({row}.record_json,'$.display_name_hint'),
            json_extract({row}.record_json,'$.thread_name'),{row}.codex_session_id,{row}.cutex_session_id),{sequence}
        {from}")
}

fn head(connection: &Connection) -> anyhow::Result<(String, StoreHead)> {
    note(
        STORE,
        OpCounts {
            sql_statements: 1,
            ..Default::default()
        },
    );
    Ok(connection.query_row(
        "SELECT instance,seq,session_low_water FROM session_query_head WHERE singleton=1",
        [],
        |r| {
            Ok((
                r.get(0)?,
                StoreHead {
                    epoch: Epoch(1),
                    seq: r.get::<_, i64>(1)? as u64,
                    low_water: r.get::<_, i64>(2)? as u64,
                    schema_version: 1,
                },
            ))
        },
    )?)
}

pub(crate) fn reference_cursor_at(path: &Path) -> anyhow::Result<Option<ChangeCursor>> {
    let Some(db) = ensure_ready(path, false, false)? else {
        return Ok(None);
    };
    with_connection(&db, |connection| {
        let (instance, head) = head(connection)?;
        let spec = crate::store::manifest::spec(STORE);
        Ok(Some(ChangeCursor::new(&instance, spec, head.epoch, &Scope::Host, head.seq)))
    })
}

/// Display suffixes need every distinct persisted ID, including retired
/// sessions. Read just the covering sessions_id index, in one WAL snapshot.
/// None means the caller's exact cursor is still current.
pub(crate) fn display_ids_at(
    path: &Path, cached: Option<&ChangeCursor>,
) -> anyhow::Result<Option<(ChangeCursor, Vec<String>)>> {
    let db = ensure_ready(path, false, false)?.context("no session database")?;
    with_connection(&db, |connection| {
        let tx = session_transaction(connection, TransactionBehavior::Deferred)?;
        let (instance, head) = head(&tx)?;
        let cursor = ChangeCursor::new(&instance, crate::store::manifest::spec(STORE),
            head.epoch, &Scope::Host, head.seq);
        if cached == Some(&cursor) { return Ok(None); }
        let mut ids = Vec::<String>::new();
        let mut page = tx.prepare_cached(
            "SELECT DISTINCT cutex_session_id FROM sessions WHERE cutex_session_id > ?1 ORDER BY cutex_session_id LIMIT 256"
        )?;
        loop {
            let mut rows = page.query([ids.last().map_or("", String::as_str)])?;
            let start = ids.len();
            while let Some(row) = rows.next()? { ids.push(row.get(0)?); }
            let count = ids.len() - start;
            note(STORE, OpCounts { sql_statements: 1, rows_visited: count as u64, ..Default::default() });
            if count < 256 { break; }
        }
        Ok(Some((cursor, ids)))
    })
}

pub fn has_prepared_launch_at(path: &Path, session: &str) -> anyhow::Result<bool> {
    let Some(db) = ensure_ready(path, false, false)? else {
        return Ok(false);
    };
    with_connection(&db, |connection| {
        let query = |connection: &Connection| connection.query_row("SELECT EXISTS(SELECT 1 FROM receipts INDEXED BY receipts_prepared_session WHERE map='explicit_launch'
            AND json_extract(json,'$.kind')='runtime' AND json_extract(json,'$.receipt.stage')='prepared'
            AND json_extract(json,'$.receipt.review.subject.cutex_session_id')=?1)",[session],|r|r.get(0));
        let exists: bool = retry_prepared_launch_read(connection, query)?;
        note(
            STORE,
            OpCounts {
                sql_statements: 1,
                rows_visited: u64::from(exists),
                ..Default::default()
            },
        );
        Ok(exists)
    })
}

fn retry_prepared_launch_read<T>(
    connection: &Connection,
    query: impl Fn(&Connection) -> rusqlite::Result<T>,
) -> anyhow::Result<T> {
    let first = session_sqlite(query(connection).map_err(Into::into), "read_prepared_launch", "autocommit");
    if !connection.is_autocommit()
        || !first.as_ref().is_err_and(|error| crate::store::sqlite_contention::is_busy(error))
    {
        return first;
    }
    // This one indexed read has no effect to replay. Retry once with no wait
    // because a caller can hold a session fence. Restore the pooled policy.
    connection.busy_timeout(std::time::Duration::ZERO)?;
    let retried = crate::store::sqlite_contention::context(
        query(connection).map_err(Into::into), "sessions", "retry_prepared_launch", "autocommit", 0,
    );
    connection.busy_timeout(BUSY_TIMEOUT)?;
    retried
}

/// Startup recovery reads only unfinished rows in the promotion receipt map;
/// it does not initialize the compatibility snapshot or decode session rows.
pub(crate) fn pending_quick_chat_promotions_at(
    path: &Path,
) -> anyhow::Result<Vec<crate::agent_management::QuickChatPromoteReceipt>> {
    let Some(db) = ensure_ready(path, false, false)? else {
        return Ok(Vec::new());
    };
    with_connection(&db, |connection| {
        let mut query = connection.prepare_cached(
            "SELECT json FROM receipts WHERE map=?1 AND json_extract(json,'$.result.complete')=0 ORDER BY key",
        )?;
        let rows = query.query_map([QuickChatPromotion::NAME], |row| row.get::<_, String>(0))?;
        rows.map(|row| Ok(serde_json::from_str(&row?)?)).collect()
    })
}

#[derive(Clone, Hash, PartialEq, Eq)]
struct CacheKey {
    path: PathBuf,
    instance: String,
    key: String,
}
struct CachedRow {
    rev: u64,
    bytes: usize,
    value: Arc<CutexSessionRecord>,
}
#[derive(Default)]
struct RowCache {
    rows: HashMap<CacheKey, CachedRow>,
    fifo: std::collections::VecDeque<CacheKey>,
    bytes: usize,
}
static ROW_CACHE: std::sync::LazyLock<Mutex<RowCache>> =
    std::sync::LazyLock::new(|| Mutex::new(RowCache::default()));

// Bound both caches together. Sequential readers can reuse hot point rows,
// but never admit their misses to the point cache.
static SCAN_CACHE: std::sync::LazyLock<Mutex<RowCache>> =
    std::sync::LazyLock::new(|| Mutex::new(RowCache::default()));

fn decode(
    path: &Path,
    instance: &str,
    key: String,
    rev: u64,
    json: String,
) -> anyhow::Result<Arc<CutexSessionRecord>> {
    decode_row(path, instance, key, rev, json, false)
}

fn decode_scan(
    path: &Path,
    instance: &str,
    key: String,
    rev: u64,
    json: String,
) -> anyhow::Result<Arc<CutexSessionRecord>> {
    decode_row(path, instance, key, rev, json, true)
}

fn decode_row(
    path: &Path,
    instance: &str,
    key: String,
    rev: u64,
    json: String,
    scan: bool,
) -> anyhow::Result<Arc<CutexSessionRecord>> {
    note(
        STORE,
        OpCounts {
            bytes_read: json.len() as u64,
            rows_visited: 1,
            ..Default::default()
        },
    );
    // Cache is bounded by encoded bytes and row count; old readers keep only
    // their row Arc. Holding one row never detaches a whole collection.
    let cache_key = CacheKey {
        path: path.into(),
        instance: instance.into(),
        key,
    };
    let lookup = |cache: &Mutex<RowCache>| {
        let cache = cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        cache.rows.get(&cache_key).filter(|row| row.rev == rev)
            .map(|row| Arc::clone(&row.value))
    };
    if let Some(value) = lookup(&ROW_CACHE) {
        return Ok(value);
    }
    let (target, max_rows, max_bytes) = if scan {
        (&SCAN_CACHE, CACHE_ROWS / 4, CACHE_BYTES / 4)
    } else {
        (&ROW_CACHE, CACHE_ROWS * 3 / 4, CACHE_BYTES * 3 / 4)
    };
    // Promote a point read of an already scanned row without parsing again.
    // Neither cache lock is held while parsing or recording metrics.
    let value = if let Some(value) = lookup(&SCAN_CACHE) {
        if scan { return Ok(value); }
        value
    } else {
        let value = Arc::new(serde_json::from_str(&json)?);
        parsed_row();
        note(
            STORE,
            OpCounts {
                bytes_decoded: json.len() as u64,
                rows_materialized: 1,
                ..Default::default()
            },
        );
        value
    };
    if json.len() <= max_bytes {
        let mut cache = target.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        // Concurrent fills converge on one Arc. A late WAL reader cannot
        // replace a newer revision in this instance.
        if let Some(row) = cache.rows.get(&cache_key) {
            if row.rev == rev {
                return Ok(Arc::clone(&row.value));
            }
            if row.rev > rev {
                return Ok(value);
            }
        }
        let old = cache.rows.insert(
            cache_key.clone(),
            CachedRow {
                rev,
                bytes: json.len(),
                value: Arc::clone(&value),
            },
        );
        if let Some(old) = old {
            cache.bytes -= old.bytes;
        } else {
            cache.fifo.push_back(cache_key);
        }
        cache.bytes += json.len();
        while cache.rows.len() > max_rows || cache.bytes > max_bytes {
            let oldest = cache.fifo.pop_front().expect("cached row has a FIFO key");
            if let Some(old) = cache.rows.remove(&oldest) {
                cache.bytes -= old.bytes;
            }
        }
    }
    Ok(value)
}

/// Check the same key and durable ID as get_at across every lifecycle. A
/// missing catalog returns None, distinct from a successful negative lookup.
pub(crate) fn session_exists_in_catalog_at(path: &Path, id: &str) -> anyhow::Result<Option<bool>> {
    let Some(db) = ensure_ready(path, false, false)? else { return Ok(None); };
    with_connection(&db, |connection| {
        let exists: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM sessions WHERE key=?1 OR cutex_session_id=?1)", [id], |r| r.get(0),
        )?;
        note(STORE, OpCounts { sql_statements: 1, rows_visited: u64::from(exists), ..Default::default() });
        Ok(Some(exists))
    })
}

/// The owner gate never imports a session store or takes its writer fence.
/// The caller holds the operation lane shared with migration writers.
/// Compare the database instance, session identity and migration job, so
/// title or model changes do not invalidate a committed admission view.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MigrationView {
    instance: Option<String>,
    session: Option<(String, Option<uuid::Uuid>)>,
    pub(crate) blocked: bool,
}

pub(crate) fn owner_migration_view(path: &Path, id: &str) -> anyhow::Result<Option<MigrationView>> {
    let _input = crate::management::v2::control_timing::http::input::Step::MigrationView.enter();
    crate::config::paths::ensure_not_real_state(path)?;
    if !database_path(path).try_exists()? {
        return Ok((!path.try_exists()?).then_some(MigrationView {
            instance: None, session: None, blocked: false,
        }));
    }
    // Even a readable database can be a partial legacy import. Never
    // initialize it or parse a large pre-upgrade file while admitting input.
    if !path.try_exists()? || fs::metadata(path)?.len() >= 64 * 1024
        || !matches!(read_legacy(path)?, LegacyFile::Sentinel) {
        return Ok(None);
    }
    let snapshot = crate::store::admission_read::Probe::Session.with_zero_wait_reader(
        &database_path(path),
        || Ok(SessionRevisionProbe::open(path)?.0),
        |db| {
            let mut probe = SessionRevisionProbe(db);
            let tx = probe.0.transaction_with_behavior(TransactionBehavior::Deferred)?;
            let version: i64 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
            let snapshot = if version == SCHEMA_VERSION {
                let (instance, _) = head(&tx)?;
                Some((instance, session_row_in(&tx, id)?))
            } else {
                None
            };
            drop(tx);
            Ok((probe.0, snapshot))
        },
    )?;
    let Some((instance, row)) = snapshot else { return Ok(None); };
    let mut view = MigrationView { instance: Some(instance), session: None, blocked: false };
    if let Some((key, rev, json)) = row {
        let record: CutexSessionRecord = serde_json::from_str(&json)?;
        anyhow::ensure!(key == id || record.cutex_session_id == id, "session identity changed during admission");
        as_rev(rev)?;
        view.blocked = crate::management::v2::workspace_migrations::blocks_runtime(&record);
        view.session = Some((record.cutex_session_id, record.workspace_migration_id));
    }
    Ok(Some(view))
}

fn session_row_in(tx: &Connection, id: &str) -> rusqlite::Result<Option<(String, i64, String)>> {
    tx.query_row(
        "SELECT key,rev,record_json FROM sessions WHERE key=?1 UNION ALL
         SELECT key,rev,record_json FROM sessions WHERE cutex_session_id=?1 AND key<>?1 LIMIT 1",
        [id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).optional()
}

pub fn get_at(path: &Path, id: &str) -> anyhow::Result<Option<Arc<CutexSessionRecord>>> {
    get_matching_at(path, id, false)
}

/// Match a direct store.sessions.get(key), without a full-store REFRESH or
/// the alternate session ID fallback used for normal record lookups.
pub(crate) fn get_by_key_at(path: &Path, key: &str) -> anyhow::Result<Option<Arc<CutexSessionRecord>>> {
    get_matching_at(path, key, true)
}

fn get_matching_at(path: &Path, id: &str, exact_key: bool) -> anyhow::Result<Option<Arc<CutexSessionRecord>>> {
    let Some(db) = ensure_ready(path, false, false)? else {
        return Ok(None);
    };
    session_sqlite(super::with_snapshot_connection(&db, |connection| {
        let tx = session_transaction(connection, TransactionBehavior::Deferred)?;
        let (instance, _) = head(&tx)?;
        let row = session_row_in(&tx, id)?
            .filter(|(key, _, _)| !exact_key || key == id);
        note(
            STORE,
            OpCounts {
                sql_statements: 1,
                ..Default::default()
            },
        );
        row.map(|(key, rev, json)| decode(&db, &instance, key, as_rev(rev)?, json))
            .transpose()
    }), "read_session_row", "deferred")
}

/// Pin the checked session and subsequent receipt reads to one WAL snapshot.
fn with_checked_stock_target<T>(
    path: &Path,
    record: &CutexSessionRecord,
    read: impl FnOnce(&Transaction<'_>, CutexSessionStore) -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    let Some(db) = ensure_ready(path, false, false)? else {
        anyhow::bail!("stock evidence store disappeared");
    };
    session_sqlite(with_connection(&db, |connection| {
        let tx = session_transaction(connection, TransactionBehavior::Deferred)?;
        let (instance, _) = head(&tx)?;
        let mut evidence = CutexSessionStore::default();
        read_evidence_sessions(
            &tx, &db, &instance, &mut evidence,
            "SELECT key,rev,record_json FROM sessions WHERE key=?1 UNION ALL
             SELECT key,rev,record_json FROM sessions INDEXED BY sessions_codex WHERE
                 codex_session_id=?2 AND key<>?1",
            rusqlite::params![record.cutex_session_id, record.codex_session_id],
        )?;
        if evidence.sessions.get(record.cutex_session_id.as_str()) != Some(record) {
            return Err(crate::asks::pause_admission::Deferred.into());
        }
        read(&tx, evidence)
    }), "read_stock_launch_evidence", "deferred")
}

/// Read the target, Native identity matches and relevant launch receipts
/// together so validation after a probe cannot mix evidence from different revisions.
pub(crate) fn stock_evidence_at(
    path: &Path,
    record: &CutexSessionRecord,
    actions: &[&str],
    subject_kind: Option<&str>,
) -> anyhow::Result<CutexSessionStore> {
    with_checked_stock_target(path, record, |tx, mut evidence| {
        for action in actions {
            if let Some(receipt) = evidence_receipt::<ExplicitLaunch>(tx, action)? {
                evidence.explicit_launch_receipts.insert((*action).to_owned(), receipt);
            } else if let Some(tombstone) = evidence_receipt::<LaunchTombstone>(tx, action)? {
                evidence.explicit_launch_tombstones.insert((*action).to_owned(), tombstone);
            }
        }
        if let Some(kind) = subject_kind {
            let mut stmt = tx.prepare_cached(
                "SELECT key,json FROM receipts INDEXED BY receipts_launch_subject_kind WHERE
                 map='explicit_launch'
                 AND json_extract(json,'$.receipt.review.subject.cutex_session_id')=?1
                 AND json_extract(json,'$.kind')=?2",
            )?;
            let mut rows = stmt.query(rusqlite::params![record.cutex_session_id, kind])?;
            while let Some(row) = rows.next()? {
                let json: String = row.get(1)?;
                evidence.explicit_launch_receipts.insert(
                    row.get::<_, String>(0)?, serde_json::from_str(&json)?,
                );
            }
        }
        Ok(evidence)
    })
}

#[cfg(test)]
thread_local! {
    static CATALOG_RECEIPT_DECODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Display only. Skip known stale or failed receipts before copying JSON
/// into Rust. Unknown shapes and generations outside SQLite's signed range
/// still go through the typed decoder. Never choose between two matches.
pub(crate) fn catalog_runtime_receipt_at(
    path: &Path,
    record: &CutexSessionRecord,
    generation: u64,
    thread: &str,
) -> anyhow::Result<Option<crate::agent_management::StockRuntimeReceipt>> {
    use crate::agent_management::{ExplicitLaunchActionReceipt, StockRuntimeStage};
    let Some(binding) = record.app_server_runtime.as_ref() else { return Ok(None) };
    with_checked_stock_target(path, record, |tx, _| {
        let mut stmt = tx.prepare_cached(
            "SELECT json FROM receipts INDEXED BY receipts_launch_subject_kind
             WHERE map='explicit_launch'
               AND json_extract(json,'$.receipt.review.subject.cutex_session_id')=?1
               AND json_extract(json,'$.kind')='runtime'
               AND CASE WHEN ?2 IS NOT NULL
                     AND json_type(json,'$.receipt.expected_generation')='integer'
                     AND typeof(json_extract(json,'$.receipt.expected_generation'))='integer'
                     AND json_extract(json,'$.receipt.expected_generation') >= 0
                     AND json_extract(json,'$.receipt.stage') IN ('prepared','claimed','spawned','ready','abandoned')
                     AND json_type(json,'$.receipt.error') IN ('null','text')
                   THEN json_extract(json,'$.receipt.expected_generation')=?2
                     AND json_extract(json,'$.receipt.stage') IN ('spawned','ready')
                     AND json_extract(json,'$.receipt.error') IS NULL
                   ELSE 1 END",
        )?;
        let mut rows = stmt.query(rusqlite::params![record.cutex_session_id, i64::try_from(generation).ok()])?;
        let mut found = None;
        while let Some(row) = rows.next()? {
            let json: String = row.get(0)?;
            #[cfg(test)]
            CATALOG_RECEIPT_DECODES.with(|n| n.set(n.get() + 1));
            let ExplicitLaunchActionReceipt::Runtime(receipt) = serde_json::from_str(&json)? else { continue };
            let Some(launched) = receipt.binding.as_ref() else { continue };
            if matches!(receipt.stage, StockRuntimeStage::Spawned | StockRuntimeStage::Ready)
                && receipt.expected_generation == generation
                && receipt.error.is_none()
                && receipt.review.contract.native_id == thread
                && launched.pid == binding.pid && launched.started_at == binding.started_at
                && launched.runtime_dir == binding.runtime_dir
            {
                if found.is_some() { return Ok(None); }
                found = Some(receipt);
            }
        }
        Ok(found)
    })
}

/// The exact Native ID can also be a legacy user-ID alias. Read the same
/// candidates as the saved-adoption resolver, including retired rows.
pub(crate) fn adoption_evidence_at(
    path: &Path,
    native: &str,
    action: &str,
) -> anyhow::Result<Option<CutexSessionStore>> {
    let Some(db) = ensure_ready(path, false, false)? else {
        return Ok(Some(CutexSessionStore::default()));
    };
    with_connection(&db, |connection| {
        let tx = connection.transaction_with_behavior(TransactionBehavior::Deferred)?;
        let replay: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM receipts WHERE map='human_adoption' AND key=?1)",
            [action],
            |row| row.get(0),
        )?;
        if replay {
            return Ok(None);
        }
        let (instance, _) = head(&tx)?;
        let mut evidence = CutexSessionStore::default();
        read_evidence_sessions(
            &tx, &db, &instance, &mut evidence,
            "SELECT key,rev,record_json FROM sessions WHERE key=?1
             UNION SELECT key,rev,record_json FROM sessions INDEXED BY sessions_codex WHERE codex_session_id=?1
             UNION SELECT key,rev,record_json FROM sessions INDEXED BY sessions_display_name_hint WHERE
                 json_extract(record_json,'$.display_name_hint')=?1
             UNION SELECT key,rev,record_json FROM sessions INDEXED BY sessions_thread_name WHERE
                 json_extract(record_json,'$.thread_name')=?1",
            [native],
        )?;
        Ok(Some(evidence))
    })
}

fn read_evidence_sessions(
    tx: &Transaction<'_>,
    db: &Path,
    instance: &str,
    evidence: &mut CutexSessionStore,
    sql: &str,
    params: impl rusqlite::Params,
) -> anyhow::Result<()> {
    let mut stmt = tx.prepare_cached(sql)?;
    let mut rows = stmt.query(params)?;
    while let Some(row) = rows.next()? {
        let key: String = row.get(0)?;
        let record = decode(db, instance, key.clone(), as_rev(row.get(1)?)?, row.get(2)?)?;
        evidence.sessions.insert_shared(key, record);
    }
    Ok(())
}

/// The registration predicates run off-lane on one coherent, indexed read.
/// Only candidates and their exact receipt subjects can affect the result.
pub fn registration_evidence_at(
    path: &Path,
    agent: &crate::agent_bus::model::AgentBusAgent,
) -> anyhow::Result<CutexSessionStore> {
    let Some(db) = ensure_ready(path, false, false)? else {
        return Ok(CutexSessionStore::default());
    };
    with_connection(&db, |connection| {
        let tx = connection.transaction_with_behavior(TransactionBehavior::Deferred)?;
        registration_evidence_in(&tx, &db, agent)
    })
}

fn registration_evidence_in(
    tx: &Transaction<'_>,
    db: &Path,
    agent: &crate::agent_bus::model::AgentBusAgent,
) -> anyhow::Result<CutexSessionStore> {
    let (instance, _) = head(tx)?;
    let native = agent.session_id.as_deref();
    let normalized = native.and_then(|value| crate::session::identity::normalize_codex_session_id(value).ok());
    let default_key = normalized.as_deref().map(crate::session::identity::default_cutex_session_id_for_codex_session);
    let mut evidence = CutexSessionStore::default();
    // Also resolve the canonical key of each candidate: a legacy stored map
    // key can differ from the durable ID that registration uses for its lane.
    read_evidence_sessions(
        tx, db, &instance, &mut evidence,
        "WITH candidates(key) AS (
             SELECT key FROM sessions WHERE key=?4
             UNION SELECT key FROM sessions INDEXED BY sessions_codex WHERE codex_session_id IN (?2,?3)
             UNION SELECT key FROM sessions INDEXED BY sessions_registration_current WHERE json_extract(record_json,'$.current_runtime_agent_id')=?1
             UNION SELECT key FROM sessions INDEXED BY sessions_registration_last WHERE json_extract(record_json,'$.last_runtime_agent_id')=?1
             UNION SELECT key FROM sessions INDEXED BY sessions_registration_dsh WHERE json_extract(record_json,'$.dsh_session.thread_id')=?2
             UNION SELECT key FROM sessions INDEXED BY sessions_registration_claude WHERE json_extract(record_json,'$.claude_session.thread_id')=?2
             UNION SELECT key
                 FROM sessions INDEXED BY sessions_registration_reviewed_unbound
                 WHERE ?2 IS NULL AND codex_session_id IS NULL AND json_type(record_json,'$.explicit_launch')='object'
             UNION SELECT sessions.key
                 FROM receipts INDEXED BY receipts_registration_runtime
                 JOIN sessions INDEXED BY sessions_id ON cutex_session_id=json_extract(receipts.json,'$.receipt.review.subject.cutex_session_id')
                 WHERE map='explicit_launch' AND json_extract(receipts.json,'$.kind')='runtime'
                   AND json_extract(receipts.json,'$.receipt.runtime_agent_id')=?1
         ), keys AS (
             SELECT key FROM candidates WHERE key IS NOT NULL
             UNION SELECT sessions.cutex_session_id
                 FROM candidates CROSS JOIN sessions ON sessions.key=candidates.key
                 WHERE sessions.cutex_session_id<>candidates.key
         )
         SELECT key,rev,record_json FROM sessions WHERE key IN (SELECT key FROM keys)",
        params![agent.id, native, normalized, default_key],
    )?;
    let mut receipt_query = tx.prepare_cached(
        "SELECT key,json
         FROM receipts INDEXED BY receipts_registration_runtime
         WHERE map='explicit_launch' AND json_extract(json,'$.kind')='runtime'
           AND json_extract(json,'$.receipt.runtime_agent_id')=?1",
    )?;
    let mut receipts = receipt_query.query([&agent.id])?;
    while let Some(row) = receipts.next()? {
        let json: String = row.get(1)?;
        evidence.explicit_launch_receipts.insert(row.get::<_, String>(0)?, serde_json::from_str(&json)?);
        note(STORE, OpCounts { rows_visited: 1, bytes_read: json.len() as u64, ..Default::default() });
    }
    note(STORE, OpCounts { sql_statements: 2, ..Default::default() });
    Ok(evidence)
}

/// Repeat the indexed selection under the writer fence so a newly matching
/// row or receipt invalidates the result. Commit only the prepared rows.
/// A roster-only callback runs under the file fence after SQLite is released.
pub fn commit_registration_evidence_at<T>(
    path: &Path,
    agent: &crate::agent_bus::model::AgentBusAgent,
    expected: &CutexSessionStore,
    changes: Vec<(String, CutexSessionRecord)>,
    on_current: impl FnOnce() -> anyhow::Result<T>,
) -> anyhow::Result<Option<T>> {
    let db = ensure_ready(path, true, false)?.context("session database missing")?;
    let parent = path.parent().context("session store has no parent")?;
    // Check out the connection and install its additive indexes before locking.
    with_connection(&db, |connection| {
        let lock = super::super::open_store_lock(&parent.join(super::super::CUTEX_SESSIONS_LOCK_FILE))?;
        let _lock = FileGuard::acquire(lock, Lock::SessionStore)?;
        let behavior = if changes.is_empty() { TransactionBehavior::Deferred } else { TransactionBehavior::Immediate };
        let tx = connection.transaction_with_behavior(behavior)?;
        let current = registration_evidence_in(&tx, &db, agent)?;
        if current.sessions != expected.sessions || current.explicit_launch_receipts != expected.explicit_launch_receipts {
            return Ok(None);
        }
        if changes.is_empty() {
            tx.finish()?;
            return on_current().map(Some);
        }
        let next = read_revision(&tx)?.checked_add(1).context("session revision overflow")?;
        let mut touched = TouchedRows::default();
        for (key, row) in changes {
            touched.sessions.insert(key.clone());
            touched.values.sessions.insert(key, row);
        }
        let mut written = Changes::default();
        write_touched_sessions(&tx, path.parent(), &current, &touched, i64::try_from(next)?, &mut written)?;
        tx.execute("UPDATE meta SET value=?1 WHERE key='store_revision'", [next.to_string()])?;
        tx.commit()?;
        WRITTEN_ROW_BYTES.fetch_add(written.bytes, std::sync::atomic::Ordering::Relaxed);
        on_current().map(Some)
    })
}

fn evidence_receipt<M: ReceiptMap>(
    tx: &Transaction<'_>,
    action: &str,
) -> anyhow::Result<Option<M::Value>> {
    let json: Option<String> = tx.query_row(
        "SELECT json FROM receipts WHERE map=?1 AND key=?2",
        rusqlite::params![M::NAME, action],
        |row| row.get(0),
    ).optional()?;
    Ok(json.as_deref().map(serde_json::from_str).transpose()?)
}

/// A public host-catalog ID, never a map-key alias or substring search.
pub fn host_row_at(path: &Path, host: &str, id: &str) -> anyhow::Result<Option<Arc<CutexSessionRecord>>> {
    let Some(db) = ensure_ready(path, false, false)? else { return Ok(None); };
    with_connection(&db, |connection| {
        let tx=connection.transaction_with_behavior(TransactionBehavior::Deferred)?;
        let (instance,_)=head(&tx)?;
        let row:Option<(String,i64,String)>=tx.query_row(
            "SELECT key,rev,record_json FROM sessions INDEXED BY sessions_active_id WHERE cutex_session_id=?1 AND archive_state='active' ORDER BY key LIMIT 1",
            [id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        note(STORE,OpCounts {sql_statements:1,..Default::default()});
        let record=row.map(|(key,rev,json)|decode(&db,&instance,key,as_rev(rev)?,json)).transpose()?;
        Ok(record.filter(|r|r.cutex_session_id==id && r.is_active() && !r.is_retired()
            && (r.agent_enabled || r.is_owned_session())
            && crate::runtime::lifecycle::cutex_session_host_is_local(&r.host_id,host)))
    })
}

pub(crate) fn owned_by_native_at(
    path: &Path,
    native: &str,
) -> anyhow::Result<Option<Arc<CutexSessionRecord>>> {
    let Some(db) = ensure_ready(path, false, false)? else {
        return Ok(None);
    };
    with_connection(&db, |connection| {
        let tx = connection.transaction_with_behavior(TransactionBehavior::Deferred)?;
        let (instance, _) = head(&tx)?;
        let mut stmt=tx.prepare_cached("SELECT key,rev,record_json FROM sessions INDEXED BY sessions_codex WHERE codex_session_id=?1")?;
        let mut rows = stmt.query([native])?;
        note(
            STORE,
            OpCounts {
                sql_statements: 1,
                ..Default::default()
            },
        );
        while let Some(row) = rows.next()? {
            let record = decode(
                &db,
                &instance,
                row.get(0)?,
                as_rev(row.get(1)?)?,
                row.get(2)?,
            )?;
            if record.is_owned_session() {
                return Ok(Some(record));
            }
        }
        Ok(None)
    })
}

// Match app_server_thread_id's precedence (Claude, DSH, Codex).
// The disjoint branches can each seek to the supplied ID.
const PROTOCOL_THREAD_SQL: &str =
    "SELECT key,rev,record_json FROM sessions INDEXED BY sessions_registration_claude WHERE json_extract(record_json,'$.claude_session.thread_id')=?1
     UNION ALL
     SELECT key,rev,record_json FROM sessions INDEXED BY sessions_registration_dsh WHERE json_extract(record_json,'$.dsh_session.thread_id')=?1
       AND json_type(record_json,'$.claude_session') IS NOT 'object'
     UNION ALL
     SELECT key,rev,record_json FROM sessions INDEXED BY sessions_codex WHERE codex_session_id=?1
       AND json_type(record_json,'$.claude_session') IS NOT 'object'
       AND json_type(record_json,'$.dsh_session') IS NOT 'object'
     LIMIT 2";

/// Resolve one exact MCP protocol thread. Every row participates in the
/// ambiguity check, including retired and unregistered session records.
pub(crate) fn unique_protocol_thread_at(
    path: &Path,
    thread: &str,
) -> anyhow::Result<Option<Arc<CutexSessionRecord>>> {
    let Some(db) = ensure_ready(path, false, false)? else { return Ok(None); };
    with_connection(&db, |connection| {
        let tx = connection.transaction_with_behavior(TransactionBehavior::Deferred)?;
        let (instance, _) = head(&tx)?;
        let mut query = tx.prepare_cached(PROTOCOL_THREAD_SQL)?;
        let mut rows = query.query([thread])?;
        note(STORE, OpCounts { sql_statements: 1, ..Default::default() });
        let Some(row) = rows.next()? else { return Ok(None); };
        let (key, rev, json): (String, i64, String) = (row.get(0)?, row.get(1)?, row.get(2)?);
        if rows.next()?.is_some() { return Ok(None); }
        let record = decode(&db, &instance, key.clone(), as_rev(rev)?, json)?;
        Ok((record.cutex_session_id == key && record.app_server_thread_id() == Some(thread)).then_some(record))
    })
}

/// Point writer with the established file-lock -> SQLite-CAS order. The
/// caller's preparation closure runs after the read transaction is released.
/// No process-wide session or receipt snapshot is loaded or published.
pub(crate) fn mutate_at<T>(
    path: &Path,
    key: &str,
    edit: impl FnOnce(&mut Option<CutexSessionRecord>) -> anyhow::Result<T>,
) -> anyhow::Result<(T, u64)> {
    let db = ensure_ready(path, true, false)?.context("session database missing")?;
    let parent = path.parent().context("session store has no parent")?;
    let lock = super::super::open_store_lock(&parent.join(super::super::CUTEX_SESSIONS_LOCK_FILE))?;
    let _lock = FileGuard::acquire(lock, Lock::SessionStore)?;
    let (expected, original) = session_sqlite(with_connection(&db, |connection| {
        let tx = session_transaction(connection, TransactionBehavior::Deferred)?;
        let revision = read_revision(&tx)?;
        let (instance, _) = head(&tx)?;
        let row: Option<(i64, String)> = tx
            .query_row(
                "SELECT rev,record_json FROM sessions WHERE key=?1",
                [key],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let row = row
            .map(|(rev, json)| {
                decode(&db, &instance, key.into(), as_rev(rev)?, json).map(|r| (*r).clone())
            })
            .transpose()?;
        note(
            STORE,
            OpCounts {
                sql_statements: 1,
                ..Default::default()
            },
        );
        Ok((revision, row))
    }), "read_point_mutation", "deferred")?;
    let mut replacement = original.clone();
    let result = edit(&mut replacement)?;
    let revision = session_sqlite(with_connection(&db, |connection| {
        let tx = session_transaction(connection, TransactionBehavior::Immediate)?;
        let current = read_revision(&tx)?;
        if current != expected {
            return Err(CutexSessionStoreRevisionConflict {
                expected,
                actual: current,
            }
            .into());
        }
        if replacement == original {
            tx.finish()?;
            return Ok(current);
        }
        let next = current
            .checked_add(1)
            .context("session revision overflow")?;
        let rev = i64::try_from(next)?;
        let mut base = CutexSessionStore::default();
        if let Some(record) = original {
            base.sessions.insert(key.into(), record);
        }
        let mut touched = TouchedRows::default();
        touched.sessions.insert(key.into());
        if let Some(record) = replacement {
            touched.values.sessions.insert(key.into(), record);
        }
        let mut changes = Changes::default();
        write_touched_sessions(&tx, path.parent(), &base, &touched, rev, &mut changes)?;
        tx.execute(
            "UPDATE meta SET value=?1 WHERE key='store_revision'",
            [next.to_string()],
        )?;
        note(
            STORE,
            OpCounts {
                sql_statements: 1,
                ..Default::default()
            },
        );
        tx.commit()?;
        WRITTEN_ROW_BYTES.fetch_add(changes.bytes, std::sync::atomic::Ordering::Relaxed);
        Ok(next)
    }), "write_point_mutation", "immediate")?;
    Ok((result, revision))
}

/// r290 P10 (A1): one owner retirement receipt, without loading sessions or
/// unrelated receipt maps. The primary key is (map, key).
pub(crate) fn archive_receipt_at(path: &Path, key: &str) -> anyhow::Result<Option<crate::agent_management::AgentArchiveReceipt>> {
    let Some(db) = ensure_ready(path, false, false)? else { return Ok(None) };
    with_connection(&db, |connection| {
        let json: Option<String> = connection.query_row(
            "SELECT json FROM receipts WHERE map='agent_archive' AND key=?1",
            [key], |row| row.get(0),
        ).optional()?;
        note(STORE, OpCounts {
            sql_statements: 1,
            rows_visited: u64::from(json.is_some()),
            rows_materialized: u64::from(json.is_some()),
            bytes_read: json.as_ref().map_or(0, |s| s.len() as u64),
            bytes_decoded: json.as_ref().map_or(0, |s| s.len() as u64),
            ..Default::default()
        });
        json.map(|value| serde_json::from_str(&value).context("decode retirement receipt")).transpose()
    })
}

/// Read the session and its latest Native stop in the same SQLite snapshot.
pub(crate) fn stock_temp_stop_at(
    path: &Path,
    key: &str,
) -> anyhow::Result<Option<(CutexSessionRecord, Option<crate::session::model::NativeStopReceipt>)>> {
    let Some(db) = ensure_ready(path, false, false)? else { return Ok(None) };
    with_connection(&db, |connection| {
        let row: Option<(String, Option<String>)> = connection.query_row(
            "SELECT s.record_json, r.json FROM sessions s LEFT JOIN receipts r ON r.map='native_stop' AND r.key=s.key WHERE s.key=?1",
            [key], |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional()?;
        note(STORE, OpCounts {
            sql_statements: 1,
            rows_visited: u64::from(row.is_some()),
            rows_materialized: u64::from(row.is_some()),
            ..Default::default()
        });
        row.map(|(session, stop)| {
            Ok((
                serde_json::from_str(&session)?,
                stop.as_deref().map(serde_json::from_str).transpose()?,
            ))
        }).transpose()
    })
}

/// Read exactly the two keys checked before stopping a failed launch.
/// A single statement observes one committed snapshot even if another
/// process updates the session and the launch receipt together.
pub(crate) fn wedged_launch_at(
    path: &Path,
    session: &str,
    action: &str,
) -> anyhow::Result<Option<(CutexSessionRecord, crate::agent_management::ExplicitLaunchActionReceipt)>> {
    let Some(db) = ensure_ready(path, false, false)? else { return Ok(None) };
    session_sqlite(with_connection(&db, |connection| {
        let row: Option<(String, String)> = connection.query_row(
            "SELECT s.record_json, r.json FROM sessions s JOIN receipts r ON r.map=?2 AND r.key=?3 WHERE s.key=?1",
            rusqlite::params![session, ExplicitLaunch::NAME, action],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional()?;
        let count = 2 * u64::from(row.is_some());
        note(STORE, OpCounts {
            sql_statements: 1, rows_visited: count, rows_materialized: count,
            ..Default::default()
        });
        row.map(|(record, receipt)| {
            Ok((serde_json::from_str(&record)?, serde_json::from_str(&receipt)?))
        }).transpose()
    }), "read_wedged_launch", "deferred")
}

pub(crate) fn put_receipt_at<M: ReceiptMap>(
    path: &Path,
    key: &str,
    value: Option<M::Value>,
) -> anyhow::Result<u64> {
    let json = value.as_ref().map(serde_json::to_string).transpose()?;
    let encoded_bytes = json.as_ref().map_or(0, |json| json.len() as u64);
    note(
        STORE,
        OpCounts {
            bytes_encoded: encoded_bytes,
            ..Default::default()
        },
    );
    let db = ensure_ready(path, true, false)?.context("session database missing")?;
    let parent = path.parent().context("session store has no parent")?;
    let lock = super::super::open_store_lock(&parent.join(super::super::CUTEX_SESSIONS_LOCK_FILE))?;
    let _lock = FileGuard::acquire(lock, Lock::SessionStore)?;
    let (expected, old) = session_sqlite(with_connection(&db, |connection| {
        let tx = session_transaction(connection, TransactionBehavior::Deferred)?;
        let revision = read_revision(&tx)?;
        let old: Option<String> = tx
            .query_row(
                "SELECT json FROM receipts WHERE map=?1 AND key=?2",
                params![M::NAME, key],
                |r| r.get(0),
            )
            .optional()?;
        note(
            STORE,
            OpCounts {
                sql_statements: 1,
                ..Default::default()
            },
        );
        Ok((revision, old))
    }), "read_receipt", "deferred")?;
    let old = old
        .map(|json| {
            note(
                STORE,
                OpCounts {
                    bytes_read: json.len() as u64,
                    bytes_decoded: json.len() as u64,
                    rows_visited: 1,
                    rows_materialized: 1,
                    ..Default::default()
                },
            );
            serde_json::from_str::<M::Value>(&json)
        })
        .transpose()?;
    session_sqlite(with_connection(&db, |connection| {
        let tx = session_transaction(connection, TransactionBehavior::Immediate)?;
        let current = read_revision(&tx)?;
        if expected != current {
            return Err(CutexSessionStoreRevisionConflict {
                expected,
                actual: current,
            }
            .into());
        }
        if old == value {
            tx.finish()?;
            return Ok(current);
        }
        let next = current
            .checked_add(1)
            .context("session revision overflow")?;
        if let Some(json) = json {
            tx.execute("INSERT INTO receipts(map,key,rev,json) VALUES(?1,?2,?3,?4) ON CONFLICT(map,key) DO UPDATE SET rev=excluded.rev,json=excluded.json",params![M::NAME,key,i64::try_from(next)?,json])?;
            note(
                STORE,
                OpCounts {
                    sql_statements: 1,
                    ..Default::default()
                },
            );
        } else {
            tx.execute(
                "DELETE FROM receipts WHERE map=?1 AND key=?2",
                params![M::NAME, key],
            )?;
        }
        tx.execute(
            "UPDATE meta SET value=?1 WHERE key='store_revision'",
            [next.to_string()],
        )?;
        tx.commit()?;
        note(
            STORE,
            OpCounts {
                bytes_written: encoded_bytes,
                sql_statements: 1,
                ..Default::default()
            },
        );
        WRITTEN_ROW_BYTES.fetch_add(encoded_bytes, std::sync::atomic::Ordering::Relaxed);
        Ok(next)
    }), "write_receipt", "immediate")
}

/// Host catalog candidates: SQL excludes retired, foreign and unmanaged rows
/// before materializing. Substring matching preserves Rust's Unicode behavior.
pub fn host_page_at(
    path: &Path,
    host: &str,
    after: Option<&str>,
    needle: &str,
    limit: usize,
) -> anyhow::Result<(Vec<Arc<CutexSessionRecord>>, Option<String>)> {
    let Some(db) = ensure_ready(path, false, false)? else {
        return Ok((Vec::new(), None));
    };
    with_connection(&db, |connection| {
        let tx = connection.transaction_with_behavior(TransactionBehavior::Deferred)?;
        let (instance, _) = head(&tx)?;
        let mut stmt=tx.prepare_cached("SELECT key,session_id,host_id,display_override,base_name FROM session_catalog_index INDEXED BY session_catalog_active WHERE archive_state='active'
            AND eligible=1 AND session_id>?1 ORDER BY session_id,key")?;
        let mut query = stmt.query([after.unwrap_or("")])?;
        let needle = needle.to_lowercase();
        let mut records = Vec::new();
        let mut bytes = 0;
        let mut next = None;
        while let Some(row) = query.next()? {
            let key: String = row.get(0)?;
            let id: String = row.get(1)?;
            let row_host: String = row.get(2)?;
            let override_name: Option<String> = row.get(3)?;
            let base_name: String = row.get(4)?;
            let name = override_name
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&base_name);
            note(
                STORE,
                OpCounts {
                    bytes_read: (key.len() + id.len() + row_host.len() + name.len()) as u64,
                    rows_visited: 1,
                    rows_materialized: 1,
                    ..Default::default()
                },
            );
            if !crate::runtime::lifecycle::cutex_session_host_is_local(&row_host, host)
                || (!id.to_lowercase().contains(&needle) && !name.to_lowercase().contains(&needle))
            {
                continue;
            }
            if records.len() >= limit.clamp(1, 200) {
                next = records
                    .last()
                    .map(|r: &Arc<CutexSessionRecord>| r.cutex_session_id.clone());
                break;
            }
            let (rev, json): (i64, String) = tx.query_row(
                "SELECT rev,record_json FROM sessions WHERE key=?1",
                [&key],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            note(
                STORE,
                OpCounts {
                    sql_statements: 1,
                    ..Default::default()
                },
            );
            let row_bytes = json.len();
            if !records.is_empty() && bytes + row_bytes > 256 * 1024 {
                note(
                    STORE,
                    OpCounts {
                        bytes_read: row_bytes as u64,
                        rows_visited: 1,
                        ..Default::default()
                    },
                );
                next = records
                    .last()
                    .map(|r: &Arc<CutexSessionRecord>| r.cutex_session_id.clone());
                break;
            }
            bytes += row_bytes;
            records.push(decode_scan(&db, &instance, key, as_rev(rev)?, json)?);
        }
        note(
            STORE,
            OpCounts {
                sql_statements: 1,
                ..Default::default()
            },
        );
        Ok((records, next))
    })
}

/// Page budget applies before decoding. The first oversize row is explicit;
/// callers must use a separately bounded body route rather than truncate it.
pub struct SessionPage {
    pub rows: Vec<Arc<CutexSessionRecord>>,
    pub revisions: Vec<u64>,
    pub next: Option<String>,
    pub change_cursor: ChangeCursor,
    pub oversize_first: bool,
}

/// Owner candidate and naming tools need a stable walk across both lifecycle
/// buckets. Page by the raw key under one read snapshot and skip receipt data.
pub(crate) fn select_session_rows_at(
    path: &Path,
    mut include: impl FnMut(&CutexSessionRecord) -> bool,
) -> anyhow::Result<Vec<(String, Arc<CutexSessionRecord>)>> {
    let Some(db) = ensure_ready(path, false, false)? else { return Ok(Vec::new()) };
    with_connection(&db, |connection| {
        let tx = connection.transaction_with_behavior(TransactionBehavior::Deferred)?;
        let (instance, _) = head(&tx)?;
        let mut selected = Vec::new();
        let mut after = None;
        loop {
            let mut stmt = if after.is_some() {
                tx.prepare_cached("SELECT key,rev,record_json FROM sessions WHERE key>?1 ORDER BY key LIMIT 128")?
            } else {
                tx.prepare_cached("SELECT key,rev,record_json FROM sessions ORDER BY key LIMIT 128")?
            };
            let mut rows = match &after {
                Some(last) => stmt.query([last])?,
                None => stmt.query([])?,
            };
            let mut count = 0;
            while let Some(row) = rows.next()? {
                let key: String = row.get(0)?;
                let revision = as_rev(row.get(1)?)?;
                let json: String = row.get(2)?;
                note(STORE, OpCounts { rows_visited: 1, bytes_read: json.len() as u64, ..Default::default() });
                let record = decode_scan(&db, &instance, key.clone(), revision, json)?;
                if include(&record) { selected.push((key.clone(), record)); }
                after = Some(key);
                count += 1;
            }
            if count < 128 { break; }
        }
        tx.commit()?;
        Ok(selected)
    })
}

pub fn page_at(
    path: &Path,
    retired: bool,
    after: Option<&str>,
    budget: PageBudget,
) -> anyhow::Result<Option<SessionPage>> {
    anyhow::ensure!(
        budget.max_rows > 0
            && budget.max_rows <= 1000
            && budget.max_bytes > 0
            && budget.max_bytes <= 1024 * 1024,
        "invalid session page budget"
    );
    let Some(db) = ensure_ready(path, false, false)? else {
        return Ok(None);
    };
    with_connection(&db, |connection| {
        let tx = connection.transaction_with_behavior(TransactionBehavior::Deferred)?;
        let (instance, head) = head(&tx)?;
        let spec = crate::store::manifest::spec(STORE);
        let cursor = after
            .map(|text| crate::store::ListCursor::decode(spec, text))
            .transpose()?;
        if let Some(cursor) = &cursor {
            cursor.check(&instance, spec, &head, &Scope::Host, retired as u64)?;
        }
        let (state, index) = if retired {
            ("retired", "sessions_lifecycle_key")
        } else {
            ("active", "sessions_active_key")
        };
        let mut stmt = tx.prepare_cached(&format!(
            "SELECT key,rev,record_json,cutex_session_id FROM sessions INDEXED BY {index} WHERE archive_state='{state}'
             AND key>?1 ORDER BY key LIMIT ?2"
        ))?;
        let mut query = stmt.query(params![
            cursor.as_ref().map(|c| c.after_key()).unwrap_or(""),
            (budget.max_rows + 1) as i64
        ])?;
        let mut rows = Vec::new();
        let mut revisions = Vec::new();
        let mut bytes = 0;
        let mut next = None;
        let mut last = String::new();
        let mut oversize_first = false;
        while let Some(row) = query.next()? {
            let json: String = row.get(2)?;
            if rows.len() >= budget.max_rows
                || (!rows.is_empty() && bytes + json.len() > budget.max_bytes)
            {
                note(
                    STORE,
                    OpCounts {
                        bytes_read: json.len() as u64,
                        rows_visited: 1,
                        ..Default::default()
                    },
                );
                next = Some(last);
                break;
            }
            oversize_first |= rows.is_empty() && json.len() > budget.max_bytes;
            bytes += json.len();
            last = row.get(0)?;
            let rev = as_rev(row.get(1)?)?;
            revisions.push(rev);
            rows.push(decode_scan(&db, &instance, row.get(0)?, rev, json)?);
        }
        note(
            STORE,
            OpCounts {
                sql_statements: 1,
                ..Default::default()
            },
        );
        let next = next.map(|key| {
            crate::store::ListCursor::new(&instance, spec, &head, &Scope::Host, retired as u64, key)
                .encode()
        });
        Ok(Some(SessionPage {
            rows,
            revisions,
            next,
            oversize_first,
            change_cursor: ChangeCursor::new(&instance, spec, head.epoch, &Scope::Host, head.seq),
        }))
    })
}

#[derive(Clone, Debug, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionChange {
    pub seq: u64,
    pub key: String,
    pub deleted: bool,
    pub revision: u64,
}
pub enum SessionChanges {
    Page {
        changes: Vec<SessionChange>,
        cursor: ChangeCursor,
        watermark: u64,
        more: bool,
        oversize_first: bool,
    },
    Resync {
        reason: crate::store::ResyncReason,
        watermark: u64,
    },
}

pub fn changes_at(
    path: &Path,
    cursor: &ChangeCursor,
    budget: PageBudget,
) -> anyhow::Result<Option<SessionChanges>> {
    anyhow::ensure!(
        budget.max_rows > 0
            && budget.max_rows <= 1000
            && budget.max_bytes > 0
            && budget.max_bytes <= 1024 * 1024,
        "invalid session delta budget"
    );
    let Some(db) = ensure_ready(path, false, false)? else {
        return Ok(None);
    };
    with_connection(&db, |connection| {
        let tx = connection.transaction_with_behavior(TransactionBehavior::Deferred)?;
        let (instance, head) = head(&tx)?;
        let spec = crate::store::manifest::spec(STORE);
        if let Some(reason) = cursor.resync_reason(&instance, spec, &head, &Scope::Host) {
            return Ok(Some(SessionChanges::Resync {
                reason,
                watermark: head.seq,
            }));
        }
        let mut stmt=tx.prepare_cached("SELECT seq,session_id,deleted,rev FROM session_changes WHERE map='' AND seq>?1 ORDER BY seq LIMIT ?2")?;
        let mut query = stmt.query(params![
            cursor.after_seq() as i64,
            (budget.max_rows + 1) as i64
        ])?;
        let mut changes = Vec::new();
        let mut bytes = 2;
        let mut visited = 0;
        let mut read_bytes = 0;
        let mut more = false;
        let mut oversize_first = false;
        let mut after = head.seq;
        while let Some(row) = query.next()? {
            let key: String = row.get(1)?;
            visited += 1;
            read_bytes += key.len() + 24;
            let change = SessionChange {
                seq: as_rev(row.get(0)?)?,
                key,
                deleted: row.get(2)?,
                revision: as_rev(row.get(3)?)?,
            };
            let encoded = serde_json::to_vec(&change)?;
            note(
                STORE,
                OpCounts {
                    bytes_encoded: encoded.len() as u64,
                    ..Default::default()
                },
            );
            let row_bytes = encoded.len() + usize::from(!changes.is_empty());
            if changes.len() >= budget.max_rows
                || (!changes.is_empty() && bytes + row_bytes > budget.max_bytes)
            {
                more = true;
                break;
            }
            oversize_first |= changes.is_empty() && bytes + row_bytes > budget.max_bytes;
            bytes += row_bytes;
            after = change.seq;
            changes.push(change);
        }
        if !more {
            after = head.seq;
        }
        note(
            STORE,
            OpCounts {
                sql_statements: 1,
                bytes_read: read_bytes as u64,
                rows_visited: visited,
                rows_materialized: changes.len() as u64,
                ..Default::default()
            },
        );
        Ok(Some(SessionChanges::Page {
            changes,
            cursor: ChangeCursor::new(&instance, spec, head.epoch, &Scope::Host, after),
            watermark: head.seq,
            more,
            oversize_first,
        }))
    })
}

#[cfg(test)]
#[path = "indexed_tests.rs"]
mod tests;

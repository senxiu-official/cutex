//! A covering metadata index for unpaged inventories and archive search.
//! No brief, revision text, result or artifact bytes enter these views.
use super::{model::*, store::AskStore};
use crate::management::v2::hot_store;
use rusqlite::Connection;
use std::collections::BTreeMap;

const PROJECT: &str = "json_extract(CAST(value_json AS TEXT),'$.projectId')";
const REVISION: &str = "CAST(value_json AS TEXT)->'$.revision'";
const META: &str = "json_extract(CAST(value_json AS TEXT),'$.askId','$.title','$.requester','$.targetCutexSessionId','$.closed','$.closedAt')";
pub(super) const PEER: &str = "(json_extract(CAST(value_json AS TEXT),'$.remote') IS NOT NULL OR json_extract(CAST(value_json AS TEXT),'$.peerInbound') IS NOT NULL)";
const SYNC: &str = "(coalesce(json_array_length(CAST(value_json AS TEXT),'$.remote.sync.pendingOps'),0)>0 OR coalesce(json_array_length(CAST(value_json AS TEXT),'$.peerInbound.peerDeliveries'),0)>0)";
const HOT: &str = "hot_store_rows";
const COLD: &str = "asks_archive_rows";
fn parts(cold: bool) -> (&'static str, &'static str, &'static str) {
    if cold {
        (COLD, "collection='asks'", "archived_at")
    } else {
        (HOT, "store='asks' AND collection='asks'", "NULL")
    }
}
/// SQLite may emit a NotFound probe into the WITHOUT ROWID source for
/// every expression-index entry, even when EXPLAIN says COVERING. Keep a
/// real, rebuildable projection with no brief, result or revision text.
/// Its triggers run inside the source transaction (including older writers).
pub(super) fn summary_table(cold: bool) -> &'static str {
    if cold {
        "asks_summary_cold_v1"
    } else {
        "asks_summary_hot_v1"
    }
}
pub(super) fn ready(db: &Connection, cold: bool) -> rusqlite::Result<bool> {
    let name = summary_table(cold);
    db.query_row("SELECT count(*)=8 FROM sqlite_schema WHERE name IN (?1,?1||'_insert',?1||'_delete',?1||'_update',?1||'_page',?1||'_meta',?1||'_dates',?1||'_peer')",[name],|r|r.get(0))
}

// The canonical insert trigger is the last object published. During a fill
// an equivalent trigger with a different name keeps even older writers in
// sync, while all readers (including the original eight-object check) fall
// back to source rows. No progress or partially populated rows are public.
const BATCH: usize = 256;

pub(super) fn prepare(db: &Connection, cold: bool) -> anyhow::Result<()> {
    if cold {
        db.execute_batch("CREATE INDEX IF NOT EXISTS asks_archive_ids_v1 ON asks_archive_rows(collection,row_key);")?;
        super::overview::prepare_jobs(db, true)?;
    }
    if ready(db, cold)? {
        return Ok(());
    }
    let build = Backfill::new(cold);
    while !build.step(db)? {
        // Sleep outside the transaction. Give a busy source writer a chance
        // to acquire SQLite's writer slot before starting the next batch.
        crate::platform::lock_accounting::checked_operation!(
            RetrySleep,
            std::thread::sleep(std::time::Duration::from_millis(1))
        );
    }
    Ok(())
}

struct Backfill {
    cold: bool,
    summary: &'static str,
    install: String,
    insert_trigger: String,
    fields: String,
}

impl Backfill {
    fn new(cold: bool) -> Self {
        use super::collection_window::{bucket, EXEC, HEADER, SEQ};
        let (table, _, archived) = parts(cold);
        let summary = summary_table(cold);
        let bucket = bucket();
        let fields=format!("row_key,{bucket},{SEQ},{EXEC},{HEADER},{PROJECT},{REVISION},{META},{PEER},{SYNC},length(value_json),{archived},
        CASE WHEN {PEER_ROW} THEN {ACTIVITY} END,
        CASE WHEN json_extract(CAST(value_json AS TEXT),'$.closed') IS NOT NULL
               AND json_extract(CAST(value_json AS TEXT),'$.closedAt') GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9][Tt]*'
             THEN json_extract(CAST(value_json AS TEXT),'$.closedAt') END");
        let when = |side: &str| {
            if cold {
                format!("{side}.collection='asks'")
            } else {
                format!("{side}.store='asks' AND {side}.collection='asks'")
            }
        };
        let old_ask = when("OLD");
        let new_ask = when("NEW");
        // Parse a newly written source once. JSONB stays inside this statement:
        // unsigned IDs still use -> and byte counts still use the source BLOB.
        let columns = fields
            .replace("CAST(value_json AS TEXT)", "doc")
            .replace("length(value_json)", "source_bytes");
        let stamp = if cold { "NEW.archived_at" } else { "NULL" };
        let write = format!("INSERT INTO {summary}
        WITH input AS MATERIALIZED (SELECT NEW.row_key AS row_key, jsonb(CAST(NEW.value_json AS TEXT)) AS doc,
            length(NEW.value_json) AS source_bytes, {stamp} AS archived_at WHERE {new_ask})
        SELECT {columns} FROM input LIMIT 1;");
        let insert = |suffix: &str| {
            format!(
                "CREATE TRIGGER {summary}_{suffix} AFTER INSERT ON {table} WHEN {new_ask} BEGIN
            DELETE FROM {summary} WHERE row_key=NEW.row_key;
            {write}
        END;"
            )
        };
        let install = format!("
        DROP TRIGGER IF EXISTS {summary}_insert;
        DROP TRIGGER IF EXISTS {summary}_loading;
        DROP TRIGGER IF EXISTS {summary}_delete;
        DROP TRIGGER IF EXISTS {summary}_update;
        DROP TABLE IF EXISTS {summary}_cursor;
        DROP TABLE IF EXISTS {summary};
        CREATE TABLE {summary}_cursor(singleton INTEGER PRIMARY KEY CHECK(singleton=1), last_key TEXT);
        INSERT INTO {summary}_cursor VALUES(1,NULL);
        CREATE TABLE {summary}(
            row_key TEXT PRIMARY KEY, bucket INTEGER, seq TEXT, execution TEXT, header TEXT,
            project TEXT, revision TEXT, meta TEXT, peer INTEGER, syncing INTEGER, bytes INTEGER,
            archived TEXT, activity TEXT, closed_at TEXT
        ) WITHOUT ROWID;
        CREATE INDEX {summary}_page ON {summary}(bucket,seq DESC,row_key,execution,header,peer);
        CREATE INDEX {summary}_meta ON {summary}(project,row_key,revision,meta,peer,syncing,bytes,archived);
        CREATE INDEX {summary}_dates ON {summary}(julianday(closed_at),project,closed_at) WHERE closed_at IS NOT NULL AND project IS NOT NULL;
        CREATE INDEX {summary}_peer ON {summary}(activity) WHERE activity IS NOT NULL;
        {}
        CREATE TRIGGER {summary}_delete AFTER DELETE ON {table} WHEN {old_ask} BEGIN
            DELETE FROM {summary} WHERE row_key=OLD.row_key;
        END;
        CREATE TRIGGER {summary}_update AFTER UPDATE ON {table} WHEN ({old_ask}) OR ({new_ask}) BEGIN
            DELETE FROM {summary} WHERE row_key=OLD.row_key AND {old_ask};
            {write}
        END;",insert("loading"));
        Self {
            cold,
            summary,
            install,
            insert_trigger: insert("insert"),
            fields,
        }
    }

    fn step(&self, db: &Connection) -> anyhow::Result<bool> {
        let tx =
            rusqlite::Transaction::new_unchecked(db, rusqlite::TransactionBehavior::Immediate)?;
        #[cfg(test)]
        let started = std::time::Instant::now();
        if ready(&tx, self.cold)? {
            return Ok(true);
        }
        let summary = self.summary;
        let installed:bool=tx.query_row("SELECT count(*)=9 FROM sqlite_schema WHERE name IN (?1,?1||'_loading',?1||'_delete',?1||'_update',?1||'_page',?1||'_meta',?1||'_dates',?1||'_peer',?1||'_cursor')",[summary],|r|r.get(0))?;
        let (done, rows) = if !installed {
            tx.execute_batch(&self.install)?;
            (false, 0)
        } else {
            self.fill(&tx)?
        };
        tx.commit()?;
        #[cfg(test)]
        cost_tests::observe(self.cold, rows, started.elapsed());
        #[cfg(not(test))]
        let _ = rows;
        Ok(done)
    }

    fn fill(&self, tx: &Connection) -> anyhow::Result<(bool, usize)> {
        let summary = self.summary;
        let (table, predicate, _) = parts(self.cold);
        let cursor: Option<String> = tx.query_row(
            &format!("SELECT last_key FROM {summary}_cursor WHERE singleton=1"),
            [],
            |r| r.get(0),
        )?;
        let cmp = if cursor.is_none() { ">=" } else { ">" };
        let start = cursor.as_deref().unwrap_or("");
        // Bound by source keys, not inserted rows. The trigger can have already
        // inserted every member of the next batch, including the final key.
        let range = format!("{predicate} AND row_key{cmp}?1");
        let bounds = format!(
            "SELECT count(*),max(row_key) FROM (SELECT row_key FROM {table} WHERE {range} ORDER BY row_key LIMIT {BATCH})"
        );
        let (n, end) = tx.query_row(&bounds, [start], |r| {
            Ok((r.get::<_, u32>(0)? as usize, r.get::<_, Option<String>>(1)?))
        })?;
        if let Some(last) = end {
            tx.execute(
                &format!(
                    "INSERT INTO {summary} SELECT {} FROM {table} WHERE {range} AND row_key<=?2
            ON CONFLICT(row_key) DO NOTHING",
                    self.fields
                ),
                [start, last.as_str()],
            )?;
            if n == BATCH {
                tx.execute(
                    &format!("UPDATE {summary}_cursor SET last_key=?1 WHERE singleton=1"),
                    [last],
                )?;
                return Ok((false, n));
            }
        }
        tx.execute_batch(&format!(
            "DROP TRIGGER {summary}_loading; DROP TABLE {summary}_cursor; {}",
            self.insert_trigger
        ))?;
        Ok((true, n))
    }
}

#[cfg(test)]
#[path = "summary_cost_tests.rs"]
pub(super) mod cost_tests;

// A closed delegation can still have a live outbox. Keep only the fields
// needed to compute peer activity, and use the hot tier exactly as before.
// Requester is a tagged enum (peer_id), Remote a camelCase struct (peerId).
const PEER_ROW:&str="(json_extract(CAST(value_json AS TEXT),'$.remote.peerId') IS NOT NULL OR json_extract(CAST(value_json AS TEXT),'$.requester.kind')='peer')";
const ACTIVITY: &str = "json_array(
    json_extract(CAST(value_json AS TEXT),'$.remote.peerId'),
    CASE WHEN json_extract(CAST(value_json AS TEXT),'$.requester.kind')='peer'
        THEN json_extract(CAST(value_json AS TEXT),'$.requester.peer_id') END,
    json_extract(CAST(value_json AS TEXT),'$.closed') IS NULL,
    json_extract(CAST(value_json AS TEXT),'$.createdAt'),
    coalesce(json_array_length(CAST(value_json AS TEXT),'$.remote.sync.pendingOps'),0),
    coalesce(json_array_length(CAST(value_json AS TEXT),'$.peerInbound.peerDeliveries'),0),
    json_extract(CAST(value_json AS TEXT),'$.peerInbound.queuedAt'),
    coalesce(json_array_length(CAST(value_json AS TEXT),'$.peerInbound.deadLetters'),0))";

#[derive(Default)]
pub(crate) struct PeerActivity {
    pub pending: usize,
    pub oldest: Option<chrono::DateTime<chrono::Utc>>,
    pub dead: usize,
    pub outbound: usize,
    pub inbound: usize,
}
impl PeerActivity {
    fn queued(&mut self, count: usize, at: &str) {
        self.pending += count;
        if count != 0 {
            if let Some(at) = crate::asks::parse_time(at) {
                self.oldest = Some(self.oldest.map_or(at, |old| old.min(at)));
            }
        }
    }
}

#[derive(serde::Deserialize)]
struct PeerRow(
    Option<String>,
    Option<String>,
    usize,
    String,
    usize,
    usize,
    Option<String>,
    usize,
);
impl PeerRow {
    fn add(self, totals: &mut BTreeMap<String, PeerActivity>) {
        let Self(outbound, inbound, open, created, ops, deliveries, queued, dead) = self;
        if let Some(id) = outbound {
            let stats = totals.entry(id).or_default();
            stats.outbound += open;
            stats.queued(ops, &created);
        }
        if let Some(id) = inbound {
            let stats = totals.entry(id).or_default();
            stats.inbound += open;
            stats.queued(deliveries, queued.as_deref().unwrap_or(&created));
            stats.dead += dead;
        }
    }
}

impl AskStore {
    pub(crate) fn peer_activity(&self) -> anyhow::Result<BTreeMap<String, PeerActivity>> {
        self.read_list(super::overview::ListRead::LockedExact, |db|{
            let sql=if ready(db,false)? {
                "SELECT activity FROM asks_summary_hot_v1 INDEXED BY asks_summary_hot_v1_peer WHERE activity IS NOT NULL".to_string()
            } else {
                format!("SELECT {ACTIVITY} FROM hot_store_rows WHERE store='asks' AND collection='asks' AND {PEER_ROW}")
            };
            let mut query=db.prepare(&sql)?;
            let mut rows=query.query([])?;
            let mut totals=BTreeMap::new();
            while let Some(row)=rows.next()? {
                serde_json::from_str::<PeerRow>(row.get_ref(0)?.as_str()?)?.add(&mut totals);
            }
            Ok(totals)
        },|state|{
            let mut totals = BTreeMap::new();
            for ask in state.asks.values(){
                let inbound=match &ask.requester { Requester::Peer{peer_id,..}=>Some(peer_id.clone()),_=>None };
                if ask.remote.is_none() && inbound.is_none() { continue; }
                let p=ask.peer_inbound.as_ref();
                PeerRow(ask.remote.as_ref().map(|r|r.peer_id.clone()),inbound,usize::from(ask.is_open()),ask.created_at.clone(),
                    ask.remote.as_ref().map_or(0,|r|r.sync.pending_ops.len()),
                    p.map_or(0,|p|p.peer_deliveries.len()),p.and_then(|p|p.queued_at.clone()),
                    p.map_or(0,|p|p.dead_letters.len())).add(&mut totals);
            }
            Ok(totals)
        })
    }
}

pub(crate) struct Header {
    pub ask_id: String,
    pub revision: u64,
    pub project_id: Option<String>,
    pub title: String,
    pub requester: Requester,
    pub target_cutex_session_id: String,
    pub closed: Option<CloseOutcome>,
    pub closed_at: Option<String>,
    pub peer: bool,
    pub syncing: bool,
    pub bytes: u64,
    pub archived_at: Option<String>,
}
impl Header {
    pub fn is_open(&self) -> bool {
        self.closed.is_none()
    }
}

impl AskStore {
    pub(crate) fn overview_headers(
        &self,
        project: Option<&str>,
        archive_only: bool,
    ) -> anyhow::Result<Vec<Header>> {
        let snapshot = hot_store::verified_snapshot(&self.database_path(), "asks", |db, _| {
            let mut found = BTreeMap::new();
            let has_archive = super::archive::persisted_cutoff_in(db)?.is_some();
            for cold in [false, true] {
                if (archive_only && !cold) || (cold && !has_archive) {
                    continue;
                }
                let (table, predicate, archived) = parts(cold);
                let cond = if project.is_some() {
                    format!(" AND {PROJECT}=?1")
                } else {
                    String::new()
                };
                let index = format!("asks_meta_{table}_v1");
                let hint = if db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND name=?)",
                    [&index],
                    |r| r.get::<_, bool>(0),
                )? {
                    format!("INDEXED BY {index}")
                } else {
                    String::new()
                };
                let sql = if ready(db, cold)? {
                    let summary = summary_table(cold);
                    let filter = if project.is_some() { "project=?1" } else { "1" };
                    format!("SELECT row_key,project,revision,meta,peer,syncing,bytes,archived FROM {summary} INDEXED BY {summary}_meta WHERE {filter}")
                } else {
                    format!("SELECT row_key,{PROJECT},{REVISION},{META},{PEER},{SYNC},length(value_json),{archived}
                    FROM {table} {hint} WHERE {predicate}{cond}")
                };
                let mut q = db.prepare(&sql)?;
                let mut rows = q.query(rusqlite::params_from_iter(project))?;
                while let Some(row) = rows.next()? {
                    let (ask_id, title, requester, target_cutex_session_id, closed, closed_at): (
                        String,
                        String,
                        Requester,
                        String,
                        Option<CloseOutcome>,
                        Option<String>,
                    ) = serde_json::from_str(row.get_ref(3)?.as_str()?)?;
                    anyhow::ensure!(ask_id == row.get_ref(0)?.as_str()?, "ask key mismatch");
                    let header = Header {
                        ask_id: ask_id.clone(),
                        project_id: row.get(1)?,
                        revision: row.get_ref(2)?.as_str()?.parse()?,
                        title,
                        requester,
                        target_cutex_session_id,
                        closed,
                        closed_at,
                        peer: row.get(4)?,
                        syncing: row.get(5)?,
                        bytes: row.get::<_, i64>(6)?.try_into()?,
                        archived_at: row.get(7)?,
                    };
                    anyhow::ensure!(
                        found.insert(ask_id, header).is_none(),
                        "ambiguous hot/cold ask"
                    );
                }
            }
            Ok(found.into_values().collect())
        })?;
        if let Some(rows) = snapshot {
            return Ok(rows);
        }
        if archive_only {
            return Ok(Vec::new());
        }
        self.legacy_overview()?
            .asks
            .values()
            .filter(|a| project.is_none_or(|p| a.project_id.as_deref() == Some(p)))
            .map(|a| {
                Ok(Header {
                    ask_id: a.ask_id.clone(),
                    title: a.title.clone(),
                    revision: a.revision,
                    project_id: a.project_id.clone(),
                    requester: a.requester.clone(),
                    target_cutex_session_id: a.target_cutex_session_id.clone(),
                    closed: a.closed.clone(),
                    closed_at: a.closed_at.clone(),
                    peer: a.remote.is_some() || a.peer_inbound.is_some(),
                    syncing: a
                        .remote
                        .as_ref()
                        .is_some_and(|r| !r.sync.pending_ops.is_empty())
                        || a.peer_inbound
                            .as_ref()
                            .is_some_and(|p| !p.peer_deliveries.is_empty()),
                    bytes: serde_json::to_vec(a)?.len() as u64,
                    archived_at: None,
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn summary_chunk_restarts_after_failure_and_preserves_interleaved_writes() {
        use crate::asks::store::tests::temp_store;
        let (store, root) = temp_store("summary-resume");
        crate::asks::overview_cost::seed_sources(&store, false);
        let path = store.database_path();
        let build = Backfill::new(true);
        let db = crate::asks::archive::open(&path).unwrap();
        assert!(!build.step(&db).unwrap()); // installation commits before copying
        assert!(!ready(&db, true).unwrap());
        assert!(!build.step(&db).unwrap());
        let key = |n: usize| format!("ask-{n:032x}");
        let cursor = |db: &Connection| {
            db.query_row(
                "SELECT last_key FROM asks_summary_cold_v1_cursor WHERE singleton=1",
                [],
                |r| r.get::<_, String>(0),
            )
            .unwrap()
        };
        assert_eq!(cursor(&db), key(BATCH - 1));
        // Abort after inserting the second batch, before its cursor advances.
        db.execute_batch("CREATE TEMP TRIGGER fail_batch BEFORE UPDATE ON asks_summary_cold_v1_cursor BEGIN SELECT RAISE(ABORT,'fixture interruption'); END;").unwrap();
        assert!(format!("{:#}", build.step(&db).unwrap_err()).contains("fixture interruption"));
        assert_eq!(cursor(&db), key(BATCH - 1));
        let count = |db: &Connection| {
            db.query_row("SELECT count(*) FROM asks_summary_cold_v1", [], |r| {
                r.get::<_, u32>(0).map(|n| n as usize)
            })
            .unwrap()
        };
        assert_eq!(count(&db), BATCH);
        assert!(!ready(&db, true).unwrap());
        assert_eq!(store.overview_headers(None, true).unwrap().len(), 1024);
        // A distinct zero-timeout connection can take the writer slot between
        // batches. Exercise writes behind and ahead of the durable cursor.
        let writer = crate::asks::archive::open(&path).unwrap();
        writer.busy_timeout(std::time::Duration::ZERO).unwrap();
        let sample: Vec<u8> = writer
            .query_row(
                "SELECT value_json FROM asks_archive_rows WHERE collection='asks' AND row_key=?1",
                [key(0)],
                |r| r.get(0),
            )
            .unwrap();
        let put = |n: usize| {
            let mut source: serde_json::Value = serde_json::from_slice(&sample).unwrap();
            source["askId"] = serde_json::json!(key(n));
            source["title"] = serde_json::json!("changed");
            source["revision"] = serde_json::json!(u64::MAX);
            let value = serde_json::to_vec(&source).unwrap();
            let digest = crate::asks::sha256_hex(&value);
            writer.execute("INSERT INTO asks_archive_rows(collection,row_key,value_json,sha256,archived_at,ask_group) VALUES('asks',?1,?2,?3,'stamp',?1) ON CONFLICT(collection,row_key) DO UPDATE SET value_json=excluded.value_json,sha256=excluded.sha256",rusqlite::params![key(n),value,digest]).unwrap();
        };
        for n in [3, BATCH + 3] {
            writer
                .execute(
                    "DELETE FROM asks_archive_rows WHERE collection='asks' AND row_key=?1",
                    [key(n)],
                )
                .unwrap();
            put(n);
            put(n + 1);
            writer
                .execute(
                    "DELETE FROM asks_archive_rows WHERE collection='asks' AND row_key=?1",
                    [key(n + 2)],
                )
                .unwrap();
        }
        put(5000);
        let before = store.overview_headers(None, true).unwrap();
        assert_eq!(before.len(), 1023);
        assert_eq!(before.iter().filter(|h| h.title == "changed").count(), 5);
        drop(db);
        let restarted = crate::asks::archive::open(&path).unwrap();
        assert!(!Backfill::new(true).step(&restarted).unwrap());
        assert_eq!(cursor(&restarted), key(BATCH * 2)); // one deletion before the new upper bound
        prepare(&restarted, true).unwrap();
        assert!(ready(&restarted, true).unwrap());
        assert_eq!(count(&restarted), before.len());
        let after = store.overview_headers(None, true).unwrap();
        assert_eq!(
            after
                .iter()
                .map(|h| (&h.ask_id, &h.title, h.revision))
                .collect::<Vec<_>>(),
            before
                .iter()
                .map(|h| (&h.ask_id, &h.title, h.revision))
                .collect::<Vec<_>>()
        );
        // Verify every derived field against a fresh source projection.
        let source = format!(
            "SELECT {} FROM asks_archive_rows WHERE collection='asks'",
            build.fields
        );
        let actual = "SELECT * FROM asks_summary_cold_v1";
        for (a, b) in [(actual, source.as_str()), (source.as_str(), actual)] {
            let mismatch: bool = restarted
                .query_row(&format!("SELECT EXISTS({a} EXCEPT {b})"), [], |r| r.get(0))
                .unwrap();
            assert!(!mismatch);
        }
        drop(restarted);
        drop(writer);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn summary_tracks_older_writer_sql_rebuild_and_rollback() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE hot_store_rows(store TEXT,collection TEXT,row_key TEXT,value_json BLOB,
                PRIMARY KEY(store,collection,row_key)) WITHOUT ROWID;
            CREATE TABLE asks_archive_rows(collection TEXT,row_key TEXT,value_json BLOB,sha256 TEXT,archived_at TEXT,
                PRIMARY KEY(collection,row_key)) WITHOUT ROWID;").unwrap();
        let source = |project: &str| {
            serde_json::to_vec(&serde_json::json!({
                "askId":"id","projectId":project,"seq":u64::MAX,"execution":"running",
                "body":{"text":"secret-brief"},"revisions":[{"text":"secret-revision"}]
            }))
            .unwrap()
        };
        let insert="INSERT INTO hot_store_rows VALUES('asks','asks','id',?1) ON CONFLICT(store,collection,row_key) DO UPDATE SET value_json=excluded.value_json";
        db.execute(insert, [source("before")]).unwrap();
        for cold in [false, true] {
            prepare(&db, cold).unwrap();
        }
        let query = |cold| {
            db.query_row(
                &format!(
                    "SELECT project,seq,header,meta FROM {} WHERE row_key='id'",
                    summary_table(cold)
                ),
                [],
                |r| {
                    assert_eq!(r.get::<_, String>(1)?, u64::MAX.to_string());
                    for i in [2, 3] {
                        assert!(!r.get::<_, String>(i)?.contains("secret-"));
                    }
                    r.get::<_, String>(0)
                },
            )
        };
        assert_eq!(query(false).unwrap(), "before");
        db.execute_batch("BEGIN").unwrap();
        db.execute(insert, [source("rollback")]).unwrap();
        assert_eq!(query(false).unwrap(), "rollback");
        db.execute_batch("ROLLBACK").unwrap();
        assert_eq!(query(false).unwrap(), "before");
        db.execute(insert, [source("after")]).unwrap();
        db.execute_batch("INSERT INTO asks_archive_rows SELECT collection,row_key,value_json,'digest','stamp' FROM hot_store_rows WHERE row_key='id';
            DELETE FROM hot_store_rows WHERE row_key='id'").unwrap();
        assert!(matches!(
            query(false),
            Err(rusqlite::Error::QueryReturnedNoRows)
        ));
        assert_eq!(query(true).unwrap(), "after");
        db.execute_batch("DROP TRIGGER asks_summary_cold_v1_update")
            .unwrap();
        assert!(!ready(&db, true).unwrap());
        db.execute(
            "UPDATE asks_archive_rows SET value_json=?1 WHERE row_key='id'",
            [source("rebuilt")],
        )
        .unwrap();
        prepare(&db, true).unwrap();
        assert_eq!(query(true).unwrap(), "rebuilt");
        db.execute_batch("DELETE FROM asks_archive_rows WHERE row_key='id'")
            .unwrap();
        assert!(matches!(
            query(true),
            Err(rusqlite::Error::QueryReturnedNoRows)
        ));
    }
}

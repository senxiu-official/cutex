//! Row-oriented SQLite backing for the large management stores.
//!
//! Business modules retain their own cross-process lock.  This layer adds an
//! SQLite generation CAS and an immediate transaction, so independent store
//! locks may safely share one WAL database.

#[path = "bus_history_index.rs"]
pub(super) mod history_index;
#[path = "bus_changes.rs"]
pub(crate) mod bus_changes;
#[path = "automatic_input_order.rs"]
pub(crate) mod automatic_input_order;
#[path = "ask_changes.rs"]
pub(crate) mod ask_changes;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use anyhow::Context;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use sha2::{Digest, Sha256};

pub const DATABASE_FILE: &str = "management-state.sqlite3";
const FORMAT_VERSION: i64 = 1;
struct Reader {
    path: PathBuf,
    stamp: Option<crate::platform::file_stamp::FileStamp>,
    db: Connection,
}
// A poll burst may have several readers in flight. Bound idle handles,
// independent of the number of sessions. No one waits for a free reader.
const IDLE_READERS: usize = 8;
static CACHED_READ_CONNECTION: OnceLock<Mutex<Vec<Reader>>> = OnceLock::new();

#[cfg(test)]
thread_local! {
    // Thread-local and consumed once: only the test's selected read can pause.
    pub(crate) static READ_SNAPSHOT_TEST_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    pub(crate) static PRESENTATION_SEARCHES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub type RowKey = (String, String);
pub type Rows = BTreeMap<RowKey, Vec<u8>>;

#[derive(Debug)]
pub struct LoadedRows {
    pub generation: u64,
    pub rows: Rows,
    pub exists: bool,
}

#[derive(Debug)]
pub enum RowChange {
    Put {
        collection: String,
        key: String,
        value: Vec<u8>,
    },
    Delete {
        collection: String,
        key: String,
    },
}

fn open_connection(path: &Path, timeout: Duration) -> anyhow::Result<Connection> {
    let db = Connection::open(path)
        .with_context(|| format!("open hot management database: {}", path.display()))?;
    db.busy_timeout(timeout)?;
    db.pragma_update(None, "foreign_keys", true)?;
    Ok(db)
}

pub(super) fn read_connection(path: &Path) -> anyhow::Result<Connection> {
    let db = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .with_context(|| format!("open hot management database read-only: {}", path.display()))?;
    db.busy_timeout(Duration::from_secs(5))?;
    Ok(db)
}

pub(super) fn connection(path: &Path) -> anyhow::Result<Connection> {
    connection_with_timeout(path, Duration::from_secs(5))
}

fn connection_with_timeout(path: &Path, timeout: Duration) -> anyhow::Result<Connection> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let db = open_connection(path, timeout)?;
    db.execute_batch(
        "PRAGMA journal_mode=WAL;
         PRAGMA synchronous=FULL;
         CREATE TABLE IF NOT EXISTS hot_store_meta (
           store TEXT PRIMARY KEY,
           format_version INTEGER NOT NULL,
           generation INTEGER NOT NULL,
           migrated_at TEXT,
           legacy_sha256 TEXT,
           verified INTEGER NOT NULL CHECK (verified IN (0, 1))
         );
         CREATE TABLE IF NOT EXISTS hot_store_rows (
           store TEXT NOT NULL,
           collection TEXT NOT NULL,
           row_key TEXT NOT NULL,
           value_json BLOB NOT NULL,
           PRIMARY KEY (store, collection, row_key),
           FOREIGN KEY (store) REFERENCES hot_store_meta(store) ON DELETE CASCADE
         ) WITHOUT ROWID;",
    )?;
    automatic_input_order::install(&db)?;
    history_index::install(&db)?;
    // The expression is maintained by SQLite in the same transaction as each
    // message write, including writes by older binaries. No second projection
    // or invalidation protocol can fall behind the authoritative row.
    db.execute_batch(
        "CREATE INDEX IF NOT EXISTS agent_bus_message_state ON hot_store_rows
         (json_extract(CAST(value_json AS TEXT), '$.snapshot.state'), row_key)
         WHERE store = 'agent_bus' AND collection = 'message';",
    )?;
    db.execute_batch(&format!(
        "CREATE INDEX IF NOT EXISTS agent_bus_history_received ON hot_store_rows
         ({BUS_HISTORY_RECEIVER}) WHERE {BUS_MESSAGE_ROWS};
         CREATE INDEX IF NOT EXISTS agent_bus_wake_turn ON hot_store_rows
         ({ADMISSION_RECIPIENT},{CONTEXT_TURN}) WHERE {BUS_MESSAGE_ROWS} AND {CONTEXT_TURN} IS NOT NULL;
         CREATE INDEX IF NOT EXISTS agent_bus_history_sent ON hot_store_rows
         ({BUS_HISTORY_SENDER}) WHERE {BUS_MESSAGE_ROWS};
         CREATE INDEX IF NOT EXISTS agent_bus_history_recent_received ON hot_store_rows
         ({BUS_HISTORY_RECEIVER},{BUS_QUEUED_AT} DESC,row_key DESC) WHERE {BUS_MESSAGE_ROWS};
         CREATE INDEX IF NOT EXISTS agent_bus_pa_local ON hot_store_rows
         ({BUS_HISTORY_RECEIVER},{BUS_HISTORY_SENDER},{PA_PROJECT}) WHERE {PA_LOCAL_ROWS};
         CREATE INDEX IF NOT EXISTS agent_bus_pa_peer ON hot_store_rows
         ({BUS_HISTORY_RECEIVER},{PA_PEER_SENDER},{PA_PEER_ID},{PA_PEER_ORDER}) WHERE {PA_PEER_ROWS};"
    ))?;
    // Open presentation obligations by recipient and next attempt (058 C1).
    // Independent of the message state: an ACKed input keeps its display work.
    db.execute_batch(&format!(
        "CREATE INDEX IF NOT EXISTS agent_bus_presentation_due ON hot_store_rows
         ({PRESENTATION_RECIPIENT}, {PRESENTATION_NEXT_ATTEMPT}, row_key)
         WHERE {PRESENTATION_OPEN};"
    ))?;
    db.execute_batch(&format!("CREATE INDEX IF NOT EXISTS agent_bus_admission_candidates
        ON hot_store_rows(row_key) WHERE {ADMISSION_CANDIDATE};"))?;
    db.execute_batch(&format!("CREATE INDEX IF NOT EXISTS agent_bus_admission_recipient
        ON hot_store_rows({ADMISSION_RECIPIENT},row_key) WHERE {ADMISSION_CANDIDATE};
        CREATE INDEX IF NOT EXISTS agent_bus_closed_receipt_recipient
        ON hot_store_rows({ADMISSION_RECIPIENT},row_key) WHERE {CLOSED_RECEIPT};"))?;
    install_bus_reference_index(&db)?;
    db.execute_batch("CREATE INDEX IF NOT EXISTS agent_bus_owner_carry ON hot_store_rows
        (json_extract(CAST(value_json AS TEXT),'$.snapshot.toCutexSessionId'),
         json_extract(CAST(value_json AS TEXT),'$.ownerCarry'),row_key)
        WHERE store='agent_bus' AND collection='message' AND json_extract(CAST(value_json AS TEXT),'$.ownerCarry') IS NOT NULL;")?;
    db.execute_batch("CREATE INDEX IF NOT EXISTS agent_bus_close_request ON hot_store_rows
        (json_extract(CAST(value_json AS TEXT), '$.settlement.request.requestId'), row_key)
        WHERE store='agent_bus' AND collection='message';")?;
    db.execute_batch(&format!("CREATE INDEX IF NOT EXISTS agent_bus_management_starts ON hot_store_rows
        (json_extract(CAST(value_json AS TEXT),'$.canonicalEnvelope.controlType'), json_extract(CAST(value_json AS TEXT),'$.canonicalEnvelope.from'),row_key) WHERE {MANAGEMENT_START_ROWS};
        CREATE INDEX IF NOT EXISTS agent_bus_settlement_outbox ON hot_store_rows(row_key) WHERE {SETTLEMENT_OUTBOX_ROWS};
        CREATE INDEX IF NOT EXISTS agent_bus_finished_time_v2 ON hot_store_rows({FINISHED_TIME},row_key) WHERE {FINISHED_ROWS};"))?;
    db.execute_batch(&format!("CREATE INDEX IF NOT EXISTS asks_pending_notice_requester ON hot_store_rows
        (json_extract(CAST(value_json AS TEXT),'$.requesterCutexSessionId'),{ASK_NOTICE_TIME},row_key) WHERE {ASK_PENDING_NOTICE};
        CREATE INDEX IF NOT EXISTS asks_pending_notice_ask ON hot_store_rows
        (json_extract(CAST(value_json AS TEXT),'$.askId'),{ASK_NOTICE_TIME},row_key) WHERE {ASK_PENDING_NOTICE};"))?;
    // r290 P6: only today's closed asks are aggregated for the board.
    db.execute_batch("CREATE INDEX IF NOT EXISTS asks_board_closed_time ON hot_store_rows
        ((CASE WHEN json_extract(CAST(value_json AS TEXT),'$.closedAt') GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9][Tt]*' THEN julianday(json_extract(CAST(value_json AS TEXT),'$.closedAt')) ELSE NULL END),json_extract(CAST(value_json AS TEXT),'$.projectId'),row_key,json_extract(CAST(value_json AS TEXT),'$.closedAt'))
        WHERE store='asks' AND collection='asks' AND json_valid(CAST(value_json AS TEXT)) AND json_extract(CAST(value_json AS TEXT),'$.closed') IS NOT NULL;")?;
    // r290 P6: install the cold date index when upgrading an existing archive.
    let cold:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='asks_archive_rows')",[],|r|r.get(0))?;
    if cold {db.execute_batch("CREATE INDEX IF NOT EXISTS asks_archive_board_closed_time ON asks_archive_rows
        ((CASE WHEN json_extract(CAST(value_json AS TEXT),'$.closedAt') GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9][Tt]*' THEN julianday(json_extract(CAST(value_json AS TEXT),'$.closedAt')) ELSE NULL END),json_extract(CAST(value_json AS TEXT),'$.projectId'),row_key,json_extract(CAST(value_json AS TEXT),'$.closedAt')) WHERE collection='asks' AND json_valid(CAST(value_json AS TEXT)) AND json_extract(CAST(value_json AS TEXT),'$.closed') IS NOT NULL;")?;}
    Ok(db)
}

const ASK_PENDING_NOTICE: &str = "store='asks' AND collection='deliveries' AND json_extract(CAST(value_json AS TEXT),'$.state')='pending'";
// Conservative millisecond prefilter; the caller rechecks exact RFC3339 time.
const ASK_NOTICE_TIME: &str = "IFNULL(CASE WHEN json_extract(CAST(value_json AS TEXT),'$.createdAt') GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9][Tt]*' THEN julianday(json_extract(CAST(value_json AS TEXT),'$.createdAt')) ELSE NULL END,-1.0e100)";

/// Indexed candidate identities only: no delivery bodies or unrelated asks.
pub(crate) fn pending_notice_keys(db: &Connection, requester: &str, role_asks: &[String], before: Option<&str>) -> anyhow::Result<Vec<String>> {
    let query_for = |index: &str, field: &str| format!("SELECT row_key FROM hot_store_rows INDEXED BY {index} WHERE {ASK_PENDING_NOTICE}
        AND json_extract(CAST(value_json AS TEXT),'$.{field}')=?1 AND {ASK_NOTICE_TIME}<=IFNULL(julianday(?2),1.0e100) ORDER BY row_key");
    let mut ids = std::collections::BTreeSet::new();
    let mut query = db.prepare(&query_for("asks_pending_notice_requester", "requesterCutexSessionId"))?;
    let keys=query.query_map(params![requester,before], |row| row.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
    let mut visited=keys.len() as u64;
    ids.extend(keys);
    let mut query = db.prepare(&query_for("asks_pending_notice_ask", "askId"))?;
    for ask in role_asks {
        let keys=query.query_map(params![ask,before], |row| row.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
        visited+=keys.len() as u64;
        ids.extend(keys);
    }
    crate::store::metrics::note("asks", crate::store::OpCounts { sql_statements: 1 + role_asks.len() as u64, rows_visited: visited, ..Default::default() });
    Ok(ids.into_iter().collect())
}

/// Selected owner's frozen IDs, including settled carries, without retaining history.
pub(crate) fn owner_carry_keys(db: &Connection, session: &str, owner: &str) -> anyhow::Result<Vec<String>> {
    let mut statement=db.prepare("SELECT row_key FROM hot_store_rows WHERE store='agent_bus' AND collection='message'
        AND json_extract(CAST(value_json AS TEXT),'$.ownerCarry') IS NOT NULL
        AND json_extract(CAST(value_json AS TEXT),'$.snapshot.toCutexSessionId')=?1
        AND json_extract(CAST(value_json AS TEXT),'$.ownerCarry')=?2 ORDER BY row_key")?;
    let ids=statement.query_map([session,owner],|row|row.get(0))?.collect::<rusqlite::Result<Vec<String>>>()?;
    crate::store::metrics::note("bus-messages",crate::store::OpCounts {sql_statements:1,rows_visited:ids.len() as u64,..Default::default()});
    Ok(ids)
}

/// Bound owner live-only occurrence retention without loading message history.
pub(crate) fn live_discard_usage(database: &std::path::Path) -> anyhow::Result<(u64, u64)> {
    let (count,bytes): (i64,i64) = verified_snapshot(database,"agent_bus",|db,_| {
        Ok(db.query_row("SELECT COUNT(*),COALESCE(SUM(length(value_json)),0) FROM hot_store_rows WHERE store='agent_bus' AND collection='live-discard'",[],|row|Ok((row.get(0)?,row.get(1)?)))?)
    })?.unwrap_or((0,0));
    Ok((count.try_into()?,bytes.try_into()?))
}

pub(crate) fn close_request_keys(db: &Connection, request: &str) -> anyhow::Result<Vec<String>> {
    let mut statement = db.prepare("SELECT row_key FROM hot_store_rows WHERE store='agent_bus' AND collection='message' AND (json_extract(CAST(value_json AS TEXT), '$.settlement.request.requestId')=?1 OR json_extract(CAST(value_json AS TEXT), '$.settlement.ownerRequest.actionId')=?1) ORDER BY row_key")?;
    let keys = statement
        .query_map([request], |row| row.get(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(keys)
}

const PRESENTATION_RECIPIENT: &str =
    "json_extract(CAST(value_json AS TEXT), '$.snapshot.toCutexSessionId')";
// `nextAttemptAt` is serde-defaulted to 0 when absent.
const PRESENTATION_NEXT_ATTEMPT: &str =
    "IFNULL(json_extract(CAST(value_json AS TEXT), '$.snapshot.presentation.nextAttemptAt'), 0)";
const PRESENTATION_OPEN: &str = "store = 'agent_bus' AND collection = 'message'
         AND json_extract(CAST(value_json AS TEXT), '$.snapshot.presentation.version') IS NOT NULL
         AND json_extract(CAST(value_json AS TEXT), '$.snapshot.presentation.receipt') IS NULL";

/// The recipient's first `limit` open presentation obligations as
/// `(message id, next attempt)`, earliest first. Rows are not decoded.
pub(crate) fn presentation_due_rows(
    db: &Connection,
    recipient: &str,
    limit: usize,
) -> anyhow::Result<Vec<(String, i64)>> {
    #[cfg(test)]
    PRESENTATION_SEARCHES.with(|n| n.set(n.get() + 1));
    let indexed: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND name='agent_bus_presentation_due')",
        [], |row| row.get(0),
    )?;
    // As for bus_state_query: pin the index once a writer installed it; a
    // home no writer has opened since upgrade stays readable by a scan.
    let index = if indexed {
        " INDEXED BY agent_bus_presentation_due"
    } else {
        ""
    };
    let mut query = db.prepare(&format!(
        "SELECT row_key, {PRESENTATION_NEXT_ATTEMPT} FROM hot_store_rows{index}
         WHERE {PRESENTATION_OPEN} AND {PRESENTATION_RECIPIENT} = ?1
         ORDER BY {PRESENTATION_NEXT_ATTEMPT}, row_key LIMIT ?2"
    ))?;
    let rows = query
        .query_map(params![recipient, i64::try_from(limit)?], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?
        .collect::<rusqlite::Result<_>>()?;
    Ok(rows)
}

pub(super) fn meta(connection: &Connection, store: &str) -> anyhow::Result<Option<(u64, bool)>> {
    connection
        .prepare_cached("SELECT format_version, generation, verified FROM hot_store_meta WHERE store = ?1")?
        .query_row(
            [store],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)? != 0,
                ))
            },
        )
        .optional()?
        .map(|(format_version, generation, verified)| {
            let archive_format = store == "asks" && format_version == crate::asks::archive::FORMAT_VERSION;
            anyhow::ensure!(
                format_version == FORMAT_VERSION || archive_format,
                "unsupported {store} hot-store format version {format_version}"
            );
            if archive_format {
                anyhow::ensure!(table_exists(connection,"asks_archive_rows")?,"asks archive rows table missing; keep services stopped and reconcile before rollback");
                let active: bool = connection.query_row(
                    "SELECT schema_version=1 AND active=1 FROM asks_archive_meta WHERE singleton=1", [], |row| row.get(0)
                ).context("asks cold archive metadata missing; keep services stopped and reconcile before rollback")?;
                anyhow::ensure!(active, "asks cold archive is not authoritative");
            }
            let generation = u64::try_from(generation).context("negative hot-store generation")?;
            Ok((generation, verified))
        })
        .transpose()
}

pub(crate) fn prepare(path: &Path) -> anyhow::Result<()> { drop(connection(path)?); Ok(()) }

/// Called only for a verified ask store while holding its writer lock.
pub(crate) fn prepare_ask_short_id_indexes(path: &Path) -> anyhow::Result<()> {
    use crate::asks::short_id_lookup::{install_indexes, Tier};

    let db = open_connection(path, Duration::from_secs(5))?;
    install_indexes(&db, Tier::Hot)?;
    if table_exists(&db, "asks_archive_rows")? {
        install_indexes(&db, Tier::Cold)?;
    }
    Ok(())
}

pub(crate) const ADMISSION_CANDIDATE: &str = "store='agent_bus' AND collection='message'
    AND (json_extract(CAST(value_json AS TEXT),'$.snapshot.state') IN ('pending','inbox_accepted','stale_held')
         OR json_extract(CAST(value_json AS TEXT),'$.admissionStartedIdle')=1)
    AND json_extract(CAST(value_json AS TEXT),'$.settlement.closure') IS NULL";
const ADMISSION_RECIPIENT: &str = "json_extract(CAST(value_json AS TEXT),'$.snapshot.toCutexSessionId')";

const BUS_ASK_REF: &str = "json_extract(CAST(value_json AS TEXT),'$.canonicalEnvelope.controlPayload.askId')";

fn bus_job_ref() -> String {
    let schema = crate::agent_bus::job_completion::SCHEMA_V2;
    format!("CASE WHEN json_extract(CAST(value_json AS TEXT),'$.canonicalEnvelope.controlType')='{schema}'
        THEN json_extract(CAST(value_json AS TEXT),'$.canonicalEnvelope.externalActionId') END")
}

fn bus_reference_rows(job: &str) -> String {
    format!("{ADMISSION_CANDIDATE} AND ({BUS_ASK_REF} IS NOT NULL OR ({job}) IS NOT NULL)")
}

fn install_bus_reference_index(db: &Connection) -> anyhow::Result<()> {
    let job = bus_job_ref();
    let predicate = bus_reference_rows(&job);
    // Completed idle-start rows are still useful to admission's turn index.
    // The Ask view only needs rows that can contribute an actual reference.
    db.execute_batch(&format!("CREATE INDEX IF NOT EXISTS agent_bus_admission_references
        ON hot_store_rows({BUS_ASK_REF},({job})) WHERE {predicate};"))?;
    Ok(())
}

/// One recipient's admission rows in the caller's verified WAL snapshot.
/// An older database without the index goes through normal writer preparation.
pub(super) fn recipient_admission_rows(db: &Connection, recipient: &str) -> anyhow::Result<Option<Rows>> {
    admission_rows(db, Some(recipient))
}

// Admission excludes closed settlements. A separate, disjoint partial index
// preserves their late receipts without reading every recipient's history.
const CLOSED_RECEIPT: &str = "store='agent_bus' AND collection='message'
    AND json_extract(CAST(value_json AS TEXT),'$.snapshot.state') IN ('pending','inbox_accepted')
    AND json_extract(CAST(value_json AS TEXT),'$.settlement.closure') IS NOT NULL";
const NOT_DISCARDED: &str = "NOT EXISTS (SELECT 1 FROM hot_store_rows AS tombstone WHERE
    tombstone.store='agent_bus' AND tombstone.collection='live-discard'
      AND tombstone.row_key=hot_store_rows.row_key)";

fn receipt_query(db: &Connection) -> anyhow::Result<String> {
    let open = if existing_index(db, "agent_bus_admission_recipient")? {
        " INDEXED BY agent_bus_admission_recipient"
    } else { "" };
    let closed = if existing_index(db, "agent_bus_closed_receipt_recipient")? {
        " INDEXED BY agent_bus_closed_receipt_recipient"
    } else { "" };
    // Old read-only databases require the same predicates without index hints.
    Ok(format!("SELECT collection,row_key,value_json FROM hot_store_rows{open} WHERE {ADMISSION_CANDIDATE}
        AND {ADMISSION_RECIPIENT}=?1 AND {NOT_DISCARDED}
        AND json_extract(CAST(value_json AS TEXT),'$.snapshot.state') IN ('pending','inbox_accepted')
        UNION ALL SELECT collection,row_key,value_json FROM hot_store_rows{closed} WHERE {CLOSED_RECEIPT}
        AND {ADMISSION_RECIPIENT}=?1 AND {NOT_DISCARDED}"))
}

pub(super) fn recipient_recovery_rows(db: &Connection, recipient: &str) -> anyhow::Result<Rows> {
    let mut statement = db.prepare(&receipt_query(db)?)?;
    let rows = statement.query_map([recipient], |row| Ok(((row.get(0)?, row.get(1)?), row.get(2)?)))?
        .collect::<rusqlite::Result<Rows>>()?;
    note_bus_rows("agent_bus", rows.len(), rows.values().map(Vec::len).sum());
    Ok(rows)
}

pub(super) fn pending_redrive_rows(db: &Connection) -> anyhow::Result<Rows> {
    let index = if existing_index(db, "agent_bus_message_state")? {
        " INDEXED BY agent_bus_message_state"
    } else { "" };
    let mut query = db.prepare(&format!(
        "SELECT collection,row_key,value_json FROM hot_store_rows{index} WHERE {BUS_MESSAGE_ROWS}
         AND json_extract(CAST(value_json AS TEXT),'$.snapshot.state')='pending'
         AND json_extract(CAST(value_json AS TEXT),'$.settlement.closure') IS NULL
         AND {NOT_DISCARDED}"))?;
    let rows = query.query_map([], |row| Ok(((row.get(0)?, row.get(1)?), row.get(2)?)))?
        .collect::<rusqlite::Result<Rows>>()?;
    note_bus_rows("agent_bus", rows.len(), rows.values().map(Vec::len).sum());
    Ok(rows)
}

/// Receipt cleanup is read-only. If a legacy database lacks the index, keep
/// the SQL predicate instead of falling back to all retained Bus messages.
pub(super) fn cleanup_admission_rows(db: &Connection) -> anyhow::Result<Rows> {
    admission_rows(db, None)?.context("missing cleanup snapshot")
}

/// A control can point at a closed, jobless hot ask. Keep the association
/// without loading all closed asks on a cache miss.
pub(crate) fn pending_bus_ask_refs(
    db: &Connection,
) -> anyhow::Result<(
    std::collections::BTreeSet<String>,
    std::collections::BTreeSet<String>,
)> {
    let _timing = super::control_timing::admission::Phase::BusReferenceRead.start();
    let mut linked = std::collections::BTreeSet::new();
    let mut jobs = std::collections::BTreeSet::new();
    if !matches!(meta(db, "agent_bus")?, Some((_, true))) {
        return Ok((linked, jobs));
    }
    let index = if existing_index(db, "agent_bus_admission_references")? {
        "INDEXED BY agent_bus_admission_references"
    } else if existing_index(db, "agent_bus_admission_recipient")? {
        "INDEXED BY agent_bus_admission_recipient"
    } else {
        ""
    };
    let job = bus_job_ref();
    let predicate = bus_reference_rows(&job);
    // FrozenProjection verifies that externalActionId is the canonical job ID.
    // These are only candidates; the usual message checks still decide visibility.
    let mut query = db.prepare_cached(&format!(
        "SELECT {BUS_ASK_REF}, {job} FROM hot_store_rows {index} WHERE {predicate}"
    ))?;
    let mut rows = query.query([])?;
    let mut visited = 0;
    while let Some(row) = rows.next()? {
        visited += 1;
        if let Ok(id) = row.get_ref(0)?.as_str() {
            linked.insert(id.to_owned());
        }
        if let Ok(id) = row.get_ref(1)?.as_str() {
            jobs.insert(id.to_owned());
        }
    }
    crate::store::metrics::note("bus-messages", crate::store::OpCounts {
        sql_statements: 1,
        rows_visited: visited,
        ..Default::default()
    });
    Ok((linked, jobs))
}

/// The canonical generation also covers predecessor writers. The Bus epoch
/// distinguishes a verified legacy re-import that restarts the generation.
pub(crate) fn bus_reference_version(db: &Connection) -> anyhow::Result<Option<(u64, crate::store::Epoch)>> {
    let Some((generation, true)) = meta(db, "agent_bus")? else { return Ok(None); };
    if !table_exists(db, "store_head")? { return Ok(None); }
    let head = crate::store::db::read_head(db, crate::store::spec("bus-messages"))?;
    Ok((head.epoch.0 != 0).then_some((generation, head.epoch)))
}

fn admission_rows(db: &Connection, recipient: Option<&str>) -> anyhow::Result<Option<Rows>> {
    let indexed: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND name='agent_bus_admission_recipient')",
        [], |row| row.get(0),
    )?;
    if !indexed && recipient.is_some() { return Ok(None); }
    let index = if indexed { "INDEXED BY agent_bus_admission_recipient" } else { "" };
    let filter = recipient.map(|_|format!("AND {ADMISSION_RECIPIENT}=?1")).unwrap_or_default();
    let mut query = db.prepare_cached(&format!(
        "SELECT row_key,value_json,
            (SELECT discard.value_json FROM hot_store_rows AS discard WHERE discard.store='agent_bus'
               AND discard.collection='live-discard'
               AND discard.row_key=message.row_key)
         FROM hot_store_rows AS message {index}
         WHERE {ADMISSION_CANDIDATE} {filter}
           AND json_extract(CAST(value_json AS TEXT),'$.snapshot.state')
               IN ('pending','inbox_accepted','stale_held')
         ORDER BY row_key"
    ))?;
    let mut selected = query.query(rusqlite::params_from_iter(recipient))?;
    let mut rows = Rows::new();
    while let Some(row) = selected.next()? {
        let key: String = row.get(0)?;
        if let Some(discard) = row.get::<_, Option<Vec<u8>>>(2)? {
            rows.insert(("live-discard".into(), key.clone()), discard);
        }
        rows.insert(("message".into(), key), row.get(1)?);
    }
    note_bus_rows("agent_bus", rows.len(), rows.values().map(Vec::len).sum());
    Ok(Some(rows))
}

/// Keyset page over scheduling candidates. At most the budget plus one
/// probe is visited; no completed-history payload is decoded or retained.
pub(crate) fn admission_page(
    db: &Connection,
    after: Option<&str>,
    budget: crate::store::PageBudget,
) -> anyhow::Result<(Rows, Option<String>)> {
    let mut stmt = db.prepare(&format!("SELECT collection,row_key,value_json FROM hot_store_rows INDEXED BY agent_bus_admission_candidates WHERE {ADMISSION_CANDIDATE} {} ORDER BY row_key LIMIT ?2",
        if after.is_some() { "AND row_key > ?1" } else { "AND (?1 IS NULL)" }))?;
    let mut query = stmt.query(params![
        after,
        budget.max_rows.max(1).saturating_add(1) as i64
    ])?;
    let mut rows = Rows::new();
    let mut bytes = 0;
    let mut more = false;
    while let Some(row) = query.next()? {
        let collection: String = row.get(0)?;
        let key: String = row.get(1)?;
        let value: Vec<u8> = row.get(2)?;
        crate::store::metrics::note(
            "bus-messages",
            crate::store::OpCounts {
                rows_visited: 1,
                bytes_read: value.len() as u64,
                ..Default::default()
            },
        );
        if !budget.admits(rows.len(), bytes, value.len()) {
            more = true;
            break;
        }
        bytes += value.len();
        rows.insert((collection, key), value);
    }
    let next = more.then(|| rows.keys().last().expect("page makes progress").1.clone());
    Ok((rows, next))
}

fn rows(connection: &Connection, store: &str) -> anyhow::Result<Rows> {
    let mut statement = connection.prepare("SELECT collection,row_key,value_json FROM hot_store_rows WHERE store=?1 ORDER BY collection,row_key")?;
    let rows = statement
        .query_map([store], |row| Ok(((row.get(0)?, row.get(1)?), row.get(2)?)))?
        .collect::<rusqlite::Result<Rows>>()?;
    note_bus_rows(store, rows.len(), rows.values().map(Vec::len).sum());
    Ok(rows)
}

fn note_bus_rows(logical: &str, rows: usize, bytes: usize) {
    let id = match logical {
        "agent_bus" => "bus-messages",
        "agent_bus_settlement_evidence" => "bus-settlement-evidence",
        _ => return,
    };
    crate::store::metrics::note(
        id,
        crate::store::OpCounts {
            bytes_read: bytes as u64,
            rows_visited: rows as u64,
            rows_materialized: rows as u64,
            sql_statements: 1,
            ..Default::default()
        },
    );
}

pub fn generation(path: &Path, store: &str) -> anyhow::Result<Option<u64>> {
    if !path.exists() {
        return Ok(None);
    }
    let db = read_connection(path)?;
    if !table_exists(&db, "hot_store_meta")? {
        return Ok(None);
    }
    Ok(meta(&db, store)?
        .filter(|(_, verified)| *verified)
        .map(|(generation, _)| generation))
}

/// Generation probe for the process's one default management database.
/// Reusing the read-only connection keeps warm presentation/list reads at a
/// small indexed SELECT while SQLite's WAL snapshot still observes commits
/// made by independent cutex processes.
pub fn cached_generation(path: &Path, store: &str) -> anyhow::Result<Option<u64>> {
    with_cached_reader(path, |db| {
        Ok(meta(db, store)?.filter(|(_, verified)| *verified).map(|(generation, _)| generation))
    })
}

// Check out the handle, never hold the shared slot over SQLite, filesystem
// operations or callbacks. A concurrent reader can open its own connection.
// A failed or non-autocommit reader never goes back in the slot.
pub(super) fn with_cached_reader<T>(
    path: &Path,
    read: impl FnOnce(&mut Connection) -> anyhow::Result<Option<T>>,
) -> anyhow::Result<Option<T>> {
    let slot = CACHED_READ_CONNECTION.get_or_init(|| Mutex::new(Vec::with_capacity(IDLE_READERS)));
    read_from_slot(slot, path, read)
}

fn read_from_slot<T>(
    slot: &Mutex<Vec<Reader>>,
    path: &Path,
    read: impl FnOnce(&mut Connection) -> anyhow::Result<Option<T>>,
) -> anyhow::Result<Option<T>> {
    use std::sync::TryLockError;
    let cached = match slot.try_lock() {
        Ok(mut slot) => slot.pop(),
        Err(TryLockError::WouldBlock) => None,
        Err(TryLockError::Poisoned(_)) => anyhow::bail!("hot-store read connection lock was poisoned"),
    };
    // A file stamp only evicts old handles. Each read still queries the WAL.
    let stamp = crate::platform::file_stamp::FileStamp::of(path);
    let mut handle = match cached {
        Some(reader) if stamp.is_some() && reader.path == path && reader.stamp == stamp => reader,
        _ if !path.try_exists()? => return Ok(None),
        _ => Reader { path: path.to_path_buf(), stamp, db: read_connection(path)? },
    };
    let result = read(&mut handle.db)?;
    if handle.db.is_autocommit() && handle.stamp.is_some() {
        if let Ok(mut idle) = slot.try_lock() {
            if idle.len() < IDLE_READERS {
                idle.push(handle);
            }
        }
    }
    Ok(result)
}

/// No callback for a missing schema or an unverified store. Within a valid
/// schema None means the requested store has no metadata row in this WAL
/// snapshot. Every poll queries it again, including after an empty read.
pub(crate) fn cached_snapshot<T>(
    path: &Path,
    store: &str,
    read: impl FnOnce(&Connection, Option<u64>) -> anyhow::Result<T>,
) -> anyhow::Result<Option<T>> {
    with_cached_reader(path, |db| optional_snapshot_on(db, store, read))
}

pub(super) fn optional_snapshot_on<T>(
    db: &mut Connection,
    store: &str,
    read: impl FnOnce(&Connection, Option<u64>) -> anyhow::Result<T>,
) -> anyhow::Result<Option<T>> {
    let tx = crate::platform::lock_accounting::runtime::Deferred::begin(db, "hot_store_deferred")?;
    if !table_exists(&tx, "hot_store_meta")? {
        return Ok(None);
    }
    let generation = match meta(&tx, store)? {
        Some((generation, true)) => Some(generation),
        Some((_, false)) => return Ok(None),
        None => None,
    };
    #[cfg(test)]
    let misses = crate::asks::overview_cost::sample(&tx);
    let result = read(&tx, generation)?;
    #[cfg(test)]
    crate::asks::overview_cost::record(&tx, misses);
    tx.commit()?;
    Ok(Some(result))
}

#[cfg(test)]
pub(crate) fn clear_cached_generation() {
    if let Some(connection) = CACHED_READ_CONNECTION.get() {
        let previous = std::mem::take(&mut *connection
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner));
        drop(previous);
    }
}

/// Release a fixture's idle hot-store handles before deleting its files.
/// The fixture must first finish its readers and drop any observer pass.
#[cfg(test)]
pub(crate) fn evict_cached_readers_for_test(path: &Path) {
    if let Some(slot) = CACHED_READ_CONNECTION.get() {
        let evicted: Vec<_> = slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extract_if(.., |reader| reader.path == path)
            .collect();
        drop(evicted);
    }
}

pub(super) fn table_exists(connection: &Connection, table: &str) -> anyhow::Result<bool> {
    Ok(connection.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1)",
    )?.query_row([table], |row| row.get(0))?)
}

/// Load a verified store, or migrate the legacy JSON in one transaction.
/// `decode` must fully deserialize and validate the legacy bytes and return
/// exactly the rows used by the normal store decoder.
pub fn load_or_migrate(
    path: &Path,
    store: &str,
    legacy_path: &Path,
    decode: impl Fn(&[u8]) -> anyhow::Result<Rows>,
    validate_rows: impl Fn(&Rows) -> anyhow::Result<()>,
) -> anyhow::Result<LoadedRows> {
    load_or_migrate_on(connection(path)?, path, store, legacy_path, decode, validate_rows)
}

/// Gate reconciliation can encounter a legacy store before any normal writer.
/// This is only called outside the lifecycle fence, without a SQLite busy wait.
pub(crate) fn try_migrate_asks(
    path: &Path,
    legacy_path: &Path,
    decode: impl Fn(&[u8]) -> anyhow::Result<Rows>,
    validate_rows: impl Fn(&Rows) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let db = connection_with_timeout(path, Duration::ZERO)?;
    load_or_migrate_on(db, path, "asks", legacy_path, decode, validate_rows).map(|_| ())
}

fn load_or_migrate_on(
    mut db: Connection,
    path: &Path,
    store: &str,
    legacy_path: &Path,
    decode: impl Fn(&[u8]) -> anyhow::Result<Rows>,
    validate_rows: impl Fn(&Rows) -> anyhow::Result<()>,
) -> anyhow::Result<LoadedRows> {
    if store == "asks" {
        ask_changes::install(&db)?;
    }
    {
        // Metadata and rows must belong to the same committed WAL snapshot,
        // including readers which deliberately do not hold the store OS lock.
        let tx = db.transaction_with_behavior(TransactionBehavior::Deferred)?;
        if let Some((generation, true)) = meta(&tx, store)? {
            #[cfg(test)]
            READ_SNAPSHOT_TEST_HOOK.with(|hook| {
                let action = hook.borrow_mut().take();
                if let Some(action) = action { action(); }
            });
            let rows = rows(&tx, store)?;
            tx.commit()?;
            return Ok(LoadedRows { generation, rows, exists: true });
        }
    }

    let legacy = match std::fs::read(legacy_path) {
        Ok(bytes) => Some(bytes),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => {
            return Err(error)
                .with_context(|| format!("read legacy store: {}", legacy_path.display()))
        }
    };
    let Some(legacy) = legacy else {
        return Ok(LoadedRows {
            generation: 0,
            rows: Rows::new(),
            exists: false,
        });
    };
    // Decode before taking SQLite's writer slot. Corrupt/truncated JSON must
    // leave both the database and the legacy backup untouched.
    let decoded = decode(&legacy)?;
    let digest = format!("{:x}", Sha256::digest(&legacy));
    bus_changes::invalidate(path, store)?;
    let tx = crate::platform::lock_accounting::runtime::Immediate::begin(&mut db, "hot_store_immediate")?;
    if let Some((generation, true)) = meta(&tx, store)? {
        let loaded = rows(&tx, store)?;
        tx.commit()?;
        return Ok(LoadedRows {
            generation,
            rows: loaded,
            exists: true,
        });
    }
    // A prior uncommitted design/prototype may have left an explicitly
    // unverified row set. It is never trusted or incrementally completed.
    tx.execute("DELETE FROM hot_store_meta WHERE store = ?1", [store])?;
    tx.execute(
        "INSERT INTO hot_store_meta(store, format_version, generation, migrated_at, legacy_sha256, verified)
         VALUES (?1, ?2, 1, ?3, ?4, 0)",
        params![store, FORMAT_VERSION, chrono::Utc::now().to_rfc3339(), digest],
    )?;
    {
        let mut insert = tx.prepare(
            "INSERT INTO hot_store_rows(store, collection, row_key, value_json) VALUES (?1, ?2, ?3, ?4)",
        )?;
        for ((collection, key), value) in &decoded {
            insert.execute(params![store, collection, key, value])?;
        }
    }
    let verified = rows(&tx, store)?;
    anyhow::ensure!(
        verified == decoded,
        "hot-store migration verification failed"
    );
    validate_rows(&verified).context("hot-store migration decoder verification failed")?;
    tx.execute(
        "UPDATE hot_store_meta SET verified = 1 WHERE store = ?1",
        [store],
    )?;
    tx.commit()?;
    Ok(LoadedRows {
        generation: 1,
        rows: decoded,
        exists: true,
    })
}

/// Commit changed rows and their transport tombstones atomically.
pub fn commit(path: &Path, store: &str, expected_generation: u64, changes: Vec<RowChange>) -> anyhow::Result<u64> {
    if changes.is_empty() { return Ok(expected_generation); }
    if bus_changes::spec(store).is_some() {
        drop(connection(path)?);
        return bus_changes::commit(path, store, expected_generation, changes);
    }
    let mut db = connection(path)?;
    let tx = crate::platform::lock_accounting::runtime::Immediate::begin(&mut db, "hot_store_immediate")?;
    let next = commit_rows(&tx, store, expected_generation, &changes)?;
    tx.commit()?;
    Ok(next)
}

pub(crate) fn commit_asks(
    path: &Path, expected: u64, changes: Vec<RowChange>,
) -> anyhow::Result<ask_changes::Position> {
    let mut db = connection(path)?;
    ask_changes::install(&db)?;
    let tx = crate::platform::lock_accounting::runtime::Immediate::begin(&mut db, "asks_immediate")?;
    commit_ask_rows(tx, expected, &changes)
}

/// Verified stores can prepare schema and connection before the AskStore
/// file lock. Legacy migration still uses its serialized initialization.
pub(crate) fn prepare_ask_writer(path: &Path, may_wait: bool) -> anyhow::Result<Connection> {
    let timeout = if may_wait { Duration::from_secs(5) } else { Duration::ZERO };
    let db = connection_with_timeout(path, timeout)?;
    ask_changes::install(&db)?;
    db.busy_timeout(Duration::ZERO)?;
    Ok(db)
}

pub(crate) fn probe_ask_writer(db: &mut Connection) -> rusqlite::Result<()> {
    crate::platform::lock_accounting::runtime::Immediate::begin(db, "asks_immediate")?.rollback()
}

pub(crate) fn commit_asks_on(
    db: &mut Connection, expected: u64, changes: &[RowChange],
) -> anyhow::Result<ask_changes::Position> {
    // Only retry a failed BEGIN. Never retry a row change or a COMMIT, and
    // never rerun the caller's reservation or derived queue synchronization.
    match crate::platform::lock_accounting::runtime::Immediate::begin(db, "asks_immediate") {
        Ok(tx) => return commit_ask_rows(tx, expected, changes),
        Err(error) if matches!(error.sqlite_error_code(),
            Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)) => {}
        Err(error) => return Err(error.into()),
    }
    let wait = super::control_timing::admission::Phase::AskWriteLateBusy.start();
    db.busy_timeout(Duration::from_secs(5))?;
    let tx = crate::platform::lock_accounting::runtime::Immediate::begin(db, "asks_immediate")?;
    drop(wait);
    commit_ask_rows(tx, expected, changes)
}

pub(crate) fn commit_ask_rows(
    tx: crate::platform::lock_accounting::runtime::Immediate<'_>, expected: u64, changes: &[RowChange],
) -> anyhow::Result<ask_changes::Position> {
    let generation = commit_rows(&tx, "asks", expected, changes)?;
    let position = ask_changes::position(&tx, generation)?;
    tx.commit()?;
    Ok(position)
}

/// Open before taking the AskStore file lock. A busy WAL writer sends the
/// caller back to preparation without waiting under that lock.
pub(crate) fn open_selected_ask_writer(path: &Path) -> anyhow::Result<Connection> {
    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    db.busy_timeout(Duration::ZERO)?;
    db.pragma_update(None, "foreign_keys", true)?;
    Ok(db)
}

pub(crate) fn apply_selected_ask_changes(
    tx: &Connection, expected: u64, changes: &[RowChange],
) -> anyhow::Result<()> {
    commit_rows(tx, "asks", expected, changes).map(|_| ())
}

pub(super) fn commit_rows(tx: &Connection, store: &str, expected_generation: u64, changes: &[RowChange]) -> anyhow::Result<u64> {
    let current = meta(tx, store)?;
    match current {
        Some((generation, true)) => anyhow::ensure!(
            generation == expected_generation,
            "hot-store generation changed from {expected_generation} to {generation}"
        ),
        None if expected_generation == 0 => {
            tx.execute(
                "INSERT INTO hot_store_meta(store, format_version, generation, migrated_at, legacy_sha256, verified)
                 VALUES (?1, ?2, 0, NULL, NULL, 1)",
                params![store, FORMAT_VERSION],
            )?;
        }
        Some((_, false)) => anyhow::bail!("hot-store migration is not verified"),
        None => anyhow::bail!("hot-store generation disappeared"),
    }
    for change in changes {
        match change {
            RowChange::Put {
                collection,
                key,
                value,
            } => {
                tx.execute(
                    "INSERT INTO hot_store_rows(store, collection, row_key, value_json) VALUES (?1, ?2, ?3, ?4)
                     ON CONFLICT(store, collection, row_key) DO UPDATE SET value_json = excluded.value_json",
                    params![store, collection, key, value],
                )?;
            }
            RowChange::Delete { collection, key } => {
                tx.execute(
                    "DELETE FROM hot_store_rows WHERE store = ?1 AND collection = ?2 AND row_key = ?3",
                    params![store, collection, key],
                )?;
            }
        }
    }
    let next = expected_generation
        .checked_add(1)
        .context("hot-store generation overflow")?;
    tx.execute(
        "UPDATE hot_store_meta SET generation = ?2 WHERE store = ?1",
        params![
            store,
            i64::try_from(next).context("hot-store generation overflow")?
        ],
    )?;
    Ok(next)
}

/// After a verified legacy export, make the JSON authoritative for the next
/// r257 start. Rows stay in the database as a recovery copy, but the normal
/// migration path will atomically replace them with any changes made by the
/// older binary before marking the store verified again.
pub fn handoff_to_legacy(path: &Path, store: &str, expected_generation: u64) -> anyhow::Result<()> {
    let mut db = connection(path)?;
    let tx = crate::platform::lock_accounting::runtime::Immediate::begin(&mut db, "hot_store_immediate")?;
    let (generation, verified) =
        meta(&tx, store)?.context("hot store disappeared before legacy handoff")?;
    anyhow::ensure!(verified, "hot store is already handed off to legacy JSON");
    anyhow::ensure!(
        generation == expected_generation,
        "hot-store generation changed from {expected_generation} to {generation} before legacy handoff"
    );
    tx.execute(
        "UPDATE hot_store_meta SET verified = 0 WHERE store = ?1",
        [store],
    )?;
    tx.commit()?;
    Ok(())
}

pub fn verified_rows(path: &Path, store: &str) -> anyhow::Result<Option<LoadedRows>> {
    verified_snapshot(path, store, |db, generation| {
        Ok(LoadedRows {
            generation,
            rows: rows(db, store)?,
            exists: true,
        })
    })
}

/// A coherent read-only WAL snapshot. Never creates, migrates or repairs data.
pub(crate) fn verified_snapshot<T>(
    path: &Path,
    store: &str,
    read: impl FnOnce(&Connection, u64) -> anyhow::Result<T>,
) -> anyhow::Result<Option<T>> {
    if !path.exists() {
        return Ok(None);
    }
    crate::store::observer::read(path, read_connection, |db| {
        verified_snapshot_on(db, store, read)
    })
}

/// Start a fresh WAL transaction on a caller-owned read-only connection.
pub(super) fn verified_snapshot_on<T>(
    db: &mut Connection,
    store: &str,
    read: impl FnOnce(&Connection, u64) -> anyhow::Result<T>,
) -> anyhow::Result<Option<T>> {
    if !table_exists(db, "hot_store_meta")? {
        return Ok(None);
    }
    let tx = db.transaction_with_behavior(TransactionBehavior::Deferred)?;
    let Some((generation, true)) = meta(&tx, store)? else {
        return Ok(None);
    };
    #[cfg(test)]
    let misses=crate::asks::overview_cost::sample(&tx);
    let result = read(&tx, generation)?;
    #[cfg(test)]
    crate::asks::overview_cost::record(&tx,misses);
    tx.commit()?;
    Ok(Some(result))
}

pub(crate) fn verified_row(
    db: &Connection,
    store: &str,
    collection: &str,
    key: &str,
) -> anyhow::Result<Option<Vec<u8>>> {
    if !meta(db, store)?.is_some_and(|(_, verified)| verified) {
        return Ok(None);
    }
    let value: Option<Vec<u8>> = db
        .query_row(
            "SELECT value_json FROM hot_store_rows WHERE store=?1 AND collection=?2 AND row_key=?3",
            params![store, collection, key],
            |row| row.get(0),
        )
        .optional()?;
    note_bus_rows(store,usize::from(value.is_some()),value.as_ref().map_or(0,Vec::len));
    Ok(value)
}

pub(crate) fn bus_state_query(db: &Connection) -> anyhow::Result<String> {
    let indexed: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND name='agent_bus_message_state')",
        [], |row| row.get(0),
    )?;
    // Without ANALYZE, SQLite can prefer the (store,collection) primary-key
    // prefix and scan every retained payload. Pin the state index once the
    // normal writer has installed it; old read-only homes remain readable.
    let index = if indexed {
        " INDEXED BY agent_bus_message_state"
    } else {
        ""
    };
    Ok(format!(
        "SELECT collection,row_key,value_json FROM hot_store_rows{index}
         WHERE store='agent_bus' AND collection='message'
         AND json_extract(CAST(value_json AS TEXT),'$.snapshot.state')
             IN ('pending','inbox_accepted','stale_held')"
    ))
}

pub(crate) fn bus_state_rows(db: &Connection) -> anyhow::Result<Rows> {
    let mut query = db.prepare(&bus_state_query(db)?)?;
    let rows = query
        .query_map([], |row| Ok(((row.get(0)?, row.get(1)?), row.get(2)?)))?
        .collect::<rusqlite::Result<Rows>>()?;
    Ok(rows)
}

/// Indexed reader-fence probe; never creates or migrates a store.
pub(crate) fn has_row(path:&Path,store:&str,collection:&str,key:&str)->anyhow::Result<bool>{
    if !path.exists(){return Ok(false);}
    let db=read_connection(path)?;
    if !table_exists(&db,"hot_store_rows")?{return Ok(false);}
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM hot_store_rows WHERE store=?1 AND collection=?2 AND row_key=?3)",
        params![store,collection,key],|row|row.get(0))?)
}

/// Whether this store has any migration metadata, including an unverified
/// legacy handoff. Callers distinguish pre-SQLite JSON from an offline
/// conversion that requires re-import.
pub fn has_store(path: &Path, store: &str) -> anyhow::Result<bool> {
    Ok(verification_status(path, store)?.is_some())
}

/// Missing metadata and an existing, unverified store have different
/// recovery rules. Report both from one read, retaining format validation.
pub(crate) fn verification_status(path: &Path, store: &str) -> anyhow::Result<Option<bool>> {
    if !path.exists() {
        return Ok(None);
    }
    crate::store::observer::read(path, read_connection, |db| {
        if !table_exists(db, "hot_store_meta")? {
            return Ok(None);
        }
        Ok(meta(db, store)?.map(|(_, verified)| verified))
    })
}

#[cfg(test)]
mod tests {
    mod deferred;
    use super::*;

    #[test]
    fn bus_reference_refresh_reads_only_rows_with_references() {
        let root = std::env::temp_dir().join(format!("bus-refs-{}", uuid::Uuid::new_v4()));
        let path = root.join(DATABASE_FILE);
        let row = |key: String, value: serde_json::Value| RowChange::Put {
            collection: "message".into(), key, value: serde_json::to_vec(&value).unwrap(),
        };
        let mut changes: Vec<_> = (0..1000).map(|id| row(id.to_string(), serde_json::json!({
            "admissionStartedIdle": true, "snapshot": {"state": "delivered"},
            "canonicalEnvelope": {"content": "ordinary delivery"},
        }))).collect();
        changes.extend([
            row("ask".into(), serde_json::json!({
                "admissionStartedIdle": true, "snapshot": {"state": "delivered"},
                "canonicalEnvelope": {"controlPayload": {"askId": "linked"}},
            })),
            row("job".into(), serde_json::json!({
                "snapshot": {"state": "pending"}, "canonicalEnvelope": {
                    "controlType": crate::agent_bus::job_completion::SCHEMA_V2,
                    "externalActionId": "job-id",
                },
            })),
            row("closed".into(), serde_json::json!({
                "snapshot": {"state": "pending"}, "settlement": {"closure": {}},
                "canonicalEnvelope": {"controlPayload": {"askId": "closed-ask"}},
            })),
        ]);
        commit(&path, "agent_bus", 0, changes).unwrap();
        let db = read_connection(&path).unwrap();
        let (result, cost) = crate::store::metrics::measure(|| pending_bus_ask_refs(&db).unwrap());
        assert_eq!(result, (["linked".into()].into(), ["job-id".into()].into()));
        assert_eq!(cost.rows_visited, 2, "reference refresh visited unrelated Bus history");
        drop(db);

        // A reader can still open a predecessor's database before any
        // writer has installed the new index.
        let writer = connection(&path).unwrap();
        writer.execute_batch("DROP INDEX IF EXISTS agent_bus_admission_references").unwrap();
        drop(writer);
        let db = read_connection(&path).unwrap();
        assert_eq!(pending_bus_ask_refs(&db).unwrap(), result);
        drop(db);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn wake_into_turn_seeks_both_keys_and_reads_an_older_database() {
        let root = std::env::temp_dir().join(format!("wake-plan-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let path = root.join(DATABASE_FILE);
        let message = |id: &str, to: &str, turn: &str| RowChange::Put {
            collection: "message".into(),
            key: id.into(),
            value: serde_json::to_vec(&serde_json::json!({
                "ownerCutexSessionId": "ledger-owner",
                "snapshot": {"toCutexSessionId": to}, "meta": {"contextTurnId": turn}
            })).unwrap(),
        };
        commit(&path, "agent_bus", 0, vec![
            message("first", "recipient", "turn"),
            message("second", "recipient", "turn"),
            message("other-turn", "recipient", "elsewhere"),
            message("other-recipient", "elsewhere", "turn"),
        ]).unwrap();
        let db = connection(&path).unwrap();
        let sql = wake_query(&db).unwrap();
        let plan = db.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap()
            .query_map(["recipient", "turn"], |row| row.get::<_, String>(3)).unwrap()
            .collect::<rusqlite::Result<Vec<_>>>().unwrap();
        assert!(plan.iter().any(|line| line.contains("SEARCH") && line.contains("agent_bus_wake_turn")
            && line.matches("=?").count() >= 2), "{plan:?}");
        let rows = wake_rows(&db, "recipient", "turn").unwrap();
        assert_eq!(rows.keys().map(|(_, key)| key.as_str()).collect::<Vec<_>>(), ["first", "second"]);
        db.execute_batch("DROP INDEX agent_bus_wake_turn").unwrap();
        assert_eq!(wake_rows(&db, "recipient", "turn").unwrap(), rows);
        assert!(wake_rows(&db, "recipient", "missing").unwrap().is_empty());
        drop(db);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn receipt_lookup_seeks_open_and_closed_rows_by_recipient() {
        let root = std::env::temp_dir().join(format!("receipt-plan-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let db = connection(&root.join(DATABASE_FILE)).unwrap();
        let sql = receipt_query(&db).unwrap();
        let plan = db.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap()
            .query_map(["recipient"], |row| row.get::<_, String>(3)).unwrap()
            .collect::<rusqlite::Result<Vec<_>>>().unwrap();
        for index in ["agent_bus_admission_recipient", "agent_bus_closed_receipt_recipient"] {
            assert!(plan.iter().any(|line| line.contains("SEARCH") && line.contains(index)), "{plan:?}");
            db.execute_batch(&format!("DROP INDEX {index}")).unwrap();
            assert!(recipient_recovery_rows(&db, "recipient").unwrap().is_empty());
        }
        drop(db);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn pa_member_reply_uses_pair_indexes_and_selects_one_delivered_message() {
        let root = std::env::temp_dir().join(format!("cutex-contact-index-{}", uuid::Uuid::new_v4()));
        let path = root.join(DATABASE_FILE);
        let mut rows = Vec::new();
        for (id, sender, state, time) in [
            ("first", "pa", "delivered", 1), ("second", "pa", "delivered", 2),
            ("third", "pa", "delivered", 2), ("pending", "pa", "queued", 3),
            ("other", "another", "delivered", 4),
        ] {
            let value = serde_json::json!({"ownerCutexSessionId":"member","snapshot":{"state":state},
                "canonicalEnvelope":{"createdAtEpochSecs":time,"controlPayload":{"peerId":"host","senderId":sender,
                    "grantProof":{"operation":id,"member":{"sender":sender}}}}});
            rows.push(RowChange::Put { collection:"message".into(), key:id.into(), value:serde_json::to_vec(&value).unwrap() });
        }
        let local = serde_json::json!({"ownerCutexSessionId":"member","snapshot":{"state":"delivered","fromCutexSessionId":"pa"},
            "meta":{"facts":{"assistantProject":"project"}}});
        rows.push(RowChange::Put { collection:"message".into(), key:"local".into(), value:serde_json::to_vec(&local).unwrap() });
        commit(&path,"agent_bus",0,rows).unwrap();
        let db = connection(&path).unwrap();
        for (contact, index, expected) in [
            (AssistantContact::Local("project"), "agent_bus_pa_local", "local"),
            (AssistantContact::Peer("host"), "agent_bus_pa_peer", "third"),
        ] {
            let sql = format!("EXPLAIN QUERY PLAN {}", contact.selection(&db).unwrap());
            let plan = db.prepare(&sql).unwrap().query_map(params!["member","pa","scope"], |row| row.get::<_,String>(3))
                .unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap().join(" ");
            assert!(plan.contains("SEARCH") && plan.contains(index) && !plan.contains("TEMP B-TREE"), "{plan}");
            let selected = contact.rows(&db,"pa","member").unwrap();
            assert_eq!(selected.len(), 1);
            assert_eq!(selected.keys().next().unwrap().1, expected);
            assert!(contact.rows(&db,"pa","stranger").unwrap().is_empty());
        }
        assert!(AssistantContact::Local("another").rows(&db,"pa","member").unwrap().is_empty());
        assert!(AssistantContact::Peer("elsewhere").rows(&db,"pa","member").unwrap().is_empty());
        drop(db);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn pending_notice_keys_use_requester_time_and_role_ask_indexes() {
        let root = std::env::temp_dir().join(format!("cutex-notice-index-{}", uuid::Uuid::new_v4()));
        let path = root.join(DATABASE_FILE);
        let mut rows = Vec::new();
        for n in 0..500 {
            rows.push(RowChange::Put { collection:"deliveries".into(), key:format!("unrelated-{n}"),
                value:serde_json::to_vec(&serde_json::json!({"state":"pending","requesterCutexSessionId":"other","askId":"other-ask","createdAt":"2026-11-09T00:00:00Z"})).unwrap() });
        }
        for (id,recipient,ask,state,time) in [
            ("mine","caller","own","pending","2026-11-09T00:00:00Z"),
            ("role","former","role-ask","pending","2026-11-09T11:00:00+11:00"),
            ("queued","caller","own","queuedAsEvent","2026-11-09T00:00:00Z"),
        ] {
            rows.push(RowChange::Put {collection:"deliveries".into(),key:id.into(),value:serde_json::to_vec(&serde_json::json!({"state":state,"requesterCutexSessionId":recipient,"askId":ask,"createdAt":time})).unwrap()});
        }
        commit(&path,"asks",0,rows).unwrap();
        let db = connection(&path).unwrap();
        assert_eq!(pending_notice_keys(&db,"caller",&[],None).unwrap(),vec!["mine"]);
        assert_eq!(pending_notice_keys(&db,"caller",&["role-ask".into()],Some("2026-11-09T00:00:00.0001Z")).unwrap(),vec!["mine","role"]);
        assert!(pending_notice_keys(&db,"caller",&["role-ask".into()],Some("2026-11-08T00:00:00Z")).unwrap().is_empty());
        for (index,field) in [("asks_pending_notice_requester","requesterCutexSessionId"),("asks_pending_notice_ask","askId")] {
            let sql=format!("EXPLAIN QUERY PLAN SELECT row_key FROM hot_store_rows INDEXED BY {index} WHERE {ASK_PENDING_NOTICE} AND json_extract(CAST(value_json AS TEXT),'$.{field}')=?1 AND {ASK_NOTICE_TIME}<?2");
            let plan=db.prepare(&sql).unwrap().query_map(params!["caller",1.0e100],|row|row.get::<_,String>(3)).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap().join(" ");
            assert!(plan.contains("SEARCH") && plan.contains(index),"{plan}");
        }
        drop(db);
        let _=std::fs::remove_dir_all(root);
    }

    #[test]
    fn selected_rows_and_generation_share_one_wal_snapshot() {
        let root =
            std::env::temp_dir().join(format!("cutex-selected-snapshot-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let path = root.join(DATABASE_FILE);
        let put = |value: &[u8]| RowChange::Put {
            collection: "row".into(),
            key: "key".into(),
            value: value.to_vec(),
        };
        commit(&path, "fixture", 0, vec![put(b"old")]).unwrap();
        let observed = verified_snapshot(&path, "fixture", |db, generation| {
            commit(&path, "fixture", 1, vec![put(b"new")])?;
            Ok((generation, verified_row(db, "fixture", "row", "key")?))
        })
        .unwrap()
        .unwrap();
        assert_eq!(observed, (1, Some(b"old".to_vec())));
        assert_eq!(generation(&path, "fixture").unwrap(), Some(2));
        assert_eq!(
            verified_snapshot(&path, "fixture", |db, _| verified_row(
                db, "fixture", "row", "key"
            ))
            .unwrap()
            .unwrap(),
            Some(b"new".to_vec())
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn corrupt_legacy_and_unverified_partial_rows_are_never_accepted() {
        let root = std::env::temp_dir().join(format!("cutex-hot-store-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let db_path = root.join(DATABASE_FILE);
        let legacy = root.join("legacy.json");
        std::fs::write(&legacy, b"{truncated").unwrap();
        assert!(load_or_migrate(
            &db_path,
            "fixture",
            &legacy,
            |bytes| serde_json::from_slice::<Rows>(bytes).map_err(Into::into),
            |_| Ok(()),
        )
        .is_err());
        assert_eq!(generation(&db_path, "fixture").unwrap(), None);

        let db = connection(&db_path).unwrap();
        db.execute(
            "INSERT INTO hot_store_meta(store, format_version, generation, verified) VALUES ('fixture', 1, 9, 0)",
            [],
        ).unwrap();
        db.execute(
            "INSERT INTO hot_store_rows(store, collection, row_key, value_json) VALUES ('fixture', 'old', 'partial', x'31')",
            [],
        ).unwrap();
        drop(db);
        let expected = Rows::from([(("new".into(), "complete".into()), b"1".to_vec())]);
        std::fs::write(&legacy, b"{\"complete\":true}").unwrap();
        let loaded = load_or_migrate(
            &db_path,
            "fixture",
            &legacy,
            |bytes| {
                let value: serde_json::Value = serde_json::from_slice(bytes)?;
                anyhow::ensure!(value["complete"] == true, "fixture incomplete");
                Ok(expected.clone())
            },
            |_| Ok(()),
        )
        .unwrap();
        assert_eq!(loaded.rows, expected);
        assert_eq!(loaded.generation, 1);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn overlapping_polls_keep_both_readers_warm_and_see_new_wal_commits() -> anyhow::Result<()> {
        let root = std::env::temp_dir().join(format!("cutex-hot-readers-{}", uuid::Uuid::new_v4()));
        let path = root.join(DATABASE_FILE);
        let writer = connection(&path)?;
        let put = |n: u8| RowChange::Put {
            collection: "c".into(), key: "k".into(), value: vec![b'0' + n],
        };
        commit(&path, "fixture", 0, vec![put(1)])?;
        let slot = Mutex::new(Default::default());
        // Nested checkout forces overlap without relying on thread timing.
        // cache_size marks the connection without modifying the database.
        let poll = |expected| read_from_slot(&slot, &path, |a| {
            assert!(slot.try_lock().is_ok());
            read_from_slot(&slot, &path, |b| {
                for db in [a, b] {
                    if expected == 1 {
                        db.pragma_update(None, "cache_size", -123)?;
                    } else {
                        let size: i64 = db.query_row("PRAGMA cache_size", [], |row| row.get(0))?;
                        assert_eq!(size, -123, "overlapping poll lost a warm reader");
                    }
                    assert_eq!(meta(db, "fixture")?, Some((expected, true)));
                }
                Ok(Some(()))
            })
        });
        assert_eq!(poll(1)?, Some(()));
        commit(&path, "fixture", 1, vec![put(2)])?;
        assert_eq!(poll(2)?, Some(()));
        assert_eq!(slot.lock().unwrap().len(), 2);
        let failure = read_from_slot::<()>(&slot, &path, |_| anyhow::bail!("discard me"));
        assert!(failure.is_err());
        assert_eq!(slot.lock().unwrap().len(), 1);
        read_from_slot(&slot, &path, |db| {
            db.execute_batch("BEGIN")?;
            Ok(Some(()))
        })?;
        assert!(slot.lock().unwrap().is_empty());
        drop(slot);
        drop(writer);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn generation_cas_prevents_cross_process_lost_update() {
        let root = std::env::temp_dir().join(format!("cutex-hot-cas-{}", uuid::Uuid::new_v4()));
        let db = root.join(DATABASE_FILE);
        let put = |key: &str| RowChange::Put {
            collection: "c".into(),
            key: key.into(),
            value: b"1".to_vec(),
        };
        assert_eq!(commit(&db, "fixture", 0, vec![put("a")]).unwrap(), 1);
        assert_eq!(cached_generation(&db, "fixture").unwrap(), Some(1));
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let writers = ["b", "c"].map(|key| {
            let db = db.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                commit(
                    &db,
                    "fixture",
                    1,
                    vec![RowChange::Put {
                        collection: "c".into(),
                        key: key.into(),
                        value: b"1".to_vec(),
                    }],
                )
                .map(|_| key)
            })
        });
        let results = writers.map(|writer| writer.join().unwrap());
        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        let loser = results.into_iter().find_map(Result::err).unwrap();
        assert!(loser.to_string().contains("generation changed"));
        assert_eq!(
            cached_generation(&db, "fixture").unwrap(),
            Some(2),
            "the reused reader observes another connection's WAL commit",
        );
        let missing = if verified_rows(&db, "fixture")
            .unwrap()
            .unwrap()
            .rows
            .contains_key(&("c".into(), "b".into()))
        {
            "c"
        } else {
            "b"
        };
        assert_eq!(commit(&db, "fixture", 2, vec![put(missing)]).unwrap(), 3);
        let rows = verified_rows(&db, "fixture").unwrap().unwrap().rows;
        assert!(rows.contains_key(&("c".into(), "a".into())));
        assert!(rows.contains_key(&("c".into(), "b".into())));
        assert!(rows.contains_key(&("c".into(), "c".into())));
        assert_eq!(cached_generation(&db, "fixture").unwrap(), Some(3));
        clear_cached_generation();
        std::fs::remove_dir_all(root).unwrap();
    }
}

const MANAGEMENT_START_ROWS: &str = "store='agent_bus' AND collection='message' AND json_extract(CAST(value_json AS TEXT),'$.canonicalEnvelope.controlType') IS NOT NULL";
const SETTLEMENT_OUTBOX_ROWS: &str = "store='agent_bus' AND collection='message' AND json_array_length(CAST(value_json AS TEXT),'$.settlement.pendingSessions')>0 AND json_extract(CAST(value_json AS TEXT),'$.settlement.closure') IS NOT NULL";

fn existing_index(db: &Connection, name: &str) -> anyhow::Result<bool> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='index' AND name=?1)",[name],|row|row.get(0))?)
}

const CONTEXT_TURN: &str = "json_extract(CAST(value_json AS TEXT),'$.meta.contextTurnId')";

fn wake_query(db: &Connection) -> anyhow::Result<String> {
    let index = if existing_index(db, "agent_bus_wake_turn")? {
        " INDEXED BY agent_bus_wake_turn"
    } else { "" };
    // Use snapshot.toCutexSessionId, not the ledger owner. Sender evidence
    // can also come from a peer or alarm, so leave authentication to Rust.
    Ok(format!(
        "SELECT row_key,value_json FROM hot_store_rows{index} WHERE {BUS_MESSAGE_ROWS}
         AND {CONTEXT_TURN} IS NOT NULL AND {ADMISSION_RECIPIENT}=?1 AND {CONTEXT_TURN}=?2"
    ))
}

pub(super) fn wake_rows(db: &Connection, recipient: &str, turn: &str) -> anyhow::Result<Rows> {
    let mut stmt = db.prepare(&wake_query(db)?)?;
    let rows = stmt.query_map(params![recipient, turn], |row| {
        Ok((("message".into(), row.get(0)?), row.get(1)?))
    })?.collect::<rusqlite::Result<Rows>>()?;
    note_bus_rows("agent_bus", rows.len(), rows.values().map(Vec::len).sum());
    Ok(rows)
}

const BUS_MESSAGE_ROWS: &str = "store='agent_bus' AND collection='message'";
const BUS_HISTORY_RECEIVER: &str = "json_extract(CAST(value_json AS TEXT),'$.ownerCutexSessionId')";
const BUS_HISTORY_SENDER: &str = "json_extract(CAST(value_json AS TEXT),'$.snapshot.fromCutexSessionId')";
const PA_PROJECT: &str = "json_extract(CAST(value_json AS TEXT),'$.meta.facts.assistantProject')";
const PA_PEER_SENDER: &str = "json_extract(CAST(value_json AS TEXT),'$.canonicalEnvelope.controlPayload.senderId')";
const PA_PEER_ID: &str = "json_extract(CAST(value_json AS TEXT),'$.canonicalEnvelope.controlPayload.peerId')";
const PA_PEER_ORDER: &str = "json_extract(CAST(value_json AS TEXT),'$.canonicalEnvelope.createdAtEpochSecs') DESC,
    json_extract(CAST(value_json AS TEXT),'$.canonicalEnvelope.controlPayload.grantProof.operation') DESC";
const PA_LOCAL_ROWS: &str = "store='agent_bus' AND collection='message'
    AND json_extract(CAST(value_json AS TEXT),'$.snapshot.state')='delivered'
    AND json_extract(CAST(value_json AS TEXT),'$.meta.facts.assistantProject') IS NOT NULL";
const PA_PEER_ROWS: &str = "store='agent_bus' AND collection='message'
    AND json_extract(CAST(value_json AS TEXT),'$.snapshot.state')='delivered'
    AND json_extract(CAST(value_json AS TEXT),'$.canonicalEnvelope.controlPayload.grantProof.member.sender') IS NOT NULL";

pub(super) enum AssistantContact<'a> {
    Local(&'a str),
    Peer(&'a str),
}

impl AssistantContact<'_> {
    fn selection(&self, db: &Connection) -> anyhow::Result<String> {
        let (name, rows, sender, scope, order) = match self {
            Self::Local(_) => ("agent_bus_pa_local", PA_LOCAL_ROWS, BUS_HISTORY_SENDER, PA_PROJECT, String::new()),
            Self::Peer(_) => ("agent_bus_pa_peer", PA_PEER_ROWS, PA_PEER_SENDER, PA_PEER_ID, format!("ORDER BY {PA_PEER_ORDER}")),
        };
        let index = if existing_index(db, name)? { name } else { "agent_bus_history_received" };
        Ok(format!("SELECT row_key,value_json FROM hot_store_rows INDEXED BY {index}
            WHERE {rows} AND {BUS_HISTORY_RECEIVER}=?1 AND {sender}=?2 AND {scope}=?3 {order} LIMIT 1"))
    }

    pub(super) fn rows(&self, db: &Connection, assistant: &str, member: &str) -> anyhow::Result<Rows> {
        let scope = match self { Self::Local(project) => project, Self::Peer(peer) => peer };
        let mut stmt = db.prepare(&self.selection(db)?)?;
        let rows = stmt.query_map(params![member, assistant, scope], |row| {
            Ok((("message".into(), row.get(0)?), row.get(1)?))
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }
}

/// The most recent messages are enough to decide whether an artifact note
/// can merge. A gap outside this window starts a separate range.
pub(super) fn bus_recent_artifact_rows(db: &Connection, recipient: &str, topic: &str) -> anyhow::Result<Rows> {
    let index = if existing_index(db, "agent_bus_history_recent_received")? {
        " INDEXED BY agent_bus_history_recent_received"
    } else { "" };
    let query = format!(
        "SELECT row_key,value_json FROM (
             SELECT row_key,value_json FROM hot_store_rows{index}
             WHERE {BUS_MESSAGE_ROWS} AND {BUS_HISTORY_RECEIVER}=?1
             ORDER BY {BUS_QUEUED_AT} DESC,row_key DESC LIMIT 256
         ) WHERE instr(CAST(value_json AS TEXT), ?2)>0"
    );
    let mut stmt = db.prepare(&query)?;
    let rows = stmt.query_map(params![recipient, topic], |row| {
        Ok((("message".into(), row.get(0)?), row.get(1)?))
    })?;
    Ok(rows.collect::<Result<_, _>>()?)
}

const BUS_QUEUED_AT: &str = "json_extract(CAST(value_json AS TEXT),'$.queuedAt')";

/// Read both directions, or just the requested direction, in the caller's WAL snapshot.
pub(super) fn bus_history_rows(
    db: &Connection,
    received_by: Option<&str>,
    sent_by: Option<&str>,
) -> anyhow::Result<Rows> {
    let mut rows = Rows::new();
    for (session, field, name) in [
        (received_by, BUS_HISTORY_RECEIVER, "agent_bus_history_received"),
        (sent_by, BUS_HISTORY_SENDER, "agent_bus_history_sent"),
    ] {
        let Some(session) = session else { continue };
        // A verified database from an older build is readable even before a
        // normal writer has installed the indexes.
        let index = if existing_index(db, name)? { format!(" INDEXED BY {name}") } else { String::new() };
        let mut query = db.prepare(&format!(
            "SELECT row_key,value_json FROM hot_store_rows{index} WHERE {BUS_MESSAGE_ROWS} AND {field}=?1"
        ))?;
        let mut selected = query.query([session])?;
        while let Some(row) = selected.next()? {
            rows.insert(("message".into(), row.get(0)?), row.get(1)?);
        }
    }
    note_bus_rows("agent_bus", rows.len(), rows.values().map(Vec::len).sum());
    Ok(rows)
}

pub(crate) fn management_start_rows(db: &Connection, sender: &str, control: &str) -> anyhow::Result<Rows> {
    let index = if existing_index(db,"agent_bus_management_starts")? {" INDEXED BY agent_bus_management_starts"} else {""};
    let sql = format!("SELECT collection,row_key,value_json FROM hot_store_rows{index} WHERE {MANAGEMENT_START_ROWS}
        AND json_extract(CAST(value_json AS TEXT),'$.canonicalEnvelope.controlType')=?1
        AND json_extract(CAST(value_json AS TEXT),'$.canonicalEnvelope.from')=?2 ORDER BY row_key");
    let mut query = db.prepare(&sql)?;
    let rows = query.query_map(params![control,sender],|row|Ok(((row.get(0)?,row.get(1)?),row.get(2)?)))?.collect::<rusqlite::Result<Rows>>()?;
    note_bus_rows("agent_bus",rows.len(),rows.values().map(Vec::len).sum());
    Ok(rows)
}

pub(crate) fn settlement_outbox_rows(db: &Connection) -> anyhow::Result<Rows> {
    let index = if existing_index(db,"agent_bus_settlement_outbox")? {" INDEXED BY agent_bus_settlement_outbox"} else {""};
    let sql = format!("SELECT collection,row_key,value_json FROM hot_store_rows{index} WHERE {SETTLEMENT_OUTBOX_ROWS} ORDER BY row_key");
    let mut query = db.prepare(&sql)?;
    let rows = query.query_map([],|row|Ok(((row.get(0)?,row.get(1)?),row.get(2)?)))?.collect::<rusqlite::Result<Rows>>()?;
    note_bus_rows("agent_bus",rows.len(),rows.values().map(Vec::len).sum());
    Ok(rows)
}

// julianday is only a conservative prefilter. Equal millisecond buckets and
// unsupported/invalid RFC3339 forms are retained for the exact Rust predicate.
// The shape guard also prevents SQLite dynamic words (now/subsec) from making
// an expression index reject legacy timestamps that Rust previously skipped.
const FINISHED_TIME: &str = "IFNULL(CASE WHEN json_extract(CAST(value_json AS TEXT),'$.updatedAt') GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9][Tt]*' THEN julianday(json_extract(CAST(value_json AS TEXT),'$.updatedAt')) ELSE NULL END,-1.0e100)";
const FINISHED_ROWS: &str = "store='agent_bus' AND collection='message' AND json_extract(CAST(value_json AS TEXT),'$.snapshot.state') IN ('delivered','inbox_accepted','quarantined','discarded','failed','continuation_handoff') AND json_extract(CAST(value_json AS TEXT),'$.settlement') IS NULL AND (json_extract(CAST(value_json AS TEXT),'$.snapshot.presentation') IS NULL OR json_extract(CAST(value_json AS TEXT),'$.snapshot.presentation.receipt') IS NOT NULL)";

pub(crate) fn finished_message_rows(db: &Connection, cutoff: chrono::DateTime<chrono::Utc>) -> anyhow::Result<Rows> {
    let index = if existing_index(db,"agent_bus_finished_time_v2")? {" INDEXED BY agent_bus_finished_time_v2"} else {""};
    let sql = format!("SELECT collection,row_key,value_json FROM hot_store_rows{index} WHERE {FINISHED_ROWS} AND {FINISHED_TIME}<=IFNULL(julianday(?1),1.0e100) ORDER BY row_key");
    let mut query = db.prepare(&sql)?;
    let rows = query.query_map([cutoff.to_rfc3339()],|row|Ok(((row.get(0)?,row.get(1)?),row.get(2)?)))?.collect::<rusqlite::Result<Rows>>()?;
    note_bus_rows("agent_bus",rows.len(),rows.values().map(Vec::len).sum());
    Ok(rows)
}

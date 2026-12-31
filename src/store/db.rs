//! SQLite engine of the store layer: one `StoreDb` per domain file, a single
//! writer connection, pooled read connections, and the common tables
//! (instance id, per-store head, change log, outbox, migrations).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak};
use std::time::Duration;

use anyhow::Context;
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};

use super::domain::{DomainKind, TxDomain};
use super::keyed::{ChangeKind, PageBudget, Scope, MAX_CHANGE_SUMMARY_BYTES};
use super::manifest::StoreSpec;
use super::metrics::{self, OpCounts};
use super::outbox::OutboxItem;
use super::{notify, Epoch, Revision, Seq};

/// Longest row key the layer accepts (keys are not bodies).
pub const MAX_KEY_BYTES: usize = 1024;
const READER_POOL: usize = 4;
pub(crate) const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS store_instance (
  singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
  instance_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS store_head (
  store TEXT PRIMARY KEY,
  epoch INTEGER NOT NULL,
  seq INTEGER NOT NULL,
  low_water INTEGER NOT NULL,
  change_bytes INTEGER NOT NULL,
  schema_version INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS store_changes (
  store TEXT NOT NULL,
  seq INTEGER NOT NULL,
  scope TEXT NOT NULL,
  row_key TEXT NOT NULL,
  revision INTEGER NOT NULL,
  kind INTEGER NOT NULL,
  summary BLOB,
  PRIMARY KEY (store, seq)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS store_changes_scope ON store_changes (store, scope, seq);
CREATE TABLE IF NOT EXISTS store_outbox (
  id INTEGER PRIMARY KEY,
  store TEXT NOT NULL,
  topic TEXT NOT NULL,
  idem_key TEXT NOT NULL,
  payload BLOB NOT NULL,
  commit_seq INTEGER NOT NULL,
  claimed_until INTEGER,
  UNIQUE (topic, idem_key)
);
CREATE INDEX IF NOT EXISTS store_outbox_topic ON store_outbox (topic, id);
CREATE TABLE IF NOT EXISTS store_migrations (
  store TEXT NOT NULL,
  version INTEGER NOT NULL,
  applied_at TEXT NOT NULL,
  source_fingerprint TEXT,
  PRIMARY KEY (store, version)
);
CREATE TABLE IF NOT EXISTS store_kv (
  store TEXT NOT NULL,
  scope TEXT NOT NULL,
  row_key TEXT NOT NULL,
  revision INTEGER NOT NULL,
  seq INTEGER NOT NULL,
  value BLOB NOT NULL,
  PRIMARY KEY (store, scope, row_key)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS store_kv_index (
  store TEXT NOT NULL,
  index_name TEXT NOT NULL,
  scope TEXT NOT NULL,
  index_key TEXT NOT NULL,
  row_key TEXT NOT NULL,
  PRIMARY KEY (store, index_name, scope, index_key, row_key)
) WITHOUT ROWID;
";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoreHead {
    pub epoch: Epoch,
    pub seq: Seq,
    /// Changes with `seq <= low_water` were pruned from the transport log.
    pub low_water: Seq,
    pub schema_version: u32,
}

mod writer;
#[cfg(test)]
mod open_tests;

pub struct StoreDb {
    domain: &'static TxDomain,
    path: PathBuf,
    instance: String,
    writer: writer::Writer,
    readers: Mutex<Vec<Connection>>,
    // Keep the path slot discoverable for exactly as long as this database
    // or an opener still needs it. The reverse link is weak.
    _slot: Arc<OpenSlot>,
}

type OpenSlot = Mutex<Weak<StoreDb>>;
static OPEN: OnceLock<Mutex<HashMap<PathBuf, Weak<OpenSlot>>>> = OnceLock::new();

fn open_slot(path: &Path) -> Arc<OpenSlot> {
    let mut slots = lock(OPEN.get_or_init(Default::default));
    if let Some(slot) = slots.get(path).and_then(Weak::upgrade) {
        return slot;
    }
    slots.retain(|_, slot| slot.strong_count() > 0);
    let slot = Arc::new(Mutex::new(Weak::new()));
    slots.insert(path.to_path_buf(), Arc::downgrade(&slot));
    slot
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn open_connection(path: &Path) -> anyhow::Result<Connection> {
    let db = Connection::open(path)
        .with_context(|| format!("open store database: {}", path.display()))?;
    db.busy_timeout(BUSY_TIMEOUT)?;
    db.pragma_update(None, "foreign_keys", true)?;
    Ok(db)
}

fn enable_wal(db: &Connection) -> anyhow::Result<()> {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        match db.pragma_update(None, "journal_mode", "WAL") {
            Ok(()) => return Ok(()),
            Err(error) => {
                let contention = matches!(&error, rusqlite::Error::SqliteFailure(code, _)
                    if matches!(code.code, rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked));
                // WAL promotion can return BUSY immediately despite busy_timeout.
                // Retry this idempotent pragma only; transaction semantics stay intact.
                if !contention || std::time::Instant::now() >= deadline {
                    return Err(error).context("promote store database to WAL");
                }
                std::thread::sleep(Duration::from_millis(25));
            }
        }
    }
}

fn to_i64(value: u64, what: &str) -> anyhow::Result<i64> {
    i64::try_from(value).with_context(|| format!("{what} overflow"))
}

fn to_u64(value: i64, what: &str) -> anyhow::Result<u64> {
    u64::try_from(value).with_context(|| format!("negative {what}"))
}

fn fresh_epoch() -> Epoch {
    let bytes = uuid::Uuid::new_v4().into_bytes();
    let value = u64::from_le_bytes(bytes[..8].try_into().expect("8 bytes")) & (i64::MAX as u64);
    Epoch(value.max(1))
}

/// Contention at the two non-blocking writer boundaries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteBusy { LocalWriter, Sqlite }

/// A connection queued outside every other lock. This owns no transaction.
pub(crate) struct WriterTurn<'a>(&'a StoreDb, crate::platform::lock_accounting::runtime::Timed<writer::Lease<'a>>);

impl StoreDb {
    /// Open (or reuse) the domain database under the cutex home.
    pub fn open(domain: &'static TxDomain, home: &Path) -> anyhow::Result<Arc<StoreDb>> {
        anyhow::ensure!(
            domain.kind == DomainKind::Sqlite,
            "store domain {} is not a SQLite domain",
            domain.id
        );
        anyhow::ensure!(domain.id != super::domain::MAINTENANCE_INBOX.id,
            "maintenance inbox must open under its detached root");
        Self::open_at(domain, &home.join(domain.path))
    }

    /// Open (or reuse) a domain database at an explicit path (tests, kit tools).
    pub fn open_at(domain: &'static TxDomain, path: &Path) -> anyhow::Result<Arc<StoreDb>> {
        // Release the registry before waiting or touching the filesystem.
        // On failure the slot unlocks with no published handle, so the next
        // same-path caller can retry from scratch.
        let slot = open_slot(path);
        let mut current = lock(&slot);
        if let Some(existing) = current.upgrade() {
            anyhow::ensure!(
                existing.domain.id == domain.id,
                "{} is already open as domain {}",
                path.display(),
                existing.domain.id
            );
            return Ok(existing);
        }
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("create store directory: {}", parent.display()))?;
        }
        let writer = open_connection(path)?;
        enable_wal(&writer)?;
        writer.pragma_update(None, "synchronous", "FULL")?;
        writer.execute_batch(SCHEMA)?;
        #[cfg(test)]
        let mut writer = writer;
        #[cfg(test)]
        let controlled = open_tests::watch_instance_insert(&mut writer)?;
        writer.execute(
            "INSERT OR IGNORE INTO store_instance(singleton, instance_id) VALUES (1, ?1)",
            [uuid::Uuid::new_v4().to_string()],
        )?;
        #[cfg(test)]
        if controlled {
            writer.busy_timeout(BUSY_TIMEOUT)?;
        }
        let instance: String = writer.query_row(
            "SELECT instance_id FROM store_instance WHERE singleton = 1",
            [],
            |row| row.get(0),
        )?;
        let db = Arc::new(StoreDb {
            domain,
            path: path.to_path_buf(),
            instance,
            writer: writer::Writer::new(writer, domain.id == super::domain::OWNER_INPUT.id),
            readers: Mutex::new(Vec::new()),
            _slot: Arc::clone(&slot),
        });
        *current = Arc::downgrade(&db);
        Ok(db)
    }

    pub fn domain(&self) -> &'static TxDomain {
        self.domain
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Host instance identity of this database; pinned in every cursor.
    pub fn instance_id(&self) -> &str {
        &self.instance
    }

    /// Make sure `spec` has a head row (fresh epoch on first use) and record
    /// its layer schema version. Idempotent.
    pub fn register(&self, spec: &'static StoreSpec) -> anyhow::Result<StoreHead> {
        self.write(|tx| tx.ensure_head(spec))
    }

    /// One deferred transaction: every read inside sees one WAL snapshot.
    pub fn read<T>(&self, f: impl FnOnce(&ReadTx<'_>) -> anyhow::Result<T>) -> anyhow::Result<T> {
        let pooled = lock(&self.readers).pop();
        let mut connection = match pooled {
            Some(connection) => connection,
            None => open_connection(&self.path)?,
        };
        let result = (|| {
            let tx = connection.transaction_with_behavior(TransactionBehavior::Deferred)?;
            let value = f(&ReadTx { sql: &tx })?;
            tx.commit()?;
            Ok(value)
        })();
        let mut readers = lock(&self.readers);
        if readers.len() < READER_POOL && connection.is_autocommit() {
            readers.push(connection);
        }
        result
    }

    /// `BEGIN IMMEDIATE` on the single writer. Never wait on runtimes or the
    /// network inside `f`. Subscribers are woken after the commit.
    pub fn write<T>(&self, f: impl FnOnce(&mut WriteTx<'_>) -> anyhow::Result<T>) -> anyhow::Result<T> {
        self.write_guarded(f, None::<fn() -> anyhow::Result<()>>)
    }

    /// After pruning, the guard must use try-lock only. The writer and Bus
    /// already precede authority/session here, reversing the lifecycle order.
    /// Any contention must abort. Hold evidence through COMMIT, not notification.
    pub(crate) fn write_guarded<T, G>(
        &self,
        f: impl FnOnce(&mut WriteTx<'_>) -> anyhow::Result<T>,
        guard: Option<impl FnOnce() -> anyhow::Result<G>>,
    ) -> anyhow::Result<T> {
        let wait = crate::platform::lock_accounting::runtime::Wait::start();
        self.write_with_connection(wait.guard(self.writer.take(), "sqlite_writer"), BUSY_TIMEOUT, f, guard)
    }

    /// Admission paths that already hold another store must defer if either
    /// the local writer or a peer process holds the SQLite write slot.
    pub(crate) fn try_write<T>(&self, f: impl FnOnce(&mut WriteTx<'_>) -> anyhow::Result<T>) -> anyhow::Result<Option<T>> {
        self.try_write_detailed(f).map(Result::ok)
    }

    pub(crate) fn try_write_detailed<T>(&self, f: impl FnOnce(&mut WriteTx<'_>) -> anyhow::Result<T>) -> anyhow::Result<Result<T, WriteBusy>> {
        self.write_reservation(Duration::ZERO, || {}, f)
    }

    pub(crate) fn write_reservation<T>(&self, budget: Duration, acquired: impl FnOnce(),
        f: impl FnOnce(&mut WriteTx<'_>) -> anyhow::Result<T>,
    ) -> anyhow::Result<Result<T, WriteBusy>> {
        let wait = crate::platform::lock_accounting::runtime::Wait::start();
        let connection = self.writer.acquire(budget).map(|g| wait.guard(g, "sqlite_writer"));
        acquired();
        let Some(connection) = connection else { return Ok(Err(WriteBusy::LocalWriter)); };
        match self.write_with_connection(connection, Duration::ZERO, f, None::<fn() -> anyhow::Result<()>>) {
            Ok(value) => Ok(Ok(value)),
            Err(error) if error.downcast_ref::<rusqlite::Error>().is_some_and(|error| {
                matches!(error, rusqlite::Error::SqliteFailure(code, _)
                    if matches!(code.code, rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked))
            }) => Ok(Err(WriteBusy::Sqlite)),
            Err(error) => Err(error),
        }
    }

    /// Only an unstarted transaction can be retried by a caller that
    /// releases other locks. BUSY from the body, pruning or COMMIT is a
    /// terminal error, even if a different database caused the contention.
    pub(crate) fn try_begin_write<T>(
        &self, f: impl FnOnce(&mut WriteTx<'_>) -> anyhow::Result<T>,
    ) -> anyhow::Result<Result<T, WriteBusy>> {
        self.try_begin_on_turn(None, f)
    }

    pub(crate) fn wait_for_turn(&self) -> WriterTurn<'_> {
        let wait = crate::platform::lock_accounting::runtime::Wait::start();
        WriterTurn(self, wait.guard(self.writer.take(), "sqlite_writer"))
    }

    pub(crate) fn try_begin_on_turn<T>(
        &self, turn: Option<WriterTurn<'_>>, f: impl FnOnce(&mut WriteTx<'_>) -> anyhow::Result<T>,
    ) -> anyhow::Result<Result<T, WriteBusy>> {
        let connection = match turn {
            Some(WriterTurn(db, lease)) => {
                anyhow::ensure!(std::ptr::eq(self, db), "writer turn belongs to a different store");
                lease
            }
            None => {
                let wait = crate::platform::lock_accounting::runtime::Wait::start();
                let Some(lease) = self.writer.acquire(Duration::ZERO) else {
                    return Ok(Err(WriteBusy::LocalWriter));
                };
                wait.guard(lease, "sqlite_writer")
            }
        };
        let mut entered = false;
        match self.write_with_connection(connection, Duration::ZERO, |tx| {
            entered = true;
            f(tx)
        }, None::<fn() -> anyhow::Result<()>>) {
            Ok(value) => Ok(Ok(value)),
            Err(error) if !entered && super::sqlite_contention::describe(&error).is_some() =>
                Ok(Err(WriteBusy::Sqlite)),
            Err(error) => Err(error),
        }
    }

    /// Blocking writers only. Drop every outer lock before calling. As in
    /// write(), local queueing is separate from the SQLite busy timeout.
    /// The probe grants no reservation: revalidate on the next attempt.
    pub(crate) fn wait_for_writer(&self, busy: WriteBusy, remaining: &mut Duration) -> anyhow::Result<()> {
        match busy {
            WriteBusy::LocalWriter => drop(self.wait_for_turn()),
            WriteBusy::Sqlite => {
                anyhow::ensure!(!remaining.is_zero(), "SQLite writer remained busy");
                // Never occupy the local slot while waiting for a peer.
                let mut probe = Connection::open_with_flags(
                    self.path(), rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
                )?;
                probe.busy_timeout(*remaining)?;
                let start = std::time::Instant::now();
                crate::platform::lock_accounting::runtime::Immediate::begin(&mut probe, "sqlite_immediate")?.rollback()?;
                *remaining = remaining.saturating_sub(start.elapsed());
            }
        }
        Ok(())
    }

    fn write_with_connection<T, G>(
        &self,
        mut connection: crate::platform::lock_accounting::runtime::Timed<writer::Lease<'_>>,
        timeout: Duration,
        f: impl FnOnce(&mut WriteTx<'_>) -> anyhow::Result<T>,
        guard: Option<impl FnOnce() -> anyhow::Result<G>>,
    ) -> anyhow::Result<T> {
        #[cfg(test)]
        let writer_at = std::time::Instant::now();
        connection.busy_timeout(timeout)?;
        let tx = crate::platform::lock_accounting::runtime::Immediate::begin(&mut connection, "sqlite_immediate")?;
        #[cfg(test)]
        let transaction_at = std::time::Instant::now();
        let mut write = WriteTx {
            sql: &tx,
            touched: Vec::new(),
        };
        let value = f(&mut write)?;
        let touched = std::mem::take(&mut write.touched);
        let mut stores: Vec<&'static StoreSpec> = Vec::new();
        for (spec, _, _) in &touched {
            if !stores.iter().any(|seen| seen.id == spec.id) {
                stores.push(spec);
            }
        }
        for spec in &stores {
            prune_changes(&tx, spec)?;
        }
        drop(write);
        #[cfg(test)]
        let mut timing = None;
        if let Some(guard) = guard {
            tx.busy_timeout(Duration::ZERO)?;
            // Spill eligible uncommitted pages now. On a fresh WAL this also
            // syncs its header and directory before locking authority/session.
            // The commit marker and FULL commit sync still require both guards.
            #[cfg(test)]
            let flush_at = std::time::Instant::now();
            tx.cache_flush()?;
            #[cfg(test)]
            let flush_elapsed = flush_at.elapsed();
            let held = guard()?;
            #[cfg(test)]
            let start = std::time::Instant::now();
            // Keep ownership of tx so even a failed COMMIT rolls back only
            // after releasing the external locks.
            let committed = tx.execute_batch("COMMIT");
            #[cfg(test)]
            {
                timing = Some((start.elapsed(), flush_elapsed, transaction_at.elapsed()));
            }
            drop(held);
            committed?;
            drop(tx);
        } else {
            tx.commit()?;
        }
        drop(connection);
        #[cfg(test)]
        if let Some((elapsed, flush, transaction)) = timing {
            let writer = writer_at.elapsed();
            eprintln!("guarded WAL COMMIT {elapsed:?} flush={flush:?} transaction={transaction:?} writer={writer:?}");
        }
        for spec in stores {
            notify::publish(
                spec.id,
                touched
                    .iter()
                    .filter(|(touched, _, _)| touched.id == spec.id)
                    .map(|(_, scope, seq)| (scope.clone(), *seq)),
            );
        }
        Ok(value)
    }
}

/// Read side of a transaction.
pub struct ReadTx<'a> {
    sql: &'a Connection,
}

/// Write side of an immediate transaction.
pub struct WriteTx<'a> {
    sql: &'a Connection,
    touched: Vec<(&'static StoreSpec, Scope, Seq)>,
}

#[derive(Clone, Debug)]
pub struct RawChange {
    pub seq: Seq,
    pub scope: String,
    pub key: String,
    pub revision: Revision,
    pub kind: ChangeKind,
    pub summary: Option<Vec<u8>>,
}

#[derive(Clone, Debug)]
pub struct RawChanges {
    pub rows: Vec<RawChange>,
    pub more: bool,
}

fn head(sql: &Connection, spec: &StoreSpec) -> anyhow::Result<Option<StoreHead>> {
    note_sql(spec, 1, 0);
    sql.query_row(
        "SELECT epoch, seq, low_water, schema_version FROM store_head WHERE store = ?1",
        [spec.id],
        |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, i64>(3)?,
            ))
        },
    )
    .optional()?
    .map(|(epoch, seq, low_water, schema_version)| {
        Ok(StoreHead {
            epoch: Epoch(to_u64(epoch, "store epoch")?),
            seq: to_u64(seq, "store seq")?,
            low_water: to_u64(low_water, "store low water")?,
            schema_version: u32::try_from(schema_version).context("store schema version")?,
        })
    })
    .transpose()
}

/// Head of a store that has never been registered: nothing to read yet.
const EMPTY_HEAD: StoreHead = StoreHead {
    epoch: Epoch(0),
    seq: 0,
    low_water: 0,
    schema_version: 0,
};

pub(crate) fn read_head(sql: &Connection, spec: &StoreSpec) -> anyhow::Result<StoreHead> {
    Ok(head(sql, spec)?.unwrap_or(EMPTY_HEAD))
}

pub(crate) fn note_sql(spec: &StoreSpec, statements: u64, rows: u64) {
    metrics::note(
        spec.id,
        OpCounts {
            sql_statements: statements,
            rows_visited: rows,
            ..OpCounts::default()
        },
    );
}

fn read_changes(
    sql: &Connection,
    spec: &StoreSpec,
    scope: &Scope,
    after: Seq,
    budget: PageBudget,
) -> anyhow::Result<RawChanges> {
    let limit = to_i64(budget.max_rows.saturating_add(1) as u64, "page rows")?;
    let after = to_i64(after, "change cursor")?;
    let mut statement;
    let mut rows = if *scope == Scope::Host {
        statement = sql.prepare_cached(
            "SELECT seq, scope, row_key, revision, kind, summary FROM store_changes
             WHERE store = ?1 AND seq > ?2 ORDER BY seq LIMIT ?3",
        )?;
        statement.query(params![spec.id, after, limit])?
    } else {
        statement = sql.prepare_cached(
            "SELECT seq, scope, row_key, revision, kind, summary FROM store_changes
             WHERE store = ?1 AND scope = ?2 AND seq > ?3 ORDER BY seq LIMIT ?4",
        )?;
        statement.query(params![spec.id, scope.encode(), after, limit])?
    };
    let mut out = Vec::new();
    let mut used = 0usize;
    let mut visited = 0u64;
    let mut more = false;
    while let Some(row) = rows.next()? {
        visited += 1;
        let key: String = row.get(2)?;
        let summary: Option<Vec<u8>> = row.get(5)?;
        let bytes = key.len() + summary.as_ref().map_or(0, Vec::len) + 32;
        if !budget.admits(out.len(), used, bytes) {
            more = true;
            break;
        }
        used += bytes;
        out.push(RawChange {
            seq: to_u64(row.get(0)?, "change seq")?,
            scope: row.get(1)?,
            key,
            revision: to_u64(row.get(3)?, "change revision")?,
            kind: ChangeKind::from_code(row.get(4)?)?,
            summary,
        });
    }
    metrics::note(
        spec.id,
        OpCounts {
            sql_statements: 1,
            rows_visited: visited,
            rows_materialized: out.len() as u64,
            bytes_read: used as u64,
            ..OpCounts::default()
        },
    );
    Ok(RawChanges { rows: out, more })
}

/// Drop the oldest transport changes beyond the store's retention budget.
/// Work is proportional to the rows removed; business rows are untouched.
fn prune_changes(sql: &Connection, spec: &StoreSpec) -> anyhow::Result<()> {
    let Some(current) = head(sql, spec)? else {
        return Ok(());
    };
    let bytes: i64 = sql.query_row(
        "SELECT change_bytes FROM store_head WHERE store = ?1",
        [spec.id],
        |row| row.get(0),
    )?;
    let mut bytes = to_u64(bytes, "change bytes")?;
    let mut low_water = current.low_water;
    let retention = spec.change_retention;
    let mut freed_rows = 0u64;
    if current.seq - low_water > retention.max_rows {
        let cutoff = current.seq - retention.max_rows;
        let freed: i64 = sql.query_row(
            "SELECT COALESCE(SUM(length(row_key) + COALESCE(length(summary), 0) + 32), 0)
             FROM store_changes WHERE store = ?1 AND seq <= ?2",
            params![spec.id, to_i64(cutoff, "cutoff")?],
            |row| row.get(0),
        )?;
        sql.execute(
            "DELETE FROM store_changes WHERE store = ?1 AND seq <= ?2",
            params![spec.id, to_i64(cutoff, "cutoff")?],
        )?;
        bytes = bytes.saturating_sub(to_u64(freed, "freed bytes")?);
        freed_rows += cutoff - low_water;
        low_water = cutoff;
    }
    while bytes > retention.max_bytes && low_water < current.seq {
        // Oldest first, in small batches, until under the byte budget.
        let mut statement = sql.prepare_cached(
            "SELECT seq, length(row_key) + COALESCE(length(summary), 0) + 32 FROM store_changes
             WHERE store = ?1 AND seq > ?2 ORDER BY seq LIMIT 256",
        )?;
        let batch: Vec<(i64, i64)> = statement
            .query_map(params![spec.id, to_i64(low_water, "low water")?], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?
            .collect::<rusqlite::Result<_>>()?;
        if batch.is_empty() {
            break;
        }
        let mut cutoff = low_water;
        for (seq, size) in batch {
            cutoff = to_u64(seq, "change seq")?;
            bytes = bytes.saturating_sub(to_u64(size, "change size")?);
            freed_rows += 1;
            if bytes <= retention.max_bytes {
                break;
            }
        }
        sql.execute(
            "DELETE FROM store_changes WHERE store = ?1 AND seq <= ?2",
            params![spec.id, to_i64(cutoff, "cutoff")?],
        )?;
        low_water = cutoff;
    }
    if low_water != current.low_water {
        sql.execute(
            "UPDATE store_head SET low_water = ?2, change_bytes = ?3 WHERE store = ?1",
            params![spec.id, to_i64(low_water, "low water")?, to_i64(bytes, "change bytes")?],
        )?;
        note_sql(spec, 2, freed_rows);
    }
    Ok(())
}

impl ReadTx<'_> {
    /// SQL access for repository modules only (enforced by the ratchet test).
    pub fn sql(&self) -> &Connection {
        self.sql
    }

    /// Head of `spec`; an unregistered store reads as empty (epoch 0).
    pub fn head(&self, spec: &StoreSpec) -> anyhow::Result<StoreHead> {
        Ok(head(self.sql, spec)?.unwrap_or(EMPTY_HEAD))
    }

    pub fn changes(
        &self,
        spec: &StoreSpec,
        scope: &Scope,
        after: Seq,
        budget: PageBudget,
    ) -> anyhow::Result<RawChanges> {
        read_changes(self.sql, spec, scope, after, budget)
    }
}

impl WriteTx<'_> {
    pub fn sql(&self) -> &Connection {
        self.sql
    }

    pub fn head(&self, spec: &StoreSpec) -> anyhow::Result<StoreHead> {
        Ok(head(self.sql, spec)?.unwrap_or(EMPTY_HEAD))
    }

    pub(crate) fn ensure_head(&mut self, spec: &'static StoreSpec) -> anyhow::Result<StoreHead> {
        if let Some(current) = head(self.sql, spec)? {
            if current.schema_version != spec.schema_version {
                self.sql.execute(
                    "UPDATE store_head SET schema_version = ?2 WHERE store = ?1",
                    params![spec.id, i64::from(spec.schema_version)],
                )?;
            }
            return Ok(StoreHead {
                schema_version: spec.schema_version,
                ..current
            });
        }
        let epoch = fresh_epoch();
        self.sql.execute(
            "INSERT INTO store_head(store, epoch, seq, low_water, change_bytes, schema_version)
             VALUES (?1, ?2, 0, 0, 0, ?3)",
            params![spec.id, to_i64(epoch.0, "epoch")?, i64::from(spec.schema_version)],
        )?;
        note_sql(spec, 1, 0);
        Ok(StoreHead {
            epoch,
            seq: 0,
            low_water: 0,
            schema_version: spec.schema_version,
        })
    }

    /// Allocate the next commit seq of `spec` and append one change row
    /// (a tombstone for `Delete`). Returns the seq.
    pub fn record_change(
        &mut self,
        spec: &'static StoreSpec,
        scope: &Scope,
        key: &str,
        revision: Revision,
        kind: ChangeKind,
        summary: Option<&[u8]>,
    ) -> anyhow::Result<Seq> {
        if key.len() > MAX_KEY_BYTES {
            return Err(super::StoreError::Invalid(format!("row key longer than {MAX_KEY_BYTES} bytes")).into());
        }
        if summary.is_some_and(|summary| summary.len() > MAX_CHANGE_SUMMARY_BYTES) {
            return Err(super::StoreError::Invalid(format!(
                "change summary longer than {MAX_CHANGE_SUMMARY_BYTES} bytes"
            ))
            .into());
        }
        let current = self.ensure_head(spec)?;
        let seq = current.seq.checked_add(1).context("store seq overflow")?;
        let size = key.len() + summary.map_or(0, <[u8]>::len) + 32;
        self.sql
            .prepare_cached(
                "INSERT INTO store_changes(store, seq, scope, row_key, revision, kind, summary)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            )?
            .execute(params![
                spec.id,
                to_i64(seq, "seq")?,
                scope.encode(),
                key,
                to_i64(revision, "revision")?,
                kind.code(),
                summary
            ])?;
        self.sql
            .prepare_cached(
                "UPDATE store_head SET seq = ?2, change_bytes = change_bytes + ?3 WHERE store = ?1",
            )?
            .execute(params![spec.id, to_i64(seq, "seq")?, size as i64])?;
        metrics::note(
            spec.id,
            OpCounts {
                sql_statements: 2,
                bytes_written: size as u64,
                ..OpCounts::default()
            },
        );
        self.touched.push((spec, scope.clone(), seq));
        Ok(seq)
    }

    /// Enqueue in this transaction; a repeated `(topic, idem_key)` is a no-op.
    pub fn outbox(&mut self, spec: &'static StoreSpec, item: &OutboxItem) -> anyhow::Result<()> {
        let current = self.ensure_head(spec)?;
        self.sql
            .prepare_cached(
                "INSERT INTO store_outbox(store, topic, idem_key, payload, commit_seq)
                 VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT(topic, idem_key) DO NOTHING",
            )?
            .execute(params![
                spec.id,
                item.topic,
                item.idem_key,
                item.payload,
                to_i64(current.seq, "seq")?
            ])?;
        metrics::note(
            spec.id,
            OpCounts {
                sql_statements: 1,
                bytes_written: item.payload.len() as u64,
                ..OpCounts::default()
            },
        );
        Ok(())
    }

    /// Record that a layer migration of `spec` ran from `source_fingerprint`.
    pub fn record_migration(
        &mut self,
        spec: &'static StoreSpec,
        version: u32,
        source_fingerprint: Option<&str>,
    ) -> anyhow::Result<()> {
        self.sql.execute(
            "INSERT INTO store_migrations(store, version, applied_at, source_fingerprint)
             VALUES (?1, ?2, ?3, ?4)",
            params![spec.id, i64::from(version), chrono::Utc::now().to_rfc3339(), source_fingerprint],
        )?;
        Ok(())
    }

    /// Start a new change history for `spec` (migration / restore): fresh
    /// epoch, transport log cleared. Every existing cursor must resync.
    pub fn reset_epoch(&mut self, spec: &'static StoreSpec) -> anyhow::Result<StoreHead> {
        let current = self.ensure_head(spec)?;
        let epoch = fresh_epoch();
        self.sql
            .execute("DELETE FROM store_changes WHERE store = ?1", [spec.id])?;
        self.sql.execute(
            "UPDATE store_head SET epoch = ?2, low_water = seq, change_bytes = 0 WHERE store = ?1",
            params![spec.id, to_i64(epoch.0, "epoch")?],
        )?;
        Ok(StoreHead {
            epoch,
            low_water: current.seq,
            ..current
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::store::domain::TxDomain;

    pub(crate) static TEST_DOMAIN: TxDomain = TxDomain {
        id: "test",
        kind: DomainKind::Sqlite,
        path: "store-test.sqlite3",
        note: "tests",
    };

    pub(crate) fn temp_db(name: &str) -> (PathBuf, Arc<StoreDb>) {
        let root = std::env::temp_dir().join(format!("cutex-store-{name}-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let db = StoreDb::open_at(&TEST_DOMAIN, &root.join("store.sqlite3")).unwrap();
        (root, db)
    }

    static SPEC: StoreSpec = crate::store::kv::tests::spec_for_tests("db-fixture", 3, 1_000_000);

    #[test]
    fn only_before_begin_is_busy_retryable() {
        let (root, db) = temp_db("begin-only");
        let mut budget = BUSY_TIMEOUT;
        let lease = db.writer.take();
        assert_eq!(db.try_begin_write::<()>(|_| unreachable!()).unwrap(), Err(WriteBusy::LocalWriter));
        drop(lease);
        db.wait_for_writer(WriteBusy::LocalWriter, &mut budget).unwrap();
        assert_eq!(budget, BUSY_TIMEOUT);

        let mut peer = Connection::open(db.path()).unwrap();
        let busy = peer.transaction_with_behavior(TransactionBehavior::Immediate).unwrap();
        assert_eq!(db.try_begin_write::<()>(|_| unreachable!()).unwrap(), Err(WriteBusy::Sqlite));
        busy.rollback().unwrap();
        db.wait_for_writer(WriteBusy::Sqlite, &mut budget).unwrap();
        assert!(budget < BUSY_TIMEOUT);

        peer.busy_timeout(Duration::ZERO).unwrap();
        let error = db.try_begin_write(|tx| {
            tx.sql().execute("CREATE TABLE discarded(x)", [])?;
            peer.transaction_with_behavior(TransactionBehavior::Immediate)?.rollback()?;
            Ok(())
        }).unwrap_err();
        assert!(crate::store::sqlite_contention::is_busy(&error));
        assert!(!peer.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='discarded')",
            [], |row| row.get::<_, bool>(0)).unwrap());
        assert_eq!(db.try_begin_write(|_| Ok(42)).unwrap(), Ok(42));
        drop(peer);
        drop(db);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn guarded_spill_interruption_is_invisible_after_reopen() -> anyhow::Result<()> {
        const CHILD: &str = "CUTEX_TEST_GUARDED_SPILL_CHILD";
        if let Some(dir) = crate::config::env::var_os(CHILD) {
            let dir = PathBuf::from(dir).canonicalize()?;
            anyhow::ensure!(dir.starts_with(std::env::temp_dir().canonicalize()?));
            anyhow::ensure!(dir.file_name().unwrap().to_string_lossy().starts_with("cutex-store-spill-"));
            let db = StoreDb::open_at(&TEST_DOMAIN, &dir.join("store.sqlite3"))?;
            db.write_guarded(
                |tx| {
                    tx.sql().execute("INSERT INTO receipts VALUES (1)", [])?;
                    tx.record_change(&SPEC, &Scope::Host, "new", 2, ChangeKind::Put, None)
                },
                Some(|| -> anyhow::Result<()> {
                    // Exercise recovery with actual frames on disk. Exit without
                    // running the transaction or connection destructors.
                    anyhow::ensure!(std::fs::metadata(dir.join("store.sqlite3-wal"))?.len() > 32);
                    std::process::exit(77)
                }),
            )?;
            anyhow::bail!("child returned from interrupted commit")
        }
        let (root, db) = temp_db("spill");
        db.write(|tx| {
            tx.sql().execute_batch("CREATE TABLE receipts(id INTEGER PRIMARY KEY);")?;
            tx.record_change(&SPEC, &Scope::Host, "old", 1, ChangeKind::Put, None)
        })?;
        let before = db.read(|tx| tx.head(&SPEC))?;
        drop(db);
        let output = std::process::Command::new(std::env::current_exe()?)
            .args(["--exact", "store::db::tests::guarded_spill_interruption_is_invisible_after_reopen", "--nocapture"])
            .env_remove(crate::config::env::current_name(CHILD).as_ref())
            .env(CHILD, &root)
            .output()?;
        assert_eq!(output.status.code(), Some(77), "{output:?}");
        let db = StoreDb::open_at(&TEST_DOMAIN, &root.join("store.sqlite3"))?;
        db.read(|tx| {
            assert_eq!(tx.head(&SPEC)?, before);
            let count: i64 = tx.sql().query_row("SELECT COUNT(*) FROM receipts", [], |r| r.get(0))?;
            assert_eq!(count, 0);
            Ok(())
        })?;
        db.write_guarded(
            |tx| {
                tx.sql().execute("INSERT INTO receipts VALUES (1)", [])?;
                tx.record_change(&SPEC, &Scope::Host, "new", 2, ChangeKind::Put, None)
            },
            Some(|| Ok(())),
        )?;
        assert_eq!(db.read(|tx| tx.head(&SPEC))?.seq, 2);
        drop(db);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn guarded_commit_failure_rolls_back_rows_pruning_and_head() -> anyhow::Result<()> {
        let (root, db) = temp_db("guarded-commit");
        db.write(|tx| {
            tx.sql().execute_batch(
                "CREATE TABLE owners(id INTEGER PRIMARY KEY);
                 CREATE TABLE receipts(owner INTEGER REFERENCES owners(id)
                     DEFERRABLE INITIALLY DEFERRED);",
            )?;
            for n in 1..=3 {
                tx.record_change(&SPEC, &Scope::Host, "old", n, ChangeKind::Put, None)?;
            }
            Ok(())
        })?;
        let before = db.read(|tx| tx.head(&SPEC))?;
        let checked = std::cell::Cell::new(false);
        let failed = db.write_guarded(
            |tx| {
                tx.sql().execute("INSERT INTO receipts VALUES (1)", [])?;
                tx.record_change(&SPEC, &Scope::Host, "new", 4, ChangeKind::Put, None)
            },
            Some(|| {
                // A different connection sees neither the spilled receipt nor
                // the pruned history until the same transaction commits.
                db.read(|tx| {
                    assert_eq!(tx.head(&SPEC)?, before);
                    let count: i64 = tx.sql().query_row("SELECT COUNT(*) FROM receipts", [], |r| r.get(0))?;
                    assert_eq!(count, 0);
                    Ok(())
                })?;
                checked.set(true);
                Ok(())
            }),
        );
        assert!(checked.get(), "failure must occur during COMMIT");
        assert!(failed.unwrap_err().to_string().contains("FOREIGN KEY"));
        assert_eq!(db.read(|tx| tx.head(&SPEC))?, before);
        let changes = db.read(|tx| tx.changes(&SPEC, &Scope::Host, 0, PageBudget::DELTA_DEFAULT))?;
        assert_eq!(changes.rows.iter().map(|row| row.seq).collect::<Vec<_>>(), [1, 2, 3]);
        db.write(|tx| {
            let count: i64 = tx.sql().query_row("SELECT COUNT(*) FROM receipts", [], |r| r.get(0))?;
            assert_eq!(count, 0);
            tx.sql().execute_batch("INSERT INTO owners VALUES(1); INSERT INTO receipts VALUES(1);")?;
            Ok(())
        })?;
        drop(db);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn try_write_defers_for_local_and_external_writers() {
        let (root, db) = temp_db("try-writer");
        {
            let _local = db.writer.take();
            assert_eq!(db.try_write_detailed::<()>(|_| unreachable!()).unwrap(), Err(WriteBusy::LocalWriter));
            assert_eq!(db.try_write(|_| -> anyhow::Result<()> {
                panic!("an occupied local writer must defer")
            }).unwrap(), None);
        }
        let mut external = Connection::open(&db.path).unwrap();
        let tx = external.transaction_with_behavior(TransactionBehavior::Immediate).unwrap();
        let start = std::time::Instant::now();
        assert_eq!(db.try_write_detailed::<()>(|_| unreachable!()).unwrap(), Err(WriteBusy::Sqlite));
        assert_eq!(db.try_write(|_| -> anyhow::Result<()> {
            panic!("an occupied SQLite writer must defer")
        }).unwrap(), None);
        assert!(start.elapsed() < Duration::from_secs(1));
        tx.rollback().unwrap();
        assert_eq!(db.try_write(|_| Ok(42)).unwrap(), Some(42));
        db.write(|_| Ok(())).unwrap();
        drop(external);
        drop(db);
        std::fs::remove_dir_all(root).unwrap();
    }

    fn init_child(root: &Path, slot: usize) -> std::process::Child {
        std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "store::db::tests::private_wal_opener", "--ignored", "--nocapture", "--test-threads=1"])
            .env_remove("TETHYS_UNE_STORE_INIT_FIXTURE")
            .env("CUTEX_STORE_INIT_FIXTURE", root)
            .env_remove("TETHYS_UNE_STORE_INIT_SLOT")
            .env("CUTEX_STORE_INIT_SLOT", slot.to_string())
            .stdout(std::process::Stdio::null()).spawn().unwrap()
    }
    fn wait_child(child: &mut std::process::Child) {
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        loop {
            if let Some(status) = child.try_wait().unwrap() { assert!(status.success(), "owned opener {}: {status}", child.id()); return }
            if std::time::Instant::now() >= deadline {
                // This exact Child was spawned above; never traverse a process tree.
                child.kill().unwrap(); let _ = child.wait();
                panic!("owned opener timed out");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    fn init_root() -> PathBuf {
        let root = std::env::temp_dir().join(format!("wal-init-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap(); root
    }
    fn ready(root: &Path, count: usize) {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while (0..count).any(|slot| !root.join(format!("ready-{slot}")).exists()) {
            assert!(std::time::Instant::now() < deadline, "owned opener did not start");
            std::thread::sleep(Duration::from_millis(10));
        }
        std::fs::write(root.join("go"), []).unwrap();
    }
    #[test]
    #[ignore = "owned cross-process SQLite opener fixture"]
    fn private_wal_opener() {
        let root = PathBuf::from(crate::config::env::var_os("CUTEX_STORE_INIT_FIXTURE").unwrap());
        assert!(root.canonicalize().unwrap().starts_with(std::env::temp_dir().canonicalize().unwrap()));
        let slot: usize = crate::config::env::var("CUTEX_STORE_INIT_SLOT").unwrap().parse().unwrap();
        std::fs::write(root.join(format!("ready-{slot}")), []).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !root.join("go").exists() {
            assert!(std::time::Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(5));
        }
        let db = StoreDb::open_at(&TEST_DOMAIN, &root.join("store.sqlite3")).unwrap();
        db.write(|tx| {
            tx.sql().execute_batch("CREATE TABLE IF NOT EXISTS init_writes(slot INTEGER PRIMARY KEY)")?;
            tx.sql().execute("INSERT INTO init_writes(slot) VALUES (?1)", [slot as i64])?;
            Ok(())
        }).unwrap();
    }
    #[test]
    fn wal_promotion_waits_for_a_real_reader_and_preserves_existing_rows() {
        let _env = crate::config::paths::test_home_env_lock();
        let root = init_root();
        let reader = Connection::open(root.join("store.sqlite3")).unwrap();
        reader.execute_batch("CREATE TABLE retained(value TEXT); INSERT INTO retained VALUES ('keep'); BEGIN; SELECT * FROM retained;").unwrap();
        let mut child = init_child(&root, 0); ready(&root, 1);
        std::thread::sleep(Duration::from_millis(200));
        assert!(child.try_wait().unwrap().is_none(), "WAL opener must wait for the reader");
        reader.execute_batch("COMMIT").unwrap(); wait_child(&mut child);
        assert_eq!(reader.query_row("SELECT value FROM retained", [], |r|r.get::<_,String>(0)).unwrap(), "keep");
        drop(reader); std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn fresh_store_processes_initialize_and_commit_without_losing_writes() {
        let _env = crate::config::paths::test_home_env_lock();
        for _ in 0..8 {
            let root = init_root();
            let mut first = init_child(&root, 0); let mut second = init_child(&root, 1);
            ready(&root, 2); wait_child(&mut first); wait_child(&mut second);
            let db = Connection::open(root.join("store.sqlite3")).unwrap();
            assert_eq!(db.query_row("SELECT count(*) FROM init_writes", [], |r|r.get::<_,i64>(0)).unwrap(), 2);
            assert_eq!(db.query_row("PRAGMA integrity_check", [], |r|r.get::<_,String>(0)).unwrap(), "ok");
            drop(db); std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn changes_retention_advances_low_water_and_reopen_keeps_instance() {
        let (root, db) = temp_db("retention");
        let instance = db.instance_id().to_owned();
        for n in 0..5 {
            db.write(|tx| {
                tx.record_change(&SPEC, &Scope::Host, &format!("k{n}"), n + 1, ChangeKind::Put, None)
            })
            .unwrap();
        }
        let head = db.read(|tx| tx.head(&SPEC)).unwrap();
        assert_eq!((head.seq, head.low_water), (5, 2));
        let changes = db
            .read(|tx| tx.changes(&SPEC, &Scope::Host, 0, PageBudget::DELTA_DEFAULT))
            .unwrap();
        assert_eq!(changes.rows.iter().map(|row| row.seq).collect::<Vec<_>>(), [3, 4, 5]);
        drop(db);
        let reopened = StoreDb::open_at(&TEST_DOMAIN, &root.join("store.sqlite3")).unwrap();
        assert_eq!(reopened.instance_id(), instance);
        assert_eq!(reopened.read(|tx| tx.head(&SPEC)).unwrap().epoch, head.epoch);
        drop(reopened);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn byte_retention_prunes_oldest_until_under_budget() {
        static SMALL: StoreSpec = crate::store::kv::tests::spec_for_tests("db-bytes", 1000, 200);
        let (root, db) = temp_db("bytes");
        for n in 0..10u64 {
            db.write(|tx| {
                tx.record_change(&SMALL, &Scope::Host, &format!("key-{n:04}"), n + 1, ChangeKind::Put, Some(&[0; 20]))
            })
            .unwrap();
        }
        let head = db.read(|tx| tx.head(&SMALL)).unwrap();
        // 8 + 20 + 32 = 60 bytes per change: at most 3 fit in 200.
        assert_eq!(head.seq, 10);
        assert_eq!(head.low_water, 7);
        drop(db);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn oversized_summary_and_key_are_rejected_without_writing() {
        let (root, db) = temp_db("summary");
        let error = db
            .write(|tx| {
                tx.record_change(&SPEC, &Scope::Host, "k", 1, ChangeKind::Put, Some(&[0; MAX_CHANGE_SUMMARY_BYTES + 1]))
            })
            .unwrap_err();
        assert!(error.to_string().contains("summary"));
        assert!(db
            .write(|tx| tx.record_change(&SPEC, &Scope::Host, &"k".repeat(MAX_KEY_BYTES + 1), 1, ChangeKind::Put, None))
            .is_err());
        assert_eq!(db.read(|tx| tx.head(&SPEC)).unwrap().seq, 0);
        drop(db);
        std::fs::remove_dir_all(root).unwrap();
    }
}

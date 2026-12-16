//! Bounded, rebuildable change feed for the existing AskStore rows.
//! SQLite triggers include ordinary and archive writers in the same
//! transaction as their changes. The original rows remain authoritative.

use std::path::Path;

use rusqlite::{params, Connection};

use super::{RowKey, Rows};

const RETENTION: i64 = 8192;

fn installed(db: &Connection) -> rusqlite::Result<bool> {
    db.query_row(
        "SELECT COUNT(*) = 5 FROM sqlite_schema WHERE name IN (
            'ask_store_change_epoch','ask_store_change_log','ask_store_change_insert',
            'ask_store_change_delete','ask_store_change_update'
        )",
        [], |row| row.get(0),
    )
}

pub(super) fn install(db: &Connection) -> anyhow::Result<()> {
    if installed(db)? {
        return Ok(());
    }
    let tx = rusqlite::Transaction::new_unchecked(db, rusqlite::TransactionBehavior::Immediate)?;
    if installed(&tx)? {
        return Ok(());
    }
    tx.execute_batch(&format!(
        "CREATE TABLE IF NOT EXISTS ask_store_change_epoch (
             singleton INTEGER PRIMARY KEY CHECK(singleton=1), token BLOB NOT NULL
         );
         INSERT INTO ask_store_change_epoch VALUES (1, randomblob(16))
         ON CONFLICT(singleton) DO UPDATE SET token=excluded.token;
         CREATE TABLE IF NOT EXISTS ask_store_change_log (
             seq INTEGER PRIMARY KEY AUTOINCREMENT,
             collection TEXT NOT NULL, row_key TEXT NOT NULL
         );
         CREATE TRIGGER IF NOT EXISTS ask_store_change_insert
         AFTER INSERT ON hot_store_rows WHEN NEW.store='asks' BEGIN
             INSERT INTO ask_store_change_log(collection,row_key) VALUES(NEW.collection,NEW.row_key);
             DELETE FROM ask_store_change_log WHERE seq <= last_insert_rowid()-{RETENTION};
         END;
         CREATE TRIGGER IF NOT EXISTS ask_store_change_delete
         AFTER DELETE ON hot_store_rows WHEN OLD.store='asks' BEGIN
             INSERT INTO ask_store_change_log(collection,row_key) VALUES(OLD.collection,OLD.row_key);
             DELETE FROM ask_store_change_log WHERE seq <= last_insert_rowid()-{RETENTION};
         END;
         CREATE TRIGGER IF NOT EXISTS ask_store_change_update
         AFTER UPDATE ON hot_store_rows WHEN OLD.store='asks' OR NEW.store='asks' BEGIN
             INSERT INTO ask_store_change_log(collection,row_key)
             SELECT OLD.collection,OLD.row_key
             WHERE OLD.store='asks' AND
                 (OLD.store,OLD.collection,OLD.row_key) <> (NEW.store,NEW.collection,NEW.row_key);
             INSERT INTO ask_store_change_log(collection,row_key)
             SELECT NEW.collection,NEW.row_key WHERE NEW.store='asks';
             DELETE FROM ask_store_change_log WHERE seq <= last_insert_rowid()-{RETENTION};
         END;"
    ))?;
    tx.commit()?;
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Position {
    epoch: Vec<u8>,
    seq: i64,
    pub(crate) generation: u64,
}

pub(crate) enum Snapshot {
    Full(Position, Rows),
    Changed(Position, Vec<(RowKey, Option<Vec<u8>>)>),
}

pub(super) fn position(db: &Connection, generation: u64) -> anyhow::Result<Position> {
    let epoch = db.query_row(
        "SELECT token FROM ask_store_change_epoch WHERE singleton=1", [], |row| row.get(0),
    )?;
    let seq = db.query_row(
        "SELECT COALESCE(MAX(seq), 0) FROM ask_store_change_log", [], |row| row.get(0),
    )?;
    Ok(Position { epoch, seq, generation })
}

impl Position {
    pub(crate) fn same_epoch(&self, other: &Self) -> bool { self.epoch == other.epoch }
}

pub(crate) fn current(path: &Path) -> anyhow::Result<Option<Position>> {
    super::verified_snapshot(path, "asks", current_position).map(Option::flatten)
}

/// Only the default store's small position probe uses the cached connection.
/// A delta or full snapshot still reads on its own connection.
pub(crate) fn cached_current(path: &Path) -> anyhow::Result<Option<Position>> {
    super::cached_snapshot(path, "asks", current_position).map(Option::flatten)
}

pub(crate) fn verified_position(db: &Connection) -> anyhow::Result<Option<Position>> {
    let Some((generation, true)) = super::meta(db, "asks")? else { return Ok(None) };
    current_position(db, generation)
}

fn current_position(db: &Connection, generation: u64) -> anyhow::Result<Option<Position>> {
    if installed(db)? {
        position(db, generation).map(Some)
    } else {
        Ok(None)
    }
}

pub(crate) fn read(path: &Path, previous: Option<&Position>) -> anyhow::Result<Option<Snapshot>> {
    super::verified_snapshot(path, "asks", |db, generation| {
        if !installed(db)? {
            return Ok(None);
        }
        #[cfg(test)]
        super::READ_SNAPSHOT_TEST_HOOK.with(|hook| {
            if let Some(action) = hook.borrow_mut().take() {
                action();
            }
        });
        let position = position(db, generation)?;
        let first: i64 = db.query_row(
            "SELECT COALESCE(MIN(seq), 1) FROM ask_store_change_log", [], |row| row.get(0),
        )?;
        let incremental = previous.is_some_and(|old| {
            old.same_epoch(&position)
                && old.seq >= first - 1 && old.seq <= position.seq
                && old.generation <= generation
                && (old.generation == generation || old.seq < position.seq)
        });
        if !incremental {
            return Ok(Some(Snapshot::Full(position, super::rows(db, "asks")?)));
        }
        let after = previous.expect("incremental has a cursor").seq;
        if after == position.seq {
            return Ok(Some(Snapshot::Changed(position, Vec::new())));
        }
        let retained: i64 = db.query_row(
            "SELECT COUNT(*) FROM ask_store_change_log WHERE seq > ?1", [after], |row| row.get(0),
        )?;
        if retained != position.seq - after {
            return Ok(Some(Snapshot::Full(position, super::rows(db, "asks")?)));
        }
        let mut statement = db.prepare(
            "WITH changed AS (
                 SELECT DISTINCT collection, row_key FROM ask_store_change_log WHERE seq > ?1
             )
             SELECT changed.collection, changed.row_key, hot_store_rows.value_json
             FROM changed LEFT JOIN hot_store_rows ON hot_store_rows.store='asks'
                 AND hot_store_rows.collection=changed.collection
                 AND hot_store_rows.row_key=changed.row_key",
        )?;
        let mut query = statement.query(params![after])?;
        let mut changed = Vec::new();
        while let Some(row) = query.next()? {
            changed.push(((row.get(0)?, row.get(1)?), row.get(2)?));
        }
        Ok(Some(Snapshot::Changed(position, changed)))
    }).map(Option::flatten)
}

/// Check a short, complete change suffix without the full-snapshot fallback.
/// Archive computes this outside the writer lock and checks the returned
/// position in its publishing transaction.
pub(crate) fn validate_recent_changes(
    path: &Path,
    previous: &Position,
    mut check: impl FnMut(&str, &str, Option<&[u8]>) -> anyhow::Result<Result<(), &'static str>>,
) -> anyhow::Result<Result<Position, &'static str>> {
    const MAX_CHANGES: i64 = 128;
    const MAX_ROW_BYTES: i64 = 64 * 1024;
    super::verified_snapshot(path, "asks", |db, generation| {
        if !installed(db)? {
            return Ok(Err("missing_change_log"));
        }
        let current = position(db, generation)?;
        if current == *previous {
            return Ok(Ok(current));
        }
        if !current.same_epoch(previous) || previous.generation > generation {
            return Ok(Err("change_log_epoch_or_generation_changed"));
        }
        let Some(delta) = current.seq.checked_sub(previous.seq).filter(|delta| *delta > 0) else {
            return Ok(Err("change_log_gap"));
        };
        if delta > MAX_CHANGES {
            return Ok(Err("more_than_128_changes"));
        }
        let retained: i64 = db.query_row(
            "SELECT COUNT(*) FROM ask_store_change_log WHERE seq > ?1", [previous.seq], |row| row.get(0),
        )?;
        if retained != delta {
            return Ok(Err("change_log_gap"));
        }
        let mut queries = db.prepare(
            "WITH changed AS (
                 SELECT DISTINCT collection, row_key FROM ask_store_change_log WHERE seq > ?1
             )
             SELECT c.collection, c.row_key, coalesce(length(r.value_json), 0),
                    CASE WHEN length(r.value_json) <= ?2 THEN r.value_json END
               FROM changed c LEFT JOIN hot_store_rows r ON r.store='asks'
                AND r.collection=c.collection AND r.row_key=c.row_key
              WHERE c.collection != 'actions'
                AND NOT (c.collection='state' AND c.row_key IN ('lineage','routing'))",
        )?;
        let mut rows = queries.query(params![previous.seq, MAX_ROW_BYTES])?;
        while let Some(row) = rows.next()? {
            let kind: String = row.get(0)?;
            let key: String = row.get(1)?;
            let length: i64 = row.get(2)?;
            if length > MAX_ROW_BYTES {
                return Ok(Err("row_over_64_kib"));
            }
            let value: Option<Vec<u8>> = row.get(3)?;
            if let Err(reason) = check(&kind, &key, value.as_deref())? {
                return Ok(Err(reason));
            }
        }
        Ok(Ok(current))
    }).map(|checked| checked.unwrap_or(Err("store_unverified")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::management::v2::hot_store::{commit, commit_rows, connection, RowChange};

    fn put(collection: &str, key: &str, value: u64) -> RowChange {
        RowChange::Put { collection: collection.into(), key: key.into(), value: value.to_string().into_bytes() }
    }

    #[test]
    fn ask_delta_cached_position_sees_commits_and_ignores_rollback() {
        let root = std::env::temp_dir().join(format!("ask-delta-cached-{}", uuid::Uuid::new_v4()));
        let path = root.join("asks.sqlite3");
        let generation = commit(&path, "asks", 0, vec![put("state", "revision", 1)]).unwrap();
        let writer = connection(&path).unwrap();
        install(&writer).unwrap();
        let before = cached_current(&path).unwrap().unwrap();
        assert_eq!(current(&path).unwrap().as_ref(), Some(&before));

        let tx = writer.unchecked_transaction().unwrap();
        commit_rows(&tx, "asks", generation, &[put("state", "revision", 2)]).unwrap();
        assert_eq!(cached_current(&path).unwrap().as_ref(), Some(&before));
        tx.rollback().unwrap();

        let generation = crate::management::v2::hot_store::commit_asks(
            &path, generation, vec![put("state", "revision", 3)],
        ).unwrap().generation;
        let after = cached_current(&path).unwrap().unwrap();
        assert_eq!(after.generation, generation);
        assert!(after.seq > before.seq);
        assert_eq!(current(&path).unwrap().as_ref(), Some(&after));
        crate::management::v2::hot_store::clear_cached_generation();
    }

    #[test]
    #[ignore = "private SQLite probe comparison"]
    fn benchmark_ask_position_probes() {
        let root = std::env::temp_dir().join(format!("ask-position-probes-{}", uuid::Uuid::new_v4()));
        let path = root.join("asks.sqlite3");
        let rows = (0..4096).map(|index| RowChange::Put {
            collection: "actions".into(),
            key: format!("synthetic-{index}"),
            value: serde_json::to_vec(&"x".repeat(4096)).unwrap(),
        }).collect();
        let writes = crate::management::v2::hot_store::commit_asks(&path, 0, rows).unwrap();
        let expected = cached_current(&path).unwrap().unwrap();
        assert_eq!(expected.generation, writes.generation);
        type Probe = fn(&Path) -> anyhow::Result<Option<Position>>;
        for (label, probe) in [("open-per-read", current as Probe), ("cached", cached_current as Probe)] {
            let started = std::time::Instant::now();
            for _ in 0..1000 {
                assert_eq!(probe(&path).unwrap().as_ref(), Some(&expected));
            }
            eprintln!("ask-position-probe {label} reads=1000 elapsed_ms={:.2}", started.elapsed().as_secs_f64() * 1000.0);
        }
        crate::management::v2::hot_store::clear_cached_generation();
    }

    #[test]
    fn ask_delta_upgrades_existing_database_and_reads_changed_keys() {
        let root = std::env::temp_dir().join(format!("ask-delta-{}", uuid::Uuid::new_v4()));
        let path = root.join("asks.sqlite3");
        let original = commit(&path, "asks", 0, vec![put("state", "revision", 1), put("wait_cancel", "gone", 2)]).unwrap();
        assert!(read(&path, None).unwrap().is_none());
        let writer = connection(&path).unwrap();
        install(&writer).unwrap();
        let Some(Snapshot::Full(base, original_rows)) = read(&path, None).unwrap() else { panic!("expected initial rows") };
        assert_eq!(base.generation, original);
        assert_eq!(original_rows.len(), 2);
        let next = crate::management::v2::hot_store::commit_asks(&path, original, vec![
            put("state", "revision", 7),
            put("state", "revision", 8),
            RowChange::Delete { collection: "wait_cancel".into(), key: "gone".into() },
        ]).unwrap().generation;
        let Some(Snapshot::Changed(pos, changes)) = read(&path, Some(&base)).unwrap() else { panic!("expected changed keys") };
        assert_eq!(pos.generation, next);
        let diff: std::collections::BTreeMap<_, _> = changes.into_iter().collect();
        assert_eq!(diff.len(), 2);
        assert_eq!(diff[&("state".into(), "revision".into())], Some(b"8".to_vec()));
        assert_eq!(diff[&("wait_cancel".into(), "gone".into())], None);

        let tx = writer.unchecked_transaction().unwrap();
        commit_rows(&tx, "asks", next, &[put("state", "revision", 9)]).unwrap();
        tx.rollback().unwrap();
        let Some(Snapshot::Changed(same, empty)) = read(&path, Some(&pos)).unwrap() else { panic!("expected same snapshot") };
        assert_eq!(same, pos);
        assert!(empty.is_empty());
    }

    #[test]
    fn ask_delta_gap_or_replacement_has_to_resync() {
        let root = std::env::temp_dir().join(format!("ask-delta-{}", uuid::Uuid::new_v4()));
        let path = root.join("first.sqlite3");
        let generation = commit(&path, "asks", 0, vec![put("state", "revision", 1)]).unwrap();
        let writer = connection(&path).unwrap();
        install(&writer).unwrap();
        let Some(Snapshot::Full(base, _)) = read(&path, None).unwrap() else { unreachable!() };
        let changes = (0..=RETENTION).map(|value| put("state", "revision", value as u64)).collect();
        commit(&path, "asks", generation, changes).unwrap();
        assert!(matches!(read(&path, Some(&base)).unwrap(), Some(Snapshot::Full(..))));

        let replacement = root.join("second.sqlite3");
        commit(&replacement, "asks", 0, vec![put("state", "revision", 1)]).unwrap();
        install(&connection(&replacement).unwrap()).unwrap();
        assert!(matches!(read(&replacement, Some(&base)).unwrap(), Some(Snapshot::Full(..))));
    }

    #[test]
    fn ask_delta_missing_index_component_is_reinstalled_before_refresh() {
        let root = std::env::temp_dir().join(format!("ask-delta-reinstall-{}", uuid::Uuid::new_v4()));
        let path = root.join("asks.sqlite3");
        let generation = commit(&path, "asks", 0, vec![put("state", "revision", 1)]).unwrap();
        let writer = connection(&path).unwrap();
        install(&writer).unwrap();
        let Some(Snapshot::Full(base, _)) = read(&path, None).unwrap() else { unreachable!() };
        writer.execute_batch("DROP TRIGGER ask_store_change_update").unwrap();
        let next = commit(&path, "asks", generation, vec![put("state", "revision", 4)]).unwrap();
        assert!(read(&path, Some(&base)).unwrap().is_none());
        install(&writer).unwrap();
        let Some(Snapshot::Full(position, rows)) = read(&path, Some(&base)).unwrap() else { panic!("missing trigger requires resync") };
        assert_eq!(position.generation, next);
        assert!(!position.same_epoch(&base));
        assert_eq!(rows[&("state".into(), "revision".into())], b"4");
    }
}

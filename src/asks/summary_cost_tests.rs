//! Cold migration and ongoing hot-writer budgets. Use an independent
//! on-disk store; setup, checkpoints and data generation are outside samples.
use super::*;
use rusqlite::ffi;
use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::ffi::{c_void, CStr};
use std::time::{Duration, Instant};

thread_local! {
    static SAMPLES: RefCell<Option<Vec<BatchSample>>> = const {RefCell::new(None)};
    static INDEX_TIMES: RefCell<Vec<(String,Duration)>> = const {RefCell::new(Vec::new())};
    static COMMIT_TIME: Cell<Option<Duration>> = const { Cell::new(None) };
}

struct BatchSample {
    cold: bool,
    rows: usize,
    elapsed: Duration,
    commit: Option<Duration>,
}

pub(super) fn observe(cold: bool, rows: usize, elapsed: Duration) {
    let commit = COMMIT_TIME.take();
    SAMPLES.with_borrow_mut(|s| {
        if let Some(samples) = s {
            samples.push(BatchSample { cold, rows, elapsed, commit });
        }
    });
}

// Profile the worker's dedicated SQLite connection, including CREATE INDEX
// statements inside multi-statement batches. Standalone DDL includes its
// implicit commit. The explicit summary transaction is also timed as a whole.
pub(in crate::asks) fn trace_indexes(db: &Connection) {
    if SAMPLES.with_borrow(|s| s.is_none()) {
        return;
    }
    unsafe extern "C" fn profile(
        _: u32,
        _: *mut c_void,
        stmt: *mut c_void,
        nanos: *mut c_void,
    ) -> i32 {
        // SAFETY: a PROFILE callback receives the live sqlite3_stmt and a
        // pointer to its elapsed nanoseconds. Neither pointer escapes the call.
        let sql = unsafe { ffi::sqlite3_sql(stmt.cast()) };
        if sql.is_null() || nanos.is_null() {
            return 0;
        }
        let Ok(sql) = unsafe { CStr::from_ptr(sql) }.to_str() else {
            return 0;
        };
        let sql = sql.trim_start();
        if sql.trim_end().trim_end_matches(';') == "COMMIT" {
            let elapsed = Duration::from_nanos(unsafe { nanos.cast::<u64>().read_unaligned() });
            let _ = COMMIT_TIME.try_with(|time| time.set(Some(elapsed)));
        } else if let Some(tail) = sql.strip_prefix("CREATE INDEX ") {
            let Some(name) = tail
                .strip_prefix("IF NOT EXISTS ")
                .unwrap_or(tail)
                .split_ascii_whitespace()
                .next()
            else {
                return 0;
            };
            let elapsed = Duration::from_nanos(unsafe { nanos.cast::<u64>().read_unaligned() });
            // Never unwind across the callback boundary. The schema check
            // below rejects a missing sample.
            let _ = INDEX_TIMES.try_with(|times| {
                if let Ok(mut times) = times.try_borrow_mut() {
                    times.push((name.to_owned(), elapsed));
                }
            });
        }
        0
    }
    // SAFETY: no borrowed callback data. SQLite removes this callback when
    // the single-use preparation connection closes.
    let rc = unsafe {
        ffi::sqlite3_trace_v2(
            db.handle(),
            ffi::SQLITE_TRACE_PROFILE,
            Some(profile),
            std::ptr::null_mut(),
        )
    };
    assert_eq!(rc, ffi::SQLITE_OK);
}

fn indexes(db: &Connection) -> BTreeSet<String> {
    let mut stmt = db
        .prepare("SELECT name FROM sqlite_schema WHERE type='index' AND sql IS NOT NULL")
        .unwrap();
    stmt.query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn median_us(n: usize, mut write: impl FnMut()) -> f64 {
    write();
    let mut groups = [0; 5];
    for t in &mut groups {
        let start = Instant::now();
        for _ in 0..n {
            write();
        }
        *t = start.elapsed().as_nanos();
    }
    groups.sort_unstable();
    groups[2] as f64 / n as f64 / 1000.0
}

fn writer_cost(store: &AskStore, db: &Connection) -> (f64, f64) {
    let id = format!("ask-{:032x}", 2046);
    let mut serial = 0;
    let state = median_us(8, || {
        serial += 1;
        store
            .with_state(|s| {
                s.asks.get_mut(&id).unwrap().title = format!("writer-{serial}");
            })
            .unwrap();
    });
    // Exercise the source UPDATE, including trigger compilation, indexes and
    // commit. Leave its bytes unchanged so the store cache stays authoritative.
    let raw = median_us(20, || {
        assert_eq!(db.execute("UPDATE hot_store_rows SET value_json=value_json WHERE store='asks' AND collection='asks' AND row_key=?1",[&id]).unwrap(),1);
    });
    (raw, state)
}

fn budget(cold_count: usize) {
    let (store, root) = crate::asks::store::tests::temp_store("summary-budget");
    crate::asks::overview_cost::seed_sources(&store, false);
    let db = crate::asks::archive::open(&store.database_path()).unwrap();
    let (bytes,stamp):(Vec<u8>,String)=db.query_row("SELECT value_json,archived_at FROM asks_archive_rows WHERE collection='asks' ORDER BY row_key LIMIT 1",[],|r| Ok((r.get(0)?,r.get(1)?))).unwrap();
    let sample = String::from_utf8(bytes).unwrap();
    let original = format!("ask-{:032x}", 0);
    assert!(sample.contains(&original));
    let tx = db.unchecked_transaction().unwrap();
    {
        let mut insert=tx.prepare("INSERT INTO asks_archive_rows(collection,row_key,value_json,sha256,archived_at,ask_group) VALUES('asks',?1,?2,?3,?4,?1)").unwrap();
        for i in 1024..cold_count {
            let id = format!("ask-{:032x}", 2048 + i);
            let value = sample.replace(&original, &id).into_bytes();
            let sha = crate::asks::sha256_hex(&value);
            insert
                .execute(rusqlite::params![id, value, sha, stamp])
                .unwrap();
        }
    }
    tx.commit().unwrap();
    let size: i64 = db
        .query_row(
            "SELECT sum(length(value_json)) FROM asks_archive_rows WHERE collection='asks'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let previous = indexes(&db);
    INDEX_TIMES.take();
    COMMIT_TIME.take();
    SAMPLES.replace(Some(Vec::new()));
    let start = Instant::now();
    assert!(store.prepare_project_history_indexes().unwrap());
    let total = start.elapsed();
    let samples = SAMPLES.take().unwrap();
    let index_times = INDEX_TIMES.take();
    let created: BTreeSet<_> = indexes(&db).difference(&previous).cloned().collect();
    let observed: BTreeSet<_> = index_times.iter().map(|(name, _)| name.clone()).collect();
    assert!(created.contains("asks_archive_jobs_v2") && created.contains("asks_tree_cold_project"));
    assert_eq!(created, observed, "every new index must have a timing");
    for (name, elapsed) in &index_times {
        println!(
            "INDEX_BUILD cold_rows={cold_count} name={name} elapsed_ms={}",
            elapsed.as_millis()
        );
    }
    let (mut longest, mut largest) = (Duration::ZERO, 0);
    for cold in [false, true] {
        let (source, predicate, _) = parts(cold);
        let summary = summary_table(cold);
        let count: i64 = db
            .query_row(&format!("SELECT count(*) FROM {summary}"), [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, if cold { cold_count as i64 } else { 1024 });
        let missing:i64=db.query_row(&format!("SELECT count(*) FROM (SELECT row_key FROM {source} WHERE {predicate} EXCEPT SELECT row_key FROM {summary})"),[],|r| r.get(0)).unwrap();
        assert_eq!(missing, 0);
        let times: Vec<_> = samples.iter().filter(|sample| sample.cold == cold).collect();
        let peak = times.iter().max_by_key(|sample| sample.elapsed).unwrap();
        let batch = times.iter().map(|sample| sample.rows).max().unwrap();
        longest = longest.max(peak.elapsed);
        largest = largest.max(batch);
        let commit_us = peak.commit.map(|time| time.as_micros());
        println!("BACKFILL cold_rows={cold_count} source_bytes={size} cold={cold} transactions={} peak_rows={batch} peak_us={} prepare_ms={} slowest_batch_rows={} slowest_batch_commit_us={commit_us:?}",times.len(),peak.elapsed.as_micros(),total.as_millis(),peak.rows);
    }
    let (raw, state) = writer_cost(&store, &db);
    // Same fixture, same source indexes, only the hot projection removed.
    db.execute_batch("DROP TRIGGER asks_summary_hot_v1_insert; DROP TRIGGER asks_summary_hot_v1_update; DROP TRIGGER asks_summary_hot_v1_delete; DROP TABLE asks_summary_hot_v1;").unwrap();
    let (raw_control, state_control) = writer_cost(&store, &db);
    println!("SUMMARY_WRITE cold_rows={cold_count} raw_us={raw:.2} raw_control_us={raw_control:.2} state_us={state:.2} state_control_us={state_control:.2}");
    drop(db);
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
    // Transaction size is deterministic. Generous wall-time budgets allow for
    // scheduler/antivirus noise while catching second-long writer stalls.
    assert!(
        longest < Duration::from_millis(400),
        "longest summary transaction {longest:?}"
    );
    assert!(largest <= 256 && largest > 0, "summary batch of {largest}");
    // Include the unchunked source indexes, with headroom below the 5 s
    // foreground busy timeout even on the larger parallel-build fixture.
    for (name, elapsed) in index_times {
        assert!(
            elapsed < Duration::from_secs(2),
            "index {name} took {elapsed:?}"
        );
    }
    assert!(
        raw <= raw_control * 1.7 + 350.0,
        "raw UPDATE {raw} us vs {raw_control} us"
    );
    assert!(
        state <= state_control * 1.5 + 1500.0,
        "with_state {state} us vs {state_control} us"
    );
}

#[test]
fn summary_writer_and_backfill_budget() {
    // Paired writer samples must see the same cache ownership. Other tests
    // can evict the measured store between reads in the library process.
    if crate::asks::store::tests::run_with_private_hot_cache() {
        return;
    }
    budget(15_360);
}

#[test]
#[ignore = "larger 418 MB release comparison"]
fn summary_writer_and_backfill_budget_large() {
    budget(31_744);
}

//! Regression guard on actual SQLite cache misses, not wall time. The test
//! thread owns every connection in the measured interval.
use super::{model::*, store::AskStore};
use crate::management::v2::hot_store;
use std::cell::Cell;

thread_local! {static BYTES:Cell<Option<u64>>=const{Cell::new(None)};}
pub(crate) fn sample(db: &rusqlite::Connection) -> u64 {
    if BYTES.get().is_none() {
        return 0;
    }
    let (mut value, mut high) = (0, 0);
    // SAFETY: the handle lives for this synchronous counter read. There is
    // no SQLite mutation, callback, or Rust-owned allocation handed to C.
    let code = unsafe {
        rusqlite::ffi::sqlite3_db_status(
            db.handle(),
            rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS,
            &mut value,
            &mut high,
            0,
        )
    };
    assert_eq!(code, rusqlite::ffi::SQLITE_OK);
    value as u64
}
pub(crate) fn record(db: &rusqlite::Connection, before: u64) {
    if let Some(bytes) = BYTES.get() {
        let pages = sample(db).saturating_sub(before);
        let size: i64 = db
            .query_row("PRAGMA page_size", [], |row| row.get(0))
            .unwrap();
        BYTES.set(Some(bytes + pages * size as u64));
    }
}
// Count at the serde boundary, including callers that bypass the store cache.
// Each cold case runs in a fresh process and joins its work before sampling.
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
static COLD: AtomicBool = AtomicBool::new(false);
static FULL: AtomicUsize = AtomicUsize::new(0);
static ASKS: AtomicUsize = AtomicUsize::new(0);
static TEXT: AtomicUsize = AtomicUsize::new(0);

pub(crate) fn count_ask<'de, D: serde::Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    let id = <String as serde::Deserialize>::deserialize(d)?;
    if COLD.load(Relaxed) {
        ASKS.fetch_add(1, Relaxed);
    }
    Ok(id)
}
pub(crate) fn count_text<'de, D: serde::Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    let text = <String as serde::Deserialize>::deserialize(d)?;
    if COLD.load(Relaxed) {
        TEXT.fetch_add(text.len(), Relaxed);
    }
    Ok(text)
}
pub(crate) fn no_full_load() {
    if COLD.load(Relaxed) {
        FULL.fetch_add(1, Relaxed);
    } else {
        assert!(BYTES.get().is_none(), "a list reopened the full AskStore");
    }
}
pub(crate) fn cold_call(label: &str, max_asks: usize, max_text: usize, run: impl FnOnce()) {
    let io = io_bytes();
    let cpu = cpu_us();
    assert!(!COLD.swap(true, Relaxed));
    let ((), bytes) = measure(run);
    COLD.store(false, Relaxed);
    let transfer = io_bytes() - io;
    let (full, asks, text) = (FULL.load(Relaxed), ASKS.load(Relaxed), TEXT.load(Relaxed));
    println!("COLD {label} process_read={transfer} miss={bytes} asks={asks} payload={text} full={full} cpu_us={}",cpu_us()-cpu);
    assert_eq!(full, 0, "{label} reopened the complete AskStore");
    assert!(
        asks <= max_asks && text <= max_text,
        "{label} decoded {asks} records and {text} payload bytes"
    );
    assert!(
        bytes < 1024 * 1024,
        "{label} read {bytes} SQLite page bytes"
    );
    #[cfg(windows)]
    assert!(
        transfer < 8 * 1024 * 1024,
        "{label} transferred {transfer} bytes"
    );
}
pub(crate) fn measure<T>(f: impl FnOnce() -> T) -> (T, u64) {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            BYTES.set(None);
        }
    }
    assert_eq!(BYTES.replace(Some(0)), None);
    let _reset = Reset;
    let value = f();
    (value, BYTES.get().unwrap())
}

#[cfg(windows)]
pub(crate) fn cpu_us() -> u64 {
    use windows_sys::Win32::{
        Foundation::FILETIME,
        System::Threading::{GetCurrentThread, GetThreadTimes},
    };
    let zero = FILETIME {
        dwLowDateTime: 0,
        dwHighDateTime: 0,
    };
    let (mut creation, mut end, mut kernel, mut user) = (zero, zero, zero, zero);
    // SAFETY: current-thread pseudo-handle and four distinct live buffers.
    assert_ne!(
        unsafe {
            GetThreadTimes(
                GetCurrentThread(),
                &mut creation,
                &mut end,
                &mut kernel,
                &mut user,
            )
        },
        0
    );
    let ticks = |t: FILETIME| ((t.dwHighDateTime as u64) << 32) | t.dwLowDateTime as u64;
    (ticks(kernel) + ticks(user)) / 10
}
#[cfg(not(windows))]
pub(crate) fn cpu_us() -> u64 {
    0
}

#[test]
fn admission_history_budget_reopens_the_lock_directory_only_for_existing_asks() {
    let (_, root) = super::store::tests::temp_store("overview-lock");
    let store = AskStore::at_runtime(&root);
    let view = || store.overview(super::overview::Scope::Admission).unwrap();
    assert!(view().asks.is_empty());
    assert!(!store.dir().exists());
    let writer = AskStore::at(root.join("management-v2"));
    let id = writer
        .with_state(|state| {
            state
                .create_ask(
                    super::store::tests::new_ask("linked", "body"),
                    chrono::Utc::now(),
                )
                .unwrap()
                .0
                .ask_id
        })
        .unwrap();
    assert!(!store.dir().exists());
    store.clear_test_snapshot();
    let (projection, _) = measure(view);
    assert!(projection.asks.contains_key(&id));
    assert!(store.dir().join("asks-v1.lock").is_file());
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn injection_checks_keep_briefs_and_only_match_the_intended_event() {
    use super::store::tests::{new_ask, temp_store, REQUESTER};
    let (store, dir) = temp_store("delivery-projections");
    let now = chrono::Utc::now();
    let id = store
        .with_state(|state| {
            let ask = state
                .create_ask(new_ask("source", "retain this brief"), now)
                .unwrap()
                .0;
            let id = ask.ask_id;
            for (event, session, message) in [
                ("event", REQUESTER, "message"),
                ("foreign", "other", "message"),
                ("earlier", REQUESTER, "older"),
            ] {
                let row: EventOutboxRecord = serde_json::from_value(serde_json::json!({
                    "eventId":event, "cutexSessionId":session, "deliveryIds":["notice"],
                    "nativeMessageId":message, "acknowledged":false, "createdAt":now
                }))
                .unwrap();
                state.events.insert(event.into(), row);
            }
            let notice: DeliveryRecord = serde_json::from_value(serde_json::json!({
                "deliveryId":"notice", "askId":id, "eventId":"event", "refId":"interrupted",
                "kind":"state", "requesterCutexSessionId":REQUESTER, "state":"queuedAsEvent",
                "createdAt":now, "updatedAt":now
            }))
            .unwrap();
            state.deliveries.insert("notice".into(), notice);
            id
        })
        .unwrap();
    store.prepare_project_history_indexes().unwrap();
    let ((), bytes) = measure(|| {
        let event = store.submission_rows(REQUESTER, "message", None).unwrap();
        assert_eq!(event.events.len(), 1);
        assert_eq!(event.events["event"].delivery_ids, vec!["notice"]);
        let list = store.overview(super::overview::Scope::Agent).unwrap();
        assert_eq!(list.asks[&id].body.text, "retain this brief");
        assert!(list.events.contains_key("event"));
        let keyed = store.hot_deliveries(&["notice"]).unwrap();
        assert_eq!(keyed.asks[&id].body.text, "retain this brief");
        store
            .inspect_live_deliveries(|s| {
                assert_eq!(s.deliveries.len(), 1);
                assert_eq!(s.asks[&id].body.text, "retain this brief");
            })
            .unwrap();
    });
    assert!(bytes < 1024 * 1024);
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

pub(crate) fn seed(store: &AskStore) {
    seed_history(store, false)
}

pub(crate) fn seed_history(store: &AskStore, with_jobs: bool) {
    seed_sources(store, with_jobs);
    assert!(store.prepare_project_history_indexes().unwrap());
}

pub(crate) fn seed_sources(store: &AskStore, with_jobs: bool) {
    let now = chrono::Utc::now();
    store
        .with_state(|state| {
            let (mut template, _) = state
                .create_ask(
                    super::store::tests::new_ask("large-history", "fixture"),
                    now,
                )
                .unwrap();
            state.asks.remove(&template.ask_id);
            template.execution = ExecutionState::Answered;
            template.closed = Some(CloseOutcome::Completed);
            template.closed_at = Some(now.to_rfc3339());
            for i in 0..MAX_REVISIONS {
                template.revisions.push(RevisionRecord {
                    id: format!("v{}", i + 2),
                    text: "revision".repeat(64),
                    sent_at: now.to_rfc3339(),
                    level: RevisionLevel::Acknowledged,
                    message_id: None,
                    wake: false,
                    supersedes: None,
                    report_closed: false,
                    delivered_at: None,
                    in_context_at: None,
                    turn_id: None,
                    acknowledged_at: None,
                    ack_text: None,
                });
            }
            for i in 0..2048 {
                let mut a = template.clone();
                a.ask_id = format!("ask-{i:032x}");
                a.action_id = format!("history-{i}");
                a.seq = i + 1000;
                if with_jobs {
                    a.jobs.push(JobBinding {
                        job_id: format!("job-{i}"),
                        source: JobSource::Auto,
                        attempt: 1,
                        bound_at: now.to_rfc3339(),
                        action_id: None,
                        terminal: None,
                        cancel: None,
                    });
                    if i == 2 || i == 1501 {
                        let mut another = a.jobs[0].clone();
                        another.job_id = format!("second-{i}");
                        a.jobs.push(another);
                    }
                }
                if i == 2047 {
                    a.closed = None;
                    a.closed_at = None;
                }
                state.asks.insert(a.ask_id.clone(), a.into());
            }
        })
        .unwrap();
    let db = store.database_path();
    let generation = hot_store::generation(&db, "asks").unwrap().unwrap();
    let ids = (0..1024)
        .map(|i| ("asks".to_string(), format!("ask-{i:032x}")))
        .collect();
    super::archive::move_rows(&db, generation, &ids, now, now).unwrap();
}

// CACHE_MISS excludes direct overflow reads. Independently guard the
// fixture's logical bytes, and print process transfer counts on serial EVA.
pub(crate) fn io_bytes() -> u64 {
    #[cfg(windows)]
    {
        use windows_sys::Win32::System::Threading::{
            GetCurrentProcess, GetProcessIoCounters, IO_COUNTERS,
        };
        // SAFETY: valid pseudo-handle, counters initialized before use.
        let mut counters: IO_COUNTERS = unsafe { std::mem::zeroed() };
        assert_ne!(
            unsafe { GetProcessIoCounters(GetCurrentProcess(), &mut counters) },
            0
        );
        counters.ReadTransferCount
    }
    #[cfg(not(windows))]
    {
        0
    }
}

pub(crate) fn baseline(store: &AskStore) -> (u64, u64) {
    let io = io_bytes();
    let start = cpu_us();
    let (loaded, bytes) = measure(|| {
        super::archive::verified_history_rows(&store.database_path())
            .unwrap()
            .unwrap()
    });
    let logical: usize = loaded.rows.values().map(Vec::len).sum();
    let state = super::store::ask_state_from_owned_rows(loaded.rows).unwrap();
    assert!(state.asks.len() >= 2048);
    println!(
        "cold+hot logical={logical} process_read={}",
        io_bytes() - io
    );
    assert!(
        logical > 16 * 1024 * 1024 && bytes > 1024 * 1024,
        "cold+hot baseline {logical} bytes, page misses {bytes}"
    );
    (bytes, cpu_us() - start)
}

// agent_list used only the hot half on a process cache miss.
pub(crate) fn hot_baseline(store: &AskStore) -> (u64, u64) {
    let io = io_bytes();
    let start = cpu_us();
    let (rows, bytes) = measure(|| {
        hot_store::verified_rows(&store.database_path(), "asks")
            .unwrap()
            .unwrap()
    });
    let logical: usize = rows.rows.values().map(Vec::len).sum();
    let state = super::store::ask_state_from_owned_rows(rows.rows).unwrap();
    println!("hot logical={logical} process_read={}", io_bytes() - io);
    // Direct overflow reads vary by SQLite build. Check the fixture's
    // decoded size and verify that the counter is enabled independently.
    assert!(
        state.asks.len() >= 1024 && logical > 8 * 1024 * 1024 && bytes > 0,
        "hot baseline {logical} bytes, page misses {bytes}"
    );
    (bytes, cpu_us() - start)
}

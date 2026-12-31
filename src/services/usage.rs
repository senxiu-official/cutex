//! Durable activity shared by management and Agent Bus. The registration
//! timestamp prevents an old writer from renewing a replacement of its slug.
use super::lifecycle::parse_time;
use super::store::{ServiceRecord, ServiceStore, ServicesError, ServicesResult};
use chrono::{DateTime, SecondsFormat, Utc};
use rusqlite::{Connection, OpenFlags, params};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use crate::platform::file_stamp::FileStamp;

pub const CAPABILITY: &str = "service-use-renewal-v1";
pub const UNREADABLE: &str = "usage_ledger_unreadable";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Usage {
    pub at: String,
    pub kind: String,
}

pub(crate) type Activity = BTreeMap<(String, String), Usage>;

pub(crate) struct Snapshot {
    pub activity: Arc<Activity>,
    /// Only a current snapshot may authorize an automatic stop or removal.
    pub current: bool,
}

#[derive(Debug, PartialEq, Eq)]
enum LedgerStamp {
    Missing,
    Present { file: FileStamp, change_counter: u32 },
}

impl LedgerStamp {
    fn read(path: &Path, db: Option<&Connection>) -> io::Result<Self> {
        let Some(db) = db else {
            return if path.try_exists()? {
                Err(io::Error::other("activity ledger appeared during read"))
            } else {
                Ok(Self::Missing)
            };
        };
        let file = FileStamp::of(path).ok_or_else(|| io::Error::other("activity ledger stamp unavailable"))?;
        Ok(Self::Present { file, change_counter: change_counter(db)? })
    }
}

fn change_counter(db: &Connection) -> io::Result<u32> {
    use rusqlite::ffi;
    let mut file = std::ptr::null_mut::<ffi::sqlite3_file>();
    let mut header = [0u8; 28];

    // Read through SQLite's VFS. On Unix, opening and closing a separate
    // descriptor can drop POSIX locks owned by concurrent SQLite connections.
    // SAFETY: the live connection owns the returned sqlite3_file and its VFS
    // methods. The out pointer and 28-byte destination both live through use.
    let result = unsafe {
        let code = ffi::sqlite3_file_control(
            db.handle(), c"main".as_ptr(), ffi::SQLITE_FCNTL_FILE_POINTER,
            (&mut file as *mut *mut ffi::sqlite3_file).cast(),
        );
        if code != ffi::SQLITE_OK {
            return Err(io::Error::other(format!("activity ledger file control: SQLite {code}")));
        }
        let read = file.as_ref().and_then(|file| file.pMethods.as_ref()).and_then(|methods| methods.xRead)
            .ok_or_else(|| io::Error::other("activity ledger VFS has no read method"))?;
        read(file, header.as_mut_ptr().cast(), header.len() as i32, 0)
    };
    // The rollback-journal format increments the counter at offset 24 for
    // committed writes even when mtime and file size remain the same.
    if result != ffi::SQLITE_OK || !header.starts_with(b"SQLite format 3\0") {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid activity ledger header"));
    }
    Ok(u32::from_be_bytes(header[24..28].try_into().expect("four header bytes")))
}

#[derive(Default)]
pub(super) struct Cache {
    snapshot: Mutex<Option<(Option<LedgerStamp>, Arc<Activity>)>>,
    read_failure: Mutex<ReadFailure>,
}

#[derive(Default)]
struct ReadFailure(Option<Instant>);

impl ReadFailure {
    fn should_log(&mut self, now: Instant) -> bool {
        if self.0.is_some_and(|last| now.saturating_duration_since(last) < Duration::from_secs(60)) {
            return false;
        }
        self.0 = Some(now);
        true
    }

    fn recovered(&mut self) {
        self.0 = None;
    }
}

impl Cache {
    pub(super) fn read(&self, store: &ServiceStore) -> Snapshot {
        let path = store.dir().join("activity.sqlite");
        let connection = path.try_exists().map_err(ServicesError::unavailable).and_then(|exists| {
            exists.then(|| open(store, false).map_err(ServicesError::unavailable)).transpose()
        });
        let stamp = connection.as_ref().ok().and_then(|db| LedgerStamp::read(&path, db.as_ref()).ok());
        if let Some(stamp) = stamp.as_ref() {
            let cached = self.snapshot.lock().expect("service activity cache");
            if let Some((_, activity)) = cached.as_ref().filter(|(cached_stamp, _)| cached_stamp.as_ref() == Some(stamp)) {
                self.read_failure.lock().expect("service activity diagnostics").recovered();
                return Snapshot { activity: Arc::clone(activity), current: true };
            }
        }
        let activity = connection.as_ref().map_err(Clone::clone).and_then(|db| {
            db.as_ref().map_or_else(|| Ok(Activity::new()), |db| load_connection(db).map_err(ServicesError::unavailable))
        });
        match activity {
            Ok(activity) => {
                let activity = Arc::new(activity);
                let current = stamp.is_some()
                    && connection.as_ref().ok().and_then(|db| LedgerStamp::read(&path, db.as_ref()).ok()) == stamp;
                *self.snapshot.lock().expect("service activity cache") = Some((stamp.filter(|_| current), Arc::clone(&activity)));
                if current {
                    self.read_failure.lock().expect("service activity diagnostics").recovered();
                }
                Snapshot { activity, current }
            }
            Err(error) => {
                let should_log = self.read_failure.lock().expect("service activity diagnostics").should_log(Instant::now());
                if should_log {
                    eprintln!("services: reading activity failed, postponing usage-based idle actions: {error}");
                }
                let cached = self.snapshot.lock().expect("service activity cache");
                let activity = cached.as_ref().map(|(_, activity)| Arc::clone(activity)).unwrap_or_default();
                Snapshot { activity, current: false }
            }
        }
    }
}

fn open(store: &ServiceStore, write: bool) -> rusqlite::Result<Connection> {
    let flags = if write {
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE
    } else {
        OpenFlags::SQLITE_OPEN_READ_ONLY
    };
    let db = Connection::open_with_flags(store.dir().join("activity.sqlite"), flags)?;
    db.busy_timeout(Duration::from_millis(750))?;
    if write {
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS activity(
                slug TEXT NOT NULL, registration TEXT NOT NULL, used_at TEXT NOT NULL,
                kind TEXT NOT NULL, PRIMARY KEY(slug, registration)
            ) WITHOUT ROWID;",
        )?;
    }
    Ok(db)
}

pub(crate) fn record(
    store: &ServiceStore, service: &ServiceRecord, at: DateTime<Utc>, kind: &str,
) -> ServicesResult<()> {
    let db = open(store, true).map_err(ServicesError::unavailable)?;
    upsert(&db, service, at, kind).map_err(ServicesError::unavailable)
}

pub(super) fn record_proxies(store: &ServiceStore, pending: &[(ServiceRecord, String)]) -> ServicesResult<()> {
    let save = || -> rusqlite::Result<()> {
        let mut db = open(store, true)?;
        let tx = db.transaction()?;
        for (record, at) in pending {
            if let Some(at) = parse_time(at) { upsert(&tx, record, at, "proxy")?; }
        }
        tx.commit()
    };
    save().map_err(ServicesError::unavailable)
}

fn upsert(db: &Connection, service: &ServiceRecord, at: DateTime<Utc>, kind: &str) -> rusqlite::Result<()> {
    db.execute(
        "INSERT INTO activity(slug, registration, used_at, kind) VALUES(?, ?, ?, ?)
         ON CONFLICT(slug, registration) DO UPDATE SET used_at=excluded.used_at, kind=excluded.kind
         WHERE excluded.used_at > activity.used_at",
        params![service.slug, service.created_at, at.to_rfc3339_opts(SecondsFormat::Nanos, true), kind],
    )?;
    Ok(())
}

pub(crate) fn load_snapshot(store: &ServiceStore) -> Snapshot {
    match try_load(store) {
        Ok(activity) => Snapshot { activity: Arc::new(activity), current: true },
        Err(_) => Snapshot { activity: Arc::default(), current: false },
    }
}

pub(crate) fn try_load(store: &ServiceStore) -> ServicesResult<Activity> {
    match open(store, false).and_then(|db| load_connection(&db)) {
        Ok(activity) => Ok(activity),
        Err(_) if store.dir().join("activity.sqlite").try_exists().is_ok_and(|present| !present) => Ok(Activity::new()),
        Err(error) => Err(ServicesError::unavailable(error)),
    }
}

fn load_connection(db: &Connection) -> rusqlite::Result<Activity> {
    const PAGE: usize = 128;
    let tx = db.unchecked_transaction()?;
    let initialized = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='activity')", [], |row| row.get::<_, bool>(0),
    )?;
    if !initialized { return Ok(Activity::new()); }
    let mut activity = Activity::new();
    let mut after: Option<(String, String)> = None;
    let read = |row: &rusqlite::Row<'_>| {
        Ok(((row.get(0)?, row.get(1)?), Usage { at: row.get(2)?, kind: row.get(3)? }))
    };
    loop {
        let page: Vec<_> = if let Some((slug, registration)) = after.as_ref() {
            let mut query = tx.prepare_cached(
                "SELECT slug, registration, used_at, kind FROM activity WHERE (slug, registration) > (?, ?)
                 ORDER BY slug, registration LIMIT ?",
            )?;
            let rows = query.query_map(params![slug, registration, PAGE as i64], read)?;
            rows.collect::<rusqlite::Result<_>>()?
        } else {
            let mut query = tx.prepare_cached(
                "SELECT slug, registration, used_at, kind FROM activity ORDER BY slug, registration LIMIT ?",
            )?;
            let rows = query.query_map([PAGE as i64], read)?;
            rows.collect::<rusqlite::Result<_>>()?
        };
        if page.len() < PAGE {
            activity.extend(page);
            break;
        }
        after = page.last().map(|(key, _)| key.clone());
        activity.extend(page);
    }
    tx.commit()?;
    Ok(activity)
}

pub(crate) fn retire(store: &ServiceStore, service: &ServiceRecord) {
    if let Ok(db) = open(store, false) {
        drop(db);
        let result = open(store, true).and_then(|db| db.execute(
            "DELETE FROM activity WHERE slug=? AND registration=?",
            params![service.slug, service.created_at],
        ));
        if let Err(error) = result {
            eprintln!("services: could not retire activity: {error}");
        }
    }
}

pub(crate) fn last<'a>(activity: &'a Activity, service: &ServiceRecord) -> Option<&'a Usage> {
    activity.get(&(service.slug.clone(), service.created_at.clone()))
}

pub(crate) fn latest<'a>(a: Option<&'a str>, b: Option<&'a str>) -> Option<&'a str> {
    match (a.and_then(parse_time), b.and_then(parse_time)) {
        (None, None) => None,
        (first, second) if first >= second => a,
        _ => b,
    }
}

/// Merge committed explicit use and current/persisted traffic. Old records
/// derive their first timestamp from their own traffic or registration.
pub(crate) fn augment(view: &mut Value, service: &ServiceRecord, usage: Option<&Usage>, traffic: Option<&str>) {
    let proxy_at = latest(traffic, view["lastTrafficAt"].as_str());
    let proxy_at = super::traffic::current_traffic(service, proxy_at.map(str::to_owned));
    let usage_at = usage.map(|value| value.at.as_str());
    let at = latest(usage_at, proxy_at.as_deref());
    let kind = usage.filter(|value| Some(value.at.as_str()) == at).map(|value| value.kind.as_str())
        .or_else(|| at.map(|_| "proxy"));
    let at = json!(at.unwrap_or(&service.created_at));
    let kind = json!(kind);
    view["lastUsedAt"] = at;
    if !kind.is_null() {
        view["lastUseKind"] = kind;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_pages_across_registrations_of_the_same_slug() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE activity(slug TEXT, registration TEXT, used_at TEXT, kind TEXT,
             PRIMARY KEY(slug,registration)) WITHOUT ROWID",
        ).unwrap();
        for registration in 0..259 {
            db.execute(
                "INSERT INTO activity VALUES ('same-slug',?1,'2026-12-06T00:00:00Z','touch')",
                [format!("{registration:03}")],
            ).unwrap();
        }
        let snapshot = load_connection(&db).unwrap();
        assert_eq!(snapshot.len(), 259);
        assert_eq!(snapshot[&("same-slug".into(), "128".into())].kind, "touch");
    }

    #[test]
    fn ledger_warning_logs_once_a_minute_and_again_after_recovery() {
        let mut state = ReadFailure::default();
        let start = Instant::now();
        assert!(state.should_log(start));
        assert!(!state.should_log(start + Duration::from_secs(59)));
        assert!(state.should_log(start + Duration::from_secs(60)));
        state.recovered();
        assert!(state.should_log(start + Duration::from_secs(61)));
    }

    #[test]
    fn same_size_same_mtime_commit_changes_the_sqlite_stamp() {
        let dir = std::env::temp_dir().join(format!("cutex-activity-stamp-{}", uuid::Uuid::new_v4()));
        let store = ServiceStore::new(&dir, "fixture").with_port_probe(|_| true);
        let (service, _) = store.register(serde_json::from_value(json!({"slug":"cache-stamp"})).unwrap(),
            &super::super::store::Caller::Owner).unwrap();
        let cache = Cache::default();
        let now = Utc::now();
        record(&store, &service, now, "touch").unwrap();
        let path = store.dir().join("activity.sqlite");
        let original = path.metadata().unwrap();
        let before = LedgerStamp::read(&path, Some(&open(&store, false).unwrap())).unwrap();
        let cached = cache.read(&store);
        assert_eq!(last(&cached.activity, &service).unwrap().kind, "touch");

        record(&store, &service, now + chrono::Duration::seconds(1), "lease").unwrap();
        std::fs::File::options().write(true).open(&path).unwrap().set_modified(original.modified().unwrap()).unwrap();
        let updated = path.metadata().unwrap();
        assert_eq!(updated.len(), original.len());
        assert_eq!(updated.modified().unwrap(), original.modified().unwrap());
        let (LedgerStamp::Present { change_counter: before, .. }, LedgerStamp::Present { change_counter: after, .. }) =
            (before, LedgerStamp::read(&path, Some(&open(&store, false).unwrap())).unwrap()) else { panic!("expected SQLite stamps"); };
        assert_ne!(before, after);
        let fresh = cache.read(&store);
        assert!(fresh.current);
        assert_eq!(last(&fresh.activity, &service).unwrap().kind, "lease");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn cache_reuses_unchanged_activity_and_reads_committed_changes() {
        let dir = std::env::temp_dir().join(format!("cutex-activity-cache-{}", uuid::Uuid::new_v4()));
        let store = ServiceStore::new(&dir, "fixture").with_port_probe(|_| true);
        let (service, _) = store.register(serde_json::from_value(json!({"slug":"cache"})).unwrap(),
            &super::super::store::Caller::Owner).unwrap();
        let cache = Cache::default();
        let empty = cache.read(&store);
        assert!(empty.current);
        assert!(Arc::ptr_eq(&empty.activity, &cache.read(&store).activity));
        let now = Utc::now();
        record(&store, &service, now, "touch").unwrap();
        let saved = cache.read(&store);
        assert!(saved.current);
        assert_eq!(last(&saved.activity, &service).unwrap().kind, "touch");
        assert!(Arc::ptr_eq(&saved.activity, &cache.read(&store).activity));
        record(&store, &service, now - chrono::Duration::minutes(1), "proxy").unwrap();
        let unchanged = cache.read(&store);
        assert_eq!(last(&unchanged.activity, &service).unwrap().kind, "touch");
        std::fs::remove_dir_all(dir).unwrap();
    }
}

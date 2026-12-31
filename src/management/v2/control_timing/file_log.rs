//! Management owns this file, even with no supervisor. Only typed samples
//! cross the bounded queue. No arbitrary stderr lines or request objects.
use super::http::{Busy, BusyStage, Sample};
use crate::platform::lock_accounting::LockSample;
use anyhow::{ensure, Result};
use crossbeam_channel::{bounded, Sender};
use serde_json::{json, Value};
use std::{
    fs::File,
    io::Write,
    path::Path,
    sync::{
        atomic::{AtomicU64, Ordering::Relaxed},
        Arc, OnceLock,
    },
};

const NAME: &str = "management-timing.jsonl";
const OLD: &str = "management-timing.jsonl.1";
const LIMIT: u64 = 4 * 1024 * 1024;
const CAPACITY: usize = 128;
const BUSY_INTERVAL_NS: u64 = 100_000_000;
static SINK: OnceLock<Sink> = OnceLock::new();

// These are the same closed schemas as the protected GET samples. Values
// originate only from enum labels, numeric measurements, source sites and
// normalized correlation keys. No URL, session, headers or error strings.
enum Record {
    Http(Box<Sample>),
    Lock(Arc<LockSample>),
    Busy(Busy),
}
impl Record {
    fn owner_input(&self) -> bool {
        matches!(self, Self::Http(sample) if sample.is_owner_input())
    }

    fn line(self) -> Result<Vec<u8>> {
        let (kind, mut fields) = match self {
            Self::Http(s) => ("http_slow", s.value()),
            Self::Lock(s) => ("lock_slow", s.completed_sample()),
            Self::Busy(b) => ("host_busy", b.value()),
        };
        fields["event"] = json!(kind);
        let mut line = serde_json::to_vec(&fields)?;
        line.push(b'\n');
        Ok(line)
    }
}

// Whitelist diagnostic categories only. Paths and OS details stay private.
const ERRORS: [&str; 7] = [
    "none",
    "permission",
    "storageFull",
    "busy",
    "missing",
    "io",
    "validationOrOther",
];
fn failure(error: &anyhow::Error) -> u64 {
    use std::io::{Error, ErrorKind::*};
    match error.downcast_ref::<Error>().map(Error::kind) {
        Some(PermissionDenied | ReadOnlyFilesystem) => 1,
        Some(StorageFull | QuotaExceeded) => 2,
        Some(ResourceBusy | WouldBlock) => 3,
        Some(NotFound) => 4,
        Some(_) => 5,
        None => 6,
    }
}

#[derive(Default)]
struct Stats {
    queued: AtomicU64,
    written: AtomicU64,
    dropped: AtomicU64,
    background_pending: AtomicU64,
    failures: AtomicU64,
    last_failure: AtomicU64,
    next_busy: [AtomicU64; 6],
    busy_suppressed: AtomicU64,
    rotations: AtomicU64,
}
impl Stats {
    fn allow_busy(&self, stage: BusyStage, now: u64) -> bool {
        // A retry storm must not suppress the handoff or its terminal record.
        let window = &self.next_busy[stage as usize];
        let next = window.load(Relaxed);
        if now >= next
            && window
                .compare_exchange(next, now.saturating_add(BUSY_INTERVAL_NS), Relaxed, Relaxed)
                .is_ok()
        {
            return true;
        }
        self.busy_suppressed.fetch_add(1, Relaxed);
        false
    }
}
struct Sink {
    queue: Sender<Record>,
    background_limit: u64,
    stats: Arc<Stats>,
    started: bool,
}
impl Sink {
    fn spawn(
        capacity: usize,
        mut write: impl FnMut(&[u8]) -> Result<bool> + Send + 'static,
    ) -> Self {
        let (queue, rx) = bounded::<Record>(capacity);
        let stats = Arc::new(Stats::default());
        let worker = stats.clone();
        let started = std::thread::Builder::new()
            .name("management-timing-log".into())
            .spawn(move || {
                while let Ok(record) = rx.recv() {
                    if !record.owner_input() {
                        worker.background_pending.fetch_sub(1, Relaxed);
                    }
                    match record.line().and_then(|bytes| write(&bytes)) {
                        Ok(rotated) => {
                            worker.written.fetch_add(1, Relaxed);
                            if rotated {
                                worker.rotations.fetch_add(1, Relaxed);
                            }
                        }
                        Err(error) => {
                            // Never recursively log an I/O error or expose its path.
                            worker.last_failure.store(failure(&error), Relaxed);
                            worker.failures.fetch_add(1, Relaxed);
                        }
                    }
                }
            })
            .is_ok();
        Self {
            queue,
            background_limit: (capacity - capacity / 4) as u64,
            stats,
            started,
        }
    }
    fn offer(&self, record: Record) {
        // One writer and one FIFO. Reserve a quarter of the bounded space
        // for owner input even when concurrent background producers race.
        let background = !record.owner_input();
        if background && self.stats.background_pending.fetch_update(Relaxed, Relaxed, |used| {
            (used < self.background_limit).then_some(used + 1)
        }).is_err() {
            self.stats.dropped.fetch_add(1, Relaxed);
            return;
        }
        if self.queue.try_send(record).is_ok() {
            self.stats.queued.fetch_add(1, Relaxed);
        } else {
            if background { self.stats.background_pending.fetch_sub(1, Relaxed); }
            self.stats.dropped.fetch_add(1, Relaxed);
        }
    }
}

pub(crate) fn start() {
    SINK.get_or_init(|| {
        Sink::spawn(CAPACITY, |line| {
            let dir = crate::config::paths::runtime_dir()?.join("service-logs");
            append(&dir, line, LIMIT)
        })
    });
}

pub(super) fn request(sample: &Sample) {
    if let Some(sink) = SINK.get() {
        sink.offer(Record::Http(Box::new(sample.clone())));
    }
}
pub(crate) fn lock(sample: &Arc<LockSample>) {
    if let Some(sink) = SINK.get() {
        sink.offer(Record::Lock(sample.clone()));
    }
}
pub(super) fn busy(sample: Busy) {
    #[cfg(test)]
    if let Some(queue) = TEST_SINK.with(|slot| slot.borrow().clone()) {
        // Capture before rate limiting so tests can detect duplicates.
        assert!(queue.try_send(Record::Busy(sample)).is_ok());
        return;
    }
    if let Some(sink) = SINK.get() {
        if sink.stats.allow_busy(
            sample.stage,
            super::nanos(super::registry().origin.elapsed()),
        ) {
            sink.offer(Record::Busy(sample));
        }
    }
}

#[cfg(test)]
thread_local! {
    static TEST_SINK: std::cell::RefCell<Option<Sender<Record>>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn capture_busy(run: impl FnOnce()) -> Vec<Value> {
    let (queue, rx) = bounded(CAPACITY);
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            TEST_SINK.with(|s| s.replace(None));
        }
    }
    assert!(TEST_SINK.with(|s| s.replace(Some(queue))).is_none());
    let _reset = Reset;
    run();
    tests::read_back(rx.try_iter())
}

/// Read counters only. The diagnostics endpoint never opens or parses the log.
pub(super) fn counters() -> Value {
    let Some(sink) = SINK.get() else {
        return json!({"enabled":false});
    };
    let s = &sink.stats;
    let drops = s.dropped.load(Relaxed);
    let failures = s.failures.load(Relaxed);
    json!({"enabled":true,"started":sink.started,"file":NAME,"previous":OLD,
        "maxBytes":LIMIT,"capacity":CAPACITY,"pending":sink.queue.len(),
        "enqueued":s.queued.load(Relaxed),"written":s.written.load(Relaxed),
        "queueDrops":drops,"writeFailures":failures,"ownerReserved":CAPACITY / 4,
        "evidenceIncomplete":!sink.started || drops > 0 || failures > 0,
        "lastFailure":ERRORS[s.last_failure.load(Relaxed) as usize],
        "hostBusyIntervalMs":BUSY_INTERVAL_NS / 1_000_000,"hostBusyLimitScope":"stage","hostBusySuppressed":s.busy_suppressed.load(Relaxed),
        "rotations":s.rotations.load(Relaxed)})
}

fn append(dir: &Path, line: &[u8], limit: u64) -> Result<bool> {
    ensure!(line.len() as u64 <= limit, "oversize timing record");
    super::super::event_blobs::with_private_directory(dir, &[NAME, OLD], |path, root| {
        let mut file = open(path, root)?;
        let rotate = file.metadata()?.len().saturating_add(line.len() as u64) > limit;
        if rotate {
            // Keep per-record flushes off the SQLite workload's storage path.
            // Sync the completed segment before replacing the previous one.
            file.sync_data()?;
            drop(file);
            replace(path, root)?;
            file = open(path, root)?;
        }
        file.write_all(line)?;
        Ok(rotate)
    })
}

#[cfg(unix)]
fn open(_path: &Path, root: &File) -> Result<File> {
    use rustix::fs::{openat, Mode, OFlags};
    use std::os::unix::fs::MetadataExt;
    let flags = OFlags::CREATE
        | OFlags::APPEND
        | OFlags::WRONLY
        | OFlags::CLOEXEC
        | OFlags::NOFOLLOW
        | OFlags::NONBLOCK;
    let file = File::from(
        openat(root, NAME, flags, Mode::RUSR | Mode::WUSR).map_err(std::io::Error::from)?,
    );
    let m = file.metadata()?;
    ensure!(
        m.is_file() && m.uid() == root.metadata()?.uid() && m.nlink() == 1 && m.mode() & 0o077 == 0,
        "unsafe timing file"
    );
    Ok(file)
}

#[cfg(unix)]
fn replace(_path: &Path, root: &File) -> Result<()> {
    // renameat replaces the directory entry itself, never follows a link.
    rustix::fs::renameat(root, NAME, root, OLD).map_err(std::io::Error::from)?;
    root.sync_all()?;
    Ok(())
}

#[cfg(windows)]
fn open(path: &Path, root: &File) -> Result<File> {
    use crate::platform::private_fs::{identity, open_child};
    use std::io::{Seek, SeekFrom};
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{
        GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION,
    };
    let mut file = open_child(
        path,
        identity(root)?,
        NAME,
        libc::O_RDWR | libc::O_CREAT,
        false,
    )?;
    let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
    ensure!(
        unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } != 0
            && info.nNumberOfLinks == 1,
        "unsafe timing file"
    );
    file.seek(SeekFrom::End(0))?;
    Ok(file)
}

#[cfg(windows)]
fn replace(path: &Path, root: &File) -> Result<()> {
    use crate::platform::private_fs::{identity, replace_child};
    replace_child(path, identity(root)?, NAME, OLD)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::server::SimpleHttpRequest;
    use std::{fs, path::PathBuf, time::Duration};

    struct Fixture(PathBuf);
    impl Fixture {
        fn new() -> Self {
            Self(
                std::env::temp_dir()
                    .canonicalize()
                    .unwrap()
                    .join(format!("timing-{}", uuid::Uuid::new_v4())),
            )
        }
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    pub(super) fn read_back(records: impl Iterator<Item = Record>) -> Vec<Value> {
        let dir = Fixture::new();
        let mut records = records.peekable();
        if records.peek().is_none() {
            return Vec::new();
        }
        for record in records {
            append(&dir.0, &record.line().unwrap(), LIMIT).unwrap();
        }
        fs::read_to_string(dir.0.join(NAME))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn request_record(id: &str) -> Record {
        let req = SimpleHttpRequest {
            path: "/v2/sessions/secret-session/cutex/requests?private=secret-url".into(),
            method: "POST".into(),
            headers: [("authorization".into(), "Bearer secret-credential".into())].into(),
            body: serde_json::to_vec(&json!({"method":"cutex/userInput/submit",
                "requestId":id,"params":{"input":"secret-payload"}}))
            .unwrap(),
        };
        Record::Http(Box::new(super::super::http::slow_fixture(&req)))
    }

    #[test]
    fn rotates_before_overflow_and_keeps_only_one_previous_file() {
        let dir = Fixture::new();
        let line = b"{\"a\":1}\n";
        let limit = line.len() as u64;
        assert!(!append(&dir.0, line, limit).unwrap());
        assert!(append(&dir.0, b"{\"a\":2}\n", limit).unwrap());
        assert!(append(&dir.0, b"{\"a\":3}\n", limit).unwrap());
        assert!(append(&dir.0, b"too large\n", limit).is_err());
        assert_eq!(fs::read(dir.0.join(NAME)).unwrap(), b"{\"a\":3}\n");
        assert_eq!(fs::read(dir.0.join(OLD)).unwrap(), b"{\"a\":2}\n");
        assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 2);
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            assert_eq!(fs::metadata(&dir.0).unwrap().mode() & 0o777, 0o700);
            assert_eq!(
                fs::metadata(dir.0.join(NAME)).unwrap().mode() & 0o777,
                0o600
            );
        }
    }

    #[test]
    fn persistent_records_have_only_typed_fields_and_link_the_request() {
        let dir = Fixture::new();
        let id = uuid::Uuid::new_v4().to_string();
        let _scope = super::super::http::worker(&id);
        let lock = crate::platform::lock_accounting::completed_fixture();
        for event in [
            request_record(&id),
            Record::Lock(lock),
            request_record("secret-id\nBearer secret-token"),
        ] {
            append(&dir.0, &event.line().unwrap(), LIMIT).unwrap();
        }
        let data = fs::read_to_string(dir.0.join(NAME)).unwrap();
        assert!(!data.contains("secret") && !data.contains("Bearer"));
        let rows: Vec<Value> = data
            .lines()
            .map(|s| serde_json::from_str(s).unwrap())
            .collect();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0]["event"], "http_slow");
        assert!(rows[0]["inputNs"]["HttpOther"].is_u64());
        assert!(rows[0]["inputCalls"].is_object());
        assert_eq!(rows[0]["requestId"], id);
        assert_eq!(rows[1]["event"], "lock_slow");
        assert_eq!(rows[1]["requestId"], id);
        assert!(rows[1]["waitNs"].is_u64() && rows[1]["holdNs"].is_u64());
        assert!(rows[2]["requestId"]
            .as_str()
            .unwrap()
            .starts_with("sha256:"));
    }

    #[test]
    fn busy_has_a_separate_rate_limit_and_failures_do_not_expose_paths() {
        let stats = Stats::default();
        assert!(stats.allow_busy(BusyStage::HttpResponse, 0));
        assert!(!stats.allow_busy(BusyStage::HttpResponse, BUSY_INTERVAL_NS - 1));
        assert!(stats.allow_busy(BusyStage::IngressResult, 1));
        assert!(stats.allow_busy(BusyStage::IngressRetry, 1));
        assert!(stats.allow_busy(BusyStage::IngressTerminal, 1));
        assert!(stats.allow_busy(BusyStage::HeldBackoff, 1));
        assert!(stats.allow_busy(BusyStage::HeldTerminal, 1));
        assert!(stats.allow_busy(BusyStage::HttpResponse, BUSY_INTERVAL_NS));
        assert_eq!(stats.busy_suppressed.load(Relaxed), 1);
        let error = std::io::Error::new(std::io::ErrorKind::StorageFull, "private path");
        assert_eq!(ERRORS[failure(&error.into()) as usize], "storageFull");
    }

    #[test]
    fn b2_queue_head_retains_owner_space_when_background_is_full() {
        let (entered, started) = bounded(1);
        let (release, wait) = bounded(1);
        let (seen, rows) = bounded(5);
        let mut first = true;
        let sink = Sink::spawn(4, move |bytes| {
            if first {
                first = false;
                entered.send(()).unwrap();
                wait.recv_timeout(Duration::from_secs(5)).unwrap();
            }
            seen.send(serde_json::from_slice::<Value>(bytes).unwrap()).unwrap();
            Ok(false)
        });
        let lock = crate::platform::lock_accounting::completed_fixture();
        sink.offer(Record::Lock(lock.clone()));
        started.recv_timeout(Duration::from_secs(2)).unwrap();
        for _ in 0..4 { sink.offer(Record::Lock(lock.clone())); }
        sink.offer(request_record("private-owner-token"));
        release.send(()).unwrap();
        let records: Vec<_> = (0..5).map(|_| rows.recv_timeout(Duration::from_secs(2)).unwrap()).collect();
        assert_eq!(records[4]["event"], "http_slow");
        assert_eq!(sink.stats.dropped.load(Relaxed), 1);
        assert!(!json!(records).to_string().contains("private-owner-token"));
    }

    #[test]
    fn blocked_and_failing_disk_never_blocks_the_producer_and_writer_recovers() {
        let (entered, started) = bounded(1);
        let (release, wait) = bounded(1);
        let (recovered, done) = bounded(1);
        let mut first = true;
        let sink = Sink::spawn(1, move |_| {
            if first {
                first = false;
                entered.send(()).unwrap();
                wait.recv_timeout(Duration::from_secs(5)).unwrap();
                anyhow::bail!("synthetic disk failure");
            }
            recovered.send(()).unwrap();
            Ok(false)
        });
        assert!(sink.started);
        sink.offer(request_record("first"));
        started.recv_timeout(Duration::from_secs(2)).unwrap();
        sink.offer(request_record("queued"));
        sink.offer(request_record("dropped"));
        assert_eq!(sink.stats.dropped.load(Relaxed), 1);
        assert_eq!(sink.stats.queued.load(Relaxed), 2);
        release.send(()).unwrap();
        done.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(sink.stats.failures.load(Relaxed), 1);
        assert_eq!(
            ERRORS[sink.stats.last_failure.load(Relaxed) as usize],
            "validationOrOther"
        );
    }

    #[cfg(unix)]
    #[test]
    fn refuses_directory_links_and_symlink_or_hardlink_log_files() {
        use std::os::unix::fs::symlink;
        let dir = Fixture::new();
        let real = dir.0.join("real");
        append(&real, b"safe\n", LIMIT).unwrap();
        let linked = dir.0.join("link");
        symlink(&real, &linked).unwrap();
        assert!(append(&linked, b"bad\n", LIMIT).is_err());
        let target = real.join(NAME);
        symlink(&target, dir.0.join(NAME)).unwrap();
        assert!(append(&dir.0, b"bad\n", LIMIT).is_err());
        fs::hard_link(&target, dir.0.join("other")).unwrap();
        assert!(append(&real, b"bad\n", LIMIT).is_err());
        assert_eq!(fs::read(target).unwrap(), b"safe\n");
    }
}

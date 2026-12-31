//! Full capture for private stress runs. The writer owns the only file handle.
//! Admission and completion never wait for disk, a free queue slot or shutdown.
//! A lost event invalidates the entire window, even when its duration was zero.
use super::{source, Site};
use crossbeam_channel::{bounded, Receiver, Sender};
use serde_json::json;
use std::{
    fs::File,
    io::{self, BufWriter, Write},
    panic::Location,
    path::{Path, PathBuf},
    sync::{
        atomic::{
            AtomicU64,
            Ordering::{AcqRel, Acquire, Relaxed},
        },
        OnceLock,
    },
    thread::ThreadId,
    time::{Duration, Instant},
};

const CAPACITY: usize = 65536;
const LIMIT_NS: u64 = 50_000_000;
const CLOSED: u64 = 1 << 63;
static TRACE: OnceLock<Trace> = OnceLock::new();

struct Trace {
    origin: Instant,
    // High bit closes admission. Low bits include producers until after try_send.
    active: AtomicU64,
    acquired: AtomicU64,
    released: AtomicU64,
    dropped: AtomicU64,
    over: AtomicU64,
    max: AtomicU64,
    tx: Sender<Event>,
}

#[derive(Debug)]
struct Event {
    seq: u64,
    thread: ThreadId,
    lock: &'static str,
    mode: &'static str,
    site: Site,
    acquired: Instant,
    wait: u64,
    hold: u64,
}

fn ns(duration: Duration) -> u64 {
    duration.as_nanos().min(u64::MAX as u128) as u64
}

impl Trace {
    fn new(tx: Sender<Event>) -> Self {
        Self {
            origin: Instant::now(),
            active: 0.into(),
            acquired: 0.into(),
            released: 0.into(),
            dropped: 0.into(),
            over: 0.into(),
            max: 0.into(),
            tx,
        }
    }

    fn enter(
        &self,
        lock: &'static str,
        mode: &'static str,
        site: Site,
        start: Instant,
        at: Instant,
    ) -> Option<Event> {
        // A racing close either waits for this event or precedes admission.
        self.active
            .fetch_update(AcqRel, Acquire, |v| (v < CLOSED).then_some(v + 1))
            .ok()?;
        Some(Event {
            seq: self.acquired.fetch_add(1, Relaxed) + 1,
            thread: std::thread::current().id(),
            lock,
            mode,
            site,
            acquired: at,
            wait: ns(at.duration_since(start)),
            hold: 0,
        })
    }

    fn finish(&self, mut event: Event, end: Instant) {
        event.hold = ns(end.duration_since(event.acquired));
        self.max.fetch_max(event.hold, Relaxed);
        if event.hold > LIMIT_NS {
            self.over.fetch_add(1, Relaxed);
        }
        self.released.fetch_add(1, Relaxed);
        if self.tx.try_send(event).is_err() {
            self.dropped.fetch_add(1, Relaxed);
        }
        self.active.fetch_sub(1, AcqRel);
    }

    fn write(&self, rx: Receiver<Event>, mut out: BufWriter<File>, stop: &Path) -> io::Result<()> {
        let mut poll = Instant::now();
        loop {
            if poll.elapsed() >= Duration::from_millis(50) {
                if stop.try_exists()? {
                    self.active.fetch_or(CLOSED, AcqRel);
                }
                poll = Instant::now();
            }
            if self.active.load(Acquire) == CLOSED {
                // All admitted producers published or counted a drop.
                while let Ok(row) = rx.try_recv() {
                    self.row(&mut out, row)?;
                }
                writeln!(
                    out,
                    "{}",
                    json!({"event":"end","acquired":self.acquired.load(Relaxed),
                    "released":self.released.load(Relaxed),"dropped":self.dropped.load(Relaxed),
                    "over":self.over.load(Relaxed),"maxNs":self.max.load(Relaxed),
                    "closedNs":ns(self.origin.elapsed())})
                )?;
                return out.flush();
            }
            if let Ok(row) = rx.recv_timeout(Duration::from_millis(50)) {
                self.row(&mut out, row)?;
            }
        }
    }

    fn row(&self, out: &mut impl Write, row: Event) -> io::Result<()> {
        #[derive(serde::Serialize)]
        #[serde(rename_all = "camelCase")]
        struct Row {
            event: &'static str,
            seq: u64,
            thread: String,
            lock: &'static str,
            mode: &'static str,
            file: &'static str,
            line: u32,
            column: u32,
            acquired_ns: u64,
            wait_ns: u64,
            hold_ns: u64,
        }
        serde_json::to_writer(
            &mut *out,
            &Row {
                event: "hold",
                seq: row.seq,
                thread: format!("{:?}", row.thread),
                lock: row.lock,
                mode: row.mode,
                file: source(row.site),
                line: row.site.line(),
                column: row.site.column(),
                acquired_ns: ns(row.acquired.duration_since(self.origin)),
                wait_ns: row.wait,
                hold_ns: row.hold,
            },
        )?;
        out.write_all(b"\n")
    }
}

/// Called before starting the CLI. Unset in production, with no reporter or timer.
/// The driver stops the window while the target is alive, before process teardown.
pub fn start() -> io::Result<()> {
    let Some(dir) = crate::config::env::var_os("CUTEX_TEST_LOCK_TRACE_DIR") else {
        return Ok(());
    };
    let pid = std::process::id();
    if crate::config::env::var_os("CUTEX_TEST_LOCK_TRACE_PID")
        .is_some_and(|p| p != std::ffi::OsStr::new(&pid.to_string()))
    {
        return Ok(());
    }
    let home = PathBuf::from(crate::config::env::var_os("CUTEX_TEST_PRIVATE_HOME").unwrap_or_default());
    let dir = PathBuf::from(dir);
    if !home.is_absolute()
        || !dir.is_absolute()
        || std::env::var_os("HOME").as_deref() != Some(home.as_os_str())
        || !home
            .join(crate::config::paths::PRIVATE_HOME_MARKER)
            .is_file()
        || crate::config::paths::is_real_user_home(&home.canonicalize()?)
        || !dir.canonicalize()?.starts_with(home.canonicalize()?)
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "lock trace requires a marked private home",
        ));
    }
    let stop = dir.join(format!("stop-{pid}"));
    if stop.try_exists()? {
        return Err(io::Error::other("stale trace stop marker"));
    }
    let mut out = BufWriter::with_capacity(
        256 * 1024,
        File::create_new(dir.join(format!("{pid}.jsonl")))?,
    );
    writeln!(
        out,
        "{}",
        json!({"schema":1,"event":"start","pid":pid,
        "instance":uuid::Uuid::new_v4().simple().to_string(),"capacity":CAPACITY})
    )?;
    out.flush()?;
    let (tx, rx) = bounded(CAPACITY);
    TRACE
        .set(Trace::new(tx))
        .map_err(|_| io::Error::other("duplicate trace initialization"))?;
    let trace = TRACE.get().expect("initialized");
    std::thread::Builder::new()
        .name("cutex-lock-trace".into())
        .spawn(move || {
            if let Err(error) = trace.write(rx, out, &stop) {
                eprintln!("cutex lock trace incomplete: {error}");
            }
        })?;
    Ok(())
}

#[derive(Debug)]
pub(crate) struct Hold(Event);
impl Hold {
    pub(super) fn enter(
        lock: &'static str,
        mode: &'static str,
        site: Site,
        start: Instant,
        at: Instant,
    ) -> Option<Self> {
        TRACE.get()?.enter(lock, mode, site, start, at).map(Self)
    }
    pub(super) fn release(self, end: Instant) {
        TRACE.get().expect("trace active").finish(self.0, end);
    }
}

/// Declare before the resource so unwinding records AFTER the resource drops.
/// For explicit unlock call finish immediately after success.
#[derive(Default, Debug)]
pub(crate) struct Timer(Option<Hold>);
impl Timer {
    pub(crate) fn finish(&mut self) {
        if let Some(hold) = self.0.take() {
            hold.release(Instant::now());
        }
    }
}
impl Drop for Timer {
    fn drop(&mut self) {
        self.finish();
    }
}

pub(crate) struct Wait(Option<Instant>);
impl Wait {
    pub(crate) fn start() -> Self {
        Self(TRACE.get().map(|_| Instant::now()))
    }

    #[track_caller]
    pub(crate) fn acquired(self, lock: &'static str, mode: &'static str) -> Timer {
        let site = Location::caller();
        Timer(
            self.0
                .and_then(|start| Hold::enter(lock, mode, site, start, Instant::now())),
        )
    }

    #[track_caller]
    pub(crate) fn guard<G>(self, guard: G, lock: &'static str) -> Timed<G> {
        Timed(guard, self.acquired(lock, "exclusive"))
    }
}

// Rust drops fields in declaration order, including on unwinding.
pub(crate) struct Timed<G>(pub(crate) G, pub(crate) Timer);
impl<G: std::ops::Deref> std::ops::Deref for Timed<G> {
    type Target = G::Target;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
impl<G: std::ops::DerefMut> std::ops::DerefMut for Timed<G> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

/// The lock is still std::sync::Mutex. Keep the existing poisoning and try semantics.
pub(crate) struct ExecutionMutex(pub(crate) std::sync::Mutex<()>);
pub(crate) type ExecutionGuard = Timed<std::sync::MutexGuard<'static, ()>>;
impl ExecutionMutex {
    #[track_caller]
    pub(crate) fn lock(&'static self) -> std::sync::LockResult<ExecutionGuard> {
        let wait = Wait::start();
        match self.0.lock() {
            Ok(g) => Ok(wait.guard(g, "provider_execution")),
            Err(p) => Err(std::sync::PoisonError::new(
                wait.guard(p.into_inner(), "provider_execution"),
            )),
        }
    }
    #[track_caller]
    pub(crate) fn try_lock(&'static self) -> std::sync::TryLockResult<ExecutionGuard> {
        use std::sync::TryLockError;
        let wait = Wait::start();
        match self.0.try_lock() {
            Ok(g) => Ok(wait.guard(g, "provider_execution")),
            Err(TryLockError::WouldBlock) => Err(TryLockError::WouldBlock),
            Err(TryLockError::Poisoned(p)) => Err(TryLockError::Poisoned(
                std::sync::PoisonError::new(wait.guard(p.into_inner(), "provider_execution")),
            )),
        }
    }
}

pub(crate) use crate::store::timed_transaction::{Deferred, Immediate};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::platform::lock_accounting::{FileGuard, Lock};

    #[test]
    fn exact_boundary_and_overflow_survive_lost_events() {
        let (tx, rx) = bounded(1);
        let trace = Trace::new(tx);
        let at = trace.origin + Duration::from_secs(3);
        for hold in [LIMIT_NS, LIMIT_NS + 1] {
            let event = trace
                .enter(
                    "authority",
                    "exclusive",
                    Location::caller(),
                    trace.origin,
                    at,
                )
                .unwrap();
            trace.finish(event, at + Duration::from_nanos(hold));
        }
        assert_eq!(rx.try_recv().unwrap().wait, 3_000_000_000);
        assert_eq!(trace.max.load(Relaxed), LIMIT_NS + 1);
        assert_eq!(trace.dropped.load(Relaxed), 1);
        assert_eq!(trace.over.load(Relaxed), 1);
        assert_eq!(trace.acquired.load(Relaxed), 2);
        assert_eq!(trace.released.load(Relaxed), 2);
    }

    #[test]
    fn capture_private_child() {
        if crate::config::env::var_os("CUTEX_TEST_C3_CHILD").is_none() {
            return;
        }
        start().unwrap();
        let trace = TRACE.get().unwrap();
        let dir = PathBuf::from(crate::config::env::var_os("CUTEX_TEST_LOCK_TRACE_DIR").unwrap());
        let file = dir.join("sensitive-path");
        let guard = FileGuard::acquire(File::create_new(&file).unwrap(), Lock::Authority).unwrap();
        let other = File::options().read(true).write(true).open(&file).unwrap();
        assert!(FileGuard::try_acquire(other, Lock::Authority)
            .unwrap()
            .is_none());
        let database = dir.join("writer.sqlite3");
        let mut db = rusqlite::Connection::open(&database).unwrap();
        db.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE example(id INTEGER PRIMARY KEY);")
            .unwrap();
        let mut reader = rusqlite::Connection::open_with_flags(
            &database,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        reader.busy_timeout(Duration::ZERO).unwrap();
        let writer = Immediate::begin(&mut db, "sqlite_immediate").unwrap();
        writer
            .execute("INSERT INTO example VALUES (1)", [])
            .unwrap();
        let read = Deferred::begin(&mut reader, "asks_deferred").unwrap();
        assert_eq!(
            read.query_row("SELECT COUNT(*) FROM example", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            0
        );
        drop(read);
        assert!(reader.is_autocommit());
        writer.rollback().unwrap();
        drop(reader);
        drop(db);
        let stop = dir.join(format!("stop-{}", std::process::id()));
        File::create_new(stop).unwrap();
        let timeout = Instant::now() + Duration::from_secs(15);
        while trace.active.load(Acquire) & CLOSED == 0 {
            assert!(Instant::now() < timeout);
            std::thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(trace.active.load(Acquire), CLOSED + 1);
        std::thread::sleep(Duration::from_millis(55));
        guard.unlock().unwrap();
        let path = dir.join(format!("{}.jsonl", std::process::id()));
        loop {
            let text = std::fs::read_to_string(&path).unwrap();
            if text.contains("\"event\":\"end\"") && text.ends_with('\n') {
                break;
            }
            assert!(Instant::now() < timeout);
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn file_guard_is_counted_once_across_window_close() {
        let dir = std::env::temp_dir().join(format!("c3-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        File::create_new(dir.join(crate::config::paths::PRIVATE_HOME_MARKER)).unwrap();
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "platform::lock_accounting::runtime::tests::capture_private_child",
            ])
            .env_remove("TETHYS_UNE_TEST_C3_CHILD")
            .env("CUTEX_TEST_C3_CHILD", "1")
            .env_remove("TETHYS_UNE_TEST_PRIVATE_HOME").env("CUTEX_TEST_PRIVATE_HOME", &dir)
            .env("HOME", &dir)
            .env_remove("TETHYS_UNE_TEST_LOCK_TRACE_DIR").env("CUTEX_TEST_LOCK_TRACE_DIR", &dir)
            .env_remove("TETHYS_UNE_TEST_LOCK_TRACE_PID").env_remove("CUTEX_TEST_LOCK_TRACE_PID")
            .spawn()
            .unwrap();
        let pid = child.id();
        assert!(child.wait().unwrap().success());
        let text = std::fs::read_to_string(dir.join(format!("{pid}.jsonl"))).unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
        assert!(!text.contains("sensitive-path"));
        let rows: Vec<serde_json::Value> = text
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(rows.len(), 5);
        assert_eq!(rows[1]["seq"], 3);
        assert_eq!(rows[1]["lock"], "asks_deferred");
        assert_eq!(rows[2]["seq"], 2);
        assert_eq!(rows[2]["lock"], "sqlite_immediate");
        assert_eq!(rows[3]["seq"], 1);
        assert_eq!(rows[3]["lock"], "authority");
        assert!(rows[3]["holdNs"].as_u64().unwrap() > LIMIT_NS);
        assert_eq!(rows[4]["acquired"], 3);
        assert_eq!(rows[4]["released"], 3);
        assert_eq!(rows[4]["dropped"], 0);
        assert!(rows[4]["over"].as_u64().unwrap() > 0);
    }
}

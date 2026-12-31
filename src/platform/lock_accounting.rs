//! Bounded process-local lock accounting. Source locations and process/thread
//! identities and fixed correlation keys only. No user paths or payloads.
//! Every attempt is counted. Slow samples are rate limited and printed only
//! after the OS lock closes. Cross-process holders correlate by PID + ticket
//! in the daemon logs; this registry never pretends to see another process.
use serde_json::json;
use std::sync::atomic::{AtomicU64, Ordering};
use crossbeam_channel::{bounded, Sender};

mod metrics;
pub mod runtime;
pub use metrics::{snapshot, Attempt};
pub(crate) use metrics::Active as LockSample;
#[cfg(test)]
pub(crate) use metrics::completed_fixture;

type Report = (&'static str, Box<dyn FnOnce() -> String + Send>);
static LOG_DROPS: AtomicU64 = AtomicU64::new(0);

fn reporter() -> Option<&'static Sender<Report>> {
    static SENDER: OnceLock<Option<Sender<Report>>> = OnceLock::new();
    SENDER.get_or_init(|| {
        let (sender, receiver) = bounded::<Report>(16);
        std::thread::Builder::new()
            .name("cutex-lock-reporter".into())
            .spawn(move || {
                use std::io::Write;
                while let Ok((prefix, format)) = receiver.recv() {
                    let line = format();
                    let _ = writeln!(std::io::stderr().lock(), "{prefix} {line}");
                }
            })
            .ok()?;
        Some(sender)
    }).as_ref()
}

pub(crate) fn async_report(prefix: &'static str, format: impl FnOnce() -> String + Send + 'static) {
    if let Some(sender) = reporter() {
        enqueue_report(sender, (prefix, Box::new(format)));
    } else {
        LOG_DROPS.fetch_add(1, Ordering::Relaxed);
    }
}

fn enqueue_report(sender: &Sender<Report>, report: Report) {
    if sender.try_send(report).is_err() {
        LOG_DROPS.fetch_add(1, Ordering::Relaxed);
    }
}

pub(crate) fn source(site: Site) -> &'static str {
    let file = site.file();
    if file.starts_with("src/") || file.starts_with("src\\") {
        file
    } else {
        file.rsplit(['/', '\\']).next().unwrap_or("unknown")
    }
}
use std::{
    cell::RefCell,
    collections::VecDeque,
    fs::File,
    panic::Location,
    rc::Rc,
    sync::{Mutex, OnceLock},
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lock {
    Authority,
    SessionStore,
    AsksWrite,
    Integration,
    Usage,
    UsageSource,
}
impl Lock {
    fn label(self) -> &'static str {
        match self {
            Self::Authority => "authority",
            Self::SessionStore => "session_store",
            Self::AsksWrite => "asks_write",
            Self::Integration => "integration",
            Self::Usage => "usage",
            Self::UsageSource => "usage_source",
        }
    }
}

// The mechanical review script reads these same selectors from the diff tip.
// Qualified selectors distinguish leaf functions from unrelated methods.
macro_rules! slow_operations {
    ($($name:ident => [$($selector:literal),+ $(,)?]),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        pub enum SlowOperation { $($name),+ }
        impl SlowOperation {
            fn label(self) -> &'static str {
                match self { $(Self::$name => stringify!($name)),+ }
            }
        }
    };
}

slow_operations! {
    Http => ["request_resolved", "request_with_settings", "RemoteFolders::read", "bus.ack", "TcpStream::connect", "TcpStream::connect_timeout", "ureq::get", "ureq::post", "*.send", "*.call", "*.send_json", "*.send_string", "*.send_bytes", "*.send_form"],
    ProcessStart => ["run_codex_process", "spawn_detached", "spawn_detached_in_job", "*.spawn", "*.output", "*.status"],
    ProcessStop => ["terminate_process_and_wait", "terminate_process_tree", "*.kill"],
    ProcessWait => ["wait_for_processes_exit", "wait_for_job_empty", "*.wait", "*.wait_with_output"],
    ProcessScan => ["resources::sweep"],
    RuntimeStop => ["stop_runtime_before_archive", "stop_processes", "*.stop_runtime", "*.stop_and_verify"],
    RuntimeVerify => ["validate_upgrade_source", "install_target_manifest", "verify_stopped", "*.verify_offline", "LocalDeployment::materialize_v3_upgrade", "StockBundle::load", "occurrence_in", "*.fence"],
    ArchiveRestore => ["runtime.prepare", "archive_records::restore"],
    DirectoryScan => ["read_dir", "WalkDir::new"],
    StoreScan => ["*.durable_agent_candidates"],
    BulkDelete => ["remove_dir_all"],
    RetrySleep => ["thread::sleep", "tokio::time::sleep"],
    ThreadWait => ["*.join", "*.recv", "*.recv_timeout"],
    SqliteMaintenance => ["import", "roster_sql::import_legacy", "sqlite_snapshot", "storage_cleanup_vacuum::compact"],
}

type Site = &'static Location<'static>;

mod known_sites;

#[derive(Clone, Copy)]
struct HeldLock {
    lock: Lock,
    site: Site,
}

thread_local! {
    static HELD_LOCKS: RefCell<Vec<HeldLock>> = const { RefCell::new(Vec::new()) };
}

struct HeldMarker {
    entry: HeldLock,
    // File guards are thread-affine so their drop removes the same TLS entry.
    _thread: std::marker::PhantomData<Rc<()>>,
}

impl HeldMarker {
    fn enter(lock: Lock, site: Site) -> Self {
        let entry = HeldLock { lock, site };
        HELD_LOCKS.with(|held| held.borrow_mut().push(entry));
        Self { entry, _thread: std::marker::PhantomData }
    }
}

impl Drop for HeldMarker {
    fn drop(&mut self) {
        let _ = HELD_LOCKS.try_with(|held| {
            let mut held = held.borrow_mut();
            if let Some(index) = held.iter().rposition(|entry| {
                entry.lock == self.entry.lock && entry.site == self.entry.site
            }) {
                held.remove(index);
            }
        });
    }
}

/// Guarded versions of direct product I/O use this macro to keep their
/// normal arguments, return values and error handling.
#[macro_export]
macro_rules! checked_operation {
    ($operation:ident, $body:expr) => {{
        $crate::platform::lock_accounting::check_slow_operation(
            $crate::platform::lock_accounting::SlowOperation::$operation,
        );
        $body
    }};
}
pub use checked_operation;

#[track_caller]
pub fn check_slow_operation(operation: SlowOperation) {
    check_held_locks(operation, None);
}

/// Some legacy callers borrow a file lock without a releasable host hold.
pub(crate) fn thread_holds_file_lock() -> bool {
    HELD_LOCKS.with(|held| !held.borrow().is_empty())
}

/// The legacy JSON-to-SQLite cutover holds the session writer fence across the
/// import and publication to exclude older writers. Any enclosing host lock
/// remains subject to the ordinary slow-operation check.
#[track_caller]
pub(crate) fn check_legacy_session_import() {
    check_held_locks(SlowOperation::SqliteMaintenance, Some(Lock::SessionStore));
}

#[track_caller]
fn check_held_locks(operation: SlowOperation, required_lock: Option<Lock>) {
    let site = Location::caller();
    let _ = HELD_LOCKS.try_with(|held| {
        let held = held.borrow();
        let required = required_lock.and_then(|lock| held.iter().rposition(|entry| entry.lock == lock));
        if held.len() == usize::from(required.is_some()) {
            return;
        }
        let conflicting: Vec<_> = held.iter().copied().enumerate()
            .filter_map(|(index, entry)| (Some(index) != required).then_some(entry)).collect();
        report_under_lock(operation, site, &conflicting);
    });
}

fn report_under_lock(operation: SlowOperation, site: Site, held: &[HeldLock]) {
    let strict = cfg!(any(debug_assertions, test));
    let inventory = strict && inventory_enabled();
    let known = held.iter().all(|entry| known_sites::reason(operation, site, entry).is_some());
    if strict && !inventory && !std::thread::panicking() {
        if known {
            return;
        }
        let locks = held.iter().map(|entry| format!("{} at {}", entry.lock.label(), entry.site))
            .collect::<Vec<_>>().join(", ");
        panic!("slow operation {} at {site} while holding {locks}", operation.label());
    }

    struct Reported {
        site: Site,
        operation: SlowOperation,
        at: Instant,
    }
    static REPORTS: Mutex<VecDeque<Reported>> = Mutex::new(VecDeque::new());
    if !strict {
        let Ok(mut reports) = REPORTS.try_lock() else { return };
        let now = Instant::now();
        reports.retain(|record| now.duration_since(record.at) < Duration::from_secs(60));
        if reports.len() == 512 || reports.iter().any(|record| {
            record.site == site && record.operation == operation
        }) {
            return;
        }
        reports.push_back(Reported { site, operation, at: now });
    }
    let record = json!({
        "schema": 1, "event": "slow_operation_under_lock", "operation": operation.label(),
        "known": known,
        "caller": { "file": site.file(), "line": site.line(), "column": site.column() },
        "held": held.iter().map(|entry| json!({
            "lock": entry.lock.label(),
            "file": entry.site.file(), "line": entry.site.line(), "column": entry.site.column(),
        })).collect::<Vec<_>>(),
    });
    if strict {
        // Synchronous output is limited to strict builds.
        eprintln!("cutex-lock-accounting {record}");
    } else {
        async_report("cutex-lock-accounting", move || record.to_string());
    }
}

fn inventory_enabled() -> bool {
    if crate::config::env::var_os("CUTEX_TEST_LOCK_INVENTORY").as_deref() != Some(std::ffi::OsStr::new("1")) {
        return false;
    }
    crate::config::env::var_os("CUTEX_TEST_PRIVATE_HOME").is_some_and(|boundary| {
        let path = std::path::Path::new(&boundary);
        path.is_absolute()
            && path.join(crate::config::paths::PRIVATE_HOME_MARKER).is_file()
            && !crate::config::paths::is_real_user_home(path)
    })
}
#[derive(Clone, Copy, Debug)]
pub enum Kind {
    Try,
    Blocking,
}
impl Kind {
    fn label(self) -> &'static str {
        match self {
            Self::Try => "try",
            Self::Blocking => "blocking",
        }
    }
}
/// Owns the handle so release accounting is correct on error/unwind too.
pub struct FileGuard {
    file: Option<File>,
    attempt: Option<Attempt>,
}
impl FileGuard {
    #[track_caller]
    pub fn acquire(file: File, lock: Lock) -> std::io::Result<Self> {
        Self::acquire_with(file, Attempt::begin(lock, Kind::Blocking))
    }
    fn acquire_with(file: File, mut attempt: Attempt) -> std::io::Result<Self> {
        fs2::FileExt::lock_exclusive(&file)?;
        attempt.acquired();
        Ok(Self {
            file: Some(file),
            attempt: Some(attempt),
        })
    }
    #[track_caller]
    pub fn try_acquire(file: File, lock: Lock) -> std::io::Result<Option<Self>> {
        Self::try_acquire_with(file, Attempt::begin(lock, Kind::Try))
    }
    fn try_acquire_with(file: File, mut attempt: Attempt) -> std::io::Result<Option<Self>> {
        match fs2::FileExt::try_lock_exclusive(&file) {
            Ok(()) => {
                attempt.acquired();
                Ok(Some(Self {
                    file: Some(file),
                    attempt: Some(attempt),
                }))
            }
            Err(e) if crate::platform::file_lock::lock_contended(&e) => Ok(None),
            Err(e) => Err(e),
        }
    }
}
impl FileGuard {
    /// A handle under a lock this thread already holds through another,
    /// accounted guard (the r271 owner admission worker's fence): no lock
    /// call and no second record.
    pub fn nested(file: File) -> Self {
        Self {
            file: Some(file),
            attempt: None,
        }
    }

    /// Keep the explicit unlock result for the session store callers that
    /// already report it. Drop still closes the handle on failure.
    pub fn unlock(mut self) -> std::io::Result<()> {
        if let Some(file) = &self.file {
            fs2::FileExt::unlock(file)?;
        }
        self.release();
        Ok(())
    }

    fn release(&mut self) {
        drop(self.file.take());
        if let Some(a) = &mut self.attempt {
            a.released();
        }
        drop(self.attempt.take());
    }
}
impl Drop for FileGuard {
    fn drop(&mut self) {
        self.release();
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn held_file_guard_blocks_slow_work_and_clears_on_unwind() {
        let path = std::env::temp_dir().join(format!("cutex-lock-{}.tmp", uuid::Uuid::new_v4()));
        let file = std::fs::OpenOptions::new().read(true).write(true).create_new(true)
            .open(&path).unwrap();
        let inventory = inventory_enabled();
        let result = std::panic::catch_unwind(|| {
            let _guard = FileGuard::acquire(file, Lock::SessionStore).unwrap();
            HELD_LOCKS.with(|held| assert_eq!(held.borrow()[0].lock, Lock::SessionStore));
            std::thread::spawn(|| check_slow_operation(SlowOperation::ThreadWait)).join().unwrap();
            check_legacy_session_import();
            if !inventory {
                let overlapping = HeldMarker::enter(Lock::SessionStore, Location::caller());
                let blocked = std::panic::catch_unwind(check_legacy_session_import);
                drop(overlapping);
                assert!(blocked.is_err(), "the import exception covers only its own fence");
                check_slow_operation(SlowOperation::ThreadWait);
            }
        });
        if inventory {
            result.unwrap();
        } else {
            let failure = result.unwrap_err();
            let message = failure.downcast_ref::<String>().unwrap();
            assert!(message.contains("slow operation ThreadWait at"));
            assert!(message.contains("holding session_store at"));
        }
        std::fs::remove_file(path).unwrap();
        HELD_LOCKS.with(|held| assert!(held.borrow().is_empty()));
        check_slow_operation(SlowOperation::ThreadWait);
    }

    #[test]
    fn waste_guard_full_reporter_queue_cannot_hold_up_business_thread() {
        let (sender, receiver) = bounded::<Report>(1);
        assert!(sender.send(("first", Box::new(String::new))).is_ok());
        let (done, waiting) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            enqueue_report(&sender, ("second", Box::new(String::new)));
            let _ = done.send(());
        });
        let completed = waiting.recv_timeout(Duration::from_secs(2)).is_ok();
        drop(receiver);
        thread.join().unwrap();
        assert!(
            completed,
            "a full diagnostics queue must drop the sample instead of delaying a lock holder"
        );
    }
}

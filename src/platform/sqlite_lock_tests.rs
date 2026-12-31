use rusqlite::{Connection, ErrorCode};
use std::{path::Path, process::Command, time::Duration};

const PROBE: &str = "CUTEX_PRIVATE_SQLITE_LOCK_PROBE";

#[test]
fn external_writer_probe() {
    let Some(path) = crate::config::env::var_os(PROBE) else {
        return;
    };
    let home = crate::config::env::var_os("CUTEX_TEST_PRIVATE_HOME").unwrap();
    assert!(Path::new(&home).join(".cutex-test-private-home").is_file());
    assert!(Path::new(&path)
        .canonicalize()
        .unwrap()
        .starts_with(Path::new(&home).canonicalize().unwrap()));
    // Unix SQLite holds a read lock over the 510-byte shared range of
    // the main file, even in WAL mode. Query it from a different process
    // before the probe itself opens SQLite.
    use std::os::fd::AsRawFd;
    let file = std::fs::File::open(&path).unwrap();
    // SAFETY: flock is a plain C integer record. F_GETLK writes into it
    // synchronously while the descriptor and record are both alive.
    let mut lock: libc::flock = unsafe { std::mem::zeroed() };
    lock.l_type = libc::F_WRLCK as _;
    lock.l_whence = libc::SEEK_SET as _;
    lock.l_start = 0x40000002;
    lock.l_len = 510;
    assert_eq!(
        unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETLK, &mut lock) },
        0
    );
    assert_ne!(
        lock.l_type as i32,
        libc::F_UNLCK as i32,
        "main-file lock lost"
    );
    drop(file);
    let conn = Connection::open(path).unwrap();
    conn.busy_timeout(Duration::ZERO).unwrap();
    let err = conn
        .execute_batch("BEGIN IMMEDIATE; ROLLBACK;")
        .unwrap_err();
    assert_eq!(err.sqlite_error_code(), Some(ErrorCode::DatabaseBusy));
}

pub(crate) fn assert_write_lock<T>(path: &Path, reopen: impl FnOnce() -> T) {
    let writer = Connection::open(path).unwrap();
    writer
        .execute_batch("PRAGMA journal_mode=WAL; BEGIN IMMEDIATE;")
        .unwrap();
    let probe = || {
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "platform::sqlite_lock_tests::external_writer_probe",
                "--nocapture",
            ])
            .env_remove(crate::config::env::current_name(PROBE).as_ref())
            .env(PROBE, path)
            .output()
            .unwrap();
        assert!(
            output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "competing writer was not excluded: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    probe();
    let _reader = reopen();
    probe();
    writer.execute_batch("ROLLBACK").unwrap();
}

#[test]
fn sqlite_private_initialization_preserves_existing_locks() {
    let home = std::path::PathBuf::from(crate::config::env::var_os("CUTEX_TEST_PRIVATE_HOME").unwrap());
    assert!(home.join(".cutex-test-private-home").is_file());
    let path = home.join(format!("{}.sqlite3", uuid::Uuid::new_v4()));
    super::ensure_private_sqlite(&path).unwrap();
    assert_write_lock(&path, || super::ensure_private_sqlite(&path).unwrap());
}

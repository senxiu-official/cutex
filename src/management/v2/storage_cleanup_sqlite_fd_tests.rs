//! Cross-process regression for reports/sqlite-fd-audit.md: on Unix, closing
//! any descriptor on a database inode releases every POSIX record lock this
//! process holds on it. Cleanup pins and the compaction preflight therefore
//! must never open and close the main database file while a connection in this
//! process holds a lock. Only an independent process can observe that loss.
use super::*;
use crate::management::v2::storage_cleanup_vacuum::{compact, reclaimable, DATABASES};
use rusqlite::{Connection, ErrorCode, OpenFlags};
use std::os::unix::fs::PermissionsExt;
use std::{process::Command, time::Duration};

const PROBE: &str = "CUTEX_CLEANUP_SQLITE_FD_PROBE";
const CHILD: &str = "management::v2::storage_cleanup_fs::sqlite_fd_tests::external_writer_probe";

/// Runs only in the child process: reports whether another process can take
/// the database's write lock right now.
#[test]
fn external_writer_probe() {
    let Some(path) = crate::config::env::var_os(PROBE) else {
        return;
    };
    let db = Connection::open_with_flags(
        &path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .unwrap();
    db.busy_timeout(Duration::ZERO).unwrap();
    let state = match db.execute_batch("BEGIN IMMEDIATE; ROLLBACK;") {
        Ok(()) => "free",
        Err(error) if error.sqlite_error_code() == Some(ErrorCode::DatabaseBusy) => "busy",
        Err(error) => panic!("probe failed: {error}"),
    };
    println!("CLEANUP_SQLITE_PROBE={state}");
}

fn probe(path: &Path) -> &'static str {
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", CHILD, "--nocapture", "--test-threads=1"])
        .env_remove(crate::config::env::current_name(PROBE).as_ref())
        .env(PROBE, path)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "probe process failed: {stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    // libtest may print its own progress on the same line as the probe.
    if stdout.contains("CLEANUP_SQLITE_PROBE=busy") {
        "busy"
    } else if stdout.contains("CLEANUP_SQLITE_PROBE=free") {
        "free"
    } else {
        panic!("probe process did not run: {stdout}")
    }
}

fn home() -> PathBuf {
    let root = std::env::temp_dir().join(format!("cleanup-sqlite-fd-{}", uuid::Uuid::new_v4()));
    fs::create_dir_all(&root).unwrap();
    root.canonicalize().unwrap()
}

/// Rollback-journal mode keeps the RESERVED lock on the main database file,
/// which is the inode the former Unix pins opened and closed.
fn writer(path: &Path) -> Connection {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let db = Connection::open(path).unwrap();
    db.execute_batch(
        "PRAGMA journal_mode=DELETE;
         CREATE TABLE IF NOT EXISTS records(value BLOB);
         INSERT INTO records VALUES(zeroblob(200000));
         DELETE FROM records;
         BEGIN IMMEDIATE;
         INSERT INTO records VALUES('held');",
    )
    .unwrap();
    db
}

#[test]
fn compaction_preview_and_execution_keep_this_process_sqlite_locks() {
    for (_, name) in DATABASES {
        let home = home();
        let relative = Path::new(name);
        let path = home.join(relative);
        let held = writer(&path);
        assert_eq!(
            probe(&path),
            "busy",
            "baseline: the held writer excludes {name}"
        );

        // Successful pin, held while probing and after release.
        let guard = pin_regular(&home, relative).unwrap();
        guard.verify().unwrap();
        assert_eq!(probe(&path), "busy", "while pinned: {name}");
        drop(guard);
        assert_eq!(probe(&path), "busy", "after pin release: {name}");

        // Busy failures of preview and execution, the early-return paths.
        assert!(reclaimable(&home, relative).is_err());
        assert_eq!(probe(&path), "busy", "after refused preview: {name}");
        assert!(compact(&home, relative).is_err());
        assert_eq!(probe(&path), "busy", "after refused compaction: {name}");

        held.execute_batch("ROLLBACK").unwrap();
        assert_eq!(probe(&path), "free", "released writer: {name}");

        // Success path with the earlier connection still open: it can lock again
        // afterwards and the lock still excludes another process.
        assert!(reclaimable(&home, relative).unwrap() > 0);
        assert!(compact(&home, relative).unwrap() > 0);
        held.execute_batch("BEGIN IMMEDIATE; INSERT INTO records VALUES('again');")
            .unwrap();
        assert_eq!(probe(&path), "busy", "relocked after compaction: {name}");
        held.execute_batch("ROLLBACK").unwrap();
        drop(held);
        fs::remove_dir_all(home).unwrap();
    }
}

#[test]
fn cleanup_state_pins_keep_this_process_sqlite_locks() {
    let home = home();
    let storage = home.join("runtime/storage");
    fs::create_dir_all(&storage).unwrap();
    fs::set_permissions(&storage, fs::Permissions::from_mode(0o700)).unwrap();
    let path = storage.join("storage.sqlite3");
    let held = writer(&path);
    assert_eq!(probe(&path), "busy");

    let guard = pin_storage(&home).unwrap();
    assert_eq!(probe(&path), "busy", "while the full cleanup guard is held");
    let nested = pin_storage_state(&home).unwrap();
    drop(nested);
    assert_eq!(probe(&path), "busy", "after a nested state pin");
    drop(guard);
    assert_eq!(probe(&path), "busy", "after the cleanup guard is released");

    held.execute_batch("ROLLBACK").unwrap();
    assert_eq!(probe(&path), "free");
    drop(held);
    fs::remove_dir_all(home).unwrap();
}

#[test]
fn missing_cleanup_state_database_is_created_private_without_leftovers() {
    let home = home();
    drop(pin_storage(&home).unwrap());
    let storage = home.join("runtime/storage");
    let metadata = fs::symlink_metadata(storage.join("storage.sqlite3")).unwrap();
    assert!(metadata.file_type().is_file());
    assert_eq!(metadata.len(), 0);
    assert_eq!(metadata.permissions().mode() & 0o777, 0o600);
    {
        use std::os::unix::fs::MetadataExt;
        assert_eq!(
            metadata.nlink(),
            1,
            "temporary creation name was not removed"
        );
    }
    let mut names: Vec<_> = fs::read_dir(&storage)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    assert_eq!(
        names,
        [
            "cleanups.jsonl",
            "consent.lock",
            "storage.sqlite3",
            "worker.lock"
        ]
    );
    // An existing file is kept as is.
    fs::write(storage.join("storage.sqlite3"), b"kept").unwrap();
    drop(pin_storage_state(&home).unwrap());
    assert_eq!(fs::read(storage.join("storage.sqlite3")).unwrap(), b"kept");
    fs::remove_dir_all(home).unwrap();
}

#[test]
fn metadata_pins_still_refuse_links_special_files_and_replacement() {
    let outside = home();
    let home = home();
    let target = outside.join("precious.sqlite3");
    fs::write(&target, b"outside").unwrap();

    // Cleanup state database replaced by a link.
    let storage = home.join("runtime/storage");
    fs::create_dir_all(&storage).unwrap();
    fs::set_permissions(&storage, fs::Permissions::from_mode(0o700)).unwrap();
    std::os::unix::fs::symlink(&target, storage.join("storage.sqlite3")).unwrap();
    assert!(pin_storage(&home).is_err());
    assert!(pin_storage_state(&home).is_err());

    // Compacted database as a link, a directory and a FIFO.
    let relative = Path::new("archive/index-v1.sqlite3");
    let path = home.join(relative);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(&target, &path).unwrap();
    assert!(pin_regular(&home, relative).is_err());
    assert!(reclaimable(&home, relative).is_err());
    fs::remove_file(&path).unwrap();
    fs::create_dir(&path).unwrap();
    assert!(pin_regular(&home, relative).is_err());
    fs::remove_dir(&path).unwrap();
    let fifo = {
        use std::os::unix::ffi::OsStrExt;
        std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap()
    };
    assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
    assert!(pin_regular(&home, relative).is_err());
    fs::remove_file(&path).unwrap();

    // A parent directory replaced by a link.
    fs::remove_dir(home.join("archive")).unwrap();
    std::os::unix::fs::symlink(&outside, home.join("archive")).unwrap();
    fs::write(outside.join("index-v1.sqlite3"), b"").unwrap();
    assert!(pin_regular(&home, relative).is_err());
    fs::remove_file(home.join("archive")).unwrap();

    // Replacement after the pin is detected through the pinned directory and
    // through the path SQLite resolves.
    fs::create_dir(home.join("archive")).unwrap();
    drop(Connection::open(&path).unwrap());
    let guard = pin_regular(&home, relative).unwrap();
    guard.verify().unwrap();
    let swap = home.join("archive/swap");
    fs::write(&swap, b"").unwrap();
    fs::rename(&swap, &path).unwrap();
    assert!(guard.verify().is_err());
    drop(guard);

    assert_eq!(fs::read(&target).unwrap(), b"outside");
    fs::remove_dir_all(home).unwrap();
    fs::remove_dir_all(outside).unwrap();
}

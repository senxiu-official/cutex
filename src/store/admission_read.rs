//! Private zero-wait connections for a synchronous admission pass. Reuse
//! neither the decision nor the WAL snapshot. The normal observer readers
//! have different busy handlers, so they must never enter these slots.
use rusqlite::Connection;
use std::path::Path;

#[cfg(any(unix, windows))]
use std::{cell::RefCell, path::PathBuf};

#[cfg(unix)]
type FileIdentity = (u64, u64);
#[cfg(windows)]
use crate::platform::private_fs::FileIdentity;

#[cfg(any(unix, windows))]
struct Reader {
    path: PathBuf,
    file: FileIdentity,
    db: Connection,
}

#[cfg(any(unix, windows))]
type Slots = [Option<Reader>; 2];

#[cfg(any(unix, windows))]
thread_local! {
    static READERS: RefCell<Option<Slots>> = const { RefCell::new(None) };
}

/// Bound lifetime and nesting to this stack frame, including on unwinding.
/// Without a stable file identity keep the original open-per-check policy.
pub fn with_admission_readers<T>(run: impl FnOnce() -> T) -> T {
    #[cfg(any(unix, windows))]
    let _restore = {
        struct Restore(Option<Slots>);
        impl Drop for Restore {
            fn drop(&mut self) {
                READERS.with(|slot| slot.replace(self.0.take()));
            }
        }
        Restore(READERS.with(|slot| slot.replace(Some([None, None]))))
    };
    run()
}

#[cfg(unix)]
fn identity(path: &Path) -> anyhow::Result<Option<FileIdentity>> {
    use std::os::unix::fs::MetadataExt;
    // Never bypass a reader's NOFOLLOW contract after a path replacement.
    Ok(path
        .symlink_metadata()
        .ok()
        .filter(|s| s.is_file())
        .map(|s| (s.dev(), s.ino())))
}

#[cfg(windows)]
pub(super) fn identity(path: &Path) -> anyhow::Result<Option<FileIdentity>> {
    use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_OPEN_REPARSE_POINT,
    };

    // Recheck read access even on a hit. OpenOptions shares read, write and
    // delete by default. Check attributes and the full file ID on one handle.
    let file = std::fs::File::options()
        .read(true)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path);
    let checked = file.and_then(|file| Ok((file.metadata()?, file)));
    let (meta, file) = match checked {
        Ok((meta, file)) => (meta, Some(file)),
        // A sharing or access error invalidates reuse. Still reject known
        // reparse points before handing the path to the original opener.
        Err(_) => match path.symlink_metadata() {
            Ok(meta) => (meta, None),
            Err(_) => return Ok(None),
        },
    };
    anyhow::ensure!(
        meta.is_file() && meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT == 0,
        "admission database must be a regular file without a reparse point"
    );
    Ok(file
        .and_then(|f| crate::platform::private_fs::identity(&f).ok())
        .filter(|id| id.file_id != [0; 16]))
}

#[derive(Clone, Copy)]
pub(crate) enum Probe {
    Ask,
    Session,
}

impl Probe {
    /// Each caller supplies its original read-only opener and returns the
    /// handle only on success. Remove the slot before any SQL or callback.
    pub(crate) fn with_zero_wait_reader<T>(
        self,
        path: &Path,
        open: impl FnOnce() -> anyhow::Result<Connection>,
        action: impl FnOnce(Connection) -> anyhow::Result<(Connection, T)>,
    ) -> anyhow::Result<T> {
        #[cfg(not(any(unix, windows)))]
        let _ = path;
        #[cfg(any(unix, windows))]
        if READERS.with(|slot| slot.borrow().is_some()) {
            let saved = READERS.with(|slot| slot.borrow_mut().as_mut()?[self as usize].take());
            if let Some(file) = identity(path)? {
                let db = match saved {
                    Some(r) if r.path == path && r.file == file => r.db,
                    _ => open()?,
                };
                let (db, result) = action(db)?;
                if db.is_autocommit() && identity(path)? == Some(file) {
                    let reader = Reader {
                        path: path.to_owned(),
                        file,
                        db,
                    };
                    READERS.with(|slot| {
                        if let Some(slots) = slot.borrow_mut().as_mut() {
                            slots[self as usize] = Some(reader);
                        }
                    });
                }
                return Ok(result);
            }
        }
        Ok(action(open()?)?.1)
    }
}

#[cfg(all(test, any(unix, windows)))]
mod tests {
    use super::*;
    use rusqlite::OpenFlags;
    use std::{cell::Cell, fs, time::Duration};

    #[test]
    fn each_slot_requires_a_current_readable_file() -> anyhow::Result<()> {
        let root = std::env::temp_dir().join(format!("admission-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&root)?;
        let path = root.join("db");
        fs::write(&path, b"one")?;
        // Decouple the identity probe from SQLite's Windows delete sharing.
        // Count actual opens to distinguish a hit from fallback or eviction.
        let count = Cell::new(0);
        let check = |probe: Probe| {
            probe.with_zero_wait_reader(
                &path,
                || {
                    count.set(count.get() + 1);
                    fs::File::open(&path)?;
                    Ok(Connection::open_in_memory()?)
                },
                |db| Ok((db, ())),
            )
        };
        with_admission_readers(|| -> anyhow::Result<()> {
            for _ in 0..2 {
                check(Probe::Ask)?;
                check(Probe::Session)?;
            }
            assert_eq!(count.get(), 2);
            let next = root.join("next");
            fs::write(&next, b"two")?;
            fs::rename(next, &path)?;
            check(Probe::Ask)?;
            check(Probe::Session)?;
            assert_eq!(count.get(), 4);

            #[cfg(windows)]
            {
                use std::os::windows::fs::OpenOptionsExt;
                let exclusive = fs::File::options().read(true).share_mode(0).open(&path)?;
                assert!(check(Probe::Ask).is_err());
                drop(exclusive);
            }
            #[cfg(unix)]
            {
                let moved = root.join("moved");
                fs::rename(&path, &moved)?;
                assert!(check(Probe::Ask).is_err());
                fs::rename(moved, &path)?;
            }
            assert_eq!(count.get(), 5);
            check(Probe::Ask)?;
            check(Probe::Session)?;
            assert_eq!(count.get(), 6);
            Ok(())
        })?;
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn reparse_point_cannot_reach_a_following_opener() -> anyhow::Result<()> {
        let root = std::env::temp_dir().join(format!("admission-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&root)?;
        let path = root.join("db");
        let target = root.join("target");
        fs::write(&target, b"one")?;
        if let Err(e) = std::os::windows::fs::symlink_file(&target, &path) {
            // With no symlink privilege, exercise a directory reparse point.
            if e.raw_os_error() != Some(1314) {
                return Err(e.into());
            }
            fs::remove_file(&target)?;
            fs::create_dir(&target)?;
            let output = std::process::Command::new("cmd")
                .args(["/d", "/c", "mklink", "/J"])
                .arg(&path)
                .arg(&target)
                .output()?;
            assert!(output.status.success(), "mklink /J failed: {output:?}");
        }
        with_admission_readers(|| {
            let result = Probe::Ask.with_zero_wait_reader(
                &path,
                || panic!("followed a reparse point"),
                |db| Ok((db, ())),
            );
            assert!(result.is_err());
        });
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn admission_reopens_after_failure_or_replacement_and_releases_every_snapshot(
    ) -> anyhow::Result<()> {
        let root = std::env::temp_dir().join(format!("admission-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&root)?;
        let path = root.join("session.sqlite");
        let writer = Connection::open(&path)?;
        writer.busy_timeout(Duration::ZERO)?;
        writer.execute_batch(
            "PRAGMA journal_mode=WAL; CREATE TABLE t(v INTEGER); INSERT INTO t VALUES(1)",
        )?;
        let count = Cell::new(0);
        let open = || {
            let db = Connection::open_with_flags(
                &path,
                OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
            )?;
            db.busy_timeout(Duration::ZERO)?;
            count.set(count.get() + 1);
            Ok(db)
        };
        let value = || {
            Probe::Session.with_zero_wait_reader(&path, open, |mut db| {
                assert_eq!(
                    db.query_row("PRAGMA busy_timeout", [], |r| r.get::<_, i64>(0))?,
                    0
                );
                let tx = db.transaction()?;
                let v = tx.query_row("SELECT v FROM t", [], |r| r.get::<_, i64>(0))?;
                tx.commit()?;
                Ok((db, v))
            })
        };
        with_admission_readers(|| -> anyhow::Result<()> {
            assert_eq!(value()?, 1);
            writer.execute_batch("BEGIN IMMEDIATE; UPDATE t SET v=2")?;
            assert_eq!(value()?, 1);
            writer.execute_batch("COMMIT")?;
            assert_eq!(
                writer.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r
                    .get::<_, i64>(0))?,
                0
            );
            assert_eq!(value()?, 2);
            assert_eq!(count.get(), 1);
            let failed: anyhow::Result<()> =
                Probe::Session.with_zero_wait_reader(&path, open, |db| {
                    db.execute_batch("BEGIN; SELECT v FROM t")?;
                    anyhow::bail!("aborted")
                });
            assert!(failed.is_err());
            assert_eq!(value()?, 2);
            assert_eq!(count.get(), 2);
            with_admission_readers(|| value())?;
            assert_eq!(value()?, 2);
            assert_eq!(count.get(), 3);
            Probe::Session.with_zero_wait_reader(&path, open, |db| {
                db.execute_batch("BEGIN; SELECT v FROM t")?;
                Ok((db, ()))
            })?;
            assert_eq!(value()?, 2);
            assert_eq!(count.get(), 4);
            Ok(())
        })?;
        assert_eq!(value()?, 2);
        assert_eq!(count.get(), 5);
        writer.execute_batch("PRAGMA journal_mode=DELETE")?;
        drop(writer);
        // The Windows SQLite VFS can prevent renaming a live database.
        #[cfg(unix)]
        with_admission_readers(|| -> anyhow::Result<()> {
            assert_eq!(value()?, 2);
            let next = root.join("next.sqlite");
            Connection::open(&next)?.execute_batch("CREATE TABLE t(v); INSERT INTO t VALUES(3)")?;
            fs::rename(next, &path)?;
            assert_eq!(value()?, 3);
            let moved = root.join("moved.sqlite");
            fs::rename(&path, &moved)?;
            std::os::unix::fs::symlink(&moved, &path)?;
            assert!(value().is_err());
            Ok(())
        })?;
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn owner_submit_readers_remain_thread_local_and_discard_busy_reads() -> anyhow::Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let root = std::env::temp_dir().join(format!("owner-reader-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&root)?;
        let path = root.join("ask.sqlite");
        let writer = Connection::open(&path)?;
        writer.busy_timeout(Duration::ZERO)?;
        writer.execute_batch(
            "PRAGMA journal_mode=DELETE; CREATE TABLE gate(held INTEGER); INSERT INTO gate VALUES(0)",
        )?;
        let opens = AtomicUsize::new(0);
        let held = || {
            Probe::Ask.with_zero_wait_reader(
                &path,
                || {
                    opens.fetch_add(1, Ordering::Relaxed);
                    let db = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
                    db.busy_timeout(Duration::ZERO)?;
                    Ok(db)
                },
                |mut db| {
                    assert_eq!(
                        db.query_row("PRAGMA busy_timeout", [], |r| r.get::<_, i64>(0))?,
                        0
                    );
                    let tx = db.transaction()?;
                    let value =
                        tx.query_row("SELECT held FROM gate", [], |r| r.get::<_, bool>(0))?;
                    tx.commit()?;
                    Ok((db, value))
                },
            )
        };
        with_admission_readers(|| -> anyhow::Result<()> {
            assert!(!held()?);
            std::thread::scope(|scope| {
                scope
                    .spawn(|| -> anyhow::Result<()> {
                        // A concurrent worker must not inherit the dispatch scope.
                        assert!(!held()?);
                        assert!(!held()?);
                        Ok(())
                    })
                    .join()
                    .unwrap()
            })?;
            assert!(!held()?);
            assert_eq!(opens.load(Ordering::Relaxed), 3);
            // The reader holds no transaction. A writer can acquire EXCLUSIVE,
            // and a busy reader cannot authorize using the preceding result.
            writer.execute_batch("BEGIN EXCLUSIVE; UPDATE gate SET held=1")?;
            let error = held().unwrap_err();
            assert_eq!(
                error
                    .downcast_ref::<rusqlite::Error>()
                    .and_then(|e| e.sqlite_error_code()),
                Some(rusqlite::ErrorCode::DatabaseBusy)
            );
            writer.execute_batch("COMMIT")?;
            assert!(held()?);
            assert_eq!(opens.load(Ordering::Relaxed), 4);
            Ok(())
        })?;
        assert!(held()?);
        assert_eq!(opens.load(Ordering::Relaxed), 5);
        drop(writer);
        fs::remove_dir_all(root)?;
        Ok(())
    }
}

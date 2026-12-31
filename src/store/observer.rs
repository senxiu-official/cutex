//! Connection reuse for a single Claude observer or delegation scheduler pass.
//! No data or transaction survives a read. In particular the observer never
//! pins a WAL snapshot during a native call, a Bus request or a sleep.
//! Windows SQLite handles deny delete sharing. The hot database cannot be
//! renamed or deleted while an observer pass or the process-wide hot-store
//! reader pool still holds it. Quiesce both and close their handles first.
use rusqlite::Connection;
use std::{marker::PhantomData, path::Path, rc::Rc};

use std::path::PathBuf;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
#[cfg(any(unix, windows))]
use std::cell::RefCell;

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

#[cfg(unix)]
thread_local! {
    static ROOT: RefCell<Option<PathBuf>> = const { RefCell::new(None) };
}

#[cfg(any(unix, windows))]
thread_local! {
    static READERS: RefCell<Option<Vec<Reader>>> = const { RefCell::new(None) };
}

#[must_use]
pub struct Pass {
    _thread: PhantomData<Rc<()>>,
    #[cfg(any(unix, windows))]
    previous: Option<Vec<Reader>>,
    #[cfg(unix)]
    root: Option<PathBuf>,
}

/// Scope handles to the calling thread and drop them before the idle wait.
/// Platforms without a stable file ID here retain the normal open policy.
pub fn begin() -> Pass {
    Pass {
        _thread: PhantomData,
        #[cfg(unix)]
        root: ROOT.with(|slot| slot.replace(crate::config::paths::config_dir().ok())),
        #[cfg(any(unix, windows))]
        previous: READERS.with(|slot| slot.replace(Some(Vec::new()))),
    }
}

impl Drop for Pass {
    fn drop(&mut self) {
        #[cfg(unix)]
        ROOT.with(|slot| slot.replace(self.root.take()));
        #[cfg(any(unix, windows))]
        READERS.with(|slot| slot.replace(self.previous.take()));
    }
}

/// Only for readers which validate the resolved location again on use.
/// A failed initial resolution leaves each caller on its normal path.
pub(crate) fn root() -> Option<PathBuf> {
    #[cfg(unix)]
    return ROOT.with(|slot| slot.borrow().clone());
    #[cfg(not(unix))]
    None
}

pub(crate) fn active() -> bool {
    #[cfg(any(unix, windows))]
    return READERS.with(|slot| slot.borrow().is_some());
    #[cfg(not(any(unix, windows)))]
    false
}

#[cfg(unix)]
fn identity(path: &Path) -> Option<FileIdentity> {
    let stat = path.metadata().ok()?;
    stat.is_file().then_some((stat.dev(), stat.ino()))
}

#[cfg(windows)]
fn identity(path: &Path) -> Option<FileIdentity> {
    // Same access, sharing and stable file-ID check as admission readers.
    // If the path cannot be validated, only the original opener may use it.
    super::admission_read::identity(path).ok().flatten()
}

pub(crate) fn read<T>(
    path: &Path,
    open: impl FnOnce(&Path) -> anyhow::Result<Connection>,
    action: impl FnOnce(&mut Connection) -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    #[cfg(any(unix, windows))]
    if active() {
        // Remove before running the operation. No borrow, mutex or open
        // transaction spans a nested call. Errors discard the connection.
        let saved = READERS.with(|slot| {
            let mut slot = slot.borrow_mut();
            let readers = slot.as_mut()?;
            let index = readers.iter().position(|r| r.path == path)?;
            Some(readers.swap_remove(index))
        });
        let Some(file) = identity(path) else {
            drop(saved);
            return action(&mut open(path)?);
        };
        let mut db = match saved {
            Some(r) if r.file == file => r.db,
            _ => open(path)?,
        };
        let result = action(&mut db)?;
        if db.is_autocommit() && identity(path) == Some(file) {
            READERS.with(|slot| {
                if let Some(readers) = slot.borrow_mut().as_mut() {
                    if readers.len() < 2 && !readers.iter().any(|r| r.path == path) {
                        readers.push(Reader {
                            path: path.to_owned(),
                            file,
                            db,
                        });
                    }
                }
            });
        }
        return Ok(result);
    }
    action(&mut open(path)?)
}

#[cfg(all(test, any(unix, windows)))]
mod tests {
    use super::*;
    use std::cell::Cell;
    #[test]
    fn reads_share_only_handles_within_one_pass() -> anyhow::Result<()> {
        let dir = std::env::temp_dir().join(format!("observer-db-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir)?;
        let path = dir.join("read.sqlite");
        let count = Cell::new(0);
        let open = |p: &Path| {
            count.set(count.get() + 1);
            Ok(Connection::open_with_flags(
                p,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )?)
        };
        let value = || {
            read(&path, open, |db| {
                assert!(db.is_autocommit());
                Ok(db.query_row("SELECT v FROM state", [], |r| r.get::<_, i64>(0))?)
            })
        };
        let db = Connection::open(&path)?;
        db.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE state(v);INSERT INTO state VALUES (1)")?;
        {
            let _pass = begin();
            assert_eq!(value()?, 1);
            db.execute_batch("UPDATE state SET v=2")?;
            assert_eq!(value()?, 2);
            assert_eq!(count.get(), 1);
            // A failed query cannot leave even a read transaction pinned.
            let failed: anyhow::Result<()> = read(&path, open, |db| {
                db.execute_batch("BEGIN; SELECT v FROM state")?;
                anyhow::bail!("interrupted")
            });
            assert!(failed.is_err());
            db.execute_batch("UPDATE state SET v=3")?;
            assert_eq!(value()?, 3);
            assert_eq!(count.get(), 2);
        }
        drop(db);
        // SQLite's Windows VFS denies delete sharing. Ending the pass must
        // release the cached handle before a replacement can be installed.
        {
            let replacement = dir.join("next.sqlite");
            Connection::open(&replacement)?
                .execute_batch("CREATE TABLE state(v);INSERT INTO state VALUES(4)")?;
            std::fs::rename(&replacement, &path)?;
            let _pass = begin();
            assert_eq!(value()?, 4);
            assert_eq!(value()?, 4);
            assert_eq!(count.get(), 3);
        }
        assert_eq!(value()?, 4);
        assert_eq!(value()?, 4);
        assert_eq!(count.get(), 5);
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn replacing_the_database_during_a_pass_discards_the_old_reader() -> anyhow::Result<()> {
        let dir = std::env::temp_dir().join(format!("observer-replace-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir)?;
        let path = dir.join("read.sqlite");
        let next = dir.join("next.sqlite");
        for (path, value) in [(&path, 1), (&next, 2)] {
            let db = Connection::open(path)?;
            db.execute_batch("CREATE TABLE state(v)")?;
            db.execute("INSERT INTO state VALUES(?1)", [value])?;
        }
        {
            let _pass = begin();
            let value = || read(&path, |p| Ok(Connection::open(p)?), |db|
                Ok(db.query_row("SELECT v FROM state", [], |row| row.get::<_, i64>(0))?));
            assert_eq!(value()?, 1);
            std::fs::rename(&next, &path)?;
            assert_eq!(value()?, 2);
        }
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }
}

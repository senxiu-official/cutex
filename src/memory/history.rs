//! Host-private history. The Markdown directory remains authoritative, including
//! while an older daemon is running. Callers take the topic directory lock first.
use super::*;
use anyhow::{ensure, Result};
use chrono::Utc;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

#[path = "history/restore.rs"]
mod restore;
pub(crate) use restore::{change, versions};
#[path = "history/adapter.rs"]
pub(crate) mod adapter;
#[path = "history/plan.rs"]
pub(crate) mod plan;
#[path = "history/rewind.rs"]
pub(crate) mod rewind;
#[cfg(test)]
#[path = "history/tests.rs"]
mod tests;

pub(crate) struct History {
    db: Connection,
    key: String,
}

pub(crate) fn correction(session: &str, dir: &Path) -> Result<Option<(String, bool, bool)>> {
    if !crate::config::paths::config_dir()?
        .join("runtime/memory-history/topics.sqlite3")
        .try_exists()?
    {
        return Ok(None);
    }
    let Some(h) = History::open(&MemoryStore::new(dir))? else {
        return Ok(None);
    };
    Ok(h.db
        .query_row(
            "SELECT message,fresh,delivered FROM memory_corrections WHERE project=? AND session=?",
            params![h.key, session],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?)
}

pub(crate) fn acknowledge(session: &str, message: &str, loaded: bool) -> Result<()> {
    let db = History::database(&crate::config::paths::config_dir()?)?;
    let sql = if loaded {
        "UPDATE memory_corrections SET fresh=0 WHERE session=? AND message=?"
    } else {
        "UPDATE memory_corrections SET delivered=1 WHERE session=? AND message=?"
    };
    db.execute(sql, params![session, message])?;
    Ok(())
}

pub(crate) fn purge(project: &ProjectId) -> Result<()> {
    let home = crate::config::paths::config_dir()?;
    if !home
        .join("runtime/memory-history/topics.sqlite3")
        .try_exists()?
    {
        return Ok(());
    }
    let db = History::database(&home)?;
    let prefix = format!("{}/", project_memory_key(project.as_str()));
    let tx = db.unchecked_transaction()?;
    for table in [
        "memory_versions",
        "memory_calls",
        "memory_actions",
        "memory_plans",
        "memory_corrections",
        "memory_rewinds",
        "memory_executors",
    ] {
        tx.execute(
            &format!("DELETE FROM {table} WHERE substr(project,1,length(?1))=?1"),
            [&prefix],
        )?;
    }
    tx.commit()?;
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Author {
    session_id: String,
    thread_id: String,
    turn_id: String,
    call_id: String,
    runtime: String,
}

#[derive(Clone, Debug)]
struct Head {
    id: String,
    hash: Option<String>,
    stamp: String,
}

#[derive(Default, Debug, Clone)]
struct Image {
    bytes: Option<Vec<u8>>,
    stamp: String,
    date: Option<String>,
}
impl Image {
    fn hash(&self) -> Option<String> {
        self.bytes.as_deref().map(content_revision)
    }
    fn matches(&self, head: Option<&Head>) -> bool {
        self.hash().as_ref() == head.and_then(|h| h.hash.as_ref())
            && self.stamp == head.map_or("", |h| h.stamp.as_str())
    }
}

fn uid() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}
fn now() -> String {
    Utc::now().to_rfc3339()
}
fn topic(name: &str) -> Result<MemoryFileName> {
    let file = MemoryFileName::parse(name)?;
    ensure!(
        matches!(file, MemoryFileName::Entry(_)),
        "invalid_memory_file"
    );
    Ok(file)
}

#[cfg(unix)]
fn identity(file: &fs::File, dir: bool) -> Result<String> {
    use std::os::unix::fs::MetadataExt;
    let m = file.metadata()?;
    ensure!(dir || m.nlink() == 1, "unsafe_memory_link");
    Ok(format!("{}:{}:{:?}", m.dev(), m.ino(), m.created().ok()))
}
#[cfg(windows)]
fn identity(file: &fs::File, dir: bool) -> Result<String> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{
        GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION, FILE_ATTRIBUTE_REPARSE_POINT,
    };
    let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
    if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0 {
        return Err(io::Error::last_os_error().into());
    }
    ensure!(
        info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT == 0
            && (dir || info.nNumberOfLinks == 1),
        "unsafe_memory_link"
    );
    Ok(format!(
        "{}:{}:{}:{}:{}",
        info.dwVolumeSerialNumber,
        info.nFileIndexHigh,
        info.nFileIndexLow,
        info.ftCreationTime.dwHighDateTime,
        info.ftCreationTime.dwLowDateTime
    ))
}
fn directory_id(dir: &Path) -> Result<String> {
    let mut options = fs::OpenOptions::new();
    options.read(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
        };
        options.custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY);
    }
    identity(&options.open(dir)?, true)
}
fn stamp(file: &fs::File) -> Result<String> {
    let m = file.metadata()?;
    ensure!(is_regular(&m), "unsupported");
    Ok(format!(
        "{}:{}|{}",
        identity(file, false)?,
        m.len(),
        modified_rfc3339(&m).context("mtime")?
    ))
}
fn read_image(path: &Path, date: Option<String>) -> Result<Image> {
    let file = match open_without_following_links(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Image::default()),
        Err(e) => return Err(e.into()),
    };
    let before = stamp(&file)?;
    let mut bytes = Vec::new();
    (&file)
        .take(MAX_MEMORY_FILE_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    ensure!(before == stamp(&file)?, "memory_conflict");
    ensure!(
        bytes.len() <= MAX_MEMORY_FILE_BYTES && std::str::from_utf8(&bytes).is_ok(),
        "unsupported"
    );
    Ok(Image {
        bytes: Some(bytes),
        stamp: before,
        date: Some(date.unwrap_or_else(|| Utc::now().date_naive().to_string())),
    })
}
fn image(store: &MemoryStore, name: &str) -> Result<Image> {
    let date = index::topic_date(store.dir(), name)?;
    read_image(&store.path(&topic(name)?), date)
}

impl History {
    fn database(home: &Path) -> Result<Connection> {
        let root = home.join("runtime/memory-history");
        crate::management::client_tokens::ensure_private_dir(&root)?;
        let path = root.join("topics.sqlite3");
        // Closing a separate descriptor on an active SQLite file releases
        // same-process POSIX locks. Use SQLite's own open for existing files.
        if !path.try_exists()? {
            crate::platform::ensure_private_sqlite(&path)?;
        }
        ensure!(
            is_regular(&fs::symlink_metadata(&path)?),
            "unsafe_memory_link"
        );
        let db = Connection::open_with_flags(
            &path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        db.busy_timeout(std::time::Duration::from_secs(2))?;
        db.execute_batch(
            "PRAGMA secure_delete=ON; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;",
        )?;
        let version = db.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))?;
        ensure!(version <= 2, "memory_history_newer_schema");
        if version < 2 {
            db.execute_batch(include_str!("history/schema.sql"))?;
        }
        Ok(db)
    }

    // Excludes arbitrary workspaces, including managed personal assistant memory.
    pub(super) fn location(store: &MemoryStore) -> Result<Option<(PathBuf, String)>> {
        let Some(parent) = store.dir().parent() else {
            return Ok(None);
        };
        if store.dir().file_name() != Some("memory".as_ref())
            || parent.parent() != Some(projects_root()?.as_path())
        {
            return Ok(None);
        }
        let slug = parent
            .file_name()
            .context("missing project directory")?
            .to_str()
            .context("project directory encoding")?;
        for path in [parent.parent().unwrap(), parent, store.dir()] {
            let m = fs::symlink_metadata(path)?;
            ensure!(
                m.is_dir() && !project_delete::redirected(&m),
                "unsafe_memory_link"
            );
        }
        Ok(Some((
            crate::config::paths::config_dir()?,
            format!("{slug}/{}", directory_id(store.dir())?),
        )))
    }
    fn open(store: &MemoryStore) -> Result<Option<Self>> {
        let Some((home, key)) = Self::location(store)? else {
            return Ok(None);
        };
        Ok(Some(Self {
            db: Self::database(&home)?,
            key,
        }))
    }
    fn required(store: &MemoryStore) -> Result<Self> {
        Self::open(store)?.context("unsupported")
    }
    fn head(&self, file: &str) -> Result<Option<Head>> {
        Ok(self.db.query_row("SELECT id,hash,stamp FROM memory_versions WHERE project=? AND file=? ORDER BY seq DESC LIMIT 1",
            params![self.key,file],|r|Ok(Head{id:r.get(0)?,hash:r.get(1)?,stamp:r.get(2)?})).optional()?)
    }
    fn body(&self, id: Option<&str>) -> Result<Option<String>> {
        let Some(id) = id else { return Ok(None) };
        let (body, redacted): (Option<String>, bool) = self.db.query_row(
            "SELECT body,redacted FROM memory_versions WHERE project=? AND id=?",
            params![self.key, id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        ensure!(!redacted, "memory_redacted");
        Ok(body)
    }
    fn pending(&self, file: &str) -> Result<bool> {
        Ok(self.db.query_row(
            "SELECT EXISTS(SELECT 1 FROM memory_calls WHERE project=? AND file=? AND done=0)",
            params![self.key, file],
            |r| r.get(0),
        )?)
    }
    fn append(
        &self,
        file: &str,
        after: &Image,
        source: &str,
        author: Option<&Author>,
        effective: Option<&str>,
    ) -> Result<String> {
        let old = self.head(file)?;
        let id = uid();
        let op = match source {
            "baseline" | "forget" | "restore" => source,
            _ if after.bytes.is_none() => "delete",
            _ if old.as_ref().and_then(|h| h.hash.as_ref()).is_none() => "create",
            _ => "update",
        };
        let body = after
            .bytes
            .as_deref()
            .map(std::str::from_utf8)
            .transpose()?;
        let prev = match old.as_ref() {
            Some(h)
                if h.hash.is_none()
                    && self.db.query_row(
                        "SELECT redacted FROM memory_versions WHERE id=?",
                        [&h.id],
                        |r| r.get::<_, bool>(0),
                    )? =>
            {
                None
            }
            _ => old.as_ref().map(|h| h.id.as_str()),
        };
        let parent = if source == "restore" { effective } else { prev };
        self.db.execute("INSERT INTO memory_versions(project,id,file,operation,source,created,prev,effective,body,hash,stamp,topic_date,author,session,thread,turn)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",params![self.key,id,file,op,source,now(),prev,parent,body,after.hash(),after.stamp,after.date,
            author.map(serde_json::to_string).transpose()?,author.map(|a|&a.session_id),author.map(|a|&a.thread_id),author.map(|a|&a.turn_id)])?;
        Ok(id)
    }
    fn sync_file(&self, store: &MemoryStore, file: &str) -> Result<Option<Head>> {
        let old = self.head(file)?;
        let current = image(store, file)?;
        if current.matches(old.as_ref()) {
            return Ok(old);
        }
        if self.pending(file)? {
            anyhow::bail!("in_flight")
        }
        let source = if old.is_none() {
            "baseline"
        } else {
            "external"
        };
        self.append(file, &current, source, None, None)?;
        self.head(file)
    }
    pub(super) fn begin_management(
        store: &MemoryStore,
        file: &MemoryFileName,
    ) -> Result<Option<Self>> {
        let Some(history) = Self::open(store)? else {
            return Ok(None);
        };
        ensure!(!history.rewinding()?, "memory_rewind_busy");
        ensure!(!history.pending(file.as_str())?, "in_flight");
        history.sync_file(store, file.as_str())?;
        Ok(Some(history))
    }
    pub(super) fn management(
        &self,
        store: &MemoryStore,
        file: &MemoryFileName,
        expected: Option<&[u8]>,
    ) -> Result<Option<String>> {
        let current = image(store, file.as_str())?;
        ensure!(current.bytes.as_deref() == expected, "memory_conflict");
        if !current.matches(self.head(file.as_str())?.as_ref()) {
            return self.append(file.as_str(), &current, "management", None, None).map(Some);
        }
        // An external change observed before the mutation may already
        // describe this state. Never return that other writer's version.
        Ok(None)
    }
    // Compare metadata collected during the existing scan. Only reopen changed paths.
    pub(super) fn stale_index(store: &MemoryStore) -> bool {
        let check = || -> Result<bool> {
            let Some(h) = Self::open(store)? else {
                return Ok(false);
            };
            Ok(h.db.query_row("SELECT EXISTS(SELECT 1 FROM memory_actions WHERE project=?1 AND action='index-dirty') OR EXISTS(SELECT 1 FROM memory_plans WHERE project=?1)",[&h.key],|r|r.get(0))?)
        };
        check().unwrap_or(true)
    }
    pub(super) fn reconcile(
        store: &MemoryStore,
        entries: &[MemoryEntry],
        index_current: bool,
    ) -> Result<()> {
        let Some(h) = Self::open(store)? else {
            return Ok(());
        };
        if h.rewinding()? {
            return Ok(());
        }
        if index_current {
            h.db.execute(
                "DELETE FROM memory_actions WHERE project=? AND action='index-dirty'",
                [&h.key],
            )?;
        }
        let mut heads = BTreeMap::new();
        let mut stmt=h.db.prepare("SELECT file,hash,stamp FROM memory_versions WHERE seq IN (SELECT MAX(seq) FROM memory_versions WHERE project=? GROUP BY file)")?;
        for row in stmt.query_map([&h.key], |r| {
            Ok((
                r.get::<_, String>(0)?,
                (r.get::<_, Option<String>>(1)?, r.get::<_, String>(2)?),
            ))
        })? {
            let (file, info) = row?;
            heads.insert(file, info);
        }
        drop(stmt);
        let mut changes = Vec::new();
        for e in entries {
            let old = heads.remove(&e.file);
            if old.as_ref().is_some_and(|(hash, stamp)| {
                hash.as_ref() == Some(&e.revision)
                    && stamp.ends_with(&format!("|{}", e.updated_at.as_deref().unwrap_or("")))
            }) {
                continue;
            }
            if e.bytes > MAX_MEMORY_FILE_BYTES as u64 || h.pending(&e.file)? {
                continue;
            }
            if let Ok(mut actual) =
                read_image(&store.path(&topic(&e.file)?), Some(e.created_at.clone()))
            {
                if actual.hash().as_ref() == Some(&e.revision) {
                    actual.date = Some(e.created_at.clone());
                    if old.as_ref().map(|(_, s)| s) != Some(&actual.stamp)
                        || old.as_ref().and_then(|(v, _)| v.as_ref()) != Some(&e.revision)
                    {
                        changes.push((
                            e.file.clone(),
                            actual,
                            if old.is_none() {
                                "baseline"
                            } else {
                                "external"
                            },
                        ));
                    }
                }
            }
        }
        for (file, (hash, _)) in heads {
            if hash.is_some()
                && !h.pending(&file)?
                && matches!(fs::symlink_metadata(store.dir().join(&file)),Err(ref err) if err.kind()==io::ErrorKind::NotFound)
            {
                changes.push((file, Image::default(), "external"));
            }
        }
        if !changes.is_empty() {
            let tx = h.db.unchecked_transaction()?;
            for (file, after, source) in changes {
                h.append(&file, &after, source, None, None)?;
            }
            tx.commit()?;
        }
        Ok(())
    }
}

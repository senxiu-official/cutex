use super::model::*;
use super::parts::PartFiles;
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    io::{Read, Write},
    ops::Range,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS uploads (
    id TEXT PRIMARY KEY, actor TEXT NOT NULL, action TEXT NOT NULL, request_sha TEXT NOT NULL,
    session TEXT NOT NULL, epoch TEXT NOT NULL, name TEXT NOT NULL, mime TEXT NOT NULL,
    bytes INTEGER NOT NULL, sha TEXT NOT NULL, state TEXT NOT NULL, touched INTEGER NOT NULL,
    created INTEGER NOT NULL, file_id TEXT, UNIQUE(actor, action)
);
CREATE INDEX IF NOT EXISTS upload_session ON uploads(session, state);
CREATE INDEX IF NOT EXISTS upload_live ON uploads(state, touched, created);
CREATE INDEX IF NOT EXISTS upload_file ON uploads(file_id) WHERE file_id IS NOT NULL;
CREATE TABLE IF NOT EXISTS parts (
    id TEXT PRIMARY KEY, upload TEXT NOT NULL, bytes INTEGER NOT NULL,
    state TEXT NOT NULL, deadline INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS parts_reap ON parts(state, deadline);
CREATE TABLE IF NOT EXISTS chunks (
    upload TEXT NOT NULL, idx INTEGER NOT NULL, bytes INTEGER NOT NULL,
    sha TEXT NOT NULL, part TEXT NOT NULL UNIQUE, PRIMARY KEY(upload, idx)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS blobs (
    sha TEXT PRIMARY KEY, bytes INTEGER NOT NULL, upload TEXT NOT NULL UNIQUE, bad INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS files (
    id TEXT PRIMARY KEY, session TEXT NOT NULL, epoch TEXT NOT NULL, name TEXT NOT NULL,
    mime TEXT NOT NULL, bytes INTEGER NOT NULL, sha TEXT NOT NULL, created INTEGER NOT NULL,
    removed INTEGER NOT NULL DEFAULT 0, attached INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS file_blob ON files(sha, removed);
CREATE INDEX IF NOT EXISTS file_session ON files(session, removed);
CREATE TABLE IF NOT EXISTS downloads (
    id TEXT PRIMARY KEY, actor TEXT NOT NULL, action TEXT NOT NULL,
    file TEXT NOT NULL, expires INTEGER NOT NULL, UNIQUE(actor,action)
);
CREATE INDEX IF NOT EXISTS download_actor ON downloads(actor, expires);
CREATE TABLE IF NOT EXISTS removals (
    actor TEXT NOT NULL, action TEXT NOT NULL, file TEXT NOT NULL, revision TEXT NOT NULL,
    PRIMARY KEY(actor,action)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS deleted_sessions (session TEXT NOT NULL, epoch TEXT NOT NULL, PRIMARY KEY(session,epoch));
CREATE TABLE IF NOT EXISTS browser_imports (
    upload TEXT PRIMARY KEY, guest TEXT NOT NULL, lease TEXT NOT NULL,
    request TEXT NOT NULL, download TEXT NOT NULL, task TEXT NOT NULL,
    UNIQUE(lease,download)
);
";

const UPLOAD_COLUMNS: &str = "id,session,epoch,bytes,sha,name,mime,state,touched,created,file_id,
    EXISTS(SELECT 1 FROM browser_imports WHERE browser_imports.upload=uploads.id)";
const FILE_COLUMNS: &str = "id,session,epoch,name,mime,bytes,sha,created,removed,attached,
    EXISTS(SELECT 1 FROM blobs WHERE blobs.sha=files.sha AND blobs.bad=0)";
const REAP_BATCH: i64 = 64;
const ACCOUNTING_PAGE: i64 = 256;
const IO_BUFFER: usize = 64 * 1024;
const IO_BUDGET: Duration = Duration::from_secs(30);

impl From<rusqlite::Error> for Fault {
    fn from(value: rusqlite::Error) -> Self {
        use rusqlite::ErrorCode;
        match value.sqlite_error_code() {
            Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked) => Self::Busy,
            Some(ErrorCode::DiskFull) => Self::Quota,
            _ => Self::Storage(value.into()),
        }
    }
}

fn sum_pages(mut page: impl FnMut(&str) -> rusqlite::Result<(u64, Option<String>)>) -> Result<u64> {
    // Transfer IDs and SHA-256 keys are nonempty. Each page is read from
    // the caller's quota transaction, so no reservation can be counted twice.
    let mut after = String::new();
    let mut total = 0u64;
    loop {
        let (bytes, next) = page(&after)?;
        let Some(next) = next else { return Ok(total) };
        total = total.checked_add(bytes).ok_or(Fault::Quota)?;
        after = next;
    }
}

fn blob_bytes(db: &Connection) -> Result<u64> {
    let mut query = db.prepare_cached(
        "SELECT coalesce(sum(bytes),0),max(sha) FROM (
         SELECT bytes,sha FROM blobs WHERE sha>?1 ORDER BY sha LIMIT ?2)",
    )?;
    sum_pages(|after| query.query_row(params![after, ACCOUNTING_PAGE], |row| Ok((count(row,0)?, row.get(1)?))))
}

fn count(row: &Row<'_>, column: usize) -> rusqlite::Result<u64> {
    let value: i64 = row.get(column)?;
    u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(column, value))
}

// Local to the synchronous reader thread. Tests reset after committing their fixture.
#[cfg(test)]
#[derive(Debug, Default)]
pub(super) struct TaskReadCounts {
    pub connections: usize,
    pub schema_batches: usize,
    pub verified_blocks: usize,
    pub verified_bytes: u64,
    pub max_scratch: usize,
}

#[cfg(test)]
thread_local! {
    pub(super) static TASK_READ_COUNTS: std::cell::RefCell<TaskReadCounts> = Default::default();
}

pub(super) struct Store {
    root: PathBuf,
    parts: PartFiles,
    limits: Limits,
}

#[derive(Debug)]
pub(super) struct Upload {
    pub id: String,
    pub session: String,
    pub epoch: String,
    pub bytes: u64,
    pub browser_import: bool,
    sha: String,
    name: String,
    mime: String,
    state: String,
    touched: i64,
    created: i64,
    file_id: Option<String>,
}

impl Upload {
    fn read(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            session: row.get(1)?,
            epoch: row.get(2)?,
            bytes: count(row, 3)?,
            sha: row.get(4)?,
            name: row.get(5)?,
            mime: row.get(6)?,
            state: row.get(7)?,
            touched: row.get(8)?,
            created: row.get(9)?,
            file_id: row.get(10)?,
            browser_import: row.get(11)?,
        })
    }

    fn expires(&self) -> i64 {
        (self.touched + DAY).min(self.created + MAX_AGE)
    }

    fn receiving(&self, at: i64) -> Result<()> {
        match self.state.as_str() {
            "receiving" if at < self.expires() => Ok(()),
            "receiving" | "expired" | "canceled" => Err(Fault::Gone),
            _ => Err(Fault::Conflict),
        }
    }
}

#[derive(Debug)]
pub(super) struct Attachment {
    pub id: String,
    pub session: String,
    pub epoch: String,
    pub bytes: u64,
    pub sha: String,
    pub attached: bool,
    pub removed: bool,
    pub available: bool,
    pub name: String,
    mime: String,
    created: i64,
}

impl Attachment {
    fn read(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            session: row.get(1)?,
            epoch: row.get(2)?,
            name: row.get(3)?,
            mime: row.get(4)?,
            bytes: count(row, 5)?,
            sha: row.get(6)?,
            created: row.get(7)?,
            removed: row.get(8)?,
            attached: row.get(9)?,
            available: row.get(10)?,
        })
    }

    pub fn view(&self) -> Value {
        let state = if self.removed {
            "removed"
        } else if self.available {
            "available"
        } else {
            "unavailable"
        };
        json!({
            "sessionId": self.session, "fileId": self.id, "ref": format!("cutex:file/{}",self.id),
            "name": self.name, "bytes": self.bytes, "mime": self.mime, "sha256": self.sha,
            "revision": self.sha, "state":state,
            "createdAt": chrono::DateTime::from_timestamp(self.created, 0).map(|time| time.to_rfc3339()),
        })
    }
}

#[derive(Debug)]
struct Chunk {
    index: u64,
    sha: String,
    bytes: u64,
    part: String,
}

impl Chunk {
    fn read(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            index: count(row, 0)?,
            bytes: count(row, 1)?,
            sha: row.get(2)?,
            part: row.get(3)?,
        })
    }
}

pub(super) struct Block {
    pub data: Vec<u8>,
    pub sha: String,
}

// A single lookup phase. No cursor or transaction spans the payload read
// or the live authorization check, which gets a new connection.
pub(super) struct TaskReader(Connection);

impl TaskReader {
    pub fn file(&self, id: &str) -> Result<Attachment> {
        Store::lookup_file(&self.0, id)
    }

    pub fn file_browser_import(&self, file: &str) -> Result<Option<(BrowserImport, String)>> {
        Store::lookup_file_browser_import(&self.0, file)
    }
}

impl Store {
    #[cfg(test)]
    pub fn open(root: &Path, limits: Limits) -> Result<Self> {
        Self::open_connected(root, limits).map(|(store, _)| store)
    }

    pub fn open_connected(root: &Path, limits: Limits) -> Result<(Self, TaskReader)> {
        crate::management::client_tokens::ensure_private_dir(root)?;
        let parts = PartFiles::open(&root.join("parts"))?;
        let store = Self {
            root: root.into(),
            parts,
            limits,
        };
        let db = store.connect()?;
        db.pragma_update(None, "journal_mode", "WAL")?;
        db.execute_batch(SCHEMA)?;
        #[cfg(test)]
        TASK_READ_COUNTS.with(|counts| counts.borrow_mut().schema_batches += 1);
        Ok((store, TaskReader(db)))
    }

    pub fn task_reader(&self) -> Result<TaskReader> {
        self.connect().map(TaskReader)
    }

    fn connect(&self) -> Result<Connection> {
        let db = Connection::open(self.root.join("index.sqlite3"))?;
        #[cfg(test)]
        TASK_READ_COUNTS.with(|counts| counts.borrow_mut().connections += 1);
        db.busy_timeout(Duration::from_millis(750))?;
        db.pragma_update(None, "synchronous", "FULL")?;
        Ok(db)
    }

    fn space(&self, incoming: u64) -> Result<()> {
        let total = fs2::total_space(&self.root)?;
        let available = fs2::available_space(&self.root)?;
        if !has_headroom(total, available, incoming) {
            return Err(Fault::Quota);
        }
        Ok(())
    }

    fn lookup_upload(db: &Connection, actor: &str, id: &str) -> Result<Upload> {
        db.query_row(
            &format!("SELECT {UPLOAD_COLUMNS} FROM uploads WHERE id=?1 AND actor=?2"),
            params![id, actor],
            Upload::read,
        )
        .optional()?
        .ok_or(Fault::Missing)
    }

    pub fn upload(&self, actor: &str, id: &str) -> Result<Upload> {
        Self::lookup_upload(&self.connect()?, actor, id)
    }

    fn ensure_session(db: &Connection, session: &str, epoch: &str) -> Result<()> {
        let deleted: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM deleted_sessions WHERE session=?1 AND epoch=?2)",
            params![session, epoch],
            |row| row.get(0),
        )?;
        if deleted {
            Err(Fault::Missing)
        } else {
            Ok(())
        }
    }

    pub fn create(&self, actor: &str, request: &Create, epoch: &str, at: i64) -> Result<Upload> {
        self.create_for(actor, request, epoch, at, None)
    }

    pub fn create_for(
        &self,
        actor: &str,
        request: &Create,
        epoch: &str,
        at: i64,
        task: Option<&str>,
    ) -> Result<Upload> {
        request.validate()?;
        if request.browser_import.is_some() != task.is_some() {
            return Err(Fault::Missing);
        }
        let encoded = serde_json::to_vec(request).map_err(anyhow::Error::from)?;
        let fingerprint = format!("{:x}", Sha256::digest(encoded));
        let mime = request.mime();
        let name = display_name(&request.name);
        let candidate = new_id();
        let mut db = self.connect()?;
        let available = fs2::available_space(&self.root)?;
        let total = fs2::total_space(&self.root)?;

        let tx = crate::platform::lock_accounting::runtime::Immediate::begin(&mut db, "attachment_transfer")?;
        Self::ensure_session(&tx, request.session(), epoch)?;
        let prior: Option<(String, String)> = tx
            .query_row(
                "SELECT id,request_sha FROM uploads WHERE actor=?1 AND action=?2",
                params![actor, request.request_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        if let Some((id, previous)) = prior {
            if previous != fingerprint {
                return Err(Fault::Conflict);
            }
            let existing = Self::lookup_upload(&tx, actor, &id)?;
            if existing.epoch != epoch {
                return Err(Fault::Conflict);
            }
            if let Some(task) = task {
                if Self::lookup_browser_import(&tx, &existing.id)?.as_ref().map(|b| b.1.as_str())
                    != Some(task)
                {
                    return Err(Fault::Missing);
                }
            }
            return Ok(existing);
        }

        let used = blob_bytes(&tx)?;
        let retained = {
            let mut query = tx.prepare_cached(
                "SELECT coalesce(sum(bytes),0),max(id) FROM (
                 SELECT parts.bytes,parts.id FROM parts CROSS JOIN uploads ON uploads.id=parts.upload WHERE parts.id>?1
                 AND (parts.state='garbage' OR
                      (parts.state='writing' AND (uploads.state!='receiving' OR touched<=?2 OR created<=?3))
                      OR (parts.state='bound' AND (uploads.state IN ('canceled','expired','rejected')
                          OR (uploads.state='receiving' AND (touched<=?2 OR created<=?3)))))
                 ORDER BY parts.id LIMIT ?4)",
            )?;
            sum_pages(|after| query.query_row(params![after, at - DAY, at - MAX_AGE, ACCOUNTING_PAGE],
                |row| Ok((count(row, 0)?, row.get(1)?))))?
        };
        let pending: u64 = tx.query_row(
            "SELECT coalesce(sum(bytes),0) FROM uploads WHERE state='receiving' AND touched>?1 AND created>?2",
            params![at - DAY, at - MAX_AGE],
            |r| count(r, 0),
        )?;
        let (session_pending, active_count): (u64, u64) = tx.query_row(
            "SELECT coalesce(sum(bytes),0),count(*) FROM uploads
             WHERE session=?1 AND state='receiving' AND touched>?2 AND created>?3",
            params![request.session(), at - DAY, at - MAX_AGE],
            |r| Ok((count(r, 0)?, count(r, 1)?)),
        )?;
        let committed: u64 = tx.query_row(
            "SELECT coalesce(sum(bytes),0) FROM files WHERE session=?1 AND removed=0",
            [request.session()],
            |r| count(r, 0),
        )?;
        if active_count >= 2
            || !self.limits.fits(
                used,
                pending.saturating_add(retained),
                committed.saturating_add(session_pending),
                request.bytes,
            )
            || !has_headroom(total, available, pending.saturating_add(request.bytes))
        {
            return Err(Fault::Quota);
        }
        tx.execute(
            "INSERT INTO uploads
             (id,actor,action,request_sha,session,epoch,name,mime,bytes,sha,state,touched,created)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,'receiving',?11,?11)",
            params![
                candidate,
                actor,
                request.request_id,
                fingerprint,
                request.session(),
                epoch,
                name,
                mime,
                request.bytes as i64,
                request.sha256,
                at
            ],
        )?;
        if let Some((source, task)) = request.browser_import.as_ref().zip(task) {
            let inserted = tx.execute(
                "INSERT INTO browser_imports (upload,guest,lease,request,download,task)
                 VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT(lease,download) DO NOTHING",
                params![candidate, source.guest_id, source.lease_id, source.request_id,
                    source.download_id, task],
            )?;
            if inserted != 1 {
                return Err(Fault::Conflict);
            }
        }
        let upload = Self::lookup_upload(&tx, actor, &candidate)?;
        tx.commit()?;
        Ok(upload)
    }

    fn lookup_browser_import(db: &Connection, upload: &str) -> Result<Option<(BrowserImport, String)>> {
        Ok(db.query_row(
            "SELECT guest,lease,request,download,task FROM browser_imports WHERE upload=?1",
            [upload],
            |r| Ok((BrowserImport {
                guest_id: r.get(0)?,
                lease_id: r.get(1)?,
                request_id: r.get(2)?,
                download_id: r.get(3)?,
            }, r.get(4)?)),
        ).optional()?)
    }

    pub fn browser_import(&self, upload: &str) -> Result<Option<(BrowserImport, String)>> {
        Self::lookup_browser_import(&self.connect()?, upload)
    }

    pub fn file_browser_import(&self, file: &str) -> Result<Option<(BrowserImport, String)>> {
        Self::lookup_file_browser_import(&self.connect()?, file)
    }

    fn lookup_file_browser_import(
        db: &Connection,
        file: &str,
    ) -> Result<Option<(BrowserImport, String)>> {
        let upload: Option<String> = db.query_row(
            "SELECT browser_imports.upload FROM browser_imports JOIN uploads ON browser_imports.upload=uploads.id WHERE uploads.file_id=?1 AND uploads.state='committed'",
            [file],
            |r| r.get(0),
        ).optional()?;
        match upload {
            Some(upload) => Self::lookup_browser_import(db, &upload),
            None => Ok(None),
        }
    }

    pub fn state(&self, upload: &Upload, cursor: u64, at: i64) -> Result<Value> {
        let db = self.connect()?;
        let mut state = upload.state.as_str();
        if state == "receiving" && at >= upload.expires() {
            state = "expired";
        }
        let mut result = json!({
            "transferId":upload.id,"state":state,"blockBytes":BLOCK,"bytes":upload.bytes,
            "expiresAt":chrono::DateTime::from_timestamp(upload.expires(),0).map(|time|time.to_rfc3339()),
        });
        if state == "committed" {
            let attachment =
                Self::lookup_file(&db, upload.file_id.as_deref().ok_or(Fault::Corrupt)?)?;
            result["confirmedBytes"] = json!(upload.bytes);
            result["attachment"] = attachment.view();
        } else if state == "receiving" {
            let mut statement =
                db.prepare("SELECT idx,bytes FROM chunks WHERE upload=?1 ORDER BY idx")?;
            let confirmed = statement
                .query_map([&upload.id], |r| Ok((count(r, 0)?, count(r, 1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let received: u64 = confirmed.iter().map(|(_, bytes)| bytes).sum();
            let total = upload.bytes.div_ceil(BLOCK);
            let mut seen = confirmed.into_iter().map(|(idx, _)| idx).peekable();
            let mut ranges: Vec<(u64, u64)> = Vec::new();
            let mut next = None;
            for index in 0..total {
                if seen.peek() == Some(&index) {
                    seen.next();
                    continue;
                }
                if index < cursor {
                    continue;
                }
                if let Some((_, end)) = ranges.last_mut().filter(|(_, end)| *end == index) {
                    *end += 1;
                } else if ranges.len() == 32 {
                    next = Some(index);
                    break;
                } else {
                    ranges.push((index, index + 1));
                }
            }
            result["confirmedBytes"] = json!(received);
            result["missingRanges"] = json!(ranges
                .into_iter()
                .map(|(from, to)| json!({"from":from,"to":to}))
                .collect::<Vec<_>>());
            result["nextCursor"] = json!(next);
        }
        Ok(result)
    }

    fn start_part(&self, upload: &Upload, bytes: u64, at: i64) -> Result<String> {
        self.space(bytes)?;
        let part = new_id();
        let mut db = self.connect()?;
        let tx = crate::platform::lock_accounting::runtime::Immediate::begin(&mut db, "attachment_transfer")?;
        let used = blob_bytes(&tx)?;
        let staged = {
            let mut query = tx.prepare_cached(
                "SELECT coalesce(sum(bytes),0),max(id) FROM (
                 SELECT bytes,id FROM parts WHERE id>?1
                 AND (state!='bound' OR NOT EXISTS (SELECT 1 FROM blobs WHERE blobs.upload=parts.upload))
                 ORDER BY id LIMIT ?2)",
            )?;
            sum_pages(|after| query.query_row(params![after, ACCOUNTING_PAGE],
                |row| Ok((count(row, 0)?, row.get(1)?))))?
        };
        let staged = staged.saturating_add(bytes);
        if staged > self.limits.pending_bytes
            || used.saturating_add(staged) > self.limits.host_bytes
        {
            return Err(Fault::Quota);
        }
        // Reserve a unique, one-use name before touching the filesystem so that
        // a crash at any point leaves a discoverable part.
        let inserted = tx.execute(
            "INSERT INTO parts(id,upload,bytes,state,deadline)
             SELECT ?1,id,?2,'writing',?3 FROM uploads WHERE id=?4 AND state='receiving' AND touched>?5 AND created>?6",
            params![
                part,
                bytes as i64,
                at + WRITE_TTL,
                upload.id,
                at - DAY,
                at - MAX_AGE
            ],
        )?;
        if inserted == 0 {
            return Err(Fault::Gone);
        }
        tx.commit()?;
        Ok(part)
    }

    /// Block I/O and SHA run between two metadata operations. No SQL transaction,
    /// process mutex or other filesystem lock survives either operation.
    pub fn receive(
        &self,
        actor: &str,
        upload: &Upload,
        index: u64,
        bytes: u64,
        sha: &str,
        body: &mut impl Read,
        at: i64,
        authorize: impl FnOnce() -> Result<()>,
    ) -> Result<u64> {
        upload.receiving(at)?;
        if block_bytes(upload.bytes, index) != Some(bytes) || !digest(sha) {
            return Err(Fault::Invalid);
        }
        let existing: Option<String> = self
            .connect()?
            .query_row(
                "SELECT sha FROM chunks WHERE upload=?1 AND idx=?2",
                params![upload.id, index as i64],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(existing) = existing {
            if existing != sha {
                return Err(Fault::ChunkConflict);
            }
            Self::copy_verified(bytes, sha, body, &mut std::io::sink())?;
            authorize()?;
            return self
                .confirm_part(actor, upload, index, bytes, sha, "", at)
                .map(|(received, _)| received);
        }
        let part = self.start_part(upload, bytes, at)?;
        let started = Instant::now();
        let result = self.write_part(&part, bytes, sha, body).and_then(|()| {
            authorize()?;
            self.confirm_part(
                actor,
                upload,
                index,
                bytes,
                sha,
                &part,
                at + started.elapsed().as_secs() as i64,
            )
        });
        if !matches!(result, Ok((_, true))) {
            // A later sweep also handles a process death before abandonment.
            if let Ok(db) = self.connect() {
                let _ = db.execute(
                    "UPDATE parts SET state='garbage' WHERE id=?1 AND state='writing'",
                    [&part],
                );
                // Part names are never reused. Remove any unconfirmed bytes
                // even if a long suspension let its SQL reservation expire.
                let unconfirmed = db.query_row(
                    "SELECT NOT EXISTS(SELECT 1 FROM parts WHERE id=?1 AND state='bound')",
                    [&part],
                    |row| row.get::<_, bool>(0),
                );
                if matches!(unconfirmed, Ok(true)) {
                    let _ = self.parts.remove(&part);
                }
            }
        }
        result.map(|(received, _)| received)
    }

    fn write_part(
        &self,
        part: &str,
        bytes: u64,
        expected: &str,
        body: &mut impl Read,
    ) -> Result<()> {
        let mut file = self.parts.create(part)?;
        Self::copy_verified(bytes, expected, body, &mut file)?;
        file.sync_all()?;
        self.parts.sync()?;
        Ok(())
    }

    fn copy_verified(
        bytes: u64,
        expected: &str,
        body: &mut impl Read,
        destination: &mut impl Write,
    ) -> Result<()> {
        let deadline = Instant::now() + IO_BUDGET;
        let mut remaining = bytes;
        let mut buffer = [0; IO_BUFFER];
        let mut sha = Sha256::new();
        while remaining > 0 {
            if Instant::now() >= deadline {
                return Err(Fault::Busy);
            }
            let count = remaining.min(buffer.len() as u64) as usize;
            let got = body.read(&mut buffer[..count])?;
            if got == 0 {
                return Err(Fault::Invalid);
            }
            destination.write_all(&buffer[..got])?;
            sha.update(&buffer[..got]);
            remaining -= got as u64;
        }
        if format!("{:x}", sha.finalize()) != expected {
            return Err(Fault::Digest);
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn confirm_part(
        &self,
        actor: &str,
        upload: &Upload,
        index: u64,
        bytes: u64,
        sha: &str,
        part: &str,
        at: i64,
    ) -> Result<(u64, bool)> {
        let mut db = self.connect()?;
        let tx = crate::platform::lock_accounting::runtime::Immediate::begin(&mut db, "attachment_transfer")?;
        let current = Self::lookup_upload(&tx, actor, &upload.id)?;
        current.receiving(at)?;
        Self::ensure_session(&tx, &upload.session, &upload.epoch)?;
        let existing: Option<String> = tx
            .query_row(
                "SELECT sha FROM chunks WHERE upload=?1 AND idx=?2",
                params![upload.id, index as i64],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(existing) = &existing {
            if existing != sha {
                return Err(Fault::ChunkConflict);
            }
        } else {
            if tx.execute(
                "UPDATE parts SET state='bound' WHERE id=?1 AND upload=?2 AND state='writing'",
                params![part, upload.id],
            )? != 1
            {
                return Err(Fault::Gone);
            }
            tx.execute(
                "INSERT INTO chunks VALUES (?1,?2,?3,?4,?5)",
                params![upload.id, index as i64, bytes as i64, sha, part],
            )?;
            tx.execute(
                "UPDATE uploads SET touched=?2 WHERE id=?1",
                params![upload.id, at],
            )?;
        }
        let received = tx.query_row(
            "SELECT coalesce(sum(bytes),0) FROM chunks WHERE upload=?1",
            [&upload.id],
            |r| count(r, 0),
        )?;
        tx.commit()?;
        Ok((received, existing.is_none()))
    }

    fn chunks(db: &Connection, upload: &str) -> Result<Vec<Chunk>> {
        let mut statement =
            db.prepare("SELECT idx,bytes,sha,part FROM chunks WHERE upload=?1 ORDER BY idx")?;
        let rows = statement
            .query_map([upload], Chunk::read)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn commit(
        &self,
        actor: &str,
        upload: &Upload,
        at: i64,
        authorize: impl FnOnce() -> Result<()>,
    ) -> Result<Attachment> {
        if let Some(file_id) = &upload.file_id {
            return self.file(file_id);
        }
        upload.receiving(at)?;
        let started = Instant::now();
        let chunks = Self::chunks(&self.connect()?, &upload.id)?;
        if chunks.len() as u64 != upload.bytes.div_ceil(BLOCK) {
            return Err(Fault::MissingChunks);
        }
        let mut whole = Sha256::new();
        let mut buffer = Vec::with_capacity(BLOCK as usize);
        for (index, chunk) in chunks.iter().enumerate() {
            if block_bytes(upload.bytes, index as u64) != Some(chunk.bytes)
                || chunk.index != index as u64
            {
                return Err(Fault::Corrupt);
            }
            self.read_verified(chunk, &mut buffer, None)?;
            whole.update(&buffer);
        }
        if format!("{:x}", whole.finalize()) != upload.sha {
            self.reject(actor, &upload.id)?;
            return Err(Fault::Digest);
        }
        authorize()?;
        self.publish(actor, upload, at + started.elapsed().as_secs() as i64)
    }

    fn read_verified(
        &self,
        chunk: &Chunk,
        buffer: &mut Vec<u8>,
        window: Option<Range<usize>>,
    ) -> Result<()> {
        if !id(&chunk.part) || chunk.bytes == 0 || chunk.bytes > BLOCK {
            return Err(Fault::Corrupt);
        }
        let mut file = self.parts.read(&chunk.part)?;
        let len = chunk.bytes as usize;
        let mut read = |data: &mut [u8]| {
            file.read_exact(data).map_err(|error| match error.kind() {
                std::io::ErrorKind::UnexpectedEof => Fault::Corrupt,
                _ => error.into(),
            })
        };
        let digest = if let Some(window) = window {
            // Still read and hash every byte from this open handle. Keep
            // only the requested intersection, even on a repeated page.
            let mut scratch = vec![0; len.min(IO_BUFFER)];
            #[cfg(test)]
            TASK_READ_COUNTS.with(|counts| {
                let mut counts = counts.borrow_mut();
                counts.max_scratch = counts.max_scratch.max(scratch.len());
            });
            let mut hash = Sha256::new();
            for pos in (0..len).step_by(IO_BUFFER) {
                let end = (pos + IO_BUFFER).min(len);
                let piece = &mut scratch[..end - pos];
                read(piece)?;
                hash.update(&*piece);
                let from = window.start.max(pos);
                let to = window.end.min(end);
                if from < to {
                    buffer.extend_from_slice(&piece[from - pos..to - pos]);
                }
            }
            hash.finalize()
        } else {
            buffer.resize(len, 0);
            read(buffer)?;
            Sha256::digest(&*buffer)
        };
        if file.read(&mut [0])? != 0 || format!("{digest:x}") != chunk.sha {
            return Err(Fault::Corrupt);
        }
        #[cfg(test)]
        TASK_READ_COUNTS.with(|counts| {
            let mut counts = counts.borrow_mut();
            counts.verified_blocks += 1;
            counts.verified_bytes += len as u64;
        });
        Ok(())
    }

    fn publish(&self, actor: &str, upload: &Upload, at: i64) -> Result<Attachment> {
        let mut db = self.connect()?;
        let file = new_id();
        let tx = crate::platform::lock_accounting::runtime::Immediate::begin(&mut db, "attachment_transfer")?;
        let current = Self::lookup_upload(&tx, actor, &upload.id)?;
        Self::ensure_session(&tx, &upload.session, &upload.epoch)?;
        if let Some(file_id) = current.file_id {
            return Self::lookup_file(&tx, &file_id);
        }
        current.receiving(at)?;
        let existing: Option<(u64, String, bool)> = tx
            .query_row(
                "SELECT bytes,upload,bad FROM blobs WHERE sha=?1",
                [&upload.sha],
                |r| Ok((count(r, 0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        match existing {
            Some((size, _, _)) if size != upload.bytes => return Err(Fault::Corrupt),
            Some((_, previous, true)) => {
                // The fresh backing parts matched the same whole-object SHA.
                // Switch the backing generation atomically for every active reference.
                tx.execute(
                    "UPDATE blobs SET upload=?2,bad=0 WHERE sha=?1",
                    params![upload.sha, upload.id],
                )?;
                Self::discard_parts(&tx, &previous)?;
            }
            Some(_) => Self::discard_parts(&tx, &upload.id)?,
            None => {
                // The ordered, already synchronized parts are the backing
                // representation of the immutable object. No second 1 GiB
                // staging file or copy of the byte stream is required.
                tx.execute(
                    "INSERT INTO blobs (sha,bytes,upload) VALUES (?1,?2,?3)",
                    params![upload.sha, upload.bytes as i64, upload.id],
                )?;
            }
        }
        tx.execute(
            "INSERT INTO files (id,session,epoch,name,mime,bytes,sha,created)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
            params![
                file,
                upload.session,
                upload.epoch,
                upload.name,
                upload.mime,
                upload.bytes as i64,
                upload.sha,
                at
            ],
        )?;
        tx.execute(
            "UPDATE uploads SET state='committed',file_id=?2 WHERE id=?1",
            params![upload.id, file],
        )?;
        let result = Self::lookup_file(&tx, &file)?;
        tx.commit()?;
        Ok(result)
    }

    fn discard_parts(db: &Connection, upload: &str) -> Result<()> {
        db.execute(
            "UPDATE parts SET state='garbage' WHERE upload=?1 AND state='bound'",
            [upload],
        )?;
        db.execute("DELETE FROM chunks WHERE upload=?1", [upload])?;
        Ok(())
    }

    fn reject(&self, actor: &str, upload: &str) -> Result<()> {
        self.finish_upload(actor, upload, "rejected")
    }

    pub fn cancel(&self, actor: &str, upload: &str) -> Result<()> {
        self.finish_upload(actor, upload, "canceled")
    }

    fn finish_upload(&self, actor: &str, upload: &str, state: &str) -> Result<()> {
        let mut db = self.connect()?;
        let tx = crate::platform::lock_accounting::runtime::Immediate::begin(&mut db, "attachment_transfer")?;
        let current = Self::lookup_upload(&tx, actor, upload)?;
        match current.state.as_str() {
            "receiving" => {
                tx.execute(
                    "UPDATE uploads SET state=?2 WHERE id=?1",
                    params![upload, state],
                )?;
                Self::discard_parts(&tx, upload)?;
            }
            "expired" | "canceled" | "rejected" => {}
            _ => return Err(Fault::Conflict),
        }
        tx.commit()?;
        Ok(())
    }

    fn lookup_file(db: &Connection, id: &str) -> Result<Attachment> {
        db.query_row(
            &format!("SELECT {FILE_COLUMNS} FROM files WHERE id=?1"),
            [id],
            Attachment::read,
        )
        .optional()?
        .ok_or(Fault::Missing)
    }

    pub fn file(&self, id: &str) -> Result<Attachment> {
        Self::lookup_file(&self.connect()?, id)
    }

    pub fn remove_file(
        &self,
        actor: &str,
        action: &str,
        file: &Attachment,
        expected: &str,
    ) -> Result<()> {
        let mut db = self.connect()?;
        let tx = crate::platform::lock_accounting::runtime::Immediate::begin(&mut db, "attachment_transfer")?;
        let current = Self::lookup_file(&tx, &file.id)?;
        if current.sha != expected || current.session != file.session || current.epoch != file.epoch
        {
            return Err(Fault::Conflict);
        }
        let replay: Option<(String, String)> = tx
            .query_row(
                "SELECT file,revision FROM removals WHERE actor=?1 AND action=?2",
                params![actor, action],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        if let Some((id, revision)) = replay {
            return if id == file.id && revision == expected {
                Ok(())
            } else {
                Err(Fault::Conflict)
            };
        }
        tx.execute(
            "INSERT INTO removals VALUES(?1,?2,?3,?4)",
            params![actor, action, file.id, expected],
        )?;
        tx.execute("UPDATE files SET removed=1 WHERE id=?1", [&file.id])?;
        tx.commit()?;
        Ok(())
    }

    pub fn lease(
        &self,
        actor: &str,
        action: &str,
        attachment: &Attachment,
        at: i64,
    ) -> Result<Value> {
        let mut db = self.connect()?;
        let lease = new_id();
        let tx = crate::platform::lock_accounting::runtime::Immediate::begin(&mut db, "attachment_transfer")?;
        Self::ensure_session(&tx, &attachment.session, &attachment.epoch)?;
        let current = Self::lookup_file(&tx, &attachment.id)?;
        if current.removed || !current.available {
            return Err(Fault::Gone);
        }
        let replay: Option<(String, String, i64)> = tx
            .query_row(
                "SELECT id,file,expires FROM downloads WHERE actor=?1 AND action=?2",
                params![actor, action],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        if let Some((id, file, expiry)) = replay {
            if file != attachment.id {
                return Err(Fault::Conflict);
            }
            if expiry <= at {
                return Err(Fault::Gone);
            }
            return Ok(Self::lease_view(attachment, &id, expiry));
        }
        let live = tx.query_row(
            "SELECT count(*) FROM downloads WHERE actor=?1 AND expires>?2",
            params![actor, at],
            |r| count(r, 0),
        )?;
        if live >= 128 {
            return Err(Fault::Busy);
        }
        let inserted = tx.execute(
            "INSERT INTO downloads
             SELECT ?1,?2,?3,files.id,?4 FROM files JOIN blobs USING(sha) WHERE files.id=?5 AND removed=0 AND bad=0",
            params![lease, actor, action, at + DOWNLOAD_TTL, attachment.id],
        )?;
        if inserted != 1 {
            return Err(Fault::Gone);
        }
        tx.commit()?;
        Ok(Self::lease_view(attachment, &lease, at + DOWNLOAD_TTL))
    }

    fn lease_view(attachment: &Attachment, lease: &str, expiry: i64) -> Value {
        json!({"downloadId":lease,"bytes":attachment.bytes,"blockBytes":BLOCK,
            "sha256":attachment.sha,"revision":attachment.sha,
            "expiresAt":chrono::DateTime::from_timestamp(expiry,0).map(|time|time.to_rfc3339())})
    }

    pub fn usage(&self, session: &str) -> Result<Value> {
        let db = self.connect()?;
        let (logical,session_logical) = db.query_row(
            "SELECT coalesce(sum(bytes),0),coalesce(sum(CASE WHEN session=?1 THEN bytes ELSE 0 END),0)
             FROM files WHERE removed=0",
            [session], |row| Ok((count(row,0)?,count(row,1)?)),
        )?;
        let mut physical = 0u64;
        let mut staging = 0u64;
        let mut entries = self.parts.entries()?;
        // The directory iterator and prepared membership query hold no write
        // transaction. Account bytes observed on disk, including pending and
        // abandoned parts. Accounting is a snapshot estimate across live I/O.
        let mut committed = db.prepare("SELECT EXISTS(
            SELECT 1 FROM parts JOIN chunks ON chunks.part=parts.id JOIN blobs ON blobs.upload=chunks.upload WHERE parts.id=?1
            AND parts.state='bound'
        )")?;
        for entry in &mut entries {
            let entry = entry?;
            if !entry.file_type()?.is_file() {
                continue;
            }
            let Some(name) = entry
                .file_name()
                .into_string()
                .ok()
                .filter(|value| id(value))
            else {
                continue;
            };
            let length = match entry.metadata() {
                Ok(metadata) => metadata.len(),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            physical = physical.saturating_add(length);
            if !committed.query_row([&name], |row| row.get::<_, bool>(0))? {
                staging = staging.saturating_add(length);
            }
        }
        Ok(
            json!({"session":{"logicalBytes":session_logical,"limitBytes":self.limits.session_bytes},
            "host":{"logicalBytes":logical,"physicalBytes":physical,"limitBytes":self.limits.host_bytes,
                "stagingBytes":staging,"stagingLimitBytes":self.limits.pending_bytes}}),
        )
    }

    pub fn download_file(&self, actor: &str, lease: &str, at: i64) -> Result<Attachment> {
        let db = self.connect()?;
        let (file, expiry): (String, i64) = db
            .query_row(
                "SELECT file,expires FROM downloads WHERE id=?1 AND actor=?2",
                params![lease, actor],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?
            .ok_or(Fault::Missing)?;
        if at >= expiry {
            return Err(Fault::Gone);
        }
        let attachment = Self::lookup_file(&db, &file)?;
        if attachment.removed || !attachment.available {
            return Err(Fault::Gone);
        }
        Ok(attachment)
    }

    pub fn block(&self, attachment: &Attachment, index: u64) -> Result<Block> {
        self.read_block(self.connect()?, attachment, index, None)
    }

    pub fn task_window(
        &self,
        reader: TaskReader,
        attachment: &Attachment,
        index: u64,
        window: Range<usize>,
    ) -> Result<Vec<u8>> {
        Ok(self.read_block(reader.0, attachment, index, Some(window))?.data)
    }

    fn read_block(
        &self,
        db: Connection,
        attachment: &Attachment,
        index: u64,
        window: Option<Range<usize>>,
    ) -> Result<Block> {
        let expected = block_bytes(attachment.bytes, index).ok_or(Fault::Invalid)?;
        let (chunk, generation): (Chunk,String) = db.query_row(
            "SELECT idx,chunks.bytes,chunks.sha,part,blobs.upload FROM files JOIN blobs ON files.sha=blobs.sha JOIN chunks ON blobs.upload=chunks.upload WHERE files.id=?1
             AND removed=0 AND bad=0 AND idx=?2 LIMIT 1",
            params![attachment.id,index as i64],|row| Ok((Chunk::read(row)?,row.get(4)?)),
        ).optional()?.ok_or(Fault::Gone)?;
        drop(db);
        let capacity = window.as_ref().map_or(chunk.bytes.min(BLOCK) as usize, |range| range.len());
        let mut data = Vec::with_capacity(capacity);
        let verified = if window.is_some() && chunk.bytes != expected {
            Err(Fault::Corrupt)
        } else {
            self.read_verified(&chunk, &mut data, window)
        };
        match verified {
            Ok(()) => Ok(Block {
                data,
                sha: chunk.sha,
            }),
            Err(Fault::Corrupt) => {
                let db = self.connect()?;
                db.execute(
                    "UPDATE blobs SET bad=1 WHERE sha=?1 AND upload=?2",
                    params![attachment.sha, generation],
                )?;
                Err(Fault::Corrupt)
            }
            Err(error) => Err(error),
        }
    }

    pub fn forget_session(&self, session: &str, epoch: &str) -> Result<()> {
        let mut db = self.connect()?;
        let tx = crate::platform::lock_accounting::runtime::Immediate::begin(&mut db, "attachment_maintenance")?;
        tx.execute(
            "INSERT OR IGNORE INTO deleted_sessions VALUES (?1,?2)",
            params![session, epoch],
        )?;
        tx.execute(
            "UPDATE files SET removed=1 WHERE session=?1 AND epoch=?2",
            params![session, epoch],
        )?;
        tx.execute("UPDATE uploads SET state='expired' WHERE session=?1 AND epoch=?2 AND state='receiving'",
            params![session,epoch])?;
        tx.commit()?;
        Ok(())
    }

    pub fn sessions_after(&self, cursor: &str) -> Result<Vec<(String, String)>> {
        let db = self.connect()?;
        let mut statement = db.prepare(
            "SELECT session,epoch FROM files WHERE removed=0 AND session>?1
             UNION SELECT session,epoch FROM uploads WHERE state='receiving' AND session>?1
             ORDER BY session,epoch LIMIT ?2",
        )?;
        let rows = statement
            .query_map(params![cursor, REAP_BATCH], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn prune(&self, at: i64) -> Result<()> {
        let mut db = self.connect()?;
        let tx = crate::platform::lock_accounting::runtime::Immediate::begin(&mut db, "attachment_maintenance")?;
        tx.execute(
            "UPDATE uploads SET state='expired' WHERE id IN (
             SELECT id FROM uploads WHERE state='receiving' AND (touched<=?1 OR created<=?2) LIMIT ?3)",
            params![at-DAY,at-MAX_AGE,REAP_BATCH],
        )?;
        tx.execute(
            "UPDATE parts SET state='garbage' WHERE id IN (
             SELECT parts.id FROM parts JOIN uploads ON parts.upload=uploads.id WHERE
             (parts.state='writing' AND deadline<=?1) OR (parts.state='bound' AND uploads.state IN ('expired','canceled','rejected'))
             LIMIT ?2)",
            params![at, REAP_BATCH],
        )?;
        let orphan_uploads: Vec<String> = {
            let mut statement = tx.prepare(
                "SELECT upload FROM blobs WHERE NOT EXISTS
                 (SELECT 1 FROM files WHERE files.sha=blobs.sha AND removed=0) LIMIT 1",
            )?;
            let rows = statement
                .query_map([], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            rows
        };
        for upload in orphan_uploads {
            Self::discard_parts(&tx, &upload)?;
            tx.execute("DELETE FROM blobs WHERE upload=?1", [&upload])?;
        }
        let garbage: Vec<String> = {
            let mut statement =
                tx.prepare("SELECT id FROM parts WHERE state='garbage' LIMIT ?1")?;
            let rows = statement
                .query_map([REAP_BATCH], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            rows
        };
        tx.commit()?;
        for part in garbage {
            if !id(&part) {
                return Err(Fault::Corrupt);
            }
            if self.parts.remove(&part).is_ok() {
                db.execute("DELETE FROM chunks WHERE part=?1", [&part])?;
                db.execute("DELETE FROM parts WHERE id=?1 AND state='garbage'", [&part])?;
            }
        }
        Ok(())
    }
}

pub(super) fn has_headroom(total: u64, available: u64, incoming: u64) -> bool {
    let reserve = (total / 100).clamp(64 * MIB, GIB);
    available >= incoming.saturating_add(reserve)
}

#[cfg(test)]
mod quota_page_tests {
    use super::*;

    #[test]
    fn quota_totals_multiple_pages_once() {
        let mut db = Connection::open_in_memory().unwrap();
        db.execute_batch(SCHEMA).unwrap();
        let tx = db.transaction().unwrap();
        for key in 0..(2 * ACCOUNTING_PAGE + 1) {
            tx.execute("INSERT INTO blobs(sha,bytes,upload) VALUES (?1,?2,?1)",
                params![format!("{key:064x}"), key + 1]).unwrap();
        }
        let rows = (2 * ACCOUNTING_PAGE + 1) as u64;
        assert_eq!(blob_bytes(&tx).unwrap(), rows * (rows + 1) / 2);
    }
}

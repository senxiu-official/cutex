//! Exact integration identities: growing durable evidence, bounded resident working set.
//! The v1 lock serializes publication, authority reads and append. A cold
//! opener may prepare a private, unpublished migration before taking it.

use std::{
    fmt, fs,
    io::{BufReader, BufWriter, Write},
    path::Path,
    time::Duration,
};

use crate::platform::file_stamp::FileStamp;
use anyhow::Context;
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde::de::{DeserializeSeed, MapAccess, SeqAccess, Visitor};

pub(super) const DATABASE: &str = "integration-event-dedupe-v2.sqlite";
pub(super) const LEGACY: &str = "integration-event-dedupe-v1.json";
pub(super) const WARNING: &str = "integration-event-dedupe-v2.warning";
const APPLICATION_ID: i64 = 0x43584944;
const MARKER: &[u8] = b"{\"ledgerVersion\":2}\n";

pub(super) struct Ledger(Connection);

pub(super) struct Location {
    key: String,
    stream: String,
    cursor: String,
    sequence: u64,
}
impl Location {
    pub(super) fn of(event: &super::EventEnvelope) -> Option<Self> {
        let (message, action) = event
            .cutex
            .as_ref()
            .zip(event.correlation.management_request_id.as_ref())?;
        Some(Self {
            key: format!(
                "{}\u{0}{}\u{0}{}",
                event.cutex_session_id, message.method, action
            ),
            stream: event.stream_id.clone(),
            cursor: event.cursor.clone(),
            sequence: event.sequence,
        })
    }
    pub(super) fn bytes(&self) -> usize {
        self.key.len() + self.stream.len() + self.cursor.len()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Identity {
    Pending,
    Committed,
}

// Existing databases change in place while waiting for the fence. Compare
// their file identity only. An unpublished draft must also match its stamp.
#[derive(PartialEq, Eq)]
struct FileId {
    #[cfg(unix)]
    inode: (u64, u64),
    #[cfg(windows)]
    native: crate::platform::private_fs::FileIdentity,
    created: Option<std::time::SystemTime>,
}

#[derive(PartialEq, Eq)]
struct Snapshot {
    id: FileId,
    stamp: FileStamp,
}

impl Snapshot {
    fn from_file(file: &fs::File) -> anyhow::Result<Self> {
        let meta = file.metadata()?;
        #[cfg(windows)]
        {
            use std::os::windows::fs::MetadataExt;
            use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
            anyhow::ensure!(
                meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT == 0,
                "redirected integration ledger file"
            );
            Ok(Self {
                id: FileId {
                    native: crate::platform::private_fs::identity(file)?,
                    created: meta.created().ok(),
                },
                stamp: FileStamp::from_metadata(&meta)
                    .context("unexpected integration ledger file type")?,
            })
        }
        #[cfg(not(windows))]
        Self::from_metadata(&meta)
    }

    #[cfg(not(windows))]
    fn from_metadata(meta: &fs::Metadata) -> anyhow::Result<Self> {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        Ok(Self {
            id: FileId {
                #[cfg(unix)]
                inode: (meta.dev(), meta.ino()),
                created: meta.created().ok(),
            },
            stamp: FileStamp::from_metadata(meta)
                .context("unexpected integration ledger file type")?,
        })
    }
}

struct Draft {
    path: std::path::PathBuf,
    original: FileId,
    completed: Option<FileStamp>,
    legacy: Option<Snapshot>,
}

impl Draft {
    fn matches(&self, current: &Snapshot) -> bool {
        current.id == self.original
            && self
                .completed
                .as_ref()
                .is_none_or(|stamp| stamp == &current.stamp)
    }
}

impl Drop for Draft {
    fn drop(&mut self) {
        // Do not unlink a replacement at the randomly chosen path.
        if let Ok(Some(current)) = inspect(&self.path, true) {
            if self.matches(&current) {
                let _ = fs::remove_file(&self.path);
            }
        }
    }
}

pub(super) struct Prepared {
    existing: Option<FileId>,
    draft: Option<Draft>,
}

#[cfg(windows)]
fn inspect(path: &Path, _private: bool) -> anyhow::Result<Option<Snapshot>> {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_FLAG_OPEN_REPARSE_POINT, FILE_READ_ATTRIBUTES,
    };

    // Capture the volume, 128-bit file ID and timestamps from one short-lived
    // handle. Creation time alone can survive a copy or NTFS name tunneling.
    let file = match fs::OpenOptions::new()
        .access_mode(FILE_READ_ATTRIBUTES)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)
    {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    Ok(Some(Snapshot::from_file(&file)?))
}

#[cfg(not(windows))]
fn inspect(path: &Path, private: bool) -> anyhow::Result<Option<Snapshot>> {
    // Never open a raw descriptor on a live SQLite inode on Unix. Closing
    // even a separate descriptor would release the process's SQLite locks.
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    #[cfg(unix)]
    if private {
        use std::os::unix::fs::MetadataExt;
        // SAFETY: geteuid has no preconditions.
        let uid = unsafe { libc::geteuid() };
        anyhow::ensure!(
            meta.uid() == uid && meta.mode() & 0o7777 == 0o600 && meta.nlink() == 1,
            "expected a private, single-link integration database"
        );
    }
    Ok(Some(Snapshot::from_metadata(&meta)?))
}

pub(super) fn prepare(root: &Path) -> anyhow::Result<Prepared> {
    if let Some(current) = inspect(&root.join(DATABASE), true)? {
        return Ok(Prepared {
            existing: Some(current.id),
            draft: None,
        });
    }
    #[cfg(test)]
    super::LOOKUP_LOCK_DEPTH.with(|depth| assert_eq!(depth.get(), 0));
    let legacy = inspect(&root.join(LEGACY), false)?;
    let tmp = root.join(format!(".integration-init-{}", uuid::Uuid::new_v4()));
    // No descriptor to this inode may survive publication. On Unix even
    // closing an unrelated raw fd would release SQLite process locks.
    let file = create_private(&tmp)?;
    let mut draft = Draft {
        path: tmp,
        original: Snapshot::from_file(&file)?.id,
        completed: None,
        legacy,
    };
    drop(file);
    let (db, _) = Ledger::load(root, &draft.path)?;
    db.close().map_err(|(_, e)| e)?;
    let current = inspect(&draft.path, true)?.context("integration draft disappeared")?;
    anyhow::ensure!(current.id == draft.original, "integration draft replaced");
    draft.completed = Some(current.stamp);
    Ok(Prepared {
        existing: None,
        draft: Some(draft),
    })
}

impl Ledger {
    #[cfg(test)]
    pub(super) fn open(root: &Path) -> anyhow::Result<Self> {
        Self::open_prepared(root, &prepare(root))
    }

    pub(super) fn open_prepared(
        root: &Path,
        prepared: &anyhow::Result<Prepared>,
    ) -> anyhow::Result<Self> {
        let path = root.join(DATABASE);
        let legacy = root.join(LEGACY);
        let (connection, marker) = if let Some(current) = inspect(&path, true)? {
            if let Some(expected) = prepared.as_ref().ok().and_then(|p| p.existing.as_ref()) {
                anyhow::ensure!(&current.id == expected, "integration database replaced");
            }
            // A competing first opener wins. Validate the actual schema,
            // seal and marker, even when our own preparation failed.
            Self::load(root, &path)?
        } else {
            let ready = prepared
                .as_ref()
                .map_err(|e| anyhow::anyhow!("{e:#}"))?
                .draft
                .as_ref()
                .context("integration dedupe database disappeared")?;
            anyhow::ensure!(
                inspect(&legacy, false)? == ready.legacy,
                "integration dedupe legacy state changed during preparation"
            );
            anyhow::ensure!(
                ready.completed.is_some()
                    && inspect(&ready.path, true)?.is_some_and(|current| ready.matches(&current)),
                "integration dedupe draft changed during preparation"
            );
            #[cfg(unix)]
            crate::platform::sqlite_file::publish_new(&ready.path, &path)?;
            #[cfg(not(unix))]
            {
                fs::hard_link(&ready.path, &path)?;
                fs::remove_file(&ready.path)?;
            }
            let installed = inspect(&path, true)?.context("integration database disappeared")?;
            anyhow::ensure!(
                installed.id == ready.original,
                "integration publication replaced"
            );
            (Self::connect(&path)?, false)
        };
        // A crash before the marker leaves an unsealed, fully imported
        // database. Reopening replays the v1 identities idempotently.
        if !marker {
            crate::config::atomic::write_private_bytes_atomic(&legacy, MARKER)?;
        }
        connection.execute("UPDATE metadata SET sealed=1 WHERE id=1 AND sealed=0", [])?;
        Ok(Self(connection))
    }

    fn connect(path: &Path) -> anyhow::Result<Connection> {
        let db = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        db.busy_timeout(Duration::from_secs(5))?;
        db.execute_batch(
            "PRAGMA cache_size=-1024; PRAGMA mmap_size=0; PRAGMA temp_store=FILE; \
             PRAGMA synchronous=FULL;",
        )?;
        Ok(db)
    }

    fn load(root: &Path, path: &Path) -> anyhow::Result<(Connection, bool)> {
        let mut connection = Self::connect(path)?;
        let version: i64 = connection.query_row("PRAGMA user_version", [], |row| row.get(0))?;
        let app: i64 = connection.query_row("PRAGMA application_id", [], |row| row.get(0))?;
        let initialize = version == 0 && app == 0;
        anyhow::ensure!(
            initialize || (version == 1 && app == APPLICATION_ID),
            "integration dedupe database has unknown or incomplete schema"
        );
        if initialize {
            let objects: i64 =
                connection.query_row("SELECT count(*) FROM sqlite_schema", [], |r| r.get(0))?;
            anyhow::ensure!(
                objects == 0,
                "unrecognized integration dedupe database cannot be initialized"
            );
        }
        connection.execute_batch("PRAGMA journal_mode=DELETE;")?;
        let transaction = connection.transaction()?;
        if initialize {
            transaction.execute_batch(
                "CREATE TABLE identities (identity TEXT PRIMARY KEY, state INTEGER NOT NULL \
                 CHECK(state IN (0,1))) WITHOUT ROWID; \
                 CREATE INDEX pending_identities ON identities(identity) WHERE state=0; \
                 CREATE TABLE metadata (id INTEGER PRIMARY KEY CHECK(id=1), sealed INTEGER NOT NULL); \
                 INSERT INTO metadata VALUES(1,0); \
                 PRAGMA application_id=1129859396; PRAGMA user_version=1;",
            )?;
        }
        let sealed: bool =
            transaction.query_row("SELECT sealed FROM metadata WHERE id=1", [], |r| r.get(0))?;
        let legacy = root.join(LEGACY);
        inspect(&legacy, false)?;
        let marker = match fs::File::open(&legacy) {
            Ok(file) => {
                let mut deserializer = serde_json::Deserializer::from_reader(BufReader::new(file));
                let marker = Import(&transaction)
                    .deserialize(&mut deserializer)
                    .context("integration dedupe legacy state is unreadable")?;
                deserializer.end()?;
                marker
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound && !sealed => false,
            Err(error) => {
                return Err(error)
                    .context("integration dedupe migration marker is missing or unreadable")
            }
        };
        anyhow::ensure!(
            !marker || !initialize,
            "integration dedupe database is missing; restore its backup"
        );
        transaction.commit()?;
        // Optional lookup cache only. The authoritative v1 identities schema,
        // marker, health and downgrade export remain unchanged; older writers
        // ignore these tables. Losing cache rows requires journal catch-up,
        // never forgetting a pending/committed identity.
        connection.execute_batch("CREATE TABLE IF NOT EXISTS integration_locations (
            identity TEXT PRIMARY KEY, stream_id TEXT NOT NULL, cursor TEXT NOT NULL, sequence INTEGER NOT NULL
        ) WITHOUT ROWID;
        CREATE TABLE IF NOT EXISTS integration_lookup_checkpoint (
            id INTEGER PRIMARY KEY CHECK(id=1), stream_id TEXT NOT NULL, cursor TEXT NOT NULL,
            sequence INTEGER NOT NULL DEFAULT 0, next_offset INTEGER NOT NULL DEFAULT 0
        );")?;
        // Existing advisory checkpoints predate byte offsets; sequence zero
        // deliberately forces a rebuild, never an absence decision.
        let columns: Vec<String> = connection
            .prepare("PRAGMA table_info(integration_lookup_checkpoint)")?
            .query_map([], |row| row.get(1))?
            .collect::<Result<_, _>>()?;
        for column in ["sequence", "next_offset"] {
            if !columns.iter().any(|name| name == column) {
                connection.execute_batch(&format!("ALTER TABLE integration_lookup_checkpoint ADD COLUMN {column} INTEGER NOT NULL DEFAULT 0"))?;
            }
        }
        Ok((connection, marker))
    }

    pub(super) fn identity(&self, key: &str) -> anyhow::Result<Option<Identity>> {
        let state: Option<i64> = self
            .0
            .query_row(
                "SELECT state FROM identities WHERE identity=?1",
                [key],
                |r| r.get(0),
            )
            .optional()?;
        match state {
            None => Ok(None),
            Some(0) => Ok(Some(Identity::Pending)),
            Some(1) => Ok(Some(Identity::Committed)),
            _ => anyhow::bail!("integration dedupe identity has invalid state"),
        }
    }

    pub(super) fn pending(&self, key: &str) -> anyhow::Result<()> {
        self.0
            .execute("INSERT INTO identities(identity,state) VALUES(?1,0)", [key])?;
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn commit(&self, key: &str) -> anyhow::Result<()> {
        self.0.execute(
            "INSERT INTO identities(identity,state) VALUES(?1,1) \
             ON CONFLICT(identity) DO UPDATE SET state=1 WHERE state=0",
            [key],
        )?;
        Ok(())
    }

    pub(super) fn location(&self, key: &str) -> anyhow::Result<Option<(String, String, u64)>> {
        let row: Option<(String, String, i64)> = self
            .0
            .query_row(
                "SELECT stream_id,cursor,sequence FROM integration_locations WHERE identity=?1",
                [key],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        row.map(|(stream, cursor, sequence)| Ok((stream, cursor, u64::try_from(sequence)?)))
            .transpose()
    }

    pub(super) fn lookup_checkpoint(
        &self,
    ) -> anyhow::Result<Option<super::super::repository::LookupCheckpoint>> {
        let value:Option<(String,String,i64,i64)>=self
            .0
            .query_row(
                "SELECT stream_id,cursor,sequence,next_offset FROM integration_lookup_checkpoint WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?,row.get(2)?,row.get(3)?)),
            )
            .optional()?;
        value
            .map(|(stream, cursor, sequence, offset)| {
                Ok((
                    stream,
                    cursor,
                    u64::try_from(sequence)?,
                    u64::try_from(offset)?,
                ))
            })
            .transpose()
    }

    #[cfg(test)]
    pub(super) fn index_locations(
        &self,
        events: &[super::EventEnvelope],
        checkpoint: &super::super::repository::LookupCheckpoint,
    ) -> anyhow::Result<()> {
        self.index_prepared(
            &events.iter().filter_map(Location::of).collect::<Vec<_>>(),
            checkpoint,
        )
    }

    pub(super) fn index_prepared(
        &self,
        locations: &[Location],
        checkpoint: &super::super::repository::LookupCheckpoint,
    ) -> anyhow::Result<()> {
        let transaction = self.0.unchecked_transaction()?;
        for location in locations {
            Self::index_location(&transaction, location)?;
        }
        transaction.execute("INSERT INTO integration_lookup_checkpoint(id,stream_id,cursor,sequence,next_offset) VALUES(1,?1,?2,?3,?4) ON CONFLICT(id) DO UPDATE SET stream_id=excluded.stream_id,cursor=excluded.cursor,sequence=excluded.sequence,next_offset=excluded.next_offset",rusqlite::params![checkpoint.0,checkpoint.1,i64::try_from(checkpoint.2)?,i64::try_from(checkpoint.3)?])?;
        transaction.commit()?;
        Ok(())
    }

    fn index_event(connection: &Connection, event: &super::EventEnvelope) -> anyhow::Result<()> {
        if let Some(location) = Location::of(event) {
            Self::index_location(connection, &location)?;
        }
        Ok(())
    }

    fn index_location(connection: &Connection, location: &Location) -> anyhow::Result<()> {
        connection.execute("INSERT INTO integration_locations(identity,stream_id,cursor,sequence) VALUES(?1,?2,?3,?4)
            ON CONFLICT(identity) DO UPDATE SET stream_id=excluded.stream_id,cursor=excluded.cursor,sequence=excluded.sequence
            WHERE integration_locations.stream_id!=excluded.stream_id",rusqlite::params![location.key,location.stream,location.cursor,i64::try_from(location.sequence)?])?;
        Ok(())
    }

    pub(super) fn commit_event(
        &self,
        key: &str,
        event: &super::EventEnvelope,
    ) -> anyhow::Result<()> {
        let transaction = self.0.unchecked_transaction()?;
        transaction.execute("INSERT INTO identities(identity,state) VALUES(?1,1) ON CONFLICT(identity) DO UPDATE SET state=1 WHERE state=0",[key])?;
        Self::index_event(&transaction, event)?;
        transaction.commit()?;
        Ok(())
    }

    /// Explicit health inspection, never an O(total identities) hot-path check.
    /// A bounded VM budget reports a warning on a large or damaged database;
    /// it never repairs, clears, or replaces dedupe evidence.
    #[cfg(test)]
    pub(super) fn check(&mut self) -> anyhow::Result<()> {
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        self.0
            .progress_handler(1000, Some(move || std::time::Instant::now() >= deadline))
            .context("failed to install integration dedupe integrity-check budget")?;
        let result = self
            .0
            .query_row("PRAGMA quick_check", [], |row| row.get::<_, String>(0));
        self.0
            .progress_handler(0, None::<fn() -> bool>)
            .context("failed to clear integration dedupe integrity-check budget")?;
        anyhow::ensure!(
            result? == "ok",
            "integration dedupe database integrity check failed"
        );
        Ok(())
    }
}

// Serde seeds stream a v1 JSON array directly into the SQLite transaction:
// migration never allocates a BTreeSet or reads the full JSON into memory.
struct Import<'a>(&'a Connection);
impl<'de> DeserializeSeed<'de> for Import<'_> {
    type Value = bool;
    fn deserialize<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<bool, D::Error> {
        deserializer.deserialize_map(self)
    }
}
impl<'de> Visitor<'de> for Import<'_> {
    type Value = bool;
    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("v1 integration dedupe state or v2 ledger marker")
    }
    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<bool, M::Error> {
        let (mut committed, mut pending, mut marker) = (false, false, false);
        while let Some(field) = map.next_key::<String>()? {
            match field.as_str() {
                "committed" if !committed && !marker => {
                    committed = true;
                    map.next_value_seed(Keys {
                        connection: self.0,
                        state: 1,
                    })?;
                }
                "pending" if !pending && !marker => {
                    pending = true;
                    map.next_value_seed(Keys {
                        connection: self.0,
                        state: 0,
                    })?;
                }
                "ledgerVersion" if !marker && !pending && !committed => {
                    let version: u32 = map.next_value()?;
                    if version != 2 {
                        return Err(serde::de::Error::custom(
                            "unsupported integration ledger version",
                        ));
                    }
                    marker = true;
                }
                _ => {
                    return Err(serde::de::Error::custom(
                        "unknown, duplicate, or mixed integration dedupe field",
                    ))
                }
            }
        }
        Ok(marker)
    }
}
struct Keys<'a> {
    connection: &'a Connection,
    state: i64,
}
impl<'de> DeserializeSeed<'de> for Keys<'_> {
    type Value = ();
    fn deserialize<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_seq(self)
    }
}
impl<'de> Visitor<'de> for Keys<'_> {
    type Value = ();
    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("identity array")
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        let mut insert = self
            .connection
            .prepare_cached(
                "INSERT INTO identities(identity,state) VALUES(?1,?2) \
             ON CONFLICT(identity) DO UPDATE SET state=MAX(state,excluded.state)",
            )
            .map_err(serde::de::Error::custom)?;
        while let Some(key) = seq.next_element::<String>()? {
            insert
                .execute(rusqlite::params![key, self.state])
                .map_err(serde::de::Error::custom)?;
        }
        Ok(())
    }
}

fn read_only(root: &Path) -> anyhow::Result<Connection> {
    let path = root.join(DATABASE);
    inspect(&path, true)?.context("integration dedupe database missing")?;
    let connection = Connection::open_with_flags(
        &path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    connection.busy_timeout(Duration::from_secs(2))?;
    connection
        .execute_batch("PRAGMA cache_size=-1024; PRAGMA mmap_size=0; PRAGMA temp_store=FILE;")?;
    let app: i64 = connection.query_row("PRAGMA application_id", [], |r| r.get(0))?;
    let version: i64 = connection.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    anyhow::ensure!(
        app == APPLICATION_ID && version == 1,
        "integration dedupe database has unknown schema"
    );
    Ok(connection)
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Marker {
    #[serde(rename = "ledgerVersion")]
    version: u32,
}

pub(super) fn health(root: &Path) -> anyhow::Result<()> {
    anyhow::ensure!(!root.join(WARNING).try_exists()?,
        "integration dedupe previously failed; offline integrity verification and warning acknowledgement required");
    if !root.join(DATABASE).try_exists()? {
        anyhow::ensure!(
            !root.join(LEGACY).try_exists()?,
            "integration dedupe database missing or legacy migration required"
        );
        return Ok(());
    }
    let marker: Marker = serde_json::from_reader(BufReader::new(fs::File::open(
        root.join(LEGACY),
    )?))
    .context(
        "integration dedupe migration marker missing, damaged, or downgrade export awaiting import",
    )?;
    anyhow::ensure!(
        marker.version == 2,
        "unknown integration dedupe marker version"
    );
    let connection = read_only(root)?;
    let sealed: bool =
        connection.query_row("SELECT sealed FROM metadata WHERE id=1", [], |r| r.get(0))?;
    anyhow::ensure!(sealed, "integration dedupe migration is incomplete");
    let pending = connection
        .query_row("SELECT 1 FROM identities WHERE state=0 LIMIT 1", [], |_| {
            Ok(())
        })
        .optional()?
        .is_some();
    anyhow::ensure!(
        !pending,
        "integration dedupe has unresolved pending identities; reconciliation required"
    );
    Ok(())
}

pub(super) fn record_warning(root: &Path) {
    // Persist the latch so a later cheap health poll or process restart cannot
    // hide a corrupt leaf page that happened not to be touched by that poll.
    let path = root.join(WARNING);
    if !path.exists() {
        if let Err(error) = crate::config::atomic::write_private_bytes_atomic(
            &path, b"integration dedupe failed; verify integrity and reconcile pending identities before acknowledging\n",
        ) {
            eprintln!("health warning: integration dedupe failure latch could not be persisted: {error:#}");
        }
    }
}

pub(super) fn export_v1(root: &Path, output: &Path) -> anyhow::Result<u64> {
    // Same-directory output keeps publication atomic and prevents an export
    // argument from overwriting the DB, lock, or unrelated application files.
    anyhow::ensure!(
        output.parent().map(fs::canonicalize).transpose()? == Some(fs::canonicalize(root)?),
        "integration dedupe export must be in the repository directory"
    );
    let name = output
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("");
    anyhow::ensure!(
        name == LEGACY || name == "integration-event-dedupe-v1.export.json",
        "unsupported integration dedupe export filename"
    );
    let connection = read_only(root)?;
    // Full verification is explicit and offline, never part of health polling.
    let check: String = connection.query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
    anyhow::ensure!(
        check == "ok",
        "integration dedupe database integrity check failed"
    );
    let transaction = connection.unchecked_transaction()?;
    let pending = transaction
        .query_row("SELECT 1 FROM identities WHERE state=0 LIMIT 1", [], |_| {
            Ok(())
        })
        .optional()?
        .is_some();
    anyhow::ensure!(
        !pending,
        "cannot downgrade with unresolved pending identities; r256 could duplicate expired facts"
    );
    let temporary_name = format!(".integration-dedupe-export-{}.tmp", uuid::Uuid::new_v4());
    let temporary = root.join(&temporary_name);
    let result = (|| -> anyhow::Result<u64> {
        let file = create_private(&temporary)?;
        let mut writer = BufWriter::new(file);
        writer.write_all(b"{\"committed\":[")?;
        let mut statement = transaction
            .prepare("SELECT identity FROM identities WHERE state=1 ORDER BY identity")?;
        let mut rows = statement.query([])?;
        let mut count = 0u64;
        while let Some(row) = rows.next()? {
            if count != 0 {
                writer.write_all(b",")?;
            }
            let key: String = row.get(0)?;
            serde_json::to_writer(&mut writer, &key)?;
            count += 1;
        }
        writer.write_all(b"],\"pending\":[]}\n")?;
        writer.flush()?;
        writer.get_ref().sync_all()?;
        drop(writer);
        replace_export(root, &temporary_name, name)?;
        Ok(count)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

fn create_private(path: &Path) -> anyhow::Result<fs::File> {
    #[cfg(windows)]
    {
        return Ok(crate::platform::private_fs::create_new_private_file(path)?);
    }
    #[cfg(not(windows))]
    {
        let mut options = fs::OpenOptions::new();
        options.write(true).read(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        Ok(options.open(path)?)
    }
}

fn replace_export(root: &Path, source: &str, target: &str) -> anyhow::Result<()> {
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        #[link(name = "kernel32")]
        extern "system" {
            fn MoveFileExW(source: *const u16, target: *const u16, flags: u32) -> i32;
        }
        let source: Vec<u16> = root
            .join(source)
            .as_os_str()
            .encode_wide()
            .chain(Some(0))
            .collect();
        let target: Vec<u16> = root
            .join(target)
            .as_os_str()
            .encode_wide()
            .chain(Some(0))
            .collect();
        // Same volume, replace existing + write through. The private temporary
        // file's protected DACL is retained by the rename.
        if unsafe { MoveFileExW(source.as_ptr(), target.as_ptr(), 0x1 | 0x8) } == 0 {
            return Err(std::io::Error::last_os_error().into());
        }
    }
    #[cfg(not(windows))]
    {
        fs::rename(root.join(source), root.join(target))?;
        fs::File::open(root)?.sync_all()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) fn root(label: &str) -> std::path::PathBuf {
        let root = std::env::temp_dir().join(format!(
            "cutex-integration-ledger-{label}-{}",
            uuid::Uuid::new_v4()
        ));
        // Use the same owner-private root preparation as production.
        let repository = crate::management::v2::repository::EventRepository::open(
            &root,
            crate::platform::host::current_host_name(),
        )
        .unwrap();
        drop(repository);
        root
    }

    #[test]
    fn streaming_migration_preserves_all_keys_and_bounds_sqlite_cache() {
        let root = root("migration");
        let mut legacy = BufWriter::new(fs::File::create(root.join(LEGACY)).unwrap());
        legacy
            .write_all(b"{\"pending\":[\"overlap\",\"undecided\"],\"committed\":[\"overlap\"")
            .unwrap();
        for index in 0..20_000 {
            write!(legacy, ",\"key-{index:06}\"").unwrap();
        }
        legacy.write_all(b"]}").unwrap();
        legacy.flush().unwrap();
        drop(legacy);
        let mut ledger = Ledger::open(&root).unwrap();
        assert_eq!(
            ledger.identity("overlap").unwrap(),
            Some(Identity::Committed)
        );
        assert_eq!(
            ledger.identity("undecided").unwrap(),
            Some(Identity::Pending)
        );
        assert_eq!(
            ledger.identity("key-019999").unwrap(),
            Some(Identity::Committed)
        );
        let count: i64 = ledger
            .0
            .query_row("SELECT count(*) FROM identities", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 20_002);
        let cache: i64 = ledger
            .0
            .query_row("PRAGMA cache_size", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cache, -1024);
        let mmap: i64 = ledger
            .0
            .query_row("PRAGMA mmap_size", [], |r| r.get(0))
            .unwrap();
        assert_eq!(mmap, 0);
        ledger.check().unwrap();
        assert_eq!(fs::read(root.join(LEGACY)).unwrap(), MARKER);
        assert!(health(&root).unwrap_err().to_string().contains("pending"));
        drop(ledger);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn unknown_legacy_fields_rollback_the_entire_import() {
        let root = root("unknown");
        let source = b"{\"committed\":[\"must-not-partially-import\"],\"futureVersion\":3}";
        fs::write(root.join(LEGACY), source).unwrap();
        assert!(Ledger::open(&root).is_err());
        assert_eq!(fs::read(root.join(LEGACY)).unwrap(), source);
        assert!(health(&root).is_err());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn interrupted_initial_migration_can_resume_but_marker_cannot_recreate_missing_evidence() {
        let root = root("empty-database");
        // Crash before the first migration transaction committed leaves an
        // empty SQLite file and the original v1 evidence. This is recoverable.
        drop(create_private(&root.join(DATABASE)).unwrap());
        fs::write(
            root.join(LEGACY),
            b"{\"committed\":[\"before-migration\"],\"pending\":[]}",
        )
        .unwrap();
        let ledger = Ledger::open(&root).unwrap();
        assert_eq!(
            ledger.identity("before-migration").unwrap(),
            Some(Identity::Committed)
        );
        drop(ledger);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn missing_database_or_marker_never_initializes_fresh_evidence() {
        let root = root("missing");
        let ledger = Ledger::open(&root).unwrap();
        ledger.commit("permanent").unwrap();
        drop(ledger);
        fs::remove_file(root.join(DATABASE)).unwrap();
        assert!(Ledger::open(&root).is_err());
        assert_eq!(fs::read(root.join(LEGACY)).unwrap(), MARKER);
        assert!(health(&root).is_err());
        fs::remove_dir_all(root).unwrap();

        let root = self::root("missing-marker");
        let ledger = Ledger::open(&root).unwrap();
        ledger.commit("permanent").unwrap();
        drop(ledger);
        fs::remove_file(root.join(LEGACY)).unwrap();
        assert!(Ledger::open(&root).is_err());
        assert!(health(&root).is_err());
        let db = read_only(&root).unwrap();
        let key: String = db
            .query_row("SELECT identity FROM identities", [], |r| r.get(0))
            .unwrap();
        assert_eq!(key, "permanent");
        drop(db);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn downgrade_export_is_complete_and_reupgrade_merges_r256_additions() {
        let root = root("roundtrip");
        let ledger = Ledger::open(&root).unwrap();
        for key in ["old\0method\0action", "quote\"slash\\unicode雪"] {
            ledger.commit(key).unwrap();
        }
        drop(ledger);
        let output = root.join(LEGACY);
        assert_eq!(export_v1(&root, &output).unwrap(), 2);
        let mut state: super::super::IntegrationEventDedupeState =
            serde_json::from_slice(&fs::read(&output).unwrap()).unwrap();
        assert_eq!(state.committed.len(), 2);
        assert!(state.pending.is_empty());
        // An older daemon legitimately records additional identities after downgrade.
        state.committed.insert("r256-added".into());
        crate::config::atomic::write_private_pretty_json_atomic(
            &output,
            &state,
            "test v1 addition",
        )
        .unwrap();
        let ledger = Ledger::open(&root).unwrap();
        assert_eq!(
            ledger.identity("r256-added").unwrap(),
            Some(Identity::Committed)
        );
        assert_eq!(
            ledger.identity("old\0method\0action").unwrap(),
            Some(Identity::Committed)
        );
        drop(ledger);
        health(&root).unwrap();
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn pending_and_corruption_refuse_downgrade_without_touching_marker() {
        let root = root("pending-export");
        let ledger = Ledger::open(&root).unwrap();
        ledger.pending("uncertain").unwrap();
        drop(ledger);
        assert!(export_v1(&root, &root.join(LEGACY))
            .unwrap_err()
            .to_string()
            .contains("pending"));
        assert_eq!(fs::read(root.join(LEGACY)).unwrap(), MARKER);
        let bytes = b"not a sqlite database";
        fs::write(root.join(DATABASE), bytes).unwrap();
        assert!(export_v1(&root, &root.join(LEGACY)).is_err());
        assert!(Ledger::open(&root).is_err());
        assert!(health(&root).is_err());
        assert_eq!(fs::read(root.join(DATABASE)).unwrap(), bytes);
        assert_eq!(fs::read(root.join(LEGACY)).unwrap(), MARKER);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn warning_latch_survives_restart_and_healthy_lookups() {
        let root = root("warning");
        assert!(health(&root).is_ok());
        let ledger = Ledger::open(&root).unwrap();
        ledger.commit("good").unwrap();
        drop(ledger);
        record_warning(&root);
        let ledger = Ledger::open(&root).unwrap();
        assert_eq!(ledger.identity("good").unwrap(), Some(Identity::Committed));
        drop(ledger);
        assert!(health(&root)
            .unwrap_err()
            .to_string()
            .contains("previously failed"));
        // Only an explicit offline full verification/acknowledgement clears it.
        export_v1(&root, &root.join("integration-event-dedupe-v1.export.json")).unwrap();
        fs::remove_file(root.join(WARNING)).unwrap();
        health(&root).unwrap();
        fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
#[path = "integration_bootstrap_tests.rs"]
mod bootstrap_tests;

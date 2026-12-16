//! Artifact reader and notice-outbox repository, including notice dispatch.

use std::collections::BTreeSet;

use chrono::{DateTime, TimeDelta, Utc};
use rusqlite::{params, Connection};
use serde::Serialize;
use serde_json::{json, Value};

use super::{ArtifactSummary, Which, store::ArtifactStore};
use crate::management::v2::agent_bus_state::{AgentBusMessageRepository, ArtifactNoticeQueue};

const KEEP: TimeDelta = TimeDelta::days(14);
const LINK_PREFIX: &str = "cutex:artifact/";

pub(super) fn ensure_schema(db: &Connection) -> rusqlite::Result<()> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS artifact_reads (
             seq INTEGER PRIMARY KEY AUTOINCREMENT,
             artifact_id TEXT NOT NULL, reader TEXT NOT NULL,
             version INTEGER NOT NULL, read_at INTEGER NOT NULL
         );
         CREATE INDEX IF NOT EXISTS artifact_reads_by_artifact ON artifact_reads (artifact_id, seq DESC);
         CREATE INDEX IF NOT EXISTS artifact_reads_at ON artifact_reads (read_at);
         CREATE TABLE IF NOT EXISTS artifact_notice_outbox (
             artifact_id TEXT NOT NULL, version INTEGER NOT NULL, requested_at INTEGER NOT NULL,
             note TEXT, notified_at INTEGER, note_parts_json TEXT, dispatch_result TEXT,
             PRIMARY KEY (artifact_id, version)
         );
         CREATE TABLE IF NOT EXISTS artifact_notice_retries (
             artifact_id TEXT NOT NULL, version INTEGER NOT NULL,
             attempts INTEGER NOT NULL, retry_at INTEGER NOT NULL,
             PRIMARY KEY (artifact_id, version)
         );
         CREATE TRIGGER IF NOT EXISTS artifact_cleanup_notice_retries AFTER DELETE ON artifacts
         BEGIN
             DELETE FROM artifact_notice_retries WHERE artifact_id = OLD.artifact_id;
         END;
         CREATE TRIGGER IF NOT EXISTS artifact_cleanup_version_notices AFTER DELETE ON artifacts
         BEGIN
             DELETE FROM artifact_reads WHERE artifact_id = OLD.artifact_id;
             DELETE FROM artifact_notice_outbox WHERE artifact_id = OLD.artifact_id;
         END;
         CREATE TRIGGER IF NOT EXISTS artifact_reads_limit AFTER INSERT ON artifact_reads
         BEGIN
             DELETE FROM artifact_reads WHERE seq <= NEW.seq - 50000;
         END;",
    )?;
    let indexed: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name = 'artifact_reads_reader_version')",
        [], |row| row.get(0),
    )?;
    if !indexed {
        db.execute_batch("BEGIN IMMEDIATE;
            DELETE FROM artifact_reads
            WHERE seq NOT IN (SELECT MAX(seq) FROM artifact_reads GROUP BY artifact_id, version, reader);
            CREATE UNIQUE INDEX IF NOT EXISTS artifact_reads_reader_version
            ON artifact_reads(artifact_id, version, reader);
            COMMIT;")?;
    }
    let has_column = |db: &Connection, column: &str| db.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('artifact_notice_outbox') WHERE name=?1 LIMIT 1)",
        [column], |row| row.get::<_, bool>(0),
    );
    if !has_column(db, "note_parts_json")? || !has_column(db, "dispatch_result")? {
        let tx = rusqlite::Transaction::new_unchecked(db, rusqlite::TransactionBehavior::Immediate)?;
        if !has_column(&tx, "note_parts_json")? {
            tx.execute_batch("ALTER TABLE artifact_notice_outbox ADD COLUMN note_parts_json TEXT")?;
        }
        if !has_column(&tx, "dispatch_result")? {
            tx.execute_batch("ALTER TABLE artifact_notice_outbox ADD COLUMN dispatch_result TEXT")?;
        }
        tx.commit()?;
    }
    Ok(())
}

pub(crate) fn record_read(store: &ArtifactStore, id: &str, version: u64, reader: &str, now: DateTime<Utc>) {
    let result = (|| -> anyhow::Result<()> {
        // The successful version lookup already opened and initialized the store.
        let db = Connection::open_with_flags(store.dir().join("artifacts-v1.sqlite3"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        db.busy_timeout(std::time::Duration::from_millis(50))?;
        db.pragma_update(None, "synchronous", "NORMAL")?;
        // The artifact may have been deleted after access was checked.
        db.execute(
            "INSERT INTO artifact_reads (artifact_id, reader, version, read_at)
             SELECT artifact_id, ?3, version, ?4 FROM artifact_versions WHERE artifact_id = ?1 AND version = ?2
             ON CONFLICT(artifact_id, version, reader) DO UPDATE SET read_at = excluded.read_at
             WHERE excluded.read_at > artifact_reads.read_at",
            params![id, i64::try_from(version)?, reader, now.timestamp_millis()],
        )?;
        Ok(())
    })();
    if let Err(error) = result {
        if !error.downcast_ref::<rusqlite::Error>().is_some_and(|error|
            matches!(error.sqlite_error_code(), Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)))
        {
            eprintln!("artifacts: reader record unavailable: {error:#}");
        }
    }
}

pub(crate) fn forget_reader(session: &str) -> anyhow::Result<()> {
    let store = ArtifactStore::open_default()?;
    if store.dir().join("artifacts-v1.sqlite3").is_file() {
        store.connection()?.execute("DELETE FROM artifact_reads WHERE reader = ?1", [session])?;
    }
    Ok(())
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ReadEntry {
    pub sequence: i64,
    pub reader_session_id: String,
    pub version: u64,
    pub read_at: DateTime<Utc>,
}

#[cfg(test)]
pub(crate) fn readers(store: &ArtifactStore, id: &str, before: Option<i64>, limit: usize, now: DateTime<Utc>) -> anyhow::Result<Vec<ReadEntry>> {
    readers_scoped(store, id, before, limit, now, false)
}

fn readers_scoped(store: &ArtifactStore, id: &str, before: Option<i64>, limit: usize, now: DateTime<Utc>, local: bool) -> anyhow::Result<Vec<ReadEntry>> {
    let db = store.connection()?;
    let mut stmt = db.prepare(
        "SELECT seq, reader, version, read_at FROM artifact_reads WHERE artifact_id = ?1
            AND seq < ?2 AND read_at >= ?3
            AND (NOT ?5 OR reader NOT LIKE 'remote:%') ORDER BY seq DESC LIMIT ?4",
    )?;
    let rows = stmt.query_map(params![id, before.unwrap_or(i64::MAX), (now - KEEP).timestamp_millis(), limit as i64, local], |row| {
        Ok(ReadEntry {
            sequence: row.get(0)?,
            reader_session_id: row.get(1)?,
            version: row.get::<_, i64>(2)? as u64,
            read_at: DateTime::from_timestamp_millis(row.get(3)?).unwrap_or_default(),
        })
    })?;
    Ok(rows.collect::<Result<_, _>>()?)
}

pub(crate) fn reader_page(store: &ArtifactStore, artifact: &ArtifactSummary, cursor: Option<i64>, limit: usize, now: DateTime<Utc>, local: bool) -> anyhow::Result<Value> {
    let mut entries = readers_scoped(store, &artifact.artifact_id, cursor, limit + 1, now, local)?;
    let more = entries.len() > limit;
    entries.truncate(limit);
    let next = if more { entries.last().map(|entry| entry.sequence) } else { None };
    Ok(json!({"artifactId":artifact.artifact_id,"latestVersion":artifact.latest_version,
        "readers":entries,"nextCursor":next}))
}

pub(crate) fn read_notice(id: &str, version: u64, latest: u64) -> Option<String> {
    (version < latest).then(|| format!("Note: this is v{version}; latest is v{latest} ({id}@latest)."))
}

/// Only complete Cutex references, bounded by the first character outside
/// the ref alphabet. This never resolves a prefix or a partial numeric version.
fn links(text: &str) -> impl Iterator<Item = (String, Which)> + '_ {
    text.match_indices(LINK_PREFIX).filter_map(|(start, prefix)| {
        let rest = &text[start + prefix.len()..];
        let end = rest.find(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '@' | '-' | '_' | '/')))
            .unwrap_or(rest.len());
        super::parse_ref(&rest[..end])
    })
}

pub(crate) fn add_send_notices(
    host: &dyn super::host::ArtifactHost,
    session: &str,
    project: Option<&str>,
    refs: &BTreeSet<(String, u64)>,
    result: &mut Value,
) {
    if refs.is_empty() || result["ok"] != true {
        return;
    }
    let Ok(store) = host.store() else { return };
    let extra_projects = crate::personal_assistants::resource_access::projects(session);
    let mut notices = Vec::new();
    for (id, version) in refs {
        let Ok(Some(artifact)) = store.get(id) else { continue };
        let visible = match artifact.scope.kind.as_str() {
            "session" => artifact.scope.id == session,
            "project" => project == Some(artifact.scope.id.as_str()) || extra_projects.contains(&artifact.scope.id),
            _ => false,
        };
        if visible && *version < artifact.latest_version {
            notices.push(format!("You referenced {id}@{version}; latest is v{}.", artifact.latest_version));
        }
    }
    if !notices.is_empty() {
        result["artifactVersionNotices"] = json!(notices);
    }
}

pub(crate) fn pinned_links(value: &Value) -> BTreeSet<(String, u64)> {
    fn collect(value: &Value, result: &mut BTreeSet<(String, u64)>) {
        match value {
            Value::String(text) => for (id, which) in links(text) {
                if let Which::Version(version) = which {
                    if result.len() >= 16 { break }
                    result.insert((id, version));
                }
            },
            Value::Array(values) => values.iter().for_each(|value| collect(value, result)),
            Value::Object(values) => values.values().for_each(|value| collect(value, result)),
            _ => {}
        }
    }
    let mut result = BTreeSet::new();
    collect(value, &mut result);
    result
}

fn queued_state(db: &Connection, id: &str, version: u64) -> anyhow::Result<(bool, Option<DateTime<Utc>>)> {
    use rusqlite::OptionalExtension;
    let marker: Option<Option<i64>> = db.query_row(
        "SELECT notified_at FROM artifact_notice_outbox WHERE artifact_id = ?1 AND version = ?2",
        params![id, i64::try_from(version)?], |row| row.get(0),
    ).optional()?;
    Ok((marker == Some(None), marker.flatten().and_then(DateTime::from_timestamp_millis)))
}

pub(crate) fn request_notification(store: &ArtifactStore, id: &str, version: u64, note: Option<&str>, now: DateTime<Utc>) -> anyhow::Result<Value> {
    request_notification_with(store, id, version, note, now, || {
        let Some((artifact, published)) = store.version(id, Which::Version(version))? else { return Ok(None); };
        if artifact.archived_at.is_some() || artifact.latest_version == version { return Ok(None); }
        let directory = crate::asks::directory::Directory::load().map_err(|e| anyhow::anyhow!(e.detail))?;
        let asks = crate::asks::store::AskStore::open_default()?;
        let state = asks.peek()?.unwrap_or_default();
        let recipients = notice_recipients(&store.connection()?, &artifact, &published, now.timestamp_millis(),
            &directory, &asks, &state)?;
        let repo = crate::management::v2::agent_bus_state::agent_bus_message_repository()?;
        notice_refusal(repo, id, version, recipients.keys().map(String::as_str))
    })
}

fn request_notification_with(
    store: &ArtifactStore, id: &str, version: u64, note: Option<&str>, now: DateTime<Utc>,
    refused: impl FnOnce() -> anyhow::Result<Option<&'static str>>,
) -> anyhow::Result<Value> {
    let note = note.map(str::trim).filter(|note| !note.is_empty());
    let rejection = if note.is_some_and(|note| note.chars().count() > super::MAX_NOTE_CHARS) {
        Some("noteLimit")
    } else {
        refused()?
    };
    let mut db = store.connection()?;
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let (pending, notified_at) = queued_state(&tx, id, version)?;
    if let Some(reason) = rejection {
        return Ok(json!({"ok":true,"ref":super::version_ref(id, version),"enqueued":false,
            "pending":pending,"notifiedAt":notified_at,"reason":reason,"noteAccepted":false}));
    }
    let queued = queue(&tx, id, version, note, now)?;
    let mut value = json!({"ok":true,"ref":super::version_ref(id, version),"enqueued":queued,"pending":queued || pending,"notifiedAt":notified_at});
    let mut note_accepted = queued;
    if !queued {
        let reason = if !pending {
            "alreadyProcessed"
        } else if let Some(note) = note {
            use rusqlite::OptionalExtension;
            let editable = tx.query_row(
                "SELECT coalesce(o.note, v.note, ''), o.note_parts_json
                 FROM artifact_notice_outbox o JOIN artifact_versions v USING(artifact_id, version)
                 WHERE o.artifact_id=?1 AND o.version=?2 AND NOT EXISTS (
                     SELECT 1 FROM artifact_notice_retries r WHERE r.artifact_id=?1 AND r.version=?2)
                 LIMIT 1",
                params![id, i64::try_from(version)?], |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
            ).optional()?;
            match editable {
                Some((previous, encoded)) => {
                    let mut parts: Vec<String> = match encoded {
                        Some(encoded) => serde_json::from_str(&encoded)?,
                        None if !previous.is_empty() => vec![previous],
                        None => Vec::new(),
                    };
                    if parts.iter().any(|part| part == note) {
                        note_accepted = true;
                        "alreadyQueued"
                    } else if parts.iter().map(|part| part.chars().count() + 2).sum::<usize>()
                        + note.chars().count() > super::MAX_NOTE_CHARS {
                        // Keep the prior request intact if this addition exceeds the storage limit.
                        "noteLimit"
                    } else {
                        parts.push(note.to_owned());
                        tx.execute("UPDATE artifact_notice_outbox SET note=?3, note_parts_json=?4 WHERE artifact_id=?1 AND version=?2",
                            params![id, i64::try_from(version)?, parts.join("\n\n"), serde_json::to_string(&parts)?])?;
                        note_accepted = true;
                        "noteMerged"
                    }
                }
                None => "dispatchStarted",
            }
        } else {
            "alreadyQueued"
        };
        value["reason"] = json!(reason);
    }
    if note.is_some() {
        value["noteAccepted"] = json!(note_accepted);
    }
    tx.commit()?;
    Ok(value)
}

pub(crate) fn notification_status(store: &ArtifactStore, id: &str, version: u64) -> anyhow::Result<Value> {
    use rusqlite::OptionalExtension;
    let db = store.connection()?;
    let row = db.query_row(
        "SELECT o.notified_at, o.dispatch_result, coalesce(o.note, v.note)
         FROM artifact_notice_outbox o JOIN artifact_versions v USING(artifact_id, version)
         WHERE o.artifact_id=?1 AND o.version=?2 LIMIT 1",
        params![id, i64::try_from(version)?],
        |row| Ok((row.get::<_, Option<i64>>(0)?, row.get::<_, Option<String>>(1)?, row.get::<_, Option<String>>(2)?)),
    ).optional()?;
    let (status, finished, note) = match row {
        None => ("notRequested".to_string(), None, None),
        Some((at, result, note)) => (result.unwrap_or_else(|| if at.is_some() { "processed" } else { "pending" }.into()), at, note),
    };
    Ok(json!({"ok":true,"ref":super::version_ref(id, version),"enqueued":false,"pending":status=="pending",
        "notifiedAt":finished.filter(|_| !matches!(status.as_str(), "superseded" | "noRecipients"))
            .and_then(DateTime::from_timestamp_millis),
        "status":status,"note":note}))
}

pub(super) fn queue(db: &Connection, id: &str, version: u64, note: Option<&str>, at: DateTime<Utc>) -> rusqlite::Result<bool> {
    Ok(db.execute(
        "INSERT OR IGNORE INTO artifact_notice_outbox (artifact_id, version, requested_at, note)
         SELECT artifact_id, version, ?3, ?4 FROM artifact_versions WHERE artifact_id = ?1 AND version = ?2",
        params![id, version as i64, at.timestamp_millis(), note],
    )? != 0)
}

pub(crate) fn normally_visible(artifact: &ArtifactSummary, agent: &crate::asks::directory::AgentInfo) -> bool {
    match artifact.scope.kind.as_str() {
        "session" => artifact.scope.id == agent.cutex_session_id,
        "project" => agent.project.as_deref() == Some(&artifact.scope.id)
            || crate::personal_assistants::resource_access::projects(&agent.cutex_session_id).contains(&artifact.scope.id),
        _ => false,
    }
}

pub(super) fn reader_count(store: &ArtifactStore, artifact: &ArtifactSummary, publisher: &str, version: u64, now: DateTime<Utc>) -> anyhow::Result<usize> {
    let recipients = recent_recipients(&store.connection()?, &artifact.artifact_id, version, now.timestamp_millis())?;
    if recipients.is_empty() { return Ok(0); }
    let directory = crate::asks::directory::Directory::load().map_err(|e| anyhow::anyhow!(e.detail))?;
    Ok(recipients.keys().filter(|reader| {
        reader.as_str() != publisher && directory.get(reader.as_str()).is_some_and(|agent|
            !agent.archived && agent.agent_enabled && normally_visible(artifact, agent))
    }).count())
}

fn notice_recipients(
    db: &Connection, artifact: &ArtifactSummary, published: &super::ArtifactVersion, at: i64,
    directory: &crate::asks::directory::Directory, asks: &crate::asks::store::AskStore, state: &crate::asks::store::AskState,
) -> anyhow::Result<std::collections::BTreeMap<String, u64>> {
    let id = &artifact.artifact_id;
    let version = published.version;
    let mut recipients = recent_recipients(db, id, version, at)?;
    for ask in state.asks.values().filter(|ask| ask.is_open() && ask.remote.is_none()) {
        if DateTime::parse_from_rfc3339(&ask.created_at).ok().is_none_or(|created| created.timestamp_millis() > at) {
            continue;
        }
        if ask_mentions(asks, &ask.body, id, version) {
            recipients.entry(ask.target_cutex_session_id.clone()).or_insert(version - 1);
        }
    }
    recipients.retain(|recipient, _| published.producer.session_id.as_deref() != Some(recipient.as_str())
        && directory.get(recipient).is_some_and(|agent| !agent.archived && agent.agent_enabled && normally_visible(artifact, agent)));
    Ok(recipients)
}

fn notice_refusal<'a>(
    repo: &AgentBusMessageRepository, id: &str, version: u64, recipients: impl Iterator<Item = &'a str>,
) -> anyhow::Result<Option<&'static str>> {
    let mut any = false;
    let mut all_delivered = true;
    for recipient in recipients {
        let Some(delivered) = repo.artifact_notice_supersession(recipient, id, version)? else { return Ok(None); };
        any = true;
        all_delivered &= delivered;
    }
    Ok(any.then_some(if all_delivered { "newerVersionDelivered" } else { "superseded" }))
}

fn dispatch_notice(
    repo: &AgentBusMessageRepository, artifact: &ArtifactSummary, published: &super::ArtifactVersion,
    recipients: std::collections::BTreeMap<String, u64>, note: Option<String>,
) -> anyhow::Result<Option<&'static str>> {
    let total = recipients.len();
    if total == 0 {
        return Ok(Some("noRecipients"));
    }
    let mut superseded = 0;
    let mut retry = false;
    for (recipient, from_version) in recipients {
        let range = UpdateRange {
            artifact_id: artifact.artifact_id.clone(), name: artifact.name.clone(), from_version,
            updates: vec![Update {
                version: published.version, at: published.created_at.clone(),
                note: note.clone().or_else(|| published.note.as_deref().map(notice_note_preview)),
            }],
        };
        match enqueue(repo, range, &recipient, Utc::now()) {
            Ok(ArtifactNoticeQueue::Superseded { .. }) => superseded += 1,
            Ok(_) => {}
            Err(error) => {
                retry = true;
                eprintln!("artifacts: reader notice could not be queued: {error:#}");
            }
        }
    }
    anyhow::ensure!(!retry, "one or more recipients could not be queued");
    Ok((superseded > 0).then_some(if superseded == total { "superseded" } else { "partiallySuperseded" }))
}

/// Compute recipients and durably queue notices. The Agent Bus redrives the
/// committed rows only after this batch has had a chance to merge them.
pub fn drain(now: DateTime<Utc>) -> anyhow::Result<bool> {
    let store = ArtifactStore::open_default()?;
    if !store.dir().join("artifacts-v1.sqlite3").is_file() { return Ok(false); }
    let db = store.connection()?;
    let cutoff = (now - KEEP).timestamp_millis();
    db.execute("DELETE FROM artifact_reads WHERE read_at < ?1", [cutoff])?;
    let pending = due_requests(&db, now)?;
    if pending.is_empty() { return Ok(false); }
    let directory = crate::asks::directory::Directory::load().map_err(|e| anyhow::anyhow!(e.detail))?;
    let asks = crate::asks::store::AskStore::open_default()?;
    let state = asks.peek()?.unwrap_or_default();
    let repo = crate::management::v2::agent_bus_state::agent_bus_message_repository()?;
    for (id, n, at) in pending {
        let handled = (|| -> anyhow::Result<bool> {
        let Some(note) = claim_request(&db, &id, n, now)? else { return Ok(false); };
        let version = u64::try_from(n)?;
        let outcome = if let Some((artifact, published)) = store.version(&id, Which::Version(version))? {
            if artifact.archived_at.is_none() {
                let recipients = notice_recipients(&db, &artifact, &published, at, &directory, &asks, &state)?;
                dispatch_notice(repo, &artifact, &published, recipients, note)?
            } else { Some("noRecipients") }
        } else { Some("noRecipients") };
        finish_request(&db, &id, n, now, outcome)?;
        Ok(true)
        })();
        let saved = match handled {
            Ok(false) => continue,
            Ok(true) => db.execute("DELETE FROM artifact_notice_retries WHERE artifact_id = ?1 AND version = ?2", params![id, n]),
            Err(error) => {
                eprintln!("artifacts: notice_retry {id}@{n}: {error:#}");
                db.execute("INSERT INTO artifact_notice_retries VALUES (?1, ?2, 1, ?3 + 30000)
                    ON CONFLICT(artifact_id, version) DO UPDATE SET attempts = min(attempts + 1, 8),
                    retry_at = ?3 + min(3600000, 30000 << min(attempts, 7))",
                    params![id, n, Utc::now().timestamp_millis()])
            }
        };
        if let Err(error) = saved {
            eprintln!("artifacts: notice_retry_write {id}@{n}: {error:#}");
        }
    }
    Ok(true)
}

fn finish_request(db: &Connection, id: &str, version: i64, now: DateTime<Utc>, outcome: Option<&str>) -> rusqlite::Result<()> {
    db.execute("UPDATE artifact_notice_outbox SET notified_at=?3, dispatch_result=?4 WHERE artifact_id=?1 AND version=?2",
        params![id, version, now.timestamp_millis(), outcome])?;
    Ok(())
}

type NoticeRequest = (String, i64, i64);

fn due_requests(db: &Connection, now: DateTime<Utc>) -> anyhow::Result<Vec<NoticeRequest>> {
    let mut stmt = db.prepare("SELECT o.artifact_id, o.version, o.requested_at
        FROM artifact_notice_outbox o LEFT JOIN artifact_notice_retries r USING(artifact_id, version)
        WHERE o.notified_at IS NULL AND (r.retry_at IS NULL OR r.retry_at <= ?1)
        ORDER BY o.requested_at, o.artifact_id, o.version LIMIT 32")?;
    let rows = stmt.query_map([now.timestamp_millis()], |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?)))?;
    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}

// Freeze the summary before the first dispatch. Retries reuse it so the
// stable per-recipient identity always carries the same version update.
fn claim_request(db: &Connection, id: &str, version: i64, now: DateTime<Utc>) -> anyhow::Result<Option<Option<String>>> {
    use rusqlite::OptionalExtension;
    let tx = db.unchecked_transaction()?;
    let claimed = tx.execute("INSERT INTO artifact_notice_retries
        SELECT artifact_id, version, 0, ?3 + 30000 FROM artifact_notice_outbox WHERE artifact_id=?1
            AND version=?2 AND notified_at IS NULL LIMIT 1
        ON CONFLICT(artifact_id,version) DO UPDATE SET retry_at=excluded.retry_at
        WHERE retry_at <= ?3", params![id, version, now.timestamp_millis()])?;
    let note = if claimed > 0 {
        tx.query_row("SELECT note, note_parts_json FROM artifact_notice_outbox WHERE artifact_id=?1 AND version=?2",
            params![id, version], |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, Option<String>>(1)?))).optional()?
    } else {
        None
    };
    tx.commit()?;
    note.map(|(legacy, parts)| -> anyhow::Result<Option<String>> {
        Ok(match parts {
            Some(parts) => Some(serde_json::from_str::<Vec<String>>(&parts)?
                .iter().map(|part| notice_note_preview(part)).collect::<Vec<_>>().join("\n\n")),
            None => legacy.as_deref().map(notice_note_preview),
        })
    }).transpose()
}

fn notice_note_preview(note: &str) -> String {
    const MAX_CHARS: usize = 240;
    let mut preview = note.chars().take(MAX_CHARS).collect::<String>();
    if preview.len() < note.len() {
        preview.pop();
        preview.push('…');
    }
    preview
}

fn recent_recipients(db: &Connection, id: &str, version: u64, at: i64) -> anyhow::Result<std::collections::BTreeMap<String, u64>> {
    let mut stmt = db.prepare(
        // Keep every eligible reader. The table's retention trigger caps the input at 50,000.
        "SELECT reader, MAX(version) FROM artifact_reads WHERE artifact_id = ?1
            AND version < ?2 AND read_at >= ?3 AND reader NOT LIKE 'remote:%'
         GROUP BY reader LIMIT 50000",
    )?;
    let rows = stmt.query_map(params![id, i64::try_from(version)?, at - KEEP.num_milliseconds()], |row| Ok((row.get(0)?, row.get::<_, i64>(1)?)))?;
    rows.map(|row| {
        let (reader, version) = row?;
        Ok((reader, u64::try_from(version)?))
    }).collect()
}

fn ask_mentions(store: &crate::asks::store::AskStore, body: &crate::asks::model::AskBody, id: &str, version: u64) -> bool {
    let matches = |text: &str| links(text).any(|(found, which)| found == id
        && match which { Which::Latest => true, Which::Version(n) => n < version });
    if matches(&body.text) || body.attachments.iter().any(|reference| matches(reference)) {
        return true;
    }
    for attachment in body.text_artifact.iter().chain(body.attachments.iter()).filter(|id| id.starts_with("art-")) {
        match store.read_artifact(attachment, None) {
            Ok(Some((_, bytes))) => if std::str::from_utf8(&bytes).is_ok_and(matches) { return true; },
            Ok(None) => eprintln!("artifacts: notice_attachment_missing {attachment}"),
            Err(error) => eprintln!("artifacts: notice_attachment_unreadable {attachment}: {error:#}"),
        }
    }
    false
}

pub const CONTROL: &str = "cutex.artifact-version-notice.v1";
pub const SOURCE: &str = "Cutex Artifacts";
pub const EVENT: &str = "artifact.versionUpdated";

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct UpdateRange {
    pub artifact_id: String,
    name: String,
    from_version: u64,
    updates: Vec<Update>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct Update {
    version: u64,
    at: String,
    note: Option<String>,
}

impl UpdateRange {
    pub(crate) fn last_version(&self) -> u64 {
        self.updates.last().expect("validated nonempty range").version
    }

    pub(crate) fn extend(&mut self, next: Self) {
        self.from_version = self.from_version.min(next.from_version);
        self.updates.extend(next.updates);
        self.updates.sort_by_key(|update| update.version);
    }

    pub(crate) fn render(&self) -> String {
        let first = self.updates.first().expect("validated nonempty range");
        let last = self.updates.last().expect("validated nonempty range");
        let link = super::link(&super::version_ref(&self.artifact_id, last.version));
        let count = self.updates.len();
        let mut text = format!("{}: v{} → v{} ({} update{}), {}",
            self.name, self.from_version, last.version, count,
            if count == 1 { "" } else { "s" }, first.at);
        if count > 1 {
            text.push_str(&format!(" → {}", last.at));
        }
        text.push_str(&format!(". {link}"));
        for update in &self.updates {
            if let Some(note) = &update.note {
                text.push_str(&format!("\nv{}: {note}", update.version));
            }
        }
        text
    }
}

pub fn is_notice(message: &crate::agent_bus::model::AgentBusMessage) -> bool {
    message.control_type.as_deref() == Some(CONTROL)
}

pub(crate) fn notice_range(message: &crate::agent_bus::model::AgentBusMessage) -> Option<UpdateRange> {
    let range: UpdateRange = serde_json::from_value(message.control_payload.clone()?).ok()?;
    (!range.updates.is_empty()).then_some(range)
}

pub(crate) fn mentions_artifact(text: &str, id: &str) -> bool {
    text.match_indices(id).any(|(index, _)| {
        let boundary = text[..index].chars().next_back().is_none_or(|c| !c.is_ascii_alphanumeric() && c != '-');
        let rest = &text[index + id.len()..];
        let end = rest.find(|c: char| c != '@' && !c.is_ascii_alphanumeric()).unwrap_or(rest.len());
        boundary && rest.starts_with('@') && super::parse_ref(&text[index..index + id.len() + end]).is_some()
    })
}

pub fn model_text(message: &crate::agent_bus::model::AgentBusMessage, recipient: &str) -> anyhow::Result<String> {
    use crate::agent_bus::{delivery::AgentDeliveryMode, model::{AgentBusEnvelopeKind, AgentMessageKind}};
    anyhow::ensure!(is_notice(message) && message.from == SOURCE && message.from_cutex_session_id.is_none()
        && message.to_cutex_session_id.as_deref() == Some(recipient) && message.sender_kind == AgentMessageKind::Agent
        && message.kind == AgentBusEnvelopeKind::Message && message.delivery_mode == AgentDeliveryMode::Passive
        && !message.trigger_turn, "invalid artifact notice source or recipient");
    Ok(message.content.clone())
}

pub(crate) fn notice_id(artifact_id: &str, version: u64, recipient: &str) -> String {
    let reference = super::version_ref(artifact_id, version);
    let hash = crate::role_revision::sha256_bytes(format!("{reference}\0{recipient}").as_bytes());
    format!("artifact-version-{}", hash.as_str())
}

fn enqueue(repo: &AgentBusMessageRepository, range: UpdateRange, recipient: &str, at: DateTime<Utc>) -> anyhow::Result<ArtifactNoticeQueue> {
    use crate::agent_bus::delivery::AgentDeliveryMode;
    use crate::agent_bus::model::{AgentBusEnvelopeKind, AgentBusMessage, AgentMessageKind};
    use crate::management::v2::agent_bus_state::AgentBusQueuedMessage;

    let id = notice_id(&range.artifact_id, range.last_version(), recipient);
    let envelope = AgentBusMessage {
        id: id.clone(), kind: AgentBusEnvelopeKind::Message,
        from: SOURCE.into(), to: recipient.into(),
        from_cutex_session_id: None, to_cutex_session_id: Some(recipient.into()),
        content: range.render(), delivery_mode: AgentDeliveryMode::Passive, trigger_turn: false,
        created_at_epoch_secs: at.timestamp().max(0) as u64, sender_kind: AgentMessageKind::Agent,
        display_source: Some(SOURCE.into()), submit_mode: None,
        control_type: Some(CONTROL.into()), control_payload: Some(serde_json::to_value(&range)?),
        external_action_id: None, external_message_id: Some(id.clone()),
    };
    repo.record_artifact_notice(AgentBusQueuedMessage {
        owner_cutex_session_id: recipient.into(), message_id: id,
        from_cutex_session_id: None, to_cutex_session_id: recipient.into(),
        from_runtime_agent_id: None, to_runtime_agent_id: None,
        delivery_mode: "passive".into(), content: envelope.content.clone(), queued_at: at,
        canonical_envelope: envelope, semantic_sha256: "0".repeat(64),
    }, range)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::artifacts::store::tests::{agent, blob, temp_store};
    use crate::artifacts::Scope;

    #[test]
    fn link_notices_are_exact_and_deduplicated() {
        let id = super::super::new_artifact_id();
        let refs = pinned_links(&json!({"text":format!(
            "[v1](cutex:artifact/{id}@1), cutex:artifact/{id}@1; cutex:artifact/{id}@1x cutex:artifact/{id}@latest"
        )}));
        assert_eq!(refs, BTreeSet::from([(id, 1)]));
    }

    #[test]
    fn reader_retention_and_legacy_delete_cover_new_tables() {
        let (store, _root) = temp_store("reader-rollback");
        let now = Utc::now();
        let scope = Scope::project("project-a");
        let artifact = store.publish(blob(&scope, "plan", "old", agent("producer")), 4096, now).unwrap().artifact;
        let id = &artifact.artifact_id;
        record_read(&store, id, 1, "too-old", now - TimeDelta::days(15));
        record_read(&store, id, 1, "reader", now - TimeDelta::days(1));
        record_read(&store, id, 1, "reader", now);
        let db = store.connection().unwrap();
        db.execute_batch("BEGIN IMMEDIATE").unwrap();
        record_read(&store, id, 1, "busy", now);
        db.execute_batch("ROLLBACK").unwrap();
        record_read(&store, id, 1, "remote:peer-a:reader", now);
        assert_eq!(readers(&store, id, None, 10, now).unwrap().len(), 2);
        assert_eq!(readers_scoped(&store, id, None, 10, now, true).unwrap().len(), 1);
        assert_eq!(recent_recipients(&db, id, 2, now.timestamp_millis()).unwrap(), std::collections::BTreeMap::from([("reader".to_string(), 1)]));
        assert_eq!(readers(&store, id, None, 10, now).unwrap()[1].read_at.timestamp_millis(), now.timestamp_millis());
        let mut next = blob(&scope, "plan", "new", agent("producer"));
        next.notify_readers = true;
        store.publish(next, 4096, now).unwrap();
        assert_eq!(queued_state(&db, id, 2).unwrap(), (true, None));
        // The older writer's original column projection and delete statements
        // remain valid. The trigger cleans up even if the old writer deletes.
        db.execute("UPDATE artifacts SET name = ?2, revision = revision + 1 WHERE artifact_id = ?1", params![id,"legacy name"]).unwrap();
        assert_eq!(store.get(id).unwrap().unwrap().name, "legacy name");
        db.execute("DELETE FROM artifact_versions WHERE artifact_id = ?1", [id]).unwrap();
        db.execute("DELETE FROM artifacts WHERE artifact_id = ?1", [id]).unwrap();
        assert!(readers(&store, id, None, 10, now).unwrap().is_empty());
        assert_eq!(queued_state(&db, id, 2).unwrap(), (false, None));
    }

    #[test]
    fn artifact_notes_merge_three_publishes_before_the_next_turn() {
        let (store, root) = temp_store("passive-version-note");
        let repo = crate::management::v2::agent_bus_state::AgentBusMessageRepository::open(root.join("bus")).unwrap();
        let recipient = "cutex.reader";
        let now = Utc::now();
        let scope = Scope::project("project");
        let first = store.publish(blob(&scope, "plan.md", "v1", agent("cutex.writer")), u64::MAX, now).unwrap();
        let id = first.artifact.artifact_id;
        record_read(&store, &id, 1, recipient, now);
        let emit = |repo: &crate::management::v2::agent_bus_state::AgentBusMessageRepository,
                    version, note: &str| {
            let at = now + chrono::Duration::seconds(version as i64);
            enqueue(repo, UpdateRange {
                artifact_id: id.clone(), name: "plan.md".into(), from_version: 1,
                updates: vec![Update { version, at: at.to_rfc3339(), note: Some(note.into()) }],
            }, recipient, at).unwrap();
        };
        for version in 2..=4 {
            let mut req = blob(&scope, "plan.md", &format!("v{version}"), agent("cutex.writer"));
            req.note = Some(format!("change number {version}"));
            let saved = store.publish(req, u64::MAX, now + chrono::Duration::seconds(version as i64)).unwrap();
            assert_eq!(saved.version.version, version);
            emit(&repo, version, saved.version.note.as_deref().unwrap());
        }
        emit(&repo, 3, "replay");
        let pending = repo.pending_v2().unwrap();
        assert_eq!(pending.len(), 1);
        let note = &pending[0].canonical_envelope;
        assert!(!note.trigger_turn);
        assert_eq!(note.delivery_mode, crate::agent_bus::delivery::AgentDeliveryMode::Passive);
        assert!(model_text(note, recipient).unwrap().contains("v1 → v4 (3 updates)"));
        assert!(note.content.ends_with("v2: change number 2\nv3: change number 3\nv4: change number 4"));
        assert!(model_text(note, "cutex.other").is_err());

        repo.record_context_injected(recipient, &note.id, "turn-1").unwrap();
        let receipt = request_notification_with(&store, &id, 1, Some("important late note"), now,
            || notice_refusal(&repo, &id, 1, [recipient].into_iter())).unwrap();
        assert_eq!(receipt["reason"], "newerVersionDelivered");
        assert_eq!(receipt["noteAccepted"], false);
        assert_eq!(receipt["enqueued"], false);
        assert_eq!(queued_state(&store.connection().unwrap(), &id, 1).unwrap(), (false, None));
        emit(&repo, 5, "after delivery");
        let pending = repo.pending_v2().unwrap();
        assert_eq!(pending.len(), 1);
        assert!(pending[0].canonical_envelope.content.contains("v5 (1 update)"));

        let mut barrier = pending[0].canonical_envelope.clone();
        barrier.id = "intervening-note".into();
        barrier.control_type = None;
        barrier.control_payload = None;
        barrier.from_cutex_session_id = Some("cutex.sender".into());
        barrier.content = format!("See {id}@5.");
        let at = now + chrono::Duration::milliseconds(5_500);
        repo.record_queued_isolated(crate::management::v2::agent_bus_state::AgentBusQueuedMessage {
            owner_cutex_session_id: recipient.into(), message_id: barrier.id.clone(),
            from_cutex_session_id: barrier.from_cutex_session_id.clone(), to_cutex_session_id: recipient.into(),
            from_runtime_agent_id: None, to_runtime_agent_id: None, delivery_mode: "passive".into(),
            content: barrier.content.clone(), queued_at: at, canonical_envelope: barrier, semantic_sha256: "0".repeat(64),
        }).unwrap();
        emit(&repo, 6, "after same artifact link");
        let pending = repo.pending_v2().unwrap();
        assert_eq!(pending.len(), 3);
        assert!(pending.iter().any(|row| row.canonical_envelope.content.contains("v6 (1 update)")));
        assert_eq!(repo.cleanup_artifact_notices_for_rollback().unwrap(), 2);
        assert_eq!(repo.pending_v2().unwrap().len(), 1, "ordinary agent message survives");
        assert_eq!(repo.cleanup_artifact_notices_for_rollback().unwrap(), 0);
    }

    #[test]
    fn notification_request_preserves_note_boundaries_and_reports_refusals() {
        let (store, _root) = temp_store("notice-note-receipts");
        let now = Utc::now();
        let scope = Scope::project("project");
        let artifact = store.publish(blob(&scope, "plan", "v1", agent("writer")), 4096, now).unwrap().artifact;
        let id = &artifact.artifact_id;
        let request = |note: &str| request_notification_with(&store, id, 1, Some(note), now, || Ok(None)).unwrap();
        let receipt = request(&"字".repeat(2001));
        assert_eq!(receipt["reason"], "noteLimit");
        assert_eq!(receipt["enqueued"], false);
        assert_eq!(receipt["pending"], false);

        let paragraph_note = format!("First\n\n{}\n\nEnd", "字".repeat(240));
        assert_eq!(request(&format!("{}{}   ", " ".repeat(2001), paragraph_note))["enqueued"], true);
        assert_eq!(request("Second\n\nparagraph")["reason"], "noteMerged");
        assert_eq!(request(&paragraph_note)["reason"], "alreadyQueued");
        assert_eq!(request("Second\n\nparagraph")["reason"], "alreadyQueued");
        assert_eq!(request(&"y".repeat(1999))["reason"], "noteLimit");
        let db = store.connection().unwrap();
        let note = claim_request(&db, id, 1, now).unwrap().unwrap().unwrap();
        assert_eq!(note, format!("{}\n\nSecond\n\nparagraph", notice_note_preview(&paragraph_note)));
        assert_eq!(notice_note_preview(&paragraph_note).chars().count(), 240);
        assert!(notice_note_preview(&paragraph_note).ends_with('…'));

        let receipt = request("Too late");
        assert_eq!(receipt["reason"], "dispatchStarted");
        assert_eq!(receipt["noteAccepted"], false);
    }

    #[test]
    fn supersession_uses_the_readers_and_retains_a_raced_request_note() {
        use std::collections::BTreeMap;

        let (store, root) = temp_store("late-artifact-notice");
        let repo = AgentBusMessageRepository::open(root.join("bus")).unwrap();
        let now = Utc::now();
        let scope = Scope::project("project");
        let mut id = String::new();
        for version in 1..=4 {
            id = store.publish(blob(&scope, "plan", &format!("v{version}"), agent("cutex.writer")), 4096, now)
                .unwrap().artifact.artifact_id;
        }
        let one = "cutex.one";
        let two = "cutex.two";
        let request = |version, note, readers: &[&str]| request_notification_with(&store, &id, version, Some(note), now,
            || notice_refusal(&repo, &id, version, readers.iter().copied())).unwrap();
        let dispatch = |version, readers: &[&str]| {
            let (artifact, published) = store.version(&id, Which::Version(version)).unwrap().unwrap();
            let db = store.connection().unwrap();
            let claimed = claim_request(&db, &id, version as i64, now).unwrap().unwrap();
            let recipients = BTreeMap::from_iter(readers.iter().map(|reader| (reader.to_string(), 1)));
            let result = dispatch_notice(&repo, &artifact, &published, recipients, claimed).unwrap();
            finish_request(&db, &id, version as i64, now, result).unwrap();
        };
        let note = format!("{}\n\nimportant final line", "字".repeat(300));
        assert_eq!(request(3, note.as_str(), &[one])["enqueued"], true);
        assert_eq!(request(4, "new version", &[one])["enqueued"], true);
        dispatch(4, &[one]);
        assert_eq!(notice_refusal(&repo, &id, 3, [one].into_iter()).unwrap(), None, "pending v4 can merge");
        let new_id = notice_id(&id, 4, one);
        repo.record_local_inbox(one, &new_id, &json!({
            "messageId":new_id,"durable":true,"receiptScope":"local-inbox",
        })).unwrap();
        assert_eq!(notice_refusal(&repo, &id, 3, [one].into_iter()).unwrap(), Some("superseded"));
        assert_eq!(notice_refusal(&repo, &id, 3, [two].into_iter()).unwrap(), None);
        assert_eq!(notice_refusal(&repo, &id, 3, [one, two].into_iter()).unwrap(), None);
        assert_eq!(notice_refusal(&repo, &id, 3, std::iter::empty()).unwrap(), None);
        dispatch(3, &[one]);
        assert_eq!(repo.artifact_notice_supersession(one, &id, 3).unwrap(), Some(false), "bus replay preserves the result");
        let result = notification_status(&store, &id, 3).unwrap();
        assert_eq!(result["status"], "superseded");
        assert_eq!(result["note"], note);
        assert!(result["notifiedAt"].is_null());

        repo.record_context_injected(one, &new_id, "turn-1").unwrap();
        assert_eq!(request(2, "will not queue", &[one])["reason"], "newerVersionDelivered");
        assert_eq!(request(2, "notify reader two", &[one, two])["enqueued"], true);
        dispatch(2, &[one, two]);
        assert_eq!(notification_status(&store, &id, 2).unwrap()["status"], "partiallySuperseded");
        assert!(repo.pending_v2().unwrap().iter().any(|row| row.canonical_envelope.id == notice_id(&id, 2, two)));

        assert_eq!(request(1, "retained without readers", &[])["enqueued"], true);
        dispatch(1, &[]);
        let result = notification_status(&store, &id, 1).unwrap();
        assert_eq!(result["status"], "noRecipients");
        assert_eq!(result["pending"], false);
        assert_eq!(result["note"], "retained without readers");
        assert!(result["notifiedAt"].is_null());
    }

    #[test]
    fn artifact_notice_backoff_leaves_later_rows_ready() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE artifacts(artifact_id TEXT PRIMARY KEY);
            CREATE TABLE artifact_notice_outbox (
                artifact_id TEXT NOT NULL, version INTEGER NOT NULL, requested_at INTEGER NOT NULL,
                note TEXT, notified_at INTEGER, PRIMARY KEY (artifact_id, version)
            );
            INSERT INTO artifact_notice_outbox VALUES ('artifact', 1, 0, 'pre-upgrade note', NULL);").unwrap();
        ensure_schema(&db).unwrap();
        let preserved: String = db.query_row(
            "SELECT note FROM artifact_notice_outbox WHERE artifact_id='artifact' AND version=1 AND dispatch_result IS NULL",
            [], |row| row.get(0),
        ).unwrap();
        assert_eq!(preserved, "pre-upgrade note");
        for version in 2..=33_i64 {
            db.execute("INSERT INTO artifact_notice_outbox (artifact_id, version, requested_at) VALUES ('artifact', ?1, 0)", [version]).unwrap();
        }
        let now = Utc::now();
        assert_eq!(due_requests(&db, now).unwrap().len(), 32);
        db.execute("INSERT INTO artifact_notice_retries
            SELECT artifact_id,version,1,?1 FROM artifact_notice_outbox WHERE version <= 32",
            [(now + TimeDelta::seconds(30)).timestamp_millis()]).unwrap();
        let still_ready = due_requests(&db, now).unwrap();
        assert_eq!(still_ready.len(), 1);
        assert_eq!(still_ready[0].1, 33);
    }

    #[test]
    fn artifact_references_in_delegation_attachments_include_latest_but_not_future_pins() {
        let (_store, root) = temp_store("delegation-artifact-links");
        let asks = crate::asks::store::AskStore::at(root.join("asks"));
        let id = super::super::new_artifact_id();
        let mut body = crate::asks::model::AskBody {
            text: String::new(), text_artifact: Some("art-missing".into()), text_bytes: 0, text_sha256: String::new(),
            attachments: vec![format!("cutex:artifact/{id}@9")],
        };
        assert!(!ask_mentions(&asks, &body, &id, 2));
        body.attachments = vec![format!("cutex:artifact/{id}@latest")];
        assert!(ask_mentions(&asks, &body, &id, 2));
    }
}

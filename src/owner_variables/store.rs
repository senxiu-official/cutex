use super::{State, Value};
use anyhow::Context;
use chrono::{DateTime, Utc};
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use serde::Serialize;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

#[derive(Debug)]
pub(super) enum Error {
    Invalid(&'static str),
    NotFound,
    Conflict(u64),
    OptionInUse { uses: Vec<Value>, truncated: bool },
    Storage(anyhow::Error),
}

impl From<anyhow::Error> for Error {
    fn from(error: anyhow::Error) -> Self {
        Self::Storage(error)
    }
}
impl From<rusqlite::Error> for Error {
    fn from(error: rusqlite::Error) -> Self {
        Self::Storage(error.into())
    }
}
impl From<serde_json::Error> for Error {
    fn from(error: serde_json::Error) -> Self {
        Self::Storage(error.into())
    }
}

pub(super) type Result<T> = std::result::Result<T, Error>;

#[derive(Default)]
pub(super) enum NoticeEffect {
    #[default]
    None,
    Queue(Vec<super::notices::Notice>),
    SuppressKey(String),
}

pub(super) fn path() -> anyhow::Result<PathBuf> {
    Ok(crate::config::paths::config_dir()?.join(crate::store::domain::OWNER_VARIABLES.path))
}

fn open_existing(path: &Path, writable: bool) -> anyhow::Result<Option<Connection>> {
    match path.try_exists()? {
        false => Ok(None),
        true => {
            let flags = if writable {
                OpenFlags::SQLITE_OPEN_READ_WRITE
            } else {
                OpenFlags::SQLITE_OPEN_READ_ONLY
            };
            let conn = Connection::open_with_flags(path, flags)?;
            conn.busy_timeout(Duration::from_secs(3))?;
            Ok(Some(conn))
        }
    }
}

fn initialize(path: &Path) -> anyhow::Result<Connection> {
    std::fs::create_dir_all(
        path.parent()
            .context("owner variables path has no parent")?,
    )?;
    let mut conn = Connection::open(path)?;
    conn.busy_timeout(Duration::from_secs(3))?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS state (
             id INTEGER PRIMARY KEY CHECK (id = 1), switches TEXT NOT NULL, body TEXT NOT NULL
         );
         CREATE TABLE IF NOT EXISTS history (revision INTEGER PRIMARY KEY, body TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS notices (
             id TEXT PRIMARY KEY, session_id TEXT NOT NULL, body TEXT NOT NULL,
             state TEXT NOT NULL DEFAULT 'waiting'
         );
         CREATE INDEX IF NOT EXISTS notices_session ON notices(session_id);
         CREATE INDEX IF NOT EXISTS notices_waiting ON notices(session_id) WHERE state = 'waiting';",
    )?;
    tx.commit()?;
    Ok(conn)
}

fn state(conn: &Connection) -> anyhow::Result<State> {
    let row = conn
        .query_row("SELECT body FROM state WHERE id = 1", [], |row| {
            row.get::<_, String>(0)
        })
        .optional()?;
    Ok(row
        .map(|body| serde_json::from_str(&body))
        .transpose()?
        .unwrap_or_default())
}

pub(super) fn read() -> anyhow::Result<State> {
    Ok(open_existing(&path()?, false)?
        .as_ref()
        .map(state)
        .transpose()?
        .unwrap_or_default())
}

/// Catalog watchers only read the switches, including on hosts with large variable values.
pub(super) fn switches() -> anyhow::Result<(bool, BTreeSet<String>)> {
    let Some(conn) = open_existing(&path()?, false)? else {
        return Ok(Default::default());
    };
    let row = conn
        .query_row("SELECT switches FROM state WHERE id = 1", [], |row| {
            row.get::<_, String>(0)
        })
        .optional()?;
    Ok(row
        .map(|body| serde_json::from_str(&body))
        .transpose()?
        .unwrap_or_default())
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct History {
    pub revision: u64,
    pub at: DateTime<Utc>,
    pub action: &'static str,
    pub before: Value,
    pub after: Value,
}

pub(super) fn edit(
    path: &Path,
    expected_revision: u64,
    edit: impl FnOnce(&mut State, DateTime<Utc>) -> Result<(&'static str, Value, Value, NoticeEffect)>,
) -> Result<State> {
    let mut conn = initialize(path)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut state = state(&tx)?;
    if state.revision != expected_revision {
        return Err(Error::Conflict(state.revision));
    }
    state.revision = state
        .revision
        .checked_add(1)
        .filter(|revision| *revision <= crate::session::model::MAX_DURABLE_SESSION_REVISION)
        .context("owner variables revision exhausted")?;
    let at = Utc::now();
    let (action, before, after, notice_effect) = edit(&mut state, at)?;
    let history = History {
        revision: state.revision,
        at,
        action,
        before,
        after,
    };
    tx.execute(
        "INSERT OR REPLACE INTO state (id, switches, body) VALUES (1, ?1, ?2)",
        (
            serde_json::to_string(&(state.enabled, &state.enabled_project_ids))?,
            serde_json::to_string(&state)?,
        ),
    )?;
    tx.execute(
        "INSERT INTO history (revision, body) VALUES (?1, ?2)",
        (history.revision as i64, serde_json::to_string(&history)?),
    )?;
    match notice_effect {
        NoticeEffect::None => {}
        NoticeEffect::Queue(notices) => {
            for notice in notices {
                tx.execute(
                    "INSERT INTO notices (id, session_id, body) VALUES (?1, ?2, ?3)",
                    (
                        &notice.id,
                        &notice.session_id,
                        serde_json::to_string(&notice)?,
                    ),
                )?;
            }
        }
        NoticeEffect::SuppressKey(key) => {
            tx.execute(
                "UPDATE notices SET state = 'suppressed' WHERE state = 'waiting' AND json_extract(body, '$.key') = ?1",
                [key],
            )?;
        }
    }
    tx.commit()?;
    Ok(state)
}

pub(super) fn history(before: Option<i64>) -> Result<(Vec<Value>, Option<i64>)> {
    let Some(conn) = open_existing(&path()?, false)? else {
        return Ok((vec![], None));
    };
    let mut stmt = conn.prepare(
        "SELECT revision, body FROM history WHERE revision < ?1 ORDER BY revision DESC LIMIT 51",
    )?;
    let mut rows = stmt.query([before.unwrap_or(i64::MAX)])?;
    let mut items = Vec::new();
    let mut last = None;
    while let Some(row) = rows.next()? {
        if items.len() == 50 {
            return Ok((items, last));
        }
        last = Some(row.get(0)?);
        items.push(serde_json::from_str(&row.get::<_, String>(1)?)?);
    }
    Ok((items, None))
}

pub(super) fn pending(session: &str) -> anyhow::Result<Vec<super::notices::Notice>> {
    let Some(conn) = open_existing(&path()?, false)? else {
        return Ok(Vec::new());
    };
    let mut stmt = conn.prepare("SELECT body FROM notices WHERE session_id = ?1 AND state = 'waiting' ORDER BY rowid LIMIT 32")?;
    let rows = stmt.query_map([session], |row| row.get::<_, String>(0))?;
    rows.map(|body| Ok(serde_json::from_str(&body?)?)).collect()
}

pub(super) fn timeline(session: &str, before: Option<i64>) -> Result<(Vec<Value>, Option<i64>)> {
    let Some(conn) = open_existing(&path()?, false)? else {
        return Ok((vec![], None));
    };
    let mut stmt = conn.prepare(
        "SELECT rowid, body FROM notices WHERE session_id = ?1 AND rowid < ?2 ORDER BY rowid DESC LIMIT 51",
    )?;
    let mut rows = stmt.query((session, before.unwrap_or(i64::MAX)))?;
    let mut items = Vec::new();
    let mut last = None;
    while let Some(row) = rows.next()? {
        if items.len() == 50 {
            return Ok((items, last));
        }
        last = Some(row.get(0)?);
        let notice: super::notices::Notice = serde_json::from_str(&row.get::<_, String>(1)?)?;
        items.push(notice.timeline());
    }
    Ok((items, None))
}

pub(super) fn finish(id: &str, state: &str) -> anyhow::Result<()> {
    if let Some(conn) = open_existing(&path()?, true)? {
        conn.execute(
            "UPDATE notices SET state = ?2 WHERE id = ?1 AND state = 'waiting'",
            (id, state),
        )?;
    }
    Ok(())
}

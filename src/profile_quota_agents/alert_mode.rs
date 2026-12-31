use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};

use super::alerts::Outbox;

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Mode {
    Always,
    ThisCycle,
    #[default]
    Off,
}

impl Mode {
    fn as_str(self) -> &'static str {
        match self {
            Self::Always => "always",
            Self::ThisCycle => "thisCycle",
            Self::Off => "off",
        }
    }
}

pub(crate) fn initialize(db: &Connection) -> anyhow::Result<()> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS quota_alert_mode (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1), mode TEXT NOT NULL
         );
         CREATE TABLE IF NOT EXISTS quota_alert_arms (
            pool TEXT NOT NULL, window TEXT NOT NULL, reset_at INTEGER NOT NULL,
            PRIMARY KEY(pool,window)
         );
         CREATE TABLE IF NOT EXISTS quota_alert_manual_notes (
            id TEXT PRIMARY KEY REFERENCES quota_notes(id) ON DELETE CASCADE,
            pool TEXT NOT NULL, window TEXT NOT NULL, reset_at INTEGER NOT NULL
         );
         CREATE INDEX IF NOT EXISTS quota_notes_pending_reset ON quota_notes(reset_at,id) WHERE sent_at IS NULL;
         DELETE FROM quota_alert_manual_notes WHERE id NOT IN(SELECT id FROM quota_notes);",
    )?;
    Ok(())
}

pub(crate) fn read(db: &Connection) -> anyhow::Result<Mode> {
    let value: Option<String> = db.query_row("SELECT mode FROM quota_alert_mode WHERE singleton=1", [], |row| row.get(0)).optional()?;
    match value.as_deref() {
        Some("always") => Ok(Mode::Always),
        Some("thisCycle") => Ok(Mode::ThisCycle),
        Some("off") | None => Ok(Mode::Off),
        _ => anyhow::bail!("invalid quota alert mode"),
    }
}

pub fn mode(store: &Outbox) -> anyhow::Result<Mode> {
    read(store.connection())
}

pub fn set_mode(store: &Outbox, mode: Mode) -> anyhow::Result<()> {
    let tx = rusqlite::Transaction::new_unchecked(store.connection(), TransactionBehavior::Immediate)?;
    if read(&tx)? != mode {
        tx.execute("INSERT INTO quota_alert_mode VALUES(1,?1) ON CONFLICT(singleton) DO UPDATE SET mode=excluded.mode", [mode.as_str()])?;
        tx.execute("DELETE FROM quota_alert_arms", [])?;
    }
    tx.commit()?;
    Ok(())
}

pub(crate) struct Cycle<'a> {
    pub pool: &'a str,
    pub window: &'a str,
    pub reset_at: i64,
}

pub(crate) fn is_armed(db: &Connection, cycle: &Cycle<'_>, now: i64) -> anyhow::Result<bool> {
    Ok(cycle.reset_at > now && db.query_row(
        "SELECT EXISTS(SELECT 1 FROM quota_alert_arms WHERE pool=?1 AND window=?2 AND reset_at=?3)",
        params![cycle.pool,cycle.window,cycle.reset_at], |row| row.get(0),
    )?)
}

pub fn window_armed(store: &Outbox, pool: &str, window: &str, reset_at: i64, now: i64) -> anyhow::Result<bool> {
    is_armed(store.connection(), &Cycle { pool, window, reset_at }, now)
}

pub fn set_window(store: &Outbox, pool: &str, window: &str, reset_at: i64, armed: bool, now: i64) -> anyhow::Result<bool> {
    let tx = rusqlite::Transaction::new_unchecked(store.connection(), TransactionBehavior::Immediate)?;
    if read(&tx)? != Mode::ThisCycle {
        return Ok(false);
    }
    if armed && reset_at > now {
        tx.execute(
            "INSERT INTO quota_alert_arms(pool,window,reset_at) VALUES(?1,?2,?3)
             ON CONFLICT(pool,window) DO UPDATE SET reset_at=excluded.reset_at WHERE reset_at<>excluded.reset_at",
            params![pool,window,reset_at],
        )?;
    } else if !armed {
        tx.execute("DELETE FROM quota_alert_arms WHERE pool=?1 AND window=?2 AND reset_at=?3", params![pool,window,reset_at])?;
    }
    tx.commit()?;
    Ok(true)
}

//! Durable, passive quota notes. No owner notification or automatic wake.
use super::{View, Window};
use crate::agent_bus::quota_notice::{Facts, MemberFacts, WindowFacts, WindowState, EVENT};
use super::alert_mode::{self, Mode};
use anyhow::Context;
use chrono::{DateTime, Local, TimeZone};
use rusqlite::{params, Connection, TransactionBehavior};
use serde::{Deserialize, Serialize};
use std::path::Path;
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Note {
    pub id: String,
    pub recipient: String,
    pub text: String,
    pub scope: String,
    pub created_at: i64,
    pub reset_at: Option<i64>,
    pub retain_until: i64,
    pub cycles: Vec<Cycle>,
    #[serde(default)]
    pub facts: Option<Facts>,
}

impl Note {
    fn expired(&self, now: i64) -> bool {
        if self.cycles.is_empty() {
            self.reset_at.is_some_and(|at| at <= now)
        } else {
            self.cycles.iter().all(|cycle| cycle.reset_at.is_some_and(|at| at <= now))
        }
    }

    fn maintenance_payload(&self) -> anyhow::Result<serde_json::Value> {
        let mut value = serde_json::to_value(self)?;
        if self.facts.is_none() {
            // An older maintenance inbox froze this exact payload for an
            // untyped outbox row. Keep its identity across a daemon upgrade.
            let object = value.as_object_mut().expect("quota note object");
            object.remove("facts");
            object.insert("profile_label".into(), "".into());
            object.insert("member_names".into(), "".into());
            for cycle in value["cycles"].as_array_mut().expect("quota note cycles") {
                cycle.as_object_mut().expect("quota cycle object").remove("facts");
            }
        }
        Ok(value)
    }
}
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Cycle {
    pub scope: String,
    pub reset_at: Option<i64>,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_at: Option<u64>,
    #[serde(default)]
    pub facts: Option<WindowFacts>,
}
pub struct Outbox {
    conn: Connection,
}
impl Outbox {
    pub fn open_default() -> anyhow::Result<Self> {
        Self::open(&crate::config::paths::runtime_dir()?.join("profile-quota-notes"))
    }

    pub(crate) fn connection(&self) -> &Connection {
        &self.conn
    }

    pub fn open(root: &Path) -> anyhow::Result<Self> {
        crate::management::client_tokens::ensure_private_dir(root)?;
        let mut conn = Connection::open(root.join("quota-notes-v1.sqlite3"))?;
        conn.busy_timeout(std::time::Duration::from_secs(2))?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "foreign_keys", true)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let version: i64 = tx.pragma_query_value(None, "user_version", |r| r.get(0))?;
        anyhow::ensure!(version <= 2, "quota notes need a newer cutex");
        if version == 0 {
            tx.execute_batch("CREATE TABLE quota_notes(id TEXT PRIMARY KEY,recipient TEXT NOT NULL,text TEXT NOT NULL,sent_at INTEGER,created_at INTEGER NOT NULL,scope TEXT,reset_at INTEGER,retain_until INTEGER NOT NULL); CREATE INDEX quota_notes_pending ON quota_notes(created_at,id) WHERE sent_at IS NULL;")?;
        } else if version == 1 {
            tx.execute_batch("ALTER TABLE quota_notes ADD COLUMN scope TEXT; ALTER TABLE quota_notes ADD COLUMN reset_at INTEGER; ALTER TABLE quota_notes ADD COLUMN retain_until INTEGER NOT NULL DEFAULT 0; UPDATE quota_notes SET retain_until=created_at+604800;")?;
        }
        if version < 2 {
            tx.execute_batch("CREATE INDEX quota_notes_cycle ON quota_notes(scope,reset_at); CREATE INDEX quota_notes_expiry ON quota_notes(sent_at,retain_until) WHERE sent_at IS NOT NULL; PRAGMA user_version=2;")?;
        }
        // Enrich pre-escalation scope values once per row; retain original IDs
        // and receipts. The old diagnostic had this fixed state-text prefix.
        tx.execute_batch("UPDATE quota_notes SET scope=scope||CASE WHEN instr(text,'：额度状态未知，最近读数不可用；请核对后再安排新工作。 当前有工作排队或进行中的成员：')>0 THEN ':unknown' ELSE ':warning' END WHERE scope IS NOT NULL AND instr(scope,':')=0;")?;
        // Additive v2 extension: the previous backend can still read its own
        // unchanged note rows on rollback. It may prune with foreign_keys off;
        // remove those orphan links when the new backend returns.
        tx.execute_batch("CREATE TABLE IF NOT EXISTS quota_note_windows(note_id TEXT NOT NULL REFERENCES quota_notes(id) ON DELETE CASCADE,scope TEXT NOT NULL,reset_at INTEGER,created_at INTEGER NOT NULL); CREATE INDEX IF NOT EXISTS quota_note_windows_cycle ON quota_note_windows(scope,reset_at); DELETE FROM quota_note_windows WHERE note_id NOT IN(SELECT id FROM quota_notes);")?;
        tx.execute_batch("CREATE TABLE IF NOT EXISTS quota_note_facts(note_id TEXT PRIMARY KEY REFERENCES quota_notes(id) ON DELETE CASCADE,payload TEXT NOT NULL); DELETE FROM quota_note_facts WHERE note_id NOT IN(SELECT id FROM quota_notes);")?;
        alert_mode::initialize(&tx)?;
        // Never deliver old diagnostic unknown notes after an upgrade/restart.
        // Keep sent receipts so retry/delivery bookkeeping stays intact.
        tx.execute_batch("DELETE FROM quota_notes WHERE sent_at IS NULL AND (scope LIKE '%:unknown' OR (instr(text,'额度状态未知，最近读数不可用')>0 AND NOT EXISTS(SELECT 1 FROM quota_note_facts WHERE note_id=quota_notes.id)));")?;
        tx.commit()?;
        Ok(Self { conn })
    }
    #[cfg(test)]
    pub fn enqueue(&self, note: &Note, now: i64) -> anyhow::Result<()> {
        self.enqueue_for(note, now, None, |_| Ok(false))
    }

    fn enqueue_for(&self, note: &Note, now: i64, authorization: Option<(Mode, Option<&alert_mode::Cycle<'_>>)>,
        has_handoff: impl Fn(&str) -> anyhow::Result<bool>,
    ) -> anyhow::Result<()> {
        // Aggregate delivery, but remember EACH window's cycle. A 5h reset
        // cannot re-alert an unchanged weekly warning. Also consult the old
        // per-window receipts, including reset jitter across bucket edges.
        let tx = rusqlite::Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        let manual = match authorization {
            Some((expected, manual)) if alert_mode::read(&tx)? == expected => match (expected, manual) {
                (Mode::Always, None) => None,
                (Mode::ThisCycle, Some(cycle)) if alert_mode::is_armed(&tx, cycle, now)? => Some(cycle),
                _ => return Ok(()),
            },
            Some(_) => return Ok(()),
            None => None,
        };
        if let Some(authorization) = manual {
            let [cycle] = note.cycles.as_slice() else { anyhow::bail!("manual quota note must cover one window") };
            Self::supersede_pending(&tx, cycle, authorization, has_handoff)?;
        }
        let mut fresh = Vec::new();
        for cycle in &note.cycles {
            let seen: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM (SELECT scope,reset_at,created_at FROM quota_notes UNION ALL SELECT scope,reset_at,created_at FROM quota_note_windows) WHERE scope=?1 AND (reset_at BETWEEN ?2 AND ?3 OR (reset_at IS NULL AND ?4 IS NULL AND created_at>=?5 AND created_at<?6)))",
                params![cycle.scope,cycle.reset_at.map(|at|at.saturating_sub(600)),cycle.reset_at.map(|at|at.saturating_add(600)),cycle.reset_at,now.div_euclid(86400)*86400,now.div_euclid(86400)*86400+86400], |r|r.get(0))?;
            if !seen {
                fresh.push(cycle.clone());
            }
        }
        if fresh.is_empty() {
            return Ok(());
        }
        let all = fresh.len() == note.cycles.len();
        let id = if authorization.is_some() {
            // A superseded candidate may still have an immutable maintenance
            // claim. A fresh ID prevents rebinding its stored text or cycle.
            format!("quota-note-{}", crate::asks::sha256_hex(uuid::Uuid::new_v4().as_bytes()))
        } else if all {
            note.id.clone()
        } else {
            cycle_note_id(&note.scope, &fresh, now)
        };
        let mut facts = note.facts.clone().context("new quota note facts absent")?;
        facts.windows = fresh.iter().map(|cycle| cycle.facts.clone().context("quota window facts absent")).collect::<anyhow::Result<_>>()?;
        facts.shadow_snapshot = fresh.iter()
            .map(|cycle| Some((cycle.scope.clone(), cycle.observed_at?)))
            .collect::<Option<std::collections::BTreeMap<_, _>>>()
            .filter(|objects| objects.len() == fresh.len())
            .map(|objects| crate::agent_bus::quota_notice::ShadowSnapshot { scope: note.scope.clone(), objects });
        let text = render_note(&facts, &fresh);
        let reset = if all {
            note.reset_at
        } else {
            fresh.iter().filter_map(|c| c.reset_at).min()
        };
        let retain = if all {
            note.retain_until
        } else {
            fresh
                .iter()
                .filter_map(|c| c.reset_at)
                .max()
                .unwrap_or(now)
                .saturating_add(600)
                .max(now)
        };
        if tx.execute("INSERT OR IGNORE INTO quota_notes(id,recipient,text,created_at,scope,reset_at,retain_until) VALUES(?1,?2,?3,?4,?5,?6,?7)",
            params![id,note.recipient,text,now,note.scope,reset,retain])? > 0 {
            tx.execute("INSERT INTO quota_note_facts(note_id,payload) VALUES(?1,?2)", params![id,serde_json::to_string(&facts)?])?;
            if let Some(cycle) = manual {
                tx.execute("INSERT INTO quota_alert_manual_notes VALUES(?1,?2,?3,?4)", params![id,cycle.pool,cycle.window,cycle.reset_at])?;
            }
            for cycle in &fresh {
                tx.execute("INSERT INTO quota_note_windows(note_id,scope,reset_at,created_at) VALUES(?1,?2,?3,?4)",params![id,cycle.scope,cycle.reset_at,now])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    fn supersede_pending(db: &Connection, cycle: &Cycle, authorization: &alert_mode::Cycle<'_>,
        has_handoff: impl Fn(&str) -> anyhow::Result<bool>,
    ) -> anyhow::Result<()> {
        let mut search = db.prepare("SELECT n.id FROM quota_notes n WHERE n.sent_at IS NULL AND n.id IN (
            SELECT w.note_id FROM quota_note_windows w WHERE w.scope=?1 AND w.reset_at BETWEEN ?2 AND ?3
            UNION SELECT id FROM quota_notes WHERE scope=?1 AND reset_at BETWEEN ?2 AND ?3)
            AND NOT EXISTS(SELECT 1 FROM quota_alert_manual_notes m WHERE m.id=n.id AND m.pool=?4 AND m.window=?5 AND m.reset_at=?6)")?;
        let reset = authorization.reset_at;
        let obsolete = search.query_map(params![cycle.scope,reset.saturating_sub(600),reset.saturating_add(600),authorization.pool,authorization.window,reset],
            |row| row.get::<_, String>(0))?.collect::<Result<Vec<_>,_>>()?;
        for id in obsolete {
            if !has_handoff(&id)? {
                db.execute("DELETE FROM quota_notes WHERE id=?1 AND sent_at IS NULL", [id])?;
            }
        }
        Ok(())
    }

    fn expire_pending(&self, now: i64, has_handoff: impl Fn(&str) -> anyhow::Result<bool>) -> anyhow::Result<()> {
        let mut search = self.conn.prepare("SELECT n.id FROM quota_notes n WHERE n.sent_at IS NULL AND n.reset_at<=?1
            AND NOT EXISTS(SELECT 1 FROM quota_note_windows w WHERE w.note_id=n.id AND (w.reset_at IS NULL OR w.reset_at>?1))
            ORDER BY n.reset_at, n.id LIMIT 200")?;
        let expired = search.query_map([now], |row| row.get::<_, String>(0))?.collect::<Result<Vec<_>,_>>()?;
        for id in expired {
            if !has_handoff(&id)? {
                self.forget_pending(&id)?;
            }
        }
        Ok(())
    }

    fn forget_pending(&self, id: &str) -> anyhow::Result<()> {
        self.conn.execute("DELETE FROM quota_notes WHERE id=?1 AND sent_at IS NULL", [id])?;
        Ok(())
    }
    #[cfg(test)]
    pub fn pending(&self) -> anyhow::Result<Vec<Note>> {
        self.pending_with_limit(32, None)
    }

    fn pending_with_limit(&self, limit: i64, authorized_at: Option<i64>) -> anyhow::Result<Vec<Note>> {
        let mode = authorized_at.map(|_| alert_mode::read(&self.conn)).transpose()?;
        if mode == Some(Mode::Off) {
            return Ok(Vec::new());
        }
        let mut statement = self.conn.prepare("SELECT n.id,n.recipient,n.text,n.scope,n.reset_at,n.retain_until,n.created_at,f.payload
            FROM quota_notes n LEFT JOIN quota_note_facts f ON f.note_id=n.id
            WHERE n.sent_at IS NULL AND (NOT ?2 OR EXISTS(SELECT 1 FROM quota_alert_manual_notes m
                JOIN quota_alert_arms a USING(pool,window,reset_at) WHERE m.id=n.id AND m.reset_at>?3))
            ORDER BY n.created_at,n.id LIMIT ?1")?;
        let mut notes = statement.query_map(params![limit, mode == Some(Mode::ThisCycle), authorized_at], |r| {
            let payload: Option<String> = r.get(7)?;
            let facts = payload.as_deref().map(serde_json::from_str).transpose().map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(7, rusqlite::types::Type::Text, Box::new(error))
            })?;
            Ok(Note {
                id: r.get(0)?, recipient: r.get(1)?, text: r.get(2)?,
                scope: r.get::<_, Option<String>>(3)?.unwrap_or_default(), reset_at: r.get(4)?,
                retain_until: r.get(5)?, created_at: r.get(6)?, cycles: Vec::new(), facts,
            })
        })?.collect::<Result<Vec<_>,_>>()?;
        let mut windows = self.conn.prepare(
            "SELECT scope,reset_at FROM quota_note_windows WHERE note_id=? ORDER BY scope,reset_at",
        )?;
        for note in &mut notes {
            note.cycles = windows
                .query_map([&note.id], |row| {
                    Ok(Cycle {
                        scope: row.get(0)?,
                        reset_at: row.get(1)?,
                        text: String::new(),
                        observed_at: None,
                        facts: None,
                    })
                })?
                .collect::<Result<Vec<_>, _>>()?;
        }
        Ok(notes)
    }
    /// Only delivered bookkeeping expires; active cycles and pending delivery survive.
    pub fn prune(&self, now: i64) -> anyhow::Result<usize> {
        Ok(self.conn.execute("DELETE FROM quota_notes WHERE id IN(SELECT id FROM quota_notes WHERE sent_at<?1 AND retain_until<?2 ORDER BY sent_at LIMIT 200)",params![now.saturating_sub(7*86400),now])?)
    }
    #[cfg(test)]
    pub fn drain(
        &self,
        now: i64,
        mut send: impl FnMut(&Note) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        for note in self.pending()? {
            if send(&note).is_ok() {
                self.mark_sent(&note.id, now)?;
            }
        }
        Ok(())
    }

    fn allowed_to_send(&self, id: &str, now: i64) -> anyhow::Result<bool> {
        match alert_mode::read(&self.conn)? {
            Mode::Off => Ok(false),
            Mode::Always => Ok(self.conn.query_row("SELECT EXISTS(SELECT 1 FROM quota_notes WHERE id=?1 AND sent_at IS NULL)", [id], |row| row.get(0))?),
            Mode::ThisCycle => Ok(self.conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM quota_alert_manual_notes m JOIN quota_alert_arms a USING(pool,window,reset_at) WHERE m.id=?1 AND m.reset_at>?2)",
                params![id,now], |row| row.get(0),
            )?),
        }
    }

    fn drain_authorized(&self, now: i64, send: &mut impl FnMut(&Note) -> anyhow::Result<()>) -> anyhow::Result<()> {
        for note in self.pending_with_limit(32, Some(now))? {
            let now = chrono::Utc::now().timestamp();
            if note.expired(now) && !has_handoff(&note.id)? {
                self.forget_pending(&note.id)?;
                continue;
            }
            if self.authorized_for_current_window(&note.id, now)? && send(&note).is_ok() {
                self.mark_sent(&note.id, now)?;
            }
        }
        Ok(())
    }

    fn authorized_for_current_window(&self, id: &str, now: i64) -> anyhow::Result<bool> {
        use rusqlite::OptionalExtension;
        if !self.allowed_to_send(id, now)? {
            return Ok(false);
        }
        if alert_mode::read(&self.conn)? != Mode::ThisCycle {
            return self.allowed_to_send(id, now);
        }
        let target: Option<(String, String, i64)> = self.conn.query_row(
            "SELECT pool,window,reset_at FROM quota_alert_manual_notes WHERE id=?1", [id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ).optional()?;
        let Some((pool, window_id, reset_at)) = target else { return Ok(false) };
        let profiles = super::profiles()?;
        let Some(account) = profiles.iter().find(|profile| super::pool_id(profile) == pool) else { return Ok(false) };
        let view = super::view(account, &profiles, &[], now, &[])?;
        Ok(view.windows.iter().any(|window| window.id == window_id && window.state == "known" && window.reset_at == Some(reset_at))
            && self.allowed_to_send(id, now)?)
    }

    fn mark_sent(&self, id: &str, now: i64) -> anyhow::Result<()> {
        self.conn.execute(
            "UPDATE quota_notes SET sent_at=?1 WHERE id=?2 AND sent_at IS NULL",
            params![now, id],
        )?;
        Ok(())
    }
}
/// Unknown, stale, expired and future readings never produce a note.
fn warning(window: &Window, now: i64) -> bool {
    window.state == "known"
        && window
            .observed_at
            .is_some_and(|at| (0..=900).contains(&now.saturating_sub(at)))
        && window.reset_at.is_none_or(|at| at > now)
        && (window.forecast.state == "exhausted"
            || runs_out_before_reset(window).is_some_and(|at| at <= now.saturating_add(1800))
            || window
                .remaining_percent
                .is_some_and(|left| left.is_finite() && left < 10.0))
}

fn runs_out_before_reset(w: &Window) -> Option<i64> {
    w.forecast
        .runs_out_at
        .filter(|&at| w.forecast.state == "runsOut" && w.reset_at.is_none_or(|reset| at < reset))
}

#[cfg(test)]
pub fn note(
    view: &View,
    window: Option<&Window>,
    project: &str,
    recipient: &str,
    now: i64,
) -> Option<Note> {
    build_note(view, window.into_iter().collect(), project, recipient, now)
}

/// One aggregate note per shared Profile pool and managing project.
pub fn profile_note(view: &View, project: &str, recipient: &str, now: i64) -> Option<Note> {
    build_note(view, view.windows.iter().collect(), project, recipient, now)
}

fn build_note(
    view: &View,
    mut windows: Vec<&Window>,
    project: &str,
    recipient: &str,
    now: i64,
) -> Option<Note> {
    if view.members.is_empty() || view.state == "notApplicable" {
        return None;
    }
    windows.retain(|w| warning(w, now));
    windows.sort_by(|a, b| a.id.cmp(&b.id));
    windows.dedup_by(|a, b| a.id == b.id);
    if windows.is_empty() {
        return None;
    }
    let local_now = DateTime::from_timestamp(now, 0)?.with_timezone(&Local);
    let scope = format!(
        "{}:profile-warning",
        crate::asks::sha256_hex(&serde_json::to_vec(&(&view.pool_id, project)).ok()?)
    );
    let cycles: Vec<_> = windows
        .iter()
        .map(|w| {
            let facts = window_facts(w, &Local)?;
            Some(Cycle {
                scope: format!(
                    "{}:warning",
                    crate::asks::sha256_hex(
                        &serde_json::to_vec(&(&view.pool_id, Some(&w.id), project)).ok()?
                    )
                ),
                reset_at: w.reset_at,
                text: window_text(&facts, local_now.date_naive()),
                observed_at: w.observed_at.and_then(|at| u64::try_from(at).ok()),
                facts: Some(facts),
            })
        })
        .collect::<Option<_>>()?;
    let id = cycle_note_id(&scope, &cycles, now);
    let facts = Facts {
        code: EVENT.into(),
        profile: view.name.clone(),
        time_zone: iana_time_zone::get_timezone().ok(),
        windows: cycles.iter().map(|cycle| cycle.facts.clone()).collect::<Option<_>>()?,
        members: view.members.iter().take(12).map(|m| MemberFacts { id: m.id.clone(), name: m.name.clone() }).collect(),
        shadow_snapshot: None,
    };
    let text = render_note(&facts, &cycles);
    Some(Note {
        id,
        recipient: recipient.into(),
        text,
        scope,
        created_at: now,
        reset_at: windows.iter().filter_map(|w| w.reset_at).min(),
        retain_until: windows
            .iter()
            .filter_map(|w| w.reset_at)
            .max()
            .unwrap_or(now)
            .saturating_add(600)
            .max(now),
        cycles,
        facts: Some(facts),
    })
}

fn cycle_note_id(scope: &str, cycles: &[Cycle], now: i64) -> String {
    let cycle_ids: Vec<_> = cycles
        .iter()
        .map(|c| {
            (
                &c.scope,
                c.reset_at
                    .map(|at| at.div_euclid(600))
                    .unwrap_or_else(|| now.div_euclid(86400)),
            )
        })
        .collect();
    format!(
        "quota-note-{}",
        crate::asks::sha256_hex(
            &serde_json::to_vec(&(scope, cycle_ids)).expect("quota cycle tuple serialization")
        )
    )
}

fn window_facts<Tz: TimeZone>(w: &Window, tz: &Tz) -> Option<WindowFacts> {
    let local = |at| DateTime::from_timestamp(at, 0).map(|at| at.with_timezone(tz).fixed_offset());
    let runs_out_at = runs_out_before_reset(w).and_then(local);
    let remaining_percent_tenths = w.remaining_percent.filter(|p| p.is_finite()).map(|p| (p * 10.0).round() as i64);
    let state = if w.forecast.state == "exhausted" {
        WindowState::Exhausted
    } else if runs_out_at.is_some() {
        WindowState::RunsOut
    } else {
        remaining_percent_tenths?;
        WindowState::Remaining
    };
    Some(WindowFacts { id: w.id.clone(), label: w.label.clone(), state,
        remaining_percent_tenths, runs_out_at, reset_at: w.reset_at.and_then(local) })
}

fn window_text(w: &WindowFacts, today: chrono::NaiveDate) -> String {
    let state = match w.state {
        WindowState::Exhausted => "Quota exhausted".into(),
        WindowState::RunsOut => format!("At the recent rate, quota will run out around {}", w.runs_out_at.expect("valid forecast").time().format("%H:%M")),
        WindowState::Remaining => format!("About {:.1}% remaining", w.remaining_percent_tenths.expect("known quota") as f64 / 10.0),
    };
    let label = w.label.as_deref().unwrap_or(&w.id);
    let Some(reset) = w.reset_at else {
        return format!("{label}: {state}.");
    };
    let date = reset.date_naive();
    let time = reset.time().format("%H:%M");
    let when = match date.signed_duration_since(today).num_days() {
        0 => format!("at {time}"),
        1 => format!("tomorrow at {time}"),
        _ => format!("on {} at {time}", date.format("%m-%d")),
    };
    format!("{label}: {state}; quota resets {when}.")
}

fn render_note(facts: &Facts, cycles: &[Cycle]) -> String {
    let states = cycles
        .iter()
        .map(|c| c.text.as_str())
        .collect::<Vec<_>>()
        .join(" ");
    let names = facts.members.iter().map(|m| m.name.as_deref().unwrap_or(&m.id)).collect::<Vec<_>>().join(", ");
    format!("[{EVENT}] {} / {states} Members with queued or ongoing work: {names}. Use the account quota tool to view details.", facts.profile)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::FixedOffset;

    #[test]
    fn quota_alert_mode_controls_new_pending_and_expired_window_notices() {
        let root = std::env::temp_dir().join(format!("quota-mode-{}", uuid::Uuid::new_v4()));
        let outbox = Outbox::open(&root).unwrap();
        assert_eq!(alert_mode::mode(&outbox).unwrap(), Mode::Off);
        let now = 1000;
        let reset_at = 2000;
        let cycle = alert_mode::Cycle { pool: "pool", window: "5h", reset_at };
        let other_window = alert_mode::Cycle { pool: cycle.pool, window: "7d", reset_at };
        let scope = "test:warning";
        let note = candidate("day-warning", &[(scope, reset_at)]);
        let manual = Some((Mode::ThisCycle, Some(&cycle)));
        assert!(!alert_mode::set_window(&outbox, cycle.pool, cycle.window, reset_at, true, now).unwrap());
        outbox.enqueue_for(&note, now, manual, |_| Ok(false)).unwrap();
        assert!(outbox.pending().unwrap().is_empty());

        alert_mode::set_mode(&outbox, Mode::ThisCycle).unwrap();
        for _ in 0..2 {
            assert!(alert_mode::set_window(&outbox, cycle.pool, cycle.window, reset_at, true, now).unwrap());
            alert_mode::set_mode(&outbox, Mode::ThisCycle).unwrap();
            outbox.enqueue_for(&note, now, manual, |_| Ok(false)).unwrap();
            outbox.enqueue_for(&note, now, Some((Mode::ThisCycle, Some(&other_window))), |_| Ok(false)).unwrap();
        }
        let pending = outbox.pending_with_limit(32, Some(now)).unwrap();
        assert_eq!(pending.len(), 1);
        let id = &pending[0].id;
        assert!(outbox.allowed_to_send(id, now).unwrap());
        assert!(!outbox.allowed_to_send(id, reset_at).unwrap());
        assert_eq!(outbox.pending_with_limit(32, Some(reset_at)).unwrap().len(), 0);
        assert!(alert_mode::set_window(&outbox, cycle.pool, cycle.window, reset_at - 1, false, now).unwrap());
        assert!(outbox.allowed_to_send(id, now).unwrap());
        assert!(alert_mode::set_window(&outbox, cycle.pool, cycle.window, reset_at, false, now).unwrap());
        assert!(!outbox.allowed_to_send(id, now).unwrap());

        alert_mode::set_mode(&outbox, Mode::Always).unwrap();
        assert!(outbox.allowed_to_send(id, now).unwrap());
        alert_mode::set_mode(&outbox, Mode::Off).unwrap();
        assert!(outbox.pending_with_limit(32, Some(now)).unwrap().is_empty());
        drop(outbox);
        let reopened = Outbox::open(&root).unwrap();
        assert_eq!(alert_mode::mode(&reopened).unwrap(), Mode::Off);
        drop(reopened);
        std::fs::remove_dir_all(root).unwrap();
    }

    fn candidate(id: &str, resets: &[(&str, i64)]) -> Note {
        let cycles: Vec<_> = resets.iter().map(|(scope, at)| Cycle {
            scope: (*scope).into(), reset_at: Some(*at), text: format!("{scope} resets at {at}."),
            observed_at: Some(1000),
            facts: Some(WindowFacts { id: (*scope).into(), label: None, state: WindowState::Remaining,
                remaining_percent_tenths: Some(80), runs_out_at: None,
                reset_at: Some(DateTime::from_timestamp(*at,0).unwrap().fixed_offset()) }),
        }).collect();
        let facts = Facts { code: EVENT.into(), profile: "profile".into(), time_zone: Some("UTC".into()),
            windows: cycles.iter().filter_map(|cycle| cycle.facts.clone()).collect(),
            members: vec![MemberFacts { id: "member".into(), name: None }], shadow_snapshot: None };
        Note { id: id.into(), recipient: "director".into(), text: String::new(), scope: "pool:warning".into(),
            created_at: 1000, reset_at: resets.iter().map(|(_, at)| *at).min(),
            retain_until: resets.iter().map(|(_, at)| *at).max().unwrap()+600,
            cycles, facts: Some(facts) }
    }

    #[test]
    fn quota_alert_mode_rebuilds_unhanded_windows_without_rebinding_bus_receipts() {
        let root = std::env::temp_dir().join(format!("quota-supersede-{}", uuid::Uuid::new_v4()));
        let outbox = Outbox::open(&root).unwrap();
        let now = 1000;
        let handoff_absent = |_: &str| Ok(false);
        let scope = "short";
        alert_mode::set_mode(&outbox, Mode::Always).unwrap();
        let aggregate = candidate("aggregate", &[(scope, 2000), ("weekly", 3000)]);
        outbox.enqueue_for(&aggregate, now, Some((Mode::Always, None)), handoff_absent).unwrap();
        let old_aggregate = outbox.pending().unwrap()[0].id.clone();
        alert_mode::set_mode(&outbox, Mode::ThisCycle).unwrap();
        let manual = |at| alert_mode::Cycle { pool: "pool", window: "5h", reset_at: at };
        let enqueue_manual = |at| {
            let cycle = manual(at);
            assert!(alert_mode::set_window(&outbox, cycle.pool, cycle.window, at, true, now).unwrap());
            outbox.enqueue_for(&candidate("logical", &[(scope, at)]), now,
                Some((Mode::ThisCycle, Some(&cycle))), | _ | Ok(false)).unwrap();
        };
        enqueue_manual(2000);
        let pending = outbox.pending_with_limit(32, Some(now)).unwrap();
        assert_eq!(pending.len(), 1);
        assert!(!pending[0].text.contains("weekly"));
        assert_eq!(pending[0].facts.as_ref().unwrap().windows[0].id, scope);
        assert!(!outbox.allowed_to_send(&old_aggregate, now).unwrap());
        let first_id = pending[0].id.clone();
        enqueue_manual(2001);
        let pending = outbox.pending_with_limit(32, Some(now)).unwrap();
        assert_eq!(pending.len(), 1);
        assert_ne!(pending[0].id, first_id);
        assert!(pending[0].text.contains("2001"));
        assert_eq!(pending[0].facts.as_ref().unwrap().windows[0].reset_at.unwrap().timestamp(), 2001);
        assert!(!outbox.allowed_to_send(&first_id, now).unwrap());
        let handed_id = &pending[0].id;

        let newer = manual(2002);
        alert_mode::set_window(&outbox, newer.pool, newer.window, newer.reset_at, true, now).unwrap();
        outbox.enqueue_for(&candidate("latest", &[(scope, newer.reset_at)]), now,
            Some((Mode::ThisCycle, Some(&newer))), |id| Ok(id == handed_id)).unwrap();
        assert!(outbox.pending_with_limit(32, Some(now)).unwrap().is_empty());
        assert_eq!(outbox.pending().unwrap()[0].id, *handed_id);
        outbox.mark_sent(handed_id, now).unwrap();
        alert_mode::set_mode(&outbox, Mode::Always).unwrap();
        outbox.enqueue_for(&aggregate, now, Some((Mode::Always, None)), |_| Ok(false)).unwrap();
        let pending = outbox.pending_with_limit(32, Some(now)).unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].cycles.len(), 1);
        assert_eq!(pending[0].cycles[0].scope, "weekly");
        assert_eq!(pending[0].facts.as_ref().unwrap().windows[0].id, "weekly");
        drop(outbox);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn quota_alert_mode_expires_only_unhanded_notes_when_all_resets_pass() {
        let root = std::env::temp_dir().join(format!("quota-expire-{}", uuid::Uuid::new_v4()));
        let outbox = Outbox::open(&root).unwrap();
        outbox.enqueue(&candidate("unhanded", &[("short", 2001), ("weekly", 3000)]), 1000).unwrap();
        outbox.enqueue(&candidate("handed", &[("other", 3000)]), 1000).unwrap();
        let mut unknown = candidate("unknown", &[("unknown-reset", 2001)]);
        unknown.reset_at = None;
        unknown.cycles[0].reset_at = None;
        unknown.cycles[0].facts.as_mut().unwrap().reset_at = None;
        outbox.enqueue(&unknown, 1000).unwrap();
        outbox.expire_pending(2999, |id| Ok(id == "handed")).unwrap();
        assert_eq!(outbox.pending().unwrap().len(), 3);
        outbox.expire_pending(3000, |id| Ok(id == "handed")).unwrap();
        alert_mode::set_mode(&outbox, Mode::Always).unwrap();
        let pending = outbox.pending_with_limit(32, Some(3000)).unwrap();
        assert_eq!(pending.iter().map(|note| note.id.as_str()).collect::<Vec<_>>(), ["handed", "unknown"]);
        assert!(!outbox.allowed_to_send("unhanded", 3000).unwrap());
        drop(outbox);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn quota_alert_mode_preserves_legacy_maintenance_payload_identity() {
        let legacy = serde_json::json!({
            "id":"legacy", "recipient":"director", "text":"[额度提醒] 旧记录。", "scope":"pool:warning",
            "created_at":1000, "reset_at":2000, "retain_until":2600, "profile_label":"", "member_names":"",
            "cycles":[{"scope":"short", "reset_at":2000, "text":""}]
        });
        let note: Note = serde_json::from_value(legacy.clone()).unwrap();
        assert!(note.facts.is_none());
        assert_eq!(note.maintenance_payload().unwrap(), legacy);
        let typed = candidate("typed", &[("short", 2000)]);
        assert!(typed.maintenance_payload().unwrap()["facts"].is_object());
    }

    #[test]
    fn quota_window_facts_and_english_text_use_local_dates() {
        let tz = FixedOffset::east_opt(11 * 3600).unwrap();
        let at = |day, hour, minute| tz.with_ymd_and_hms(2026, 12, day, hour, minute, 0).unwrap();
        let now = at(14, 14, 30);
        let runs_out_at = at(14, 14, 51).timestamp();
        let today = Some(at(14, 16, 20).timestamp());
        let tomorrow = Some(at(15, 9, 0).timestamp());
        let later = Some(at(17, 9, 0).timestamp());
        for (state, remaining, reset_at, label, expected) in [
            (
                "runsOut",
                8.0,
                today,
                "5h",
                "5h: At the recent rate, quota will run out around 14:51; quota resets at 16:20.",
            ),
            (
                "exhausted",
                0.0,
                today,
                "5h",
                "5h: Quota exhausted; quota resets at 16:20.",
            ),
            (
                "lasts",
                8.0,
                tomorrow,
                "5h",
                "5h: About 8.0% remaining; quota resets tomorrow at 09:00.",
            ),
            (
                "exhausted",
                0.0,
                later,
                "7d",
                "7d: Quota exhausted; quota resets on 12-17 at 09:00.",
            ),
            (
                "runsOut",
                8.0,
                None,
                "5h",
                "5h: At the recent rate, quota will run out around 14:51.",
            ),
            ("exhausted", 0.0, None, "5h", "5h: Quota exhausted."),
            ("lasts", 8.0, None, "5h", "5h: About 8.0% remaining."),
            (
                "runsOut",
                8.0,
                Some(at(14, 14, 40).timestamp()),
                "5h",
                "5h: About 8.0% remaining; quota resets at 14:40.",
            ),
            (
                "runsOut",
                8.0,
                Some(runs_out_at),
                "5h",
                "5h: About 8.0% remaining; quota resets at 14:51.",
            ),
        ] {
            let window = Window {
                id: label.into(),
                label: None,
                state: "known".into(),
                remaining_percent: Some(remaining),
                reset_at,
                observed_at: Some(now.timestamp()),
                forecast: crate::profile_quota_agents::Forecast {
                    state: state.into(),
                    runs_out_at: (state == "runsOut").then_some(runs_out_at),
                    ..Default::default()
                },
            };
            let facts = window_facts(&window, &tz).unwrap();
            assert_eq!(facts.reset_at.map(|at| at.timestamp()), reset_at);
            let forecast_is_valid = state == "runsOut" && reset_at.is_none_or(|reset| runs_out_at < reset);
            assert_eq!(facts.runs_out_at.map(|at| at.timestamp()), forecast_is_valid.then_some(runs_out_at));
            assert_eq!(window_text(&facts, now.date_naive()), expected);
        }
    }
}

fn has_handoff(id: &str) -> anyhow::Result<bool> {
    let repository = crate::management::v2::agent_bus_state::agent_bus_message_repository()?;
    Ok(repository.snapshot_by_message_id(id)?.is_some())
}

pub fn pass(mut send: impl FnMut(&Note) -> anyhow::Result<()>) -> anyhow::Result<()> {
    let outbox = Outbox::open_default()?;
    let now = chrono::Utc::now().timestamp();
    outbox.prune(now)?;
    outbox.expire_pending(now, has_handoff)?;
    let mode = alert_mode::mode(&outbox)?;
    if mode == Mode::Off {
        return Ok(());
    }
    outbox.drain_authorized(now, &mut send)?;
    // Advisory warm presence probe: idle hosts do not scan sessions or history.
    let asks = crate::asks::store::AskStore::open_default()?;
    let active = asks.project_snapshot(|state| {
        state.presence.iter().any(|(id, p)| {
            super::load::working(
                p.online,
                p.busy,
                p.paused || p.agent_pause.is_some(),
                p.owner_queue + state.waiting_for_target(id).len(),
                false,
            )
        })
    })?;
    if !active {
        return Ok(());
    }
    let members = super::members()?;
    if members.is_empty() {
        return Ok(());
    }
    let profiles = super::profiles()?;
    let active_pools: std::collections::BTreeSet<_> = profiles
        .iter()
        .filter(|a| {
            members
                .iter()
                .any(|m| m.profile == a.id || m.profile == a.name)
        })
        .map(super::pool_id)
        .collect();
    if active_pools.is_empty() {
        return Ok(());
    }
    let directory =
        crate::asks::directory::Directory::load().map_err(|e| anyhow::anyhow!("{}", e.detail))?;
    let roster = crate::asks::directory::Directory::director_snapshot_shared()
        .map_err(|e| anyhow::anyhow!("{}", e.detail))?;
    let history = crate::management::v2::usage::read_quota_history_cached_since(now - 72 * 3600)
        .unwrap_or_default();
    let mut seen = std::collections::BTreeSet::new();
    for account in &profiles {
        let pool = super::pool_id(account);
        if !active_pools.contains(&pool) || !seen.insert(pool) {
            continue;
        }
        let view = super::view(account, &profiles, &members, now, &history)?;
        for (project, authority) in &roster.projects {
            let mut scoped = view.clone();
            let recipient = authority.authorized_director_session.as_str();
            scoped.members.retain(|m| {
                directory
                    .agents
                    .get(&m.id)
                    .is_some_and(|a| a.project.as_deref() == Some(project.as_str()))
                    && directory.may_interact(recipient, &m.id)
                    && directory.same_domain(recipient, &m.id)
            });
            if mode == Mode::Always {
                if let Some(note) = profile_note(&scoped, project.as_str(), recipient, now) {
                    outbox.enqueue_for(&note, now, Some((mode, None)), has_handoff)?;
                }
            } else {
                for window in &scoped.windows {
                    let Some(reset_at) = window.reset_at else { continue };
                    let cycle = alert_mode::Cycle { pool: &scoped.pool_id, window: &window.id, reset_at };
                    if let Some(note) = build_note(&scoped, vec![window], project.as_str(), recipient, now) {
                        outbox.enqueue_for(&note, now, Some((mode, Some(&cycle))), has_handoff)?;
                    }
                }
            }
        }
    }
    outbox.drain_authorized(now, &mut send)
}

fn send_or_hold(note: &Note, send: &impl Fn(&Note) -> anyhow::Result<()>) -> anyhow::Result<()> {
    use crate::maintenance::Store;
    if let Some(_permit) = crate::maintenance::reserve_background_dispatch()? {
        return send(note);
    }
    let Some(store) = Store::configured()? else {
        anyhow::bail!("maintenance admission unavailable");
    };
    hold_note(&store, note)?;
    // The producer keeps its retry until confirmed expiry or a canonical send.
    anyhow::bail!("maintenance_in_progress")
}

fn hold_note(store: &crate::maintenance::Store, note: &Note) -> anyhow::Result<()> {
    use crate::maintenance::inbox::{AccountWindow, Input, Source};
    let window = if note.cycles.is_empty() || note.scope.is_empty() {
        None
    } else {
        // Every persisted scope binds the pool, original window and
        // audience. An aggregate is obsolete once every known cycle resets.
        let resets = note
            .cycles
            .iter()
            .map(|cycle| cycle.reset_at)
            .collect::<Option<Vec<_>>>();
        resets
            .and_then(|resets| resets.into_iter().max())
            .and_then(|reset| chrono::DateTime::from_timestamp(reset, 0))
            .map(|reset_at| AccountWindow {
                account_id: note.scope.clone(),
                window_id: crate::asks::sha256_hex(
                    &serde_json::to_vec(
                        &note
                            .cycles
                            .iter()
                            .map(|cycle| (&cycle.scope, cycle.reset_at))
                            .collect::<Vec<_>>(),
                    )
                    .expect("quota window identity"),
                ),
                reset_at,
            })
    };
    store
        .hold_input(
            &Input {
                source: Source::Quota,
                event_id: note.id.clone(),
                recipient: note.recipient.clone(),
                created_at: chrono::DateTime::from_timestamp(note.created_at, 0)
                    .context("invalid quota notice time")?,
                due_at: None,
                quota_window: window,
                payload: note.maintenance_payload()?,
            },
            chrono::Utc::now(),
        )
        .map(drop)
}

fn release_maintenance(
    send: &impl Fn(&Note) -> anyhow::Result<()>,
    cursor: &mut i64,
) -> anyhow::Result<()> {
    use crate::maintenance::{inbox::Source, Phase, Store};
    let Some(store) = Store::configured()? else {
        return Ok(());
    };
    let Some((scan, op)) = store.begin_source_scan()? else {
        return Ok(());
    };
    if op.phase != Phase::Releasing { return Ok(()); }
    let outbox = Outbox::open_default()?;
    outbox.expire_pending(chrono::Utc::now().timestamp(), has_handoff)?;
    for note in outbox.pending_with_limit(-1, Some(chrono::Utc::now().timestamp()))? {
        hold_note(&store, &note)?;
    }
    store.mark_release_scan(
        op.operation_id,
        crate::maintenance::ReleaseScan::QuotaNotices,
    )?;
    drop(scan);
    store.return_offline_source(Source::Quota)?;
    let claims = store.unsettled_claims(op.operation_id, *cursor, 16)?;
    *cursor = claims.last().map_or(0, |claim| claim.item.ordinal);
    for claim in claims
        .iter()
        .filter(|claim| claim.item.input.source == Source::Quota)
    {
        release_note(&store, &outbox, claim, send)?;
    }
    let Some((item, record)) = store.ready_release_head(
        &op, chrono::Utc::now(), &[Source::Quota],
        |item| crate::agent_bus::maintenance_delivery::live_recipient(&item.input.recipient),
    )?
    else {
        return Ok(());
    };
    if let Some(claim) = store.claim_head(item, record.runtime_generation, chrono::Utc::now())? {
        release_note(&store, &outbox, &claim, send)?;
    }
    Ok(())
}

fn release_note(
    store: &crate::maintenance::Store,
    outbox: &Outbox,
    claim: &crate::maintenance::inbox::Claim,
    send: &impl Fn(&Note) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    use crate::maintenance::inbox::{Settlement, Source};
    let input = &claim.item.input;
    let now = chrono::Utc::now();
    let repo = crate::management::v2::agent_bus_state::agent_bus_message_repository()?;
    let snapshot = repo.snapshot_by_message_id(&input.event_id)?;
    if let Some(snapshot) = &snapshot {
        if snapshot.to_cutex_session_id != input.recipient
            || input.payload["text"].as_str() != Some(snapshot.content.as_str())
        {
            return store.settle_head(claim, Settlement::OutcomeUnknown, now);
        }
        if snapshot.state == "delivered" {
            outbox.mark_sent(&input.event_id, now.timestamp())?;
            return store.settle_head(claim, Settlement::Delivered, now);
        }
        if snapshot
            .error
            .as_ref()
            .is_some_and(|error| error["code"] == "expiredDuringMaintenance")
        {
            outbox.mark_sent(&input.event_id, now.timestamp())?;
            return store.settle_head(claim, Settlement::ExpiredDuringMaintenance, now);
        }
    }
    let note: Note = serde_json::from_value(input.payload.clone())?;
    if snapshot.is_none() {
        if note.expired(now.timestamp()) || input.expired_quota(now) {
            outbox.forget_pending(&input.event_id)?;
            return store.settle_head(claim, Settlement::ExpiredDuringMaintenance, now);
        }
        if !outbox.allowed_to_send(&input.event_id, now.timestamp())? {
            return store.settle_head(claim, Settlement::Transferred, now);
        }
    } else if input.expired_quota(now) && repo.cancel_unfrozen_expired_quota_notice(&input.event_id)? {
        outbox.mark_sent(&input.event_id, now.timestamp())?;
        return store.settle_head(claim, Settlement::ExpiredDuringMaintenance, now);
    }
    if snapshot.as_ref().is_some_and(|snapshot| {
        matches!(
            snapshot.state.as_str(),
            "failed" | "discarded" | "quarantined"
        )
    }) {
        outbox.mark_sent(&input.event_id, now.timestamp())?;
        return store.settle_head(claim, Settlement::Transferred, now);
    }
    if snapshot.is_some()
        && crate::agent_bus::maintenance_delivery::requeue_unsubmitted_message(store, repo, claim, &input.event_id)?
    {
        return Ok(());
    }
    let Some(record) = crate::agent_bus::maintenance_delivery::live_recipient(&input.recipient)?
    else {
        return Ok(());
    };
    let Some(_permit) = store.reserve_claimed_bus_message(
        Source::Quota,
        &input.recipient,
        record.runtime_generation,
        &input.event_id,
        None,
    )?
    else {
        return Ok(());
    };
    if snapshot.is_none() && !outbox.authorized_for_current_window(&input.event_id, chrono::Utc::now().timestamp())? {
        return store.settle_head(claim, Settlement::Transferred, now);
    }
    send(&note)?;
    outbox.mark_sent(&input.event_id, now.timestamp())
}

pub fn spawn(send: impl Fn(&Note) -> anyhow::Result<()> + Send + 'static) -> anyhow::Result<()> {
    std::thread::Builder::new()
        .name("profile-quota-notes".into())
        .spawn(move || {
            let period = std::time::Duration::from_secs(60);
            let mut last_pass = None;
            let mut cursor = 0;
            loop {
                if last_pass.is_none_or(|last: std::time::Instant| last.elapsed() >= period) {
                    if let Err(error) = pass(|note| send_or_hold(note, &send)) {
                        eprintln!("profile quota notes: {error:#}");
                    }
                    last_pass = Some(std::time::Instant::now());
                }
                if let Err(error) = release_maintenance(&send, &mut cursor) {
                    eprintln!("maintenance quota notice: {error:#}");
                }
                let delay = if crate::maintenance::is_configured() {
                    std::time::Duration::from_secs(2)
                } else {
                    period
                };
                std::thread::sleep(delay);
            }
        })
        .context("start profile quota notes")?;
    Ok(())
}

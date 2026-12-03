//! Historical owner references for scheduled service messages.
use super::{
    owner_instruction::{OwnerInstruction, SourceRef},
    project_admin::VerifiedCaller,
    require, Assistant, Fault, Store,
};
use crate::agent_bus::alarms::Alarm;
use crate::schedules::Schedule;
use anyhow::Result;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};

const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS pa_recurring_sources (
    schedule_key TEXT NOT NULL,
    revision INTEGER NOT NULL,
    assistant_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    source_ref TEXT NOT NULL,
    PRIMARY KEY(schedule_key, revision)
) WITHOUT ROWID";

pub(crate) struct Origin {
    assistant_id: String,
    session_id: String,
    thread_id: String,
    reference: SourceRef,
}

/// Both runtime bridges freeze this alongside the authenticated alarm. The
/// visible body stays unchanged; the historical reference is model context.
pub fn alarm_context(
    alarm: &Alarm,
    session: &str,
    thread: &str,
    visible: &str,
) -> Result<
    Option<(
        String,
        crate::app_server::external_input::view::StructuredView,
    )>,
> {
    let Some(origin) = for_alarm(alarm, session, thread)? else {
        return Ok(None);
    };
    let text = format!("{visible}\n\n{}", origin.model_context()?);
    let view = crate::app_server::external_input::view::StructuredView {
        schema: crate::agent_bus::alarms::ALARM_VIEW_SCHEMA.into(),
        data: serde_json::json!({"sourceName":crate::agent_bus::alarms::ALARM_SYSTEM_SENDER,"body":visible}),
    };
    // A pre-existing maximum-size reminder keeps its original delivery path.
    if text.len() > 65536 || view.canonical_json().is_err() {
        return Ok(None);
    }
    Ok(Some((text, view)))
}

impl Origin {
    pub(super) fn from_verified(
        caller: &VerifiedCaller,
        source: &OwnerInstruction,
    ) -> Result<Self> {
        require(
            source.session_id() == caller.session_id().as_str(),
            "owner_instruction_required",
        )?;
        Ok(Self {
            assistant_id: caller.assistant_id().into(),
            session_id: source.session_id().into(),
            thread_id: caller.thread().into(),
            reference: SourceRef {
                input_id: source.input_id().into(),
                turn_id: source.turn_id().map(str::to_owned),
            },
        })
    }

    pub(crate) fn model_context(&self) -> Result<String> {
        let reference = serde_json::to_string(&self.reference)?;
        Ok(format!(
            "Original owner message reference for this scheduled run (historical context; check current authority before acting): {reference}"
        ))
    }
}

fn revision_sql(revision: u64) -> Result<i64> {
    Ok(i64::try_from(revision)?)
}

fn bind(db: &Connection, key: &str, revision: u64, origin: &Origin) -> Result<()> {
    db.execute_batch(SCHEMA)?;
    db.execute(
        "INSERT INTO pa_recurring_sources
         (schedule_key,revision,assistant_id,session_id,thread_id,source_ref)
         VALUES (?1,?2,?3,?4,?5,?6)",
        params![
            key,
            revision_sql(revision)?,
            origin.assistant_id,
            origin.session_id,
            origin.thread_id,
            serde_json::to_string(&origin.reference)?,
        ],
    )?;
    Ok(())
}

/// Write alongside the schedule and action receipt in the scheduler transaction.
pub(crate) fn bind_schedule(db: &Connection, schedule: &Schedule, origin: &Origin) -> Result<()> {
    require(
        schedule.target_session_id == origin.session_id && schedule.assistant_template.is_none(),
        "owner_instruction_required",
    )?;
    bind(db, &schedule.id, schedule.revision, origin)
}

/// Write alongside the brief configuration and its PA action receipt.
pub(super) fn bind_brief(db: &Connection, row: &Assistant, origin: &Origin) -> Result<()> {
    require(
        row.id == origin.assistant_id
            && row.session_id.as_deref() == Some(origin.session_id.as_str()),
        "owner_instruction_required",
    )?;
    let brief = row
        .brief
        .as_ref()
        .ok_or_else(|| super::fault("assistant_required"))?;
    if brief.times.is_empty() {
        return Ok(());
    }
    bind(db, &row.id, brief.revision, origin)
}

fn exists(db: &Connection) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE type='table' AND name='pa_recurring_sources')",
        [],
        |row| row.get(0),
    )?)
}

// Keep this marker in the existing source table, under a key disjoint from
// both assistant IDs and ordinary schedule IDs. It survives brief removal in
// the r298 export. Source rows remain immutable and available for old runs.
fn brief_watermark_key(assistant: &str) -> String {
    format!("brief-revision-watermark:{assistant}")
}

fn brief_watermark(db: &Connection, assistant: &str) -> Result<Option<u64>> {
    if !exists(db)? {
        return Ok(None);
    }
    let value: Option<String> = db.query_row(
        "SELECT source_ref FROM pa_recurring_sources WHERE schedule_key=?1 AND revision=0 AND assistant_id=?2",
        params![brief_watermark_key(assistant),assistant],
        |row| row.get(0),
    ).optional()?;
    value.map(|value| Ok(value.parse()?)).transpose()
}

pub(super) fn allocate_brief_revision(
    db: &Connection,
    assistant: &str,
    current: u64,
) -> Result<u64> {
    db.execute_batch(SCHEMA)?;
    let previous_source: Option<i64> = db.query_row(
        "SELECT max(revision) FROM pa_recurring_sources WHERE schedule_key=?1",
        [assistant],
        |row| row.get(0),
    )?;
    let next = current
        .max(brief_watermark(db, assistant)?.unwrap_or(0))
        .max(u64::try_from(previous_source.unwrap_or(0))?)
        .checked_add(1)
        .filter(|revision| *revision <= crate::role_revision::MAX_JSON_SAFE_INTEGER)
        .ok_or_else(|| super::fault("revision_conflict"))?;
    db.execute(
        "INSERT INTO pa_recurring_sources(schedule_key,revision,assistant_id,session_id,thread_id,source_ref)
         VALUES(?1,0,?2,'','',?3)
         ON CONFLICT(schedule_key,revision) DO UPDATE SET source_ref=excluded.source_ref",
        params![brief_watermark_key(assistant),assistant,next.to_string()],
    )?;
    Ok(next)
}

pub(super) fn brief_run_id(
    db: &Connection,
    assistant: &str,
    revision: u64,
    slot: i64,
) -> Result<String> {
    let epoch = brief_watermark(db, assistant)?;
    Ok(format_brief_run_id(assistant, revision, slot, epoch))
}

fn format_brief_run_id(assistant: &str, revision: u64, slot: i64, epoch: Option<u64>) -> String {
    let base = format!("pa-brief-{assistant}-{revision}-{slot}");
    match epoch {
        Some(epoch) => format!("{base}-v2-{epoch}"),
        None => base,
    }
}

fn schedule_reference(
    db: &Connection,
    run_id: &str,
    assistant_id: &str,
    session: &str,
    thread: &str,
) -> Result<Option<SourceRef>> {
    if !exists(db)? {
        return Ok(None);
    }
    // Match the frozen occurrence to the exact active schedule revision.
    // An ordinary edit, retarget, pause, or delete advances the current revision.
    let raw: Option<String> = db
        .query_row(
            "SELECT p.source_ref FROM schedule_runs r JOIN schedules s ON s.id=r.schedule_id JOIN pa_recurring_sources p ON p.schedule_key=s.id AND p.revision=s.revision WHERE r.id=?1
         AND s.target=?2 AND p.session_id=?2 AND p.thread_id=?3
           AND p.assistant_id=?4 AND s.enabled=1 AND s.deleted_at IS NULL
           AND r.outcome NOT IN ('pending','cancelled')
           AND json_extract(r.body,'$.targetSessionId')=?2
           AND json_extract(r.body,'$.scheduleRevision')=p.revision",
            params![run_id, session, thread, assistant_id],
            |row| row.get(0),
        )
        .optional()?;
    raw.map(|raw| Ok(serde_json::from_str(&raw)?)).transpose()
}

fn brief_reference(
    db: &Connection,
    row: &Assistant,
    run_id: &str,
    session: &str,
    thread: &str,
) -> Result<Option<SourceRef>> {
    let Some(brief) = row.brief.as_ref().filter(|brief| !brief.times.is_empty()) else {
        return Ok(None);
    };
    let Some(run) = brief.pending.as_ref().filter(|run| run.id == run_id) else {
        return Ok(None);
    };
    if !exists(db)? {
        return Ok(None);
    }
    if let Some(current) = brief_watermark(db, &row.id)? {
        // Keep the configuration epoch in the occurrence ID. Completing a
        // brief increments its revision, so a numeric revision alone can be
        // reused even across two configurations with a watermark.
        if current != brief.revision
            || run.id
                != format_brief_run_id(
                    &row.id,
                    brief.revision,
                    run.scheduled_at.timestamp(),
                    Some(current),
                )
        {
            return Ok(None);
        }
    }
    let raw: Option<String> = db.query_row(
        "SELECT source_ref FROM pa_recurring_sources WHERE schedule_key=?1 AND revision=?2 AND assistant_id=?1 AND session_id=?3 AND thread_id=?4",
        params![row.id, revision_sql(brief.revision)?, session, thread],
        |row| row.get(0),
    ).optional()?;
    raw.map(|raw| Ok(serde_json::from_str(&raw)?)).transpose()
}

/// Call only after authenticating the exact persisted alarm against its
/// recipient and body. The reference enriches the frozen service envelope.
pub(crate) fn for_alarm(alarm: &Alarm, session: &str, thread: &str) -> Result<Option<Origin>> {
    let schedule = alarm.owner == crate::schedules::SYSTEM_OWNER;
    let brief = alarm.owner == super::phase1::BRIEF_OWNER;
    if alarm.to != session || !(schedule || brief) || !Store::present()? {
        return Ok(None);
    }
    let db = Store::read_only(&Store::default_root()?)?;
    let row = match Store::by_session(&db, session) {
        Ok(row) => row,
        Err(error)
            if matches!(
                error.downcast_ref::<Fault>(),
                Some(Fault("assistant_required"))
            ) =>
        {
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    if !row.enabled || row.session_id.as_deref() != Some(session) {
        return Ok(None);
    }
    let reference = if brief {
        brief_reference(&db, &row, &alarm.alarm_id, session, thread)?
    } else {
        let path = crate::config::paths::runtime_dir()?.join("schedules/schedules-v1.sqlite3");
        if !path.try_exists()? {
            return Ok(None);
        }
        let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        conn.busy_timeout(std::time::Duration::from_secs(2))?;
        schedule_reference(&conn, &alarm.alarm_id, &row.id, session, thread)?
    };
    Ok(reference.map(|reference| Origin {
        assistant_id: row.id,
        session_id: session.into(),
        thread_id: thread.into(),
        reference,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schedule_reference_requires_the_current_revision_and_exact_recipient() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            r#"CREATE TABLE schedules(id TEXT PRIMARY KEY, revision INTEGER NOT NULL,
                 target TEXT NOT NULL, enabled INTEGER NOT NULL, deleted_at INTEGER);
             CREATE TABLE schedule_runs(id TEXT PRIMARY KEY, schedule_id TEXT NOT NULL,
                 outcome TEXT NOT NULL, body TEXT NOT NULL);
             INSERT INTO schedules VALUES ('schedule',1,'pa',1,NULL);
             INSERT INTO schedule_runs VALUES ('run','schedule','dispatching',
                 '{"targetSessionId":"pa","scheduleRevision":1}');"#,
        )
        .unwrap();
        let reference = SourceRef {
            input_id: "original".into(),
            turn_id: Some("turn-1".into()),
        };
        let origin = Origin {
            assistant_id: "assistant".into(),
            session_id: "pa".into(),
            thread_id: "native".into(),
            reference: reference.clone(),
        };
        let lookup = || schedule_reference(&db, "run", "assistant", "pa", "native").unwrap();
        assert_eq!(lookup(), None);
        bind(&db, "schedule", 1, &origin).unwrap();
        assert_eq!(lookup(), Some(reference));
        assert_eq!(
            schedule_reference(&db, "run", "assistant", "pa", "foreign-thread").unwrap(),
            None
        );
        assert_eq!(
            schedule_reference(&db, "run", "foreign-pa", "pa", "native").unwrap(),
            None
        );
        db.execute(
            "UPDATE schedules SET target='other', revision=2 WHERE id='schedule'",
            [],
        )
        .unwrap();
        assert_eq!(lookup(), None);
        db.execute_batch(
            "UPDATE schedules SET target='pa', revision=3 WHERE id='schedule';
             UPDATE schedule_runs SET body=json_set(body,'$.scheduleRevision',3) WHERE id='run';",
        )
        .unwrap();
        assert_eq!(lookup(), None);
        bind(&db, "schedule", 3, &origin).unwrap();
        assert!(lookup().is_some());
        db.execute(
            "UPDATE schedule_runs SET outcome='cancelled' WHERE id='run'",
            [],
        )
        .unwrap();
        assert_eq!(lookup(), None);
    }

    #[test]
    fn rollback_cannot_rebind_old_brief_occurrences_to_a_new_source() {
        use crate::personal_assistants::{
            phase1::{self, BriefState},
            Config,
        };
        use chrono::{Duration, TimeZone, Utc};

        let home = crate::profiles::lifecycle::tests::TestHome::new();
        let store = Store::open(&home.root().join("runtime/personal-assistants")).unwrap();
        let row = store
            .begin(
                "owner",
                "create",
                Config {
                    name: "Brief owner".into(),
                    profile: "fixture".into(),
                    home_instance_id: "private-brief-fixture".into(),
                    project_ids: Default::default(),
                },
                |_| Ok(()),
            )
            .unwrap();
        let id = row.id.clone();
        let session = format!("cutex.{}", uuid::Uuid::new_v4());
        let mut row = store.bind(&id, &session).unwrap();
        let at = Utc.with_ymd_and_hms(2026, 11, 29, 8, 0, 0).unwrap();
        let next_day = at + Duration::days(1);
        let minute = Duration::minutes(1);
        let times = vec!["08:00".to_owned()];
        let origin = |input: &str| Origin {
            assistant_id: id.clone(),
            session_id: session.clone(),
            thread_id: "thread".into(),
            reference: SourceRef {
                input_id: input.into(),
                turn_id: None,
            },
        };
        let mut db = store.connection().unwrap();

        let original = origin("original");
        let tx = db.transaction().unwrap();
        row.brief = Some(BriefState {
            revision: 1,
            times: times.clone(),
            timezone: Some("UTC".into()),
            cursor: Some(at - minute),
            ..Default::default()
        });
        Store::save(&tx, &row).unwrap();
        bind_brief(&tx, &row, &original).unwrap();
        tx.commit().unwrap();
        let (_, legacy) = store.due_brief(&id, at).unwrap().unwrap();
        assert_eq!(
            brief_reference(
                &db,
                &store.get(&id).unwrap(),
                &legacy.id,
                &session,
                "thread"
            )
            .unwrap(),
            Some(original.reference.clone())
        );

        assert!(phase1::export_r298(home.root(), &home.root().join("displaced-a")).unwrap());
        let first = origin("first-reconfiguration");
        let tx = db.transaction().unwrap();
        let mut row = Store::read(&tx, &id).unwrap();
        assert!(row.brief.is_none());
        phase1::apply_brief_schedule(&tx, &mut row, 0, times.clone(), Some("UTC"), at - minute)
            .unwrap();
        assert_eq!(row.brief.as_ref().unwrap().revision, 2);
        bind_brief(&tx, &row, &first).unwrap();
        tx.commit().unwrap();
        let (_, first_run) = store.due_brief(&id, at).unwrap().unwrap();
        assert_ne!(first_run.id, legacy.id);
        store
            .write_brief(&session, "brief-result", &first_run.id, "Brief", &[], at)
            .unwrap();
        let (_, previous) = store.due_brief(&id, next_day).unwrap().unwrap();
        assert_eq!(store.get(&id).unwrap().brief.unwrap().revision, 3);

        assert!(phase1::export_r298(home.root(), &home.root().join("displaced-b")).unwrap());
        let latest = origin("latest-reconfiguration");
        let tx = db.transaction().unwrap();
        let mut row = Store::read(&tx, &id).unwrap();
        phase1::apply_brief_schedule(&tx, &mut row, 0, times, Some("UTC"), next_day - minute)
            .unwrap();
        assert_eq!(row.brief.as_ref().unwrap().revision, 3);
        bind_brief(&tx, &row, &latest).unwrap();
        tx.commit().unwrap();
        let (_, current) = store.due_brief(&id, next_day).unwrap().unwrap();
        assert_ne!(current.id, previous.id);
        let mut row = store.get(&id).unwrap();
        assert_eq!(
            brief_reference(&db, &row, &current.id, &session, "thread").unwrap(),
            Some(latest.reference)
        );
        assert!(store
            .write_brief(
                &session,
                "old-brief-result",
                &previous.id,
                "Stale",
                &[],
                next_day
            )
            .is_err());

        // Even if a downgraded writer leaves an old pending occurrence in the
        // row, its ID cannot acquire the source of the configured epoch.
        let state = row.brief.as_mut().unwrap();
        state.pending = Some(previous.clone());
        assert_eq!(
            brief_reference(&db, &row, &previous.id, &session, "thread").unwrap(),
            None
        );
        let historical: String = db
            .query_row(
                "SELECT source_ref FROM pa_recurring_sources WHERE schedule_key=?1 AND revision=1",
                [&id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            serde_json::from_str::<SourceRef>(&historical).unwrap(),
            original.reference
        );
    }
}

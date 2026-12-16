//! PA recurring submission health. No notification or runtime I/O under a writer.
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};

pub(crate) const MAX_TRANSIENT_FAILURES: u32 = 3;
const MAX_CAUSES: usize = 8;
const PENDING_KEEP: i64 = 32;
pub(crate) const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS pa_recurring_health (
    source_key TEXT PRIMARY KEY, body TEXT NOT NULL
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS pa_recurring_health_notices (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, source_key TEXT NOT NULL,
    event_sequence INTEGER NOT NULL, retry_at INTEGER NOT NULL, body TEXT NOT NULL,
    UNIQUE(source_key,event_sequence)
);
CREATE INDEX IF NOT EXISTS pa_recurring_health_pending ON pa_recurring_health_notices(retry_at,seq);";

/// Submission evidence is intentionally separate from execution and owner receipt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmissionEvidence {
    pub dispatch_attempted_at: DateTime<Utc>,
    pub alarm_recorded_at: Option<DateTime<Utc>>,
    pub director_request_admitted_at: Option<DateTime<Utc>>,
    pub bus_queued_observed_at: Option<DateTime<Utc>>,
    pub execution_started_at: Option<DateTime<Utc>>,
    pub owner_received_at: Option<DateTime<Utc>>,
}

impl SubmissionEvidence {
    pub(crate) fn attempted(at: DateTime<Utc>) -> Self {
        Self {
            dispatch_attempted_at: at,
            alarm_recorded_at: None,
            director_request_admitted_at: None,
            bus_queued_observed_at: None,
            execution_started_at: None,
            owner_received_at: None,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Health {
    pub source_revision: u64,
    pub event_sequence: u64,
    pub unresolved: bool,
    pub causes: Vec<String>,
    pub last_cause: Option<String>,
    pub last_detail: Option<String>,
    pub failed_at: Option<DateTime<Utc>>,
    pub last_submission_at: Option<DateTime<Utc>>,
}

/// Constructed by a scheduler/brief transaction, never deserialized from tool args.
pub(crate) struct Source {
    pub key: String,
    pub revision: u64,
    pub session: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum HealthEvent {
    Failed,
    SubmissionRecovered,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HealthNotice {
    pub source_key: String,
    pub source_revision: u64,
    pub event_sequence: u64,
    pub session: String,
    pub event: HealthEvent,
    pub cause: String,
    pub run_id: String,
    pub at: DateTime<Utc>,
    #[serde(default)]
    pub older_pending_changes_coalesced: u64,
}

impl HealthNotice {
    pub(crate) fn kind(&self) -> &'static str {
        match self.event {
            HealthEvent::Failed => "assistantRecurringFailed",
            HealthEvent::SubmissionRecovered => "assistantRecurringRecovered",
        }
    }

    pub(crate) fn text(&self) -> String {
        let status = match self.event {
            HealthEvent::Failed => "周期任务提交失败 / Recurring submission failed",
            HealthEvent::SubmissionRecovered => {
                "周期任务提交已恢复 / Recurring submission recovered"
            }
        };
        let coalesced = if self.older_pending_changes_coalesced > 0 {
            format!(
                "\nEarlier pending status changes coalesced: {}",
                self.older_pending_changes_coalesced
            )
        } else {
            String::new()
        };
        format!("{status}: {} (revision {}).\n{}\nRun: {}. This records submission, not task success or owner receipt.{coalesced}",
            self.source_key,self.source_revision,cause_message(self.event,&self.cause),self.run_id)
    }
}

fn cause_message(event: HealthEvent, cause: &str) -> &'static str {
    if event == HealthEvent::SubmissionRecovered {
        return "提交已重新保存，执行和主人收到仍待各自回执。 / Submission recorded again; execution and owner receipt remain unverified.";
    }
    match cause.split_once(':').map(|(_, kind)| kind) {
        Some("targetAbsent") => "目标智能体不存在。 / The target agent is unavailable.",
        Some("targetArchived") => "目标智能体已归档。 / The target agent is archived.",
        Some("targetForeignHost") => "目标位于其他主机。 / The target is on another host.",
        Some("io:TimedOut") => "提交超时。 / The submission timed out.",
        Some("registration_busy") => "会话正在完成另一项操作。 / The session is settling another operation.",
        Some("runtime_connection_timeout") => "连接运行时超时。 / The runtime connection timed out.",
        Some("runtime_start_failed") => "运行时启动失败。 / The runtime failed to start.",
        Some("runtime_permission_profile_mismatch") => {
            "会话权限与已批准的设置不一致。请在智能体会话中核对权限设置，并手动启动运行时。 / The thread permissions differ from the approved settings. Review the agent’s permissions and start its runtime manually."
        }
        Some("owner_start_required") => {
            "当前设置需要主人启动一次。请打开智能体会话并启动运行时。 / The current settings require an owner start. Open the agent’s conversation and start its runtime."
        }
        Some("io:PermissionDenied") => "提交权限不足。 / Submission access was denied.",
        Some("confirmation_stale" | "director_changed" | "project_outside_scope") => {
            "授权需要重新核对。 / Authorization needs review."
        }
        _ => match cause.split_once(':').map(|(stage, _)| stage) {
            Some("runtimeOnline") => {
                "启动或连接暂不可用。 / Starting or connecting is temporarily unavailable."
            }
            Some("templateAdmission") => {
                "项目请求暂时无法入队。 / The project request could not be admitted."
            }
            _ => "提交暂时无法完成。 / The submission could not be completed.",
        },
    }
}

pub(crate) fn read(conn: &Connection, key: &str) -> Result<Option<Health>> {
    conn.query_row(
        "SELECT body FROM pa_recurring_health WHERE source_key=?1",
        [key],
        |row| row.get::<_, String>(0),
    )
    .optional()?
    .map(|body| Ok(serde_json::from_str(&body)?))
    .transpose()
}

fn current(tx: &Transaction<'_>, source: &Source) -> Result<Health> {
    let mut health = read(tx, &source.key)?.unwrap_or_default();
    if health.source_revision != source.revision {
        // A changed configuration is unknown, never an inferred recovery. Keep
        // the notification sequence monotonic across revisions and deletions.
        health = Health {
            source_revision: source.revision,
            event_sequence: health.event_sequence,
            ..Health::default()
        };
    }
    Ok(health)
}

fn save(tx: &Transaction<'_>, source: &Source, health: &Health) -> Result<()> {
    tx.execute(
        "INSERT INTO pa_recurring_health(source_key,body) VALUES(?1,?2)
        ON CONFLICT(source_key) DO UPDATE SET body=excluded.body",
        params![source.key, serde_json::to_string(health)?],
    )?;
    Ok(())
}
pub(crate) fn reset_configuration(tx: &Transaction<'_>, source: &Source) -> Result<()> {
    save(tx, source, &current(tx, source)?)
}

fn enqueue(
    tx: &Transaction<'_>,
    source: &Source,
    health: &mut Health,
    event: HealthEvent,
    cause: &str,
    _detail: &str,
    run: &str,
    now: DateTime<Utc>,
) -> Result<()> {
    health.event_sequence = health
        .event_sequence
        .checked_add(1)
        .context("recurring health sequence overflow")?;
    let sequence = i64::try_from(health.event_sequence)?;
    let mut notice = HealthNotice {
        source_key: source.key.clone(),
        source_revision: source.revision,
        event_sequence: health.event_sequence,
        session: source.session.clone(),
        event,
        cause: cause.into(),
        run_id: run.into(),
        at: now,
        older_pending_changes_coalesced: 0,
    };
    let retry_at=tx.query_row("SELECT coalesce(max(retry_at),?2) FROM pa_recurring_health_notices WHERE source_key=?1",
        params![source.key,now.timestamp()],|row|row.get::<_,i64>(0))?.max(now.timestamp());
    tx.execute("INSERT INTO pa_recurring_health_notices(source_key,event_sequence,retry_at,body) VALUES(?1,?2,?3,?4)",
        params![source.key,sequence,retry_at,serde_json::to_string(&notice)?])?;
    // Retain bounded pending status, not an unbounded queue of obsolete episodes
    // while the owner's notification store is unavailable. Run history remains.
    let removed=tx.execute("DELETE FROM pa_recurring_health_notices WHERE seq IN
        (SELECT seq FROM pa_recurring_health_notices WHERE source_key=?1 ORDER BY event_sequence DESC LIMIT -1 OFFSET ?2)",
        params![source.key,PENDING_KEEP])?;
    if removed > 0 {
        notice.older_pending_changes_coalesced = removed as u64;
        tx.execute("UPDATE pa_recurring_health_notices SET body=?1 WHERE source_key=?2 AND event_sequence=?3",
            params![serde_json::to_string(&notice)?,source.key,sequence])?;
    }
    Ok(())
}

pub(crate) fn failed(
    tx: &Transaction<'_>,
    source: &Source,
    cause: &str,
    detail: &str,
    run: &str,
    now: DateTime<Utc>,
) -> Result<()> {
    let mut health = current(tx, source)?;
    if !health.unresolved {
        health.causes.clear();
        health.failed_at = Some(now);
    }
    health.unresolved = true;
    // Typed causes are bounded further for a long unresolved incident. A -> B
    // -> A is still one notice for A until a real submission has recovered.
    let cause =
        if health.causes.len() >= MAX_CAUSES && !health.causes.iter().any(|seen| seen == cause) {
            "other"
        } else {
            cause
        };
    if !health.causes.iter().any(|seen| seen == cause) {
        health.causes.push(cause.into());
        enqueue(
            tx,
            source,
            &mut health,
            HealthEvent::Failed,
            cause,
            detail,
            run,
            now,
        )?;
    }
    health.last_cause = Some(cause.into());
    health.last_detail = Some(detail.chars().take(2048).collect());
    save(tx, source, &health)
}

pub(crate) fn submitted(
    tx: &Transaction<'_>,
    source: &Source,
    run: &str,
    now: DateTime<Utc>,
) -> Result<()> {
    let mut health = current(tx, source)?;
    if health.unresolved {
        enqueue(
            tx,
            source,
            &mut health,
            HealthEvent::SubmissionRecovered,
            "submissionRecovered",
            "A submission was durably recorded. Execution and owner receipt remain unverified.",
            run,
            now,
        )?;
    }
    health.unresolved = false;
    health.last_submission_at = Some(now);
    save(tx, source, &health)
}

pub(crate) fn deliver(
    conn: &Connection,
    now: DateTime<Utc>,
    mut send: impl FnMut(&HealthNotice) -> Result<()>,
) -> Result<()> {
    let pending = {
        let mut query=conn.prepare("SELECT n.seq,n.source_key,n.event_sequence,n.body FROM pa_recurring_health_notices n WHERE n.retry_at<=?1
            AND n.event_sequence=(SELECT min(p.event_sequence) FROM pa_recurring_health_notices p WHERE p.source_key=n.source_key)
            ORDER BY n.retry_at,n.seq LIMIT 16")?;
        let rows = query
            .query_map([now.timestamp()], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows
    };
    for (sequence, source, event_sequence, body) in pending {
        let notice: HealthNotice = match serde_json::from_str::<HealthNotice>(&body) {
            Ok(notice)
                if notice.source_key == source
                    && i64::try_from(notice.event_sequence).ok() == Some(event_sequence) =>
            {
                notice
            }
            _ => {
                eprintln!("Malformed recurring health notice removed: row {sequence}");
                conn.execute(
                    "DELETE FROM pa_recurring_health_notices WHERE seq=?1",
                    [sequence],
                )?;
                continue;
            }
        };
        match send(&notice) {
            Ok(()) => {
                conn.execute(
                    "DELETE FROM pa_recurring_health_notices WHERE seq=?1",
                    [sequence],
                )?;
            }
            Err(error) => {
                eprintln!("Personal Assistant recurring health notice deferred: {error:#}");
                conn.execute(
                    "UPDATE pa_recurring_health_notices SET retry_at=max(retry_at,?1) WHERE source_key=?2",
                    params![now.timestamp() + 60, source],
                )?;
            }
        }
    }
    Ok(())
}

pub(crate) fn send_owner_notice(notice: &HealthNotice) -> Result<()> {
    use crate::owner_notify::store::{Level, NewNotification, OwnerNotifyStore};
    let store = OwnerNotifyStore::open_default()?;
    let (settings, evaluator) = crate::notification_levels::Evaluator::current_with_owner();
    store.recurring_health_once(
        notice,
        NewNotification {
            agent_id: notice.session.clone(),
            agent_name: None,
            text: notice.text(),
            level: Level::Info,
            needs_reply: false,
            delegation: None,
            job: None,
            turn_id: None,
        },
        &settings,
        &evaluator,
        notice.at,
    )?;
    crate::management::v2::owner_notify::publish_pending_notices(&store);
    Ok(())
}

pub(crate) fn is_pa_schedule(conn: &Connection, run: &crate::schedules::Run) -> Result<bool> {
    if run.assistant_template.is_some() {
        return Ok(true);
    }
    let exists = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='pa_recurring_sources')",
        [],
        |row| row.get::<_, bool>(0),
    )?;
    if !exists {
        return Ok(false);
    }
    Ok(conn.query_row("SELECT EXISTS(SELECT 1 FROM pa_recurring_sources WHERE schedule_key=?1 AND revision=?2 AND session_id=?3)",
        params![run.schedule_id,i64::try_from(run.schedule_revision)?,run.target_session_id],|row|row.get(0))?)
}

pub(crate) fn cause(stage: &str, error: &anyhow::Error) -> String {
    if let Some(reason) = error.downcast_ref::<crate::schedules::runtime::RuntimeOnlineFailure>() {
        return format!("{stage}:{}", reason.code());
    }
    if let Some(fault) = error.downcast_ref::<super::Fault>() {
        return format!("{stage}:{}", fault.0);
    }
    if let Some(io) = error.downcast_ref::<std::io::Error>() {
        return format!("{stage}:io:{:?}", io.kind());
    }
    if let Some(crate::schedules::runtime::Unavailable(reason)) =
        error.downcast_ref::<crate::schedules::runtime::Unavailable>()
    {
        let code = match reason.as_str() {
            "target agent is absent" => "targetAbsent",
            "target agent is archived" => "targetArchived",
            "target belongs to another host" => "targetForeignHost",
            _ => "targetUnavailable",
        };
        return format!("{stage}:{code}");
    }
    if error.is::<rusqlite::Error>() {
        return format!("{stage}:database");
    }
    format!("{stage}:transient")
}

pub(crate) fn held(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause.is::<crate::schedules::runtime::Paused>()
            || cause.is::<crate::schedules::runtime::OwnerStopped>()
            || cause.is::<crate::agent_management::AutomaticRuntimeStartOwnerStopped>()
            || cause.to_string().starts_with("ownerStopped:")
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn now() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 11, 29, 9, 0, 0).unwrap()
    }
    fn source(key: &str) -> Source {
        Source {
            key: key.into(),
            revision: 1,
            session: "cutex.health-test".into(),
        }
    }
    fn db() -> Connection {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(SCHEMA).unwrap();
        db
    }
    fn count(db: &Connection) -> i64 {
        db.query_row(
            "SELECT count(*) FROM pa_recurring_health_notices",
            [],
            |row| row.get(0),
        )
        .unwrap()
    }

    #[test]
    fn recurring_health_deduplicates_a_b_a_until_real_submission_recovery() {
        let mut db = db();
        for cause in ["offline", "offline", "auth", "offline"] {
            let tx = db.transaction().unwrap();
            failed(&tx, &source("brief:one"), cause, "failure", "run", now()).unwrap();
            tx.commit().unwrap();
        }
        assert_eq!(count(&db), 2);
        let before = read(&db, "brief:one").unwrap().unwrap();
        assert!(before.unresolved && before.last_submission_at.is_none());
        for _ in 0..2 {
            let tx = db.transaction().unwrap();
            submitted(&tx, &source("brief:one"), "next", now()).unwrap();
            tx.commit().unwrap();
        }
        assert_eq!(count(&db), 3);
        assert!(!read(&db, "brief:one").unwrap().unwrap().unresolved);
        let tx = db.transaction().unwrap();
        failed(
            &tx,
            &source("brief:one"),
            "offline",
            "again",
            "third",
            now(),
        )
        .unwrap();
        tx.commit().unwrap();
        assert_eq!(count(&db), 4);
    }

    #[test]
    fn recurring_health_rollback_and_failed_delivery_do_not_lose_or_starve_notices() {
        let mut db = db();
        {
            let tx = db.transaction().unwrap();
            failed(&tx, &source("rolled-back"), "cause", "detail", "run", now()).unwrap();
        }
        assert_eq!(count(&db), 0);
        assert!(read(&db, "rolled-back").unwrap().is_none());
        for key in ["broken", "good"] {
            let tx = db.transaction().unwrap();
            failed(&tx, &source(key), "cause", "detail", "run", now()).unwrap();
            tx.commit().unwrap();
        }
        let mut delivered = Vec::new();
        deliver(&db, now(), |notice| {
            // No statement or writer is held across a cross-store callback.
            assert!(db.is_autocommit());
            if notice.source_key == "broken" {
                anyhow::bail!("notification store unavailable");
            }
            delivered.push(notice.source_key.clone());
            Ok(())
        })
        .unwrap();
        assert_eq!(delivered, ["good"]);
        assert_eq!(count(&db), 1);
        deliver(&db, now(), |_| panic!("retry backoff must hold")).unwrap();
        deliver(&db, now() + chrono::Duration::seconds(60), |_| Ok(())).unwrap();
        assert_eq!(count(&db), 0);
    }

    #[test]
    fn recurring_health_bounds_causes_and_pending_history_without_claiming_owner_receipt() {
        let mut db = db();
        for index in 0..30 {
            let tx = db.transaction().unwrap();
            failed(
                &tx,
                &source("one"),
                &format!("cause-{index}"),
                "detail",
                "run",
                now(),
            )
            .unwrap();
            tx.commit().unwrap();
        }
        assert_eq!(
            read(&db, "one").unwrap().unwrap().causes.len(),
            MAX_CAUSES + 1
        );
        for _ in 0..40 {
            let tx = db.transaction().unwrap();
            submitted(&tx, &source("one"), "run", now()).unwrap();
            failed(&tx, &source("one"), "offline", "again", "run", now()).unwrap();
            tx.commit().unwrap();
        }
        assert_eq!(count(&db), PENDING_KEEP);
        let mut evidence = SubmissionEvidence::attempted(now());
        evidence.alarm_recorded_at = Some(now());
        let value = serde_json::to_value(evidence).unwrap();
        assert!(
            value["ownerReceivedAt"].is_null()
                && value["executionStartedAt"].is_null()
                && value["busQueuedObservedAt"].is_null()
        );
    }

    #[test]
    fn recurring_health_notification_receipt_survives_delete_and_reopen() {
        use crate::owner_notify::store::{Level, NewNotification, OwnerNotifyStore};
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        let root = home.root().join("runtime/owner-notify-health");
        let store = OwnerNotifyStore::at(&root);
        let settings = crate::config::owner_notify::OwnerNotifySettings::default();
        let evaluator = crate::notification_levels::Evaluator::with_owner(&settings);
        let mut notice = HealthNotice {
            source_key: "brief:one".into(),
            source_revision: 1,
            event_sequence: 1,
            session: "cutex.health-test".into(),
            event: HealthEvent::Failed,
            cause: "offline".into(),
            run_id: "run".into(),
            at: now(),
            older_pending_changes_coalesced: 0,
        };
        let new = |notice: &HealthNotice| NewNotification {
            agent_id: notice.session.clone(),
            agent_name: None,
            text: notice.text(),
            level: Level::Info,
            needs_reply: false,
            delegation: None,
            job: None,
            turn_id: None,
        };
        assert!(store
            .recurring_health_once(&notice, new(&notice), &settings, &evaluator, now())
            .unwrap());
        let id = store
            .snapshot()
            .unwrap()
            .notifications
            .keys()
            .next()
            .unwrap()
            .clone();
        store
            .with_state(|state| state.delete(&notice.session, &id).unwrap())
            .unwrap();
        let reopened = OwnerNotifyStore::at(&root);
        assert!(!reopened
            .recurring_health_once(&notice, new(&notice), &settings, &evaluator, now())
            .unwrap());
        assert!(reopened.snapshot().unwrap().notifications.is_empty());
        notice.event_sequence = 2;
        notice.event = HealthEvent::SubmissionRecovered;
        assert!(reopened
            .recurring_health_once(&notice, new(&notice), &settings, &evaluator, now())
            .unwrap());
        notice.event_sequence = 1;
        assert!(!reopened
            .recurring_health_once(&notice, new(&notice), &settings, &evaluator, now())
            .unwrap());
        assert_eq!(reopened.snapshot().unwrap().notifications.len(), 1);
    }

    #[test]
    fn recurring_health_preserves_source_order_when_the_first_event_is_delayed() {
        let mut db = db();
        let tx = db.transaction().unwrap();
        failed(
            &tx,
            &source("one"),
            "offline",
            "private diagnostics",
            "run",
            now(),
        )
        .unwrap();
        submitted(&tx, &source("one"), "run", now()).unwrap();
        tx.commit().unwrap();
        let mut observed = Vec::new();
        deliver(&db, now(), |notice| {
            observed.push(notice.event_sequence);
            anyhow::bail!("defer first")
        })
        .unwrap();
        assert_eq!(observed, [1]);
        deliver(&db, now(), |_| {
            panic!("second event must not overtake its delayed predecessor")
        })
        .unwrap();
        deliver(&db, now() + chrono::Duration::seconds(60), |notice| {
            observed.push(notice.event_sequence);
            Ok(())
        })
        .unwrap();
        deliver(&db, now() + chrono::Duration::seconds(60), |notice| {
            observed.push(notice.event_sequence);
            Ok(())
        })
        .unwrap();
        assert_eq!(observed, [1, 1, 2]);
        assert_eq!(count(&db), 0);
    }

    #[test]
    fn recurring_health_bad_notice_does_not_block_other_sources_and_public_text_is_fixed() {
        let mut db = db();
        for key in ["bad", "good"] {
            let tx = db.transaction().unwrap();
            failed(
                &tx,
                &source(key),
                "runtimeOnline:transient",
                "private path C:/secret/profile and internal error chain",
                "run",
                now(),
            )
            .unwrap();
            tx.commit().unwrap();
        }
        db.execute(
            "UPDATE pa_recurring_health_notices SET body='not JSON' WHERE source_key='bad'",
            [],
        )
        .unwrap();
        let mut delivered = Vec::new();
        deliver(&db, now(), |notice| {
            let text = notice.text();
            assert!(!text.contains("secret") && !text.contains("internal error chain"));
            assert!(text.contains("启动或连接暂不可用"));
            assert!(!serde_json::to_string(notice).unwrap().contains("secret"));
            delivered.push(notice.source_key.clone());
            Ok(())
        })
        .unwrap();
        assert_eq!(delivered, ["good"]);
        assert_eq!(count(&db), 0);
        assert!(read(&db, "good")
            .unwrap()
            .unwrap()
            .last_detail
            .unwrap()
            .contains("C:/secret"));
        assert_eq!(
            cause(
                "runtimeOnline",
                &anyhow::anyhow!("file /private/one failed")
            ),
            cause(
                "runtimeOnline",
                &anyhow::anyhow!("file D:/private/two failed")
            )
        );
    }
}

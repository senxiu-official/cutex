//! Additive brief submission data; never embedded in the legacy strict records.
use super::recurring_health::SubmissionEvidence;
use anyhow::Result;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};

pub(super) const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS pa_recurring_brief_runs (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, assistant_id TEXT NOT NULL,
    run_id TEXT NOT NULL, alarm_ms INTEGER, body TEXT NOT NULL,
    UNIQUE(assistant_id,run_id)
);
CREATE INDEX IF NOT EXISTS pa_recurring_brief_recent ON pa_recurring_brief_runs(assistant_id,seq DESC);
CREATE INDEX IF NOT EXISTS pa_recurring_brief_submitted ON pa_recurring_brief_runs(assistant_id,alarm_ms DESC,seq DESC) WHERE alarm_ms IS NOT NULL;";

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Metadata {
    pub transient_failures: u32,
    pub submission_refused: bool,
    pub receipt_pending: bool,
    pub submission_evidence: Option<SubmissionEvidence>,
    pub last_error: Option<String>,
}

pub(super) fn read(conn: &Connection, assistant: &str, run: &str) -> Result<Metadata> {
    let body = conn
        .query_row(
            "SELECT body FROM pa_recurring_brief_runs WHERE assistant_id=?1 AND run_id=?2",
            params![assistant, run],
            |row| row.get::<_, String>(0),
        )
        .optional()?;
    Ok(body
        .map(|body| serde_json::from_str(&body))
        .transpose()?
        .unwrap_or_default())
}

pub(super) fn save(
    tx: &Transaction<'_>,
    assistant: &str,
    run: &str,
    metadata: &Metadata,
) -> Result<()> {
    tx.execute("INSERT INTO pa_recurring_brief_runs(assistant_id,run_id,alarm_ms,body) VALUES(?1,?2,?3,?4)
        ON CONFLICT(assistant_id,run_id) DO UPDATE SET alarm_ms=excluded.alarm_ms,body=excluded.body",
        params![assistant,run,metadata.submission_evidence.as_ref().and_then(|e|e.alarm_recorded_at).map(|at|at.timestamp_millis()),serde_json::to_string(metadata)?])?;
    tx.execute("DELETE FROM pa_recurring_brief_runs WHERE seq IN
        (SELECT seq FROM pa_recurring_brief_runs WHERE assistant_id=?1 ORDER BY seq DESC LIMIT -1 OFFSET 128)",[assistant])?;
    Ok(())
}

pub(super) fn latest_evidence(
    conn: &Connection,
    assistant: &str,
) -> Result<Option<SubmissionEvidence>> {
    let body=conn.query_row("SELECT body FROM pa_recurring_brief_runs WHERE assistant_id=?1 AND alarm_ms IS NOT NULL ORDER BY alarm_ms DESC,seq DESC LIMIT 1",
        [assistant],|row|row.get::<_,String>(0)).optional()?;
    Ok(body
        .map(|body| serde_json::from_str::<Metadata>(&body))
        .transpose()?
        .and_then(|meta| meta.submission_evidence))
}

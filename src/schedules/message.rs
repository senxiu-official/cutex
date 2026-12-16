use super::{Run, SYSTEM_OWNER};
use crate::agent_bus::alarms::{Alarm, ALARM_SYSTEM_SENDER, ALARM_VIEW_SCHEMA};
use crate::app_server::external_input::view::StructuredView;
use anyhow::{ensure, Context};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

const CODE: &str = "scheduled_task";

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ScheduleFacts {
    code: String,
    schedule_id: String,
    run_id: String,
    scheduled_at: DateTime<Utc>,
}

fn header(at: DateTime<Utc>) -> String {
    format!("[{CODE}] Originally scheduled for {} (UTC).\n\n", at.to_rfc3339())
}

pub(super) fn delivery_message(run: &Run) -> String {
    format!("{}{}", header(run.scheduled_at), run.message)
}

fn legacy_message(at: DateTime<Utc>, body: &str) -> String {
    format!("[定时任务] 原定时间：{}（UTC）。\n\n{body}", at.to_rfc3339())
}

pub(super) fn maintenance_proof(run: &Run) -> String {
    // This fingerprint is already frozen in maintenance inboxes across upgrades.
    legacy_message(run.scheduled_at, &run.message)
}

pub(super) fn handoff(run: &Run) -> anyhow::Result<Alarm> {
    let data = serde_json::to_value(ScheduleFacts {
        code: CODE.into(),
        schedule_id: run.schedule_id.clone(),
        run_id: run.id.clone(),
        scheduled_at: run.scheduled_at,
    })?;
    crate::agent_bus::alarms::set_schedule_notice(
        &run.id, &run.target_session_id, &delivery_message(run), &data, &maintenance_proof(run),
    )
}

fn alarm_facts(alarm: &Alarm) -> anyhow::Result<Option<(ScheduleFacts, &str)>> {
    let Some(data) = alarm.system_notice_data.as_ref().filter(|_| alarm.owner == SYSTEM_OWNER) else {
        return Ok(None);
    };
    let facts: ScheduleFacts = serde_json::from_value(data.clone())?;
    ensure!(facts.code == CODE && facts.run_id == alarm.alarm_id && !facts.schedule_id.is_empty(), "invalid scheduled task identity");
    let body = alarm.message.strip_prefix(&header(facts.scheduled_at)).context("invalid scheduled task body")?;
    Ok(Some((facts, body)))
}

pub(crate) fn alarm_maintenance_proof(alarm: &Alarm) -> anyhow::Result<Value> {
    Ok(match alarm_facts(alarm)? {
        Some((facts, body)) => json!(legacy_message(facts.scheduled_at, body)),
        None => json!(alarm.message),
    })
}

pub fn alarm_view(alarm: &Alarm) -> anyhow::Result<Option<StructuredView>> {
    let Some((facts, body)) = alarm_facts(alarm)? else { return Ok(None) };
    let mut view = StructuredView {
        schema: ALARM_VIEW_SCHEMA.into(),
        data: json!({"kind":"schedule", "code":facts.code, "sourceName":ALARM_SYSTEM_SENDER,
            "scheduleId":facts.schedule_id,"runId":facts.run_id,"scheduledAt":facts.scheduled_at,"body":body}),
    };
    if view.canonical_json().is_err() {
        view.data.as_object_mut().expect("schedule view object").remove("body");
        view.canonical_json()?;
    }
    Ok(Some(view))
}

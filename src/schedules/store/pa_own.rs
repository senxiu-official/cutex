use super::*;
use crate::personal_assistants::own_schedule::ScheduleMutation;
use rusqlite::OpenFlags;
use serde_json::Value;

pub(super) fn insert_schedule<T: TimeZone>(
    tx: &Transaction<'_>,
    args: CreateArgs,
    template: Option<Template>,
    now: DateTime<Utc>,
    zone: &T,
) -> anyhow::Result<Schedule> {
    let now = if template.is_some() {
        enable_templates(tx)?;
        DateTime::from_timestamp_millis(now.timestamp_millis())
            .context("invalid template timestamp")?
    } else {
        now
    };
    let next_run_at = if args.enabled {
        Some(args.rule.next_after(zone, now, now).map_err(invalid)?)
    } else {
        None
    };
    let row = Schedule {
        id: format!("schedule-{}", uuid::Uuid::new_v4().simple()),
        revision: 1,
        target_session_id: args.target_session_id,
        message: args.message,
        rule: args.rule,
        timezone: "host".into(),
        enabled: args.enabled,
        next_run_at,
        created_at: now,
        updated_at: now,
        deleted_at: None,
        last_run: None,
        assistant_template: template,
        health: None,
    };
    tx.execute(
        "INSERT INTO schedules(id,revision,target,enabled,next_due,body) VALUES(?1,?2,?3,?4,?5,?6)",
        params![
            row.id,
            signed(row.revision)?,
            row.target_session_id,
            row.enabled,
            row.next_run_at.map(|d| d.timestamp_millis()),
            serde_json::to_string(&row)?
        ],
    )?;
    Ok(row)
}

pub(super) fn update_schedule<T: TimeZone>(
    tx: &Transaction<'_>,
    mut row: Schedule,
    args: UpdateArgs,
    template: Option<Template>,
    now: DateTime<Utc>,
    zone: &T,
) -> anyhow::Result<Schedule> {
    check_revision(&row, args.expected_revision)?;
    row.revision = row.revision.checked_add(1).context("revision overflow")?;
    row.target_session_id = args.target_session_id;
    row.message = args.message;
    row.rule = args.rule;
    row.enabled = args.enabled;
    row.assistant_template = template;
    row.updated_at = now;
    row.next_run_at = if row.enabled {
        Some(
            row.rule
                .next_after(zone, row.created_at, now)
                .map_err(invalid)?,
        )
    } else {
        None
    };
    save_changed(tx, row, now)
}

pub(super) fn stop_schedule(
    tx: &Transaction<'_>,
    mut row: Schedule,
    expected_revision: u64,
    cancel: bool,
    now: DateTime<Utc>,
) -> anyhow::Result<Schedule> {
    check_revision(&row, expected_revision)?;
    row.revision = row.revision.checked_add(1).context("revision overflow")?;
    row.enabled = false;
    row.next_run_at = None;
    row.deleted_at = cancel.then_some(now);
    row.updated_at = now;
    save_changed(tx, row, now)
}

fn save_changed(
    tx: &Transaction<'_>,
    mut row: Schedule,
    now: DateTime<Utc>,
) -> anyhow::Result<Schedule> {
    cancel_unreserved(tx, &row.id, now)?;
    row.last_run = read_last_run(tx, &row.id)?;
    save_schedule(tx, &row)?;
    Ok(row)
}

fn own_view(mut row: Schedule) -> Schedule {
    if row.last_run.as_ref().is_some_and(|run| {
        run.target_session_id != row.target_session_id || run.assistant_template.is_some()
    }) {
        row.last_run = None;
    }
    row
}

fn read_owned(conn: &Connection, target: &str, id: &str) -> anyhow::Result<Schedule> {
    let row = read_schedule(conn, id)?;
    if row.target_session_id != target || row.assistant_template.is_some() {
        return Err(Error::NotFound.into());
    }
    Ok(row)
}

// receipt_key is derived from the verified assistant, its session and the tool action.
fn own_receipt(
    conn: &Connection,
    receipt_key: &str,
    digest: &str,
) -> anyhow::Result<Option<Value>> {
    let row: Option<(String, String)> = conn
        .query_row(
            "SELECT digest,reply FROM schedule_actions WHERE action_id=?1",
            [receipt_key],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    row.map(|(old, reply)| {
        ensure!(
            old == digest,
            crate::personal_assistants::Fault("action_conflict")
        );
        Ok(serde_json::from_str(&reply)?)
    })
    .transpose()
}

fn read_default() -> anyhow::Result<Option<Connection>> {
    let path = crate::config::paths::runtime_dir()?.join("schedules/schedules-v1.sqlite3");
    if !path.try_exists()? {
        return Ok(None);
    }
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    conn.busy_timeout(std::time::Duration::from_secs(2))?;
    Ok(Some(conn))
}

pub(crate) struct PaOwnMutation {
    reply: Value,
    changed: Option<Schedule>,
}

impl PaOwnMutation {
    pub(crate) fn replayed(&self) -> bool {
        self.changed.is_none()
    }
}

impl Store {
    pub(crate) fn lookup_pa_own_default(
        receipt_key: &str,
        digest: &str,
    ) -> anyhow::Result<Option<Value>> {
        let Some(conn) = read_default()? else {
            return Ok(None);
        };
        own_receipt(&conn, receipt_key, digest)
    }

    pub(crate) fn with_pa_own_action_available<T>(
        &self,
        receipt_key: &str,
        run: impl FnOnce() -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        let mut conn = self.connection()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let occupied = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM schedule_actions WHERE action_id=?1)",
            [receipt_key],
            |r| r.get::<_, bool>(0),
        )?;
        ensure!(
            !occupied,
            crate::personal_assistants::Fault("action_conflict")
        );
        run()
    }

    pub(crate) fn prepare_pa_own_writer(&self, no_wait: bool) -> anyhow::Result<Connection> {
        let conn = self.connection()?;
        if no_wait {
            conn.busy_timeout(std::time::Duration::ZERO)?;
        }
        Ok(conn)
    }

    pub(crate) fn mutate_pa_own(
        &self,
        receipt_key: &str,
        digest: &str,
        target: &str,
        operation: ScheduleMutation<'_>,
        origin: Option<&crate::personal_assistants::recurring_source::Origin>,
        reply: Value,
        now: DateTime<Utc>,
        authorize_commit: impl FnOnce(&mut dyn FnMut() -> anyhow::Result<()>) -> anyhow::Result<()>,
    ) -> anyhow::Result<Value> {
        let mut conn = self.prepare_pa_own_writer(false)?;
        let mutation = Self::mutate_pa_own_on(
            &mut conn, receipt_key, digest, target, operation, origin, reply, now, authorize_commit,
        )?;
        Ok(self.finish_pa_own_mutation(mutation))
    }

    // The callback holds the PA registry transaction through the business
    // commit. Scheduler -> PA is the existing order. Publication belongs to
    // the caller so no project authority fence is held while events flush.
    pub(crate) fn mutate_pa_own_on(
        conn: &mut Connection,
        receipt_key: &str,
        digest: &str,
        target: &str,
        operation: ScheduleMutation<'_>,
        origin: Option<&crate::personal_assistants::recurring_source::Origin>,
        mut reply: Value,
        now: DateTime<Utc>,
        authorize_commit: impl FnOnce(&mut dyn FnMut() -> anyhow::Result<()>) -> anyhow::Result<()>,
    ) -> anyhow::Result<PaOwnMutation> {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(reply) = own_receipt(&tx, receipt_key, digest)? {
            return Ok(PaOwnMutation { reply, changed: None });
        }
        let zone = &chrono::Local;
        let row = match operation {
            ScheduleMutation::Create { message, rule, enabled } => {
                validate_fields(receipt_key, target, message, rule).map_err(invalid)?;
                insert_schedule(
                    &tx,
                    CreateArgs {
                        action_id: receipt_key.to_owned(),
                        target_session_id: target.to_owned(),
                        message: message.to_owned(),
                        rule: rule.clone(),
                        enabled,
                    },
                    None,
                    now,
                    zone,
                )?
            }
            ScheduleMutation::Update {
                id,
                expected_revision,
                message,
                rule,
                enabled,
            } => {
                let row = read_owned(&tx, target, id)?;
                validate_fields(receipt_key, target, message, rule).map_err(invalid)?;
                update_schedule(
                    &tx,
                    row,
                    UpdateArgs {
                        action_id: receipt_key.to_owned(),
                        expected_revision,
                        target_session_id: target.to_owned(),
                        message: message.to_owned(),
                        rule: rule.clone(),
                        enabled,
                    },
                    None,
                    now,
                    zone,
                )?
            }
            ScheduleMutation::Resume {
                id,
                expected_revision,
            } => {
                let row = read_owned(&tx, target, id)?;
                let args = UpdateArgs {
                    action_id: receipt_key.to_owned(),
                    expected_revision,
                    target_session_id: target.to_owned(),
                    message: row.message.clone(),
                    rule: row.rule.clone(),
                    enabled: true,
                };
                update_schedule(&tx, row, args, None, now, zone)?
            }
            ScheduleMutation::Stop {
                id,
                expected_revision,
                delete,
            } => {
                let row = read_owned(&tx, target, id)?;
                stop_schedule(&tx, row, expected_revision, delete, now)?
            }
        };
        if let Some(origin)=origin {crate::personal_assistants::recurring_source::bind_schedule(&tx,&row,origin)?;}
        let row = own_view(row);
        reply["result"] = serde_json::to_value(&row)?;
        tx.execute(
            "INSERT INTO schedule_actions(action_id,digest,reply) VALUES(?1,?2,?3)",
            params![receipt_key, digest, serde_json::to_string(&reply)?],
        )?;
        let mut tx = Some(tx);
        authorize_commit(&mut || {
            tx.take()
                .context("schedule commit already called")?
                .commit()
                .map_err(Into::into)
        })?;
        ensure!(
            tx.is_none(),
            "schedule authority did not commit the transaction"
        );
        Ok(PaOwnMutation { reply, changed: Some(row) })
    }

    pub(crate) fn finish_pa_own_mutation(&self, mutation: PaOwnMutation) -> Value {
        let PaOwnMutation { reply, changed } = mutation;
        if let Some(row) = changed.filter(|_| self.publish_host_events) {
            crate::management::v2::documents::publish_host_event(
                "cutex/schedules/changed",
                serde_json::json!({"scheduleId":row.id,"targetSessionId":row.target_session_id,"revision":row.revision}),
            );
            crate::management::v2::documents::publish_host_event(
                crate::personal_assistants::CHANGED_EVENT,
                serde_json::json!({"assistantId":reply["actor"]["assistantId"],"areas":["agenda","audit"]}),
            );
        }
        reply
    }

    pub(crate) fn list_pa_own(
        target: &str,
        after: Option<&str>,
        limit: usize,
    ) -> anyhow::Result<Page<Schedule>> {
        let Some(mut conn) = read_default()? else {
            return Ok(Page {
                data: Vec::new(),
                next_cursor: None,
            });
        };
        let tx = conn.transaction()?;
        let limit = limit.clamp(1, 100);
        let mut stmt = tx.prepare(
            "SELECT id FROM schedules WHERE deleted_at IS NULL AND target=?1 AND id>?2
            AND COALESCE(json_type(body,'$.assistantTemplate'),'null')='null'
            ORDER BY id LIMIT ?3",
        )?;
        let ids = stmt.query_map(
            params![target, after.unwrap_or(""), (limit + 1) as i64],
            |r| r.get::<_, String>(0),
        )?;
        bounded_page(
            ids.map(|id| read_schedule(&tx, &id?).map(own_view)),
            limit,
            |row| row.id.clone(),
        )
    }

    pub(crate) fn read_pa_own(target: &str, id: &str) -> anyhow::Result<Schedule> {
        let conn = read_default()?.ok_or(Error::NotFound)?;
        let tx = conn.unchecked_transaction()?;
        let row = read_owned(&tx, target, id)?;
        if row.deleted_at.is_some() {
            return Err(Error::NotFound.into());
        }
        Ok(own_view(row))
    }

    pub(crate) fn history_pa_own(
        target: &str,
        id: &str,
        before: Option<u64>,
        limit: usize,
    ) -> anyhow::Result<Page<Run>> {
        let mut conn = read_default()?.ok_or(Error::NotFound)?;
        let tx = conn.transaction()?;
        read_owned(&tx, target, id)?;
        // An owner may have moved an ordinary schedule between agents.
        // Filter historical recipients before pagination as well.
        schedule_runs(&tx, id, before, limit, Some(target))
    }
}

pub(super) fn schedule_runs(
    conn: &Connection,
    id: &str,
    before: Option<u64>,
    limit: usize,
    target: Option<&str>,
) -> anyhow::Result<Page<Run>> {
    if let Some(target) = target {
        // Bound the existing history index page before filtering recipients.
        // A moved task may have an arbitrarily long history for another agent.
        let page = schedule_runs(conn, id, before, limit, None)?;
        return Ok(Page {
            data: page.data.into_iter().filter(|row| row.target_session_id == target && row.assistant_template.is_none()).collect(),
            next_cursor: page.next_cursor,
        });
    }
    let limit = limit.clamp(1, 100);
    let mut stmt = conn.prepare(
        "SELECT body FROM schedule_runs WHERE schedule_id=?1 AND seq<?2
        AND (?3 IS NULL OR (json_extract(body,'$.targetSessionId')=?3
        AND COALESCE(json_type(body,'$.assistantTemplate'),'null')='null'))
        ORDER BY seq DESC LIMIT ?4",
    )?;
    let rows = stmt.query_map(
        params![
            id,
            signed(before.unwrap_or(i64::MAX as u64))?,
            target,
            (limit + 1) as i64
        ],
        |r| r.get::<_, String>(0),
    )?;
    bounded_page(
        rows.map(|raw| Ok(serde_json::from_str(&raw?)?)),
        limit,
        |row: &Run| row.sequence.to_string(),
    )
}

fn bounded_page<T: serde::Serialize>(
    rows: impl IntoIterator<Item = anyhow::Result<T>>,
    limit: usize,
    cursor: impl Fn(&T) -> String,
) -> anyhow::Result<Page<T>> {
    let mut data = Vec::new();
    let mut bytes = 0;
    for row in rows {
        let row = row?;
        let size = serde_json::to_vec(&row)?.len();
        if data.len() == limit || (!data.is_empty() && bytes + size > PAGE_BYTES) {
            let next_cursor = data.last().map(cursor);
            return Ok(Page { data, next_cursor });
        }
        bytes += size;
        data.push(row);
    }
    Ok(Page {
        data,
        next_cursor: None,
    })
}

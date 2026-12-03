//! Bounded owner reads across assistants and Director seats on this host.
use super::*;
use rusqlite::{params_from_iter, types::Value as SqlValue};
use serde_json::{json, Value};

#[derive(Default)]
pub struct RequestFilter<'a> {
    pub assistant: Option<&'a str>,
    pub project: Option<ProjectRef>,
    pub director: Option<String>,
    pub epoch: Option<i64>,
    pub state: Option<RequestState>,
}

/// One pending Director request tied to the assistant that can present it.
#[derive(Clone, Debug)]
pub struct PendingOwnerRequest {
    pub session_id: String,
    pub assistant_id: String,
    pub request_id: String,
    pub updated_at: String,
    pub revision: i64,
}

pub(crate) fn pending_owner_requests() -> Result<Vec<PendingOwnerRequest>> {
    if !Store::present()? {
        return Ok(Vec::new());
    }
    let db = Store::read_only(&Store::default_root()?)?;
    db.busy_timeout(std::time::Duration::from_millis(125))?;
    let mut query = db.prepare(
        "SELECT a.session, r.assistant, r.id, json_extract(r.body,'$.updatedAt'),
                json_extract(r.body,'$.revision')
         FROM pa_assistants a JOIN pa_requests r ON r.assistant = a.id
         WHERE a.session IS NOT NULL AND r.state = 'awaitingOwner'
           AND json_type(r.body,'$.updatedAt') = 'text'
           AND typeof(json_extract(r.body,'$.revision')) = 'integer'
         ORDER BY r.seq",
    )?;
    let rows = query.query_map([], |row| {
        Ok(PendingOwnerRequest {
            session_id: row.get(0)?,
            assistant_id: row.get(1)?,
            request_id: row.get(2)?,
            updated_at: row.get(3)?,
            revision: row.get(4)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

impl Store {
    pub fn owner_requests(
        &self,
        filter: RequestFilter<'_>,
        before: i64,
        limit: usize,
    ) -> Result<Value> {
        require((1..=100).contains(&limit), "invalid_limit")?;
        require(
            filter.assistant.is_some() || filter.project.is_some() || filter.director.is_some(),
            "invalid_scope",
        )?;
        require(
            filter.epoch.is_none() || filter.director.is_some(),
            "invalid_director_seat",
        )?;
        let conn = self.connection()?;
        // Only fixed predicates enter SQL. Each scope has a sequence index for cursor reads.
        let mut predicates = Vec::new();
        let mut values: Vec<SqlValue> = Vec::new();
        if let Some(id) = filter.assistant {
            Self::read(&conn, id)?;
            predicates.push("assistant=?");
            values.push(id.to_owned().into());
        }
        if let Some(project) = filter.project {
            bounded(project.local_project()?, 256)?;
            predicates.push("json_extract(body,'$.projectRef.instanceId')=? AND project=?");
            values.push(project.instance_id.into());
            values.push(project.project_id.into());
        }
        if let Some(session) = filter.director {
            bounded(&session, 180)?;
            predicates.push("director=?");
            values.push(session.into());
        }
        if let Some(epoch) = filter.epoch {
            require(epoch >= 0, "invalid_director_seat")?;
            predicates.push("json_extract(body,'$.director.epoch')=?");
            values.push(epoch.into());
        }
        if let Some(state) = filter.state {
            predicates.push("state=?");
            let name: String = serde_json::from_value(serde_json::to_value(state)?)?;
            values.push(name.into());
        }
        predicates.push("seq<?");
        values.push(before.into());
        values.push((limit as i64 + 1).into());
        let sql = format!(
            "SELECT seq,body FROM pa_requests WHERE {} ORDER BY seq DESC LIMIT ?",
            predicates.join(" AND ")
        );
        let mut statement = conn.prepare(&sql)?;
        let mut rows = statement.query(params_from_iter(values))?;
        let mut items = Vec::<DirectorRequest>::new();
        let mut last = None;
        let mut next = None;
        while let Some(row) = rows.next()? {
            if items.len() == limit {
                next = last;
                break;
            }
            last = Some(row.get::<_, i64>(0)?);
            items.push(serde_json::from_str(&row.get::<_, String>(1)?)?);
        }
        Ok(json!({"items":items,"nextCursor":next}))
    }

    pub fn owner_notes(
        &self,
        assistant: &str,
        query: &str,
        after: &str,
        limit: usize,
    ) -> Result<Value> {
        require(
            (1..=100).contains(&limit) && query.len() <= 256,
            "invalid_limit",
        )?;
        let conn = self.connection()?;
        Self::read(&conn, assistant)?;
        let mut items = Self::note_page(&conn, assistant, query, after, limit + 1)?;
        let next = if items.len() > limit {
            items.truncate(limit);
            items.last().map(|n| n["key"].clone())
        } else {
            None
        };
        Ok(json!({"items":items,"nextCursor":next}))
    }
}

/// The owner overview reads its four pages within one repository snapshot.
pub mod overview {
    use super::{agenda, bounded, fault, phase1, Assistant, DirectorRequest, Store};
    use anyhow::Result;
    use chrono::{Local, NaiveDate, Utc};
    use chrono_tz::Tz;
    use rusqlite::{params, Connection};
    use serde::Serialize;
    use serde_json::Value;

    pub const FEATURE: &str = "personal-assistants-overview-v1";
    const PAGE_BYTES: usize = 512 * 1024;
    pub const ATTENTION_FEATURE: &str = "personal-assistants-attention-v1";

    pub struct Query {
        pub assistant_id: Option<String>,
        pub date: Option<String>,
        pub timezone: Option<String>,
        pub awaiting_owner_cursor: Option<String>,
        pub in_progress_cursor: Option<String>,
        pub agenda_cursor: Option<String>,
        pub brief_cursor: Option<String>,
        pub limit: usize,
    }

    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    pub struct Page<T> {
        items: Vec<T>,
        next_cursor: Option<String>,
    }

    impl<T> Default for Page<T> {
        fn default() -> Self {
            Self {
                items: Vec::new(),
                next_cursor: None,
            }
        }
    }

    impl<T: Serialize> Page<T> {
        fn push(&mut self, item: T, bytes: &mut usize) -> Result<bool> {
            let item_bytes = serde_json::to_vec(&item)?.len() + 1;
            if !self.items.is_empty() && *bytes + item_bytes > PAGE_BYTES {
                return Ok(false);
            }
            *bytes += item_bytes;
            self.items.push(item);
            Ok(true)
        }
    }

    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    struct BriefEntry {
        assistant_id: String,
        brief: Value,
    }

    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    pub struct Overview {
        home_instance_id: String,
        #[serde(skip_serializing_if = "Vec::is_empty")]
        remote_sources: Vec<Value>,
        date: NaiveDate,
        timezone: String,
        awaiting_owner: Page<DirectorRequest>,
        in_progress: Page<DirectorRequest>,
        agenda: Page<AgendaEntry>,
        brief: Page<BriefEntry>,
    }

    struct Day {
        date: NaiveDate,
        timezone: String,
        start: i64,
        end: i64,
    }

    impl Day {
        fn from_query(query: &Query) -> Result<Self> {
            let zone = query
                .timezone
                .as_deref()
                .map(|name| {
                    bounded(name, 128)?;
                    name.parse::<Tz>().map_err(|_| fault("invalid_timezone"))
                })
                .transpose()?;
            let now = Utc::now();
            let date = match query.date.as_deref() {
                Some(value) => {
                    let date = NaiveDate::parse_from_str(value, "%Y-%m-%d")
                        .map_err(|_| fault("invalid_date"))?;
                    super::require(
                        value.len() == 10 && date.to_string() == value,
                        "invalid_date",
                    )?;
                    date
                }
                None => zone.map_or_else(
                    || now.with_timezone(&Local).date_naive(),
                    |zone| now.with_timezone(&zone).date_naive(),
                ),
            };
            let tomorrow = date.succ_opt().ok_or_else(|| fault("invalid_date"))?;
            let (start, end) = match zone {
                Some(zone) => (
                    agenda::day_start(&zone, date)?,
                    agenda::day_start(&zone, tomorrow)?,
                ),
                None => (
                    agenda::day_start(&Local, date)?,
                    agenda::day_start(&Local, tomorrow)?,
                ),
            };
            super::require(start < end, "invalid_date")?;
            let timezone = zone
                .map(|zone| zone.name().to_owned())
                .or_else(agenda::host_timezone)
                .unwrap_or_else(|| "host".to_owned());
            Ok(Self {
                date,
                timezone,
                start,
                end,
            })
        }
    }

    fn request_cursor(value: Option<&str>) -> Result<i64> {
        match value {
            None => Ok(i64::MAX),
            Some(text) => text
                .parse::<i64>()
                .ok()
                .filter(|seq| *seq > 0)
                .ok_or_else(|| fault("invalid_cursor")),
        }
    }

    fn request_page(
        db: &Connection,
        assistant: Option<&str>,
        before: i64,
        limit: usize,
        awaiting_owner: bool,
    ) -> Result<Page<DirectorRequest>> {
        let mut statement = db.prepare(
            "SELECT seq, body FROM pa_requests WHERE
         (?1 IS NULL OR assistant = ?1) AND seq < ?2
         AND ((?3 AND state = 'awaitingOwner')
           OR (NOT ?3 AND state IN ('queued','accepted','clarification')))
         ORDER BY seq DESC LIMIT ?4",
        )?;
        let mut rows =
            statement.query(params![assistant, before, awaiting_owner, limit as i64 + 1])?;
        let mut page = Page::default();
        let mut last = None;
        let mut bytes = 0;
        while let Some(row) = rows.next()? {
            if page.items.len() == limit {
                page.next_cursor = last;
                break;
            }
            let seq: i64 = row.get(0)?;
            let item = serde_json::from_str(&row.get::<_, String>(1)?)?;
            if !page.push(item, &mut bytes)? {
                page.next_cursor = last;
                break;
            }
            last = Some(seq.to_string());
        }
        Ok(page)
    }

    fn brief_page(
        db: &Connection,
        assistant: Option<&str>,
        after: &str,
        limit: usize,
    ) -> Result<Page<BriefEntry>> {
        let mut statement = db.prepare(
            "SELECT body FROM pa_assistants WHERE
         (?1 IS NULL OR id = ?1) AND id > ?2 AND json_type(body, '$.brief.latest') = 'object'
         ORDER BY id LIMIT ?3",
        )?;
        let mut rows = statement.query(params![assistant, after, limit as i64 + 1])?;
        let mut page: Page<BriefEntry> = Page::default();
        let mut bytes = 0;
        while let Some(row) = rows.next()? {
            if page.items.len() < limit {
                let assistant: Assistant = serde_json::from_str(&row.get::<_, String>(0)?)?;
                let entry = BriefEntry {
                    assistant_id: assistant.id.clone(),
                    brief: phase1::brief_view_with_health(db, &assistant)?,
                };
                if page.push(entry, &mut bytes)? {
                    continue;
                }
            }
            page.next_cursor = page.items.last().map(|entry| entry.assistant_id.clone());
            break;
        }
        Ok(page)
    }

    pub fn read(query: Query) -> Result<Overview> {
        super::require((1..=100).contains(&query.limit), "invalid_limit")?;
        let assistant = query.assistant_id.as_deref();
        if let Some(id) = assistant {
            bounded(id, 160)?;
        }
        let awaiting = request_cursor(query.awaiting_owner_cursor.as_deref())?;
        let in_progress = request_cursor(query.in_progress_cursor.as_deref())?;
        let brief = query.brief_cursor.as_deref().unwrap_or("");
        super::require(brief.len() <= 160, "invalid_cursor")?;
        let day = Day::from_query(&query)?;
        let agenda_cursor = decode_agenda_cursor(query.agenda_cursor.as_deref(), &day)?;
        let mut overview = Overview {
            home_instance_id: crate::management::instance::instance_id(),
            remote_sources: Vec::new(),
            date: day.date,
            timezone: day.timezone.clone(),
            awaiting_owner: Page::default(),
            in_progress: Page::default(),
            agenda: Page::default(),
            brief: Page::default(),
        };
        if !Store::present()? {
            super::require(assistant.is_none(), "assistant_not_found")?;
            return Ok(overview);
        }

        let mut db = Store::read_only(&Store::default_root()?)?;
        let has_schedules = attach_schedules(&db)?;
        let snapshot = db.transaction()?;
        if let Some(id) = assistant {
            Store::read(&snapshot, id)?;
        }
        overview.awaiting_owner = request_page(&snapshot, assistant, awaiting, query.limit, true)?;
        overview.in_progress = request_page(&snapshot, assistant, in_progress, query.limit, false)?;
        overview.brief = brief_page(&snapshot, assistant, brief, query.limit)?;
        overview.agenda = agenda_page(
            &snapshot,
            has_schedules,
            assistant,
            &day,
            &agenda_cursor,
            query.limit,
        )?;
        snapshot.commit()?;
        if let Some(id) = assistant {
            overview.remote_sources = crate::peers::pa_scope::overview_sources(id, query.limit)
                .unwrap_or_else(|_| vec![serde_json::json!({"status":"unavailable"})]);
        }
        Ok(overview)
    }

    use overview_agenda::{agenda_page, attach_schedules, decode_agenda_cursor, AgendaEntry};
    mod overview_agenda {
        use super::{fault, Day, Page, Result};
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
        use chrono::{DateTime, Utc};
        use rusqlite::{params, Connection};
        use serde::{Deserialize, Serialize};
        use std::collections::BTreeMap;

        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        pub(super) struct AgendaEntry {
            assistant_id: String,
            id: String,
            kind: &'static str,
            at: DateTime<Utc>,
            until: Option<DateTime<Utc>>,
            text: String,
        }

        #[derive(Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
        pub(super) struct AgendaKey(i64, String, String, String);

        pub(super) fn decode_agenda_cursor(value: Option<&str>, day: &Day) -> Result<AgendaKey> {
            let Some(value) = value else {
                return Ok(AgendaKey(
                    i64::MIN,
                    String::new(),
                    String::new(),
                    String::new(),
                ));
            };
            if value.len() > 800 {
                return Err(fault("invalid_cursor"));
            }
            let decoded = URL_SAFE_NO_PAD
                .decode(value)
                .map_err(|_| fault("invalid_cursor"))?;
            let (start, end, key): (i64, i64, AgendaKey) =
                serde_json::from_slice(&decoded).map_err(|_| fault("invalid_cursor"))?;
            if (start, end) != (day.start, day.end) {
                return Err(fault("invalid_cursor"));
            }
            Ok(key)
        }

        pub(super) fn attach_schedules(db: &Connection) -> Result<bool> {
            let path = crate::schedules::Store::default_database_path()?;
            if !path.try_exists()? {
                return Ok(false);
            }
            let mut uri = url::Url::from_file_path(path)
                .map_err(|_| anyhow::anyhow!("invalid schedules database path"))?;
            uri.set_query(Some("mode=ro"));
            db.execute("ATTACH DATABASE ? AS overview_schedules", [uri.as_str()])?;
            Ok(true)
        }

        impl AgendaEntry {
            fn key(&self) -> AgendaKey {
                AgendaKey(
                    self.at.timestamp_millis(),
                    self.assistant_id.clone(),
                    self.kind.to_owned(),
                    self.id.clone(),
                )
            }
        }

        fn collect_sql_entries(
            db: &Connection,
            sql: &str,
            kind: &'static str,
            assistant: Option<&str>,
            day: &Day,
            after: &AgendaKey,
            maximum: usize,
        ) -> Result<Vec<AgendaEntry>> {
            let mut statement = db.prepare(sql)?;
            let rows = statement.query_map(
                params![
                    assistant,
                    day.start,
                    day.end,
                    after.0,
                    after.1,
                    after.2,
                    after.3,
                    kind,
                    maximum as i64
                ],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, Option<i64>>(3)?,
                        row.get::<_, String>(4)?,
                    ))
                },
            )?;
            rows.map(|row| {
                let (assistant_id, id, at, until, text) = row?;
                let to_timestamp = |ms| {
                    DateTime::from_timestamp_millis(ms)
                        .ok_or_else(|| anyhow::anyhow!("invalid agenda timestamp"))
                };
                Ok(AgendaEntry {
                    assistant_id,
                    id,
                    kind,
                    at: to_timestamp(at)?,
                    until: until.map(to_timestamp).transpose()?,
                    text,
                })
            })
            .collect()
        }

        pub(super) fn agenda_page(
            db: &Connection,
            has_schedules: bool,
            assistant: Option<&str>,
            day: &Day,
            after: &AgendaKey,
            limit: usize,
        ) -> Result<Page<AgendaEntry>> {
            let maximum = limit + 1;
            let mut entries = collect_sql_entries(
                db,
                "SELECT assistant,event_id,start_ms,end_ms,json_extract(body,'$.title')
         FROM pa_calendar_events
         WHERE (?1 IS NULL OR assistant = ?1) AND end_ms > ?2 AND start_ms < ?3
         AND (start_ms,assistant,?8,event_id) > (?4,?5,?6,?7)
         ORDER BY start_ms,assistant,event_id LIMIT ?9",
                "event",
                assistant,
                day,
                after,
                maximum,
            )?;
            if has_schedules {
                entries.extend(collect_sql_entries(
                    db,
                    "SELECT a.id,s.id,s.next_due,NULL,json_extract(s.body,'$.message')
             FROM overview_schedules.schedules s JOIN pa_assistants a ON a.session = s.target
             WHERE (?1 IS NULL OR a.id = ?1) AND s.enabled = 1 AND s.deleted_at IS NULL
             AND s.next_due >= ?2 AND s.next_due < ?3
             AND (s.next_due,a.id,?8,s.id) > (?4,?5,?6,?7)
             ORDER BY s.next_due,a.id,s.id LIMIT ?9",
                    "schedule",
                    assistant,
                    day,
                    after,
                    maximum,
                )?);
            }

            let mut reminders = BTreeMap::new();
            let any_bound: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM pa_assistants WHERE session IS NOT NULL
           AND (?1 IS NULL OR id = ?1))",
                [assistant],
                |row| row.get(0),
            )?;
            if any_bound {
                let mut lookup = db.prepare(
                    "SELECT id FROM pa_assistants WHERE session = ?1 AND (?2 IS NULL OR id = ?2)",
                )?;
                // The legacy alarm store atomically replaces its JSON file. Read just
                // one image and resolve each matching reminder by its unique session.
                crate::agent_bus::alarms::visit_self_reminders_for_range(
                    day.start,
                    day.end,
                    |session| {
                        use rusqlite::OptionalExtension;
                        Ok(lookup
                            .query_row(params![session, assistant], |row| row.get::<_, String>(0))
                            .optional()?)
                    },
                    |assistant_id, alarm, at| {
                        let key = AgendaKey(
                            at.timestamp_millis(),
                            assistant_id.clone(),
                            "reminder".to_owned(),
                            alarm.alarm_id.clone(),
                        );
                        if &key > after {
                            reminders.insert(
                                key,
                                AgendaEntry {
                                    assistant_id,
                                    id: alarm.alarm_id,
                                    kind: "reminder",
                                    at: at.with_timezone(&Utc),
                                    until: None,
                                    text: alarm.message,
                                },
                            );
                            if reminders.len() > maximum {
                                reminders.pop_last();
                            }
                        }
                    },
                )?;
            }

            entries.extend(reminders.into_values());
            entries.sort_by_cached_key(AgendaEntry::key);
            let mut page = Page::default();
            let mut bytes = 0;
            for entry in entries {
                if page.items.len() < limit && page.push(entry, &mut bytes)? {
                    continue;
                }
                let last = page.items.last().expect("validated non-zero page limit");
                page.next_cursor = Some(URL_SAFE_NO_PAD.encode(serde_json::to_vec(&(
                    day.start,
                    day.end,
                    last.key(),
                ))?));
                break;
            }
            Ok(page)
        }
    }
}

use super::*;
use anyhow::Result;
use chrono::{DateTime, Duration, Local, NaiveDate, TimeZone, Utc};
use chrono_tz::Tz;
use serde_json::{json, Value};

#[derive(Default)]
pub struct Cursors<'a> {
    pub reminder: Option<&'a str>,
    pub schedule: Option<&'a str>,
    pub project: Option<&'a str>,
    pub due: Option<&'a str>,
    pub calendar: Option<&'a str>,
}
/// Best-effort label only. Host-local boundaries always use Local, the same
/// OS/process timezone data as the schedules engine, even if this label exists.
pub(super) fn host_timezone() -> Option<String> {
    #[cfg(unix)]
    let name = std::env::var_os("TZ");
    #[cfg(not(unix))]
    let name: Option<std::ffi::OsString> = None;
    match name.as_deref() {
        Some(name) => {
            host_timezone_from(Some(name.to_str()?), || iana_time_zone::get_timezone().ok())
        }
        None => host_timezone_from(None, || iana_time_zone::get_timezone().ok()),
    }
}
fn host_timezone_from(
    name: Option<&str>,
    os_zone: impl FnOnce() -> Option<String>,
) -> Option<String> {
    let name = name.map(|name| name.strip_prefix(':').unwrap_or(name));
    match name {
        None | Some("") | Some("/etc/localtime") => timezone_name(&os_zone()?),
        Some(name) => {
            let name = [
                "/usr/share/zoneinfo/",
                "/usr/lib/zoneinfo/",
                "/usr/share/lib/zoneinfo/",
                "/var/db/timezone/zoneinfo/",
            ]
            .into_iter()
            .find_map(|prefix| name.strip_prefix(prefix))
            .unwrap_or(name);
            timezone_name(name)
        }
    }
}
fn timezone_name(name: &str) -> Option<String> {
    name.parse::<Tz>().ok().map(|zone| zone.name().to_owned())
}
struct Observation {
    at: DateTime<Utc>,
    host_timezone: Option<String>,
}
pub(super) fn day_start<T: TimeZone>(zone: &T, day: NaiveDate) -> Result<i64> {
    let midnight = day
        .and_hms_opt(0, 0, 0)
        .ok_or_else(|| fault("invalid_date"))?;
    for minute in 0..=1440 {
        let wall = midnight
            .checked_add_signed(Duration::minutes(minute))
            .ok_or_else(|| fault("invalid_date"))?;
        if let Some(at) = zone.from_local_datetime(&wall).earliest() {
            return Ok(at.timestamp_millis());
        }
    }
    Err(fault("invalid_date"))
}
pub fn for_day(
    store: &Store,
    row: &Assistant,
    date: Option<&str>,
    after: i64,
    cursors: Cursors<'_>,
    limit: usize,
) -> Result<Value> {
    for_day_in_zone(store, row, date, None, after, cursors, limit)
}

pub fn for_day_in_zone(
    store: &Store,
    row: &Assistant,
    date: Option<&str>,
    display_timezone: Option<&str>,
    after: i64,
    cursors: Cursors<'_>,
    limit: usize,
) -> Result<Value> {
    for_day_observed(
        store,
        row,
        date,
        display_timezone,
        after,
        cursors,
        limit,
        Observation {
            at: Utc::now(),
            host_timezone: host_timezone(),
        },
    )
}

fn for_day_observed(
    store: &Store,
    row: &Assistant,
    date: Option<&str>,
    display_timezone: Option<&str>,
    after: i64,
    cursors: Cursors<'_>,
    limit: usize,
    observation: Observation,
) -> Result<Value> {
    require((1..=100).contains(&limit), "invalid_limit")?;
    let observed_at = observation.at;
    let host_timezone = observation.host_timezone;
    let zone: Option<Tz> = match display_timezone {
        Some(name) if name.len() <= 128 => {
            Some(name.parse().map_err(|_| fault("invalid_timezone"))?)
        }
        Some(_) => return Err(fault("invalid_timezone")),
        None => None,
    };
    let day = match date {
        Some(text) => {
            NaiveDate::parse_from_str(text, "%Y-%m-%d").map_err(|_| fault("invalid_date"))?
        }
        None => match zone {
            Some(zone) => observed_at.with_timezone(&zone).date_naive(),
            None => observed_at.with_timezone(&Local).date_naive(),
        },
    };
    let session = row
        .session_id
        .as_deref()
        .ok_or_else(|| fault("provisioning_in_progress"))?;
    let requests = store.requests(Some(&row.id), None, after, limit)?;
    let next = requests.last().map(|(s, _)| *s);
    let pending: Vec<_> = requests
        .into_iter()
        .map(|(_, r)| r)
        .filter(|r| {
            row.config.project_ids.contains(&r.project_id)
                && !matches!(
                    r.state,
                    RequestState::Completed | RequestState::Declined | RequestState::Cancelled
                )
        })
        .collect();
    if [
        cursors.reminder,
        cursors.due,
        cursors.project,
        cursors.calendar,
    ]
    .into_iter()
    .flatten()
    .any(|c| c.len() > 160)
    {
        return Err(fault("invalid_cursor"));
    }
    let tomorrow = day.succ_opt().ok_or_else(|| fault("invalid_date"))?;
    let (start, end) = match zone {
        Some(zone) => (day_start(&zone, day)?, day_start(&zone, tomorrow)?),
        None => (day_start(&Local, day)?, day_start(&Local, tomorrow)?),
    };
    require(start < end, "invalid_date")?;
    let (due, next_reminder) = crate::agent_bus::alarms::self_reminders_for_range(
        session,
        start,
        end,
        cursors.reminder,
        limit,
    )?;
    let reminders: Vec<_> = due.into_iter().map(|alarm| {
        json!({"alarmId":alarm.alarm_id,"message":alarm.message,"at":alarm.at,"state":alarm.state})
    }).collect();
    if cursors.schedule.is_some_and(|c| c.len() > 100) {
        return Err(fault("invalid_cursor"));
    }
    let schedules = crate::schedules::runtime::own_list(
        &crate::schedules::Store::open_default()?,
        session,
        cursors.schedule,
        limit,
    )?;
    let due_schedules: Vec<_> = schedules
        .data
        .into_iter()
        .filter(|s| {
            s.enabled
                && s.next_run_at
                    .is_some_and(|dt| dt.timestamp_millis() >= start && dt.timestamp_millis() < end)
        })
        .collect();
    let (due_requests, next_due) = store.due_requests(row, start, end, cursors.due, limit)?;
    let calendar = store.calendar_day(&row.id, start, end, cursors.calendar, limit)?;
    let mut keys = row
        .config
        .project_ids
        .iter()
        .filter(|p| cursors.project.is_none_or(|s| p.as_str() > s));
    let page: Vec<_> = keys.by_ref().take(limit).collect();
    let next_project = keys.next().and_then(|_| page.last().copied());
    let projects = if page.is_empty() {
        Vec::new()
    } else {
        host::read_directory(|dir| {
            let mut statuses = Vec::with_capacity(page.len());
            for project in &page {
                let reference = row.config.project_ref(project);
                let status = match reference.local_project().and_then(|id| host::project_view(dir, id)) {
                    Ok(mut value) => {
                        value["projectRef"] = json!(reference);
                        value
                    }
                    Err(e) if e.is::<Fault>() => {
                        json!({"projectRef":reference,"issue":e.to_string()})
                    }
                    Err(e) => return Err(e),
                };
                statuses.push(status);
            }
            Ok(statuses)
        }).unwrap_or_else(|_| {
            page.iter().map(|p| json!({"projectRef":row.config.project_ref(p),"issue":"directory_unavailable"})).collect()
        })
    };
    let local_source = |status: &str, reason: Option<&str>| {
        json!({
        "instanceId":row.config.home_instance_id,"timezone":host_timezone,
        "observedAt":if status == "ready" { Some(observed_at.to_rfc3339()) } else { None },
        "status":status,"reason":reason})
    };
    let project_issue = projects.iter().find_map(|p| p["issue"].as_str());
    let project_source = match project_issue {
        Some(reason) => local_source("unknown", Some(reason)),
        None if page.is_empty() && !row.config.project_ids.is_empty() => {
            local_source("unknown", Some("not_observed_on_page"))
        }
        None => local_source("ready", None),
    };
    let calendar_source = json!({"instanceId":row.config.home_instance_id,"timezone":"UTC",
        "observedAt":calendar["observedAt"],"status":if calendar["status"] == "ready" { "snapshot" } else { "disconnected" },
        "reason":if calendar["status"] == "ready" { Some("imported_snapshot") } else { Some("calendar_disconnected") }});
    let display_timezone = zone.map(|zone| zone.name()).or(host_timezone.as_deref());
    Ok(
        json!({"date":day.to_string(),"timezone":display_timezone.unwrap_or("host"),"displayTimezone":display_timezone,
        "hostTimezone":host_timezone,"observedAt":observed_at.to_rfc3339(),
        "sources":{"requests":local_source("ready",None),"reminders":local_source("ready",None),
            "schedules":local_source("ready",None),"projects":project_source,"dueRequests":local_source("ready",None),"calendar":calendar_source},"items":pending,"nextCursor":next,
        "reminders":reminders,"nextReminderCursor":next_reminder,"schedules":due_schedules,"nextScheduleCursor":schedules.next_cursor,
        "projects":projects,"nextProjectCursor":next_project,"dueRequests":due_requests,"nextDueCursor":next_due,"calendar":calendar}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_agenda_uses_local_even_when_tz_is_a_path_posix_or_unnamed() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let root = crate::config::paths::runtime_dir()
            .unwrap()
            .join("agenda-zone-cases");
        let store = Store::open(&root).unwrap();
        let row = store
            .begin(
                "owner",
                "zone-cases",
                Config {
                    name: "Zone fixture".into(),
                    profile: "fixture".into(),
                    home_instance_id: crate::management::instance::instance_id(),
                    project_ids: Default::default(),
                },
                |_| Ok(()),
            )
            .unwrap();
        let row = store.bind(&row.id, "cutex.zone-cases").unwrap();
        let now = Utc.with_ymd_and_hms(2027, 3, 14, 23, 30, 0).unwrap();
        let day = now.with_timezone(&Local).date_naive();
        let start = day_start(&Local, day).unwrap();
        let end = day_start(&Local, day.succ_opt().unwrap()).unwrap();
        store
            .replace_calendar(
                &row.id,
                "zone-import",
                0,
                Some(&calendar::Snapshot {
                    source: "Fixture".into(),
                    observed_at: now,
                    events: vec![
                        calendar::Event {
                            id: "local-date".into(),
                            title: "Local day".into(),
                            starts_at: DateTime::from_timestamp_millis(start + 60 * 60 * 1000)
                                .unwrap(),
                            ends_at: DateTime::from_timestamp_millis(start + 2 * 60 * 60 * 1000)
                                .unwrap(),
                        },
                        calendar::Event {
                            id: "next-date".into(),
                            title: "Next day".into(),
                            starts_at: DateTime::from_timestamp_millis(end).unwrap(),
                            ends_at: DateTime::from_timestamp_millis(end + 60 * 60 * 1000).unwrap(),
                        },
                    ],
                }),
            )
            .unwrap();
        for (tz, os, expected) in [
            (None, Some("UTC"), Some("UTC")),
            (Some(""), Some("UTC"), Some("UTC")),
            (Some(":/etc/localtime"), Some("UTC"), Some("UTC")),
            (Some("/etc/localtime"), Some("UTC"), Some("UTC")),
            (
                Some("/usr/share/zoneinfo/Australia/Sydney"),
                None,
                Some("Australia/Sydney"),
            ),
            (
                Some(":/usr/share/zoneinfo/Australia/Sydney"),
                None,
                Some("Australia/Sydney"),
            ),
            (Some("CST6CDT,M3.2.0/2,M11.1.0/2"), Some("UTC"), None),
            (Some("UTC0"), Some("UTC"), None),
            (None, None, None), // iana_time_zone failure
            (Some(""), None, None),
            (Some(":/etc/localtime"), None, None),
        ] {
            let host_timezone = host_timezone_from(tz, || os.map(str::to_owned));
            assert_eq!(host_timezone.as_deref(), expected, "TZ={tz:?}");
            let read = for_day_observed(
                &store,
                &row,
                None,
                None,
                0,
                Cursors::default(),
                50,
                Observation {
                    at: now,
                    host_timezone,
                },
            )
            .unwrap();
            assert_eq!(read["date"], day.to_string(), "TZ={tz:?}");
            assert_eq!(read["hostTimezone"], json!(expected));
            assert_eq!(read["displayTimezone"], json!(expected));
            assert_eq!(read["timezone"], expected.unwrap_or("host"));
            assert_eq!(read["sources"]["reminders"]["timezone"], json!(expected));
            assert_eq!(
                read["calendar"]["items"][0]["id"], "local-date",
                "TZ={tz:?}"
            );
            assert_eq!(
                read["calendar"]["items"].as_array().unwrap().len(),
                1,
                "TZ={tz:?}"
            );
        }
        // Naming failure also permits an explicit display zone. Its day uses
        // bundled IANA rules independently of OS-local schedule boundaries.
        let read = for_day_observed(
            &store,
            &row,
            None,
            Some("Pacific/Kiritimati"),
            0,
            Cursors::default(),
            50,
            Observation {
                at: now,
                host_timezone: None,
            },
        )
        .unwrap();
        assert_eq!(read["date"], "2027-03-15");
        assert_eq!(read["displayTimezone"], "Pacific/Kiritimati");
        assert!(read["hostTimezone"].is_null());
    }

    #[test]
    fn iana_day_boundaries_include_the_short_dst_day_without_a_fixed_offset() {
        assert_eq!(
            chrono_tz::IANA_TZDB_VERSION,
            "2025b",
            "update the PA release checklist on a tzdb upgrade"
        );
        for (zone, date, hours) in [
            (chrono_tz::Australia::Sydney, "2027-10-03", 23),
            (chrono_tz::America::New_York, "2027-03-14", 23),
            (chrono_tz::America::New_York, "2027-11-07", 25),
        ] {
            let day = NaiveDate::parse_from_str(date, "%Y-%m-%d").unwrap();
            assert_eq!(
                day_start(&zone, day.succ_opt().unwrap()).unwrap() - day_start(&zone, day).unwrap(),
                hours * 60 * 60 * 1000
            );
        }
    }
}

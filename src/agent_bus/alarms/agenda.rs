use super::Alarm;
use anyhow::Result;
use chrono::{DateTime, SecondsFormat};
use serde::de::{Deserializer, Error, IgnoredAny, MapAccess, Visitor};
use std::{fmt, fs::File, io::BufReader};

struct SelfReminders<P, F> {
    start: i64,
    end: i64,
    include: P,
    visit: F,
}

impl<'de, T, P, F> Visitor<'de> for SelfReminders<P, F>
where
    P: FnMut(&str) -> Result<Option<T>>,
    F: FnMut(T, Alarm, DateTime<chrono::FixedOffset>),
{
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a map of stored alarms")
    }

    fn visit_map<M: MapAccess<'de>>(mut self, mut alarms: M) -> Result<(), M::Error> {
        while let Some((_, alarm)) = alarms.next_entry::<IgnoredAny, Alarm>()? {
            if alarm.owner != alarm.to || alarm.state != "scheduled" {
                continue;
            }
            let Some(target) = (self.include)(&alarm.to).map_err(M::Error::custom)? else {
                continue;
            };
            let time = DateTime::parse_from_rfc3339(&alarm.at).map_err(M::Error::custom)?;
            if (self.start..self.end).contains(&time.timestamp_millis()) {
                (self.visit)(target, alarm, time);
            }
        }
        Ok(())
    }
}

pub(crate) fn visit_self_reminders_for_range<T>(
    start: i64,
    end: i64,
    include: impl FnMut(&str) -> Result<Option<T>>,
    visit: impl FnMut(T, Alarm, DateTime<chrono::FixedOffset>),
) -> Result<()> {
    let file = match File::open(super::path()?) {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    let mut reader = serde_json::Deserializer::from_reader(BufReader::new(file));
    (&mut reader).deserialize_map(SelfReminders {
        start,
        end,
        include,
        visit,
    })?;
    reader.end()?;
    Ok(())
}

pub(crate) fn self_reminders_for_range(
    session: &str,
    start: i64,
    end: i64,
    after: Option<&str>,
    limit: usize,
) -> Result<(Vec<Alarm>, Option<String>)> {
    anyhow::ensure!((1..=100).contains(&limit), "invalid_limit");
    // The legacy map is keyed by alarm identity, not delivery time. Keep
    // only the earliest matching page as the records pass through.
    let mut page: Vec<(String, Alarm)> = Vec::with_capacity(limit);
    let mut more = false;
    visit_self_reminders_for_range(
        start,
        end,
        |candidate| Ok((candidate == session).then_some(())),
        |(), alarm, time| {
            let key = format!(
                "{}|{}",
                time.to_utc().to_rfc3339_opts(SecondsFormat::Nanos, true),
                alarm.message_id
            );
            if after.is_some_and(|cursor| key.as_str() <= cursor) {
                return;
            }
            let index = page.partition_point(|(prior, _)| prior <= &key);
            if page.len() == limit {
                more = true;
                if index == limit {
                    return;
                }
                page.pop();
            }
            page.insert(index, (key, alarm));
        },
    )?;
    let cursor = page.last().filter(|_| more).map(|(key, _)| key.clone());
    Ok((page.into_iter().map(|(_, alarm)| alarm).collect(), cursor))
}

#[derive(Default)]
pub(crate) struct ScheduledAlarmCounts {
    pub by_session: std::collections::BTreeMap<String, usize>,
    pub director: Vec<(String, String)>,
}

struct ScheduledAlarms;

impl<'de> Visitor<'de> for ScheduledAlarms {
    type Value = ScheduledAlarmCounts;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a map of stored alarms")
    }

    fn visit_map<M: MapAccess<'de>>(self, mut rows: M) -> Result<Self::Value, M::Error> {
        // The legacy store is one JSON map. Stream it without retaining fired
        // history or alarm message bodies in the activity sample.
        let mut counts = ScheduledAlarmCounts::default();
        while let Some((_, alarm)) = rows.next_entry::<IgnoredAny, Alarm>()? {
            if alarm.state != "scheduled" || crate::personal_assistants::crosshost_notice::is_carrier(&alarm) {
                continue;
            }
            if super::is_director_alarm(&alarm) {
                counts.director.push((alarm.message_id, alarm.owner));
            } else {
                *counts.by_session.entry(alarm.to).or_default() += 1;
            }
        }
        Ok(counts)
    }
}

pub(crate) fn scheduled_alarm_counts() -> Result<ScheduledAlarmCounts> {
    let file = match File::open(super::path()?) {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(ScheduledAlarmCounts::default());
        }
        Err(e) => return Err(e.into()),
    };
    let mut reader = serde_json::Deserializer::from_reader(BufReader::new(file));
    let counts = (&mut reader).deserialize_map(ScheduledAlarms)?;
    reader.end()?;
    Ok(counts)
}

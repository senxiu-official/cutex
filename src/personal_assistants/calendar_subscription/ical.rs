use super::fetch::Failure;
use crate::personal_assistants::calendar::Event;
use chrono::{DateTime, Days, Duration, NaiveDate, NaiveDateTime, TimeZone, Utc};
use chrono_tz::Tz;
use ical::{
    parser::ical::component::{IcalCalendar, IcalEvent},
    property::Property,
    IcalParser,
};
use rrule::{Frequency, RRule, RRuleSet, Unvalidated};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

const MAX_EVENTS: usize = 1000;
const MAX_COMPONENTS: usize = 4096;
const WINDOWS_ZONES: &str = include_str!("windows-zones.tsv");

fn property<'a>(properties: &'a [Property], name: &str) -> Option<&'a Property> {
    properties.iter().find(|p| p.name == name)
}

fn value<'a>(properties: &'a [Property], name: &str) -> Option<&'a str> {
    property(properties, name)?.value.as_deref()
}

fn parameter<'a>(property: &'a Property, name: &str) -> Option<&'a str> {
    property
        .params
        .as_ref()?
        .iter()
        .find(|(key, _)| key == name)?
        .1
        .first()
        .map(|value| value.trim_matches('"'))
}

fn zone(name: &str) -> Option<Tz> {
    name.parse().ok().or_else(|| {
        WINDOWS_ZONES
            .lines()
            .filter_map(|line| line.split_once('\t'))
            .find(|(windows, _)| windows.eq_ignore_ascii_case(name))?
            .1
            .parse()
            .ok()
    })
}

struct Zones<'a> {
    aliases: BTreeMap<&'a str, Tz>,
    default: Option<Tz>,
}

impl<'a> Zones<'a> {
    fn from_calendar(calendar: &'a IcalCalendar) -> Self {
        let aliases: BTreeMap<_, _> = calendar
            .timezones
            .iter()
            .filter_map(|component| {
                let id = value(&component.properties, "TZID")?;
                let resolved = value(&component.properties, "X-LIC-LOCATION")
                    .and_then(zone)
                    .or_else(|| zone(id))?;
                Some((id, resolved))
            })
            .collect();
        let default = value(&calendar.properties, "X-WR-TIMEZONE")
            .and_then(|name| aliases.get(name).copied().or_else(|| zone(name)));
        Self { aliases, default }
    }

    fn time(&self, text: &str, property: &Property, inherited: Option<Tz>) -> Option<DateTime<Tz>> {
        let (text, utc) = text
            .strip_suffix('Z')
            .map_or((text, false), |local| (local, true));
        let explicit = parameter(property, "TZID");
        let zone = if utc {
            chrono_tz::UTC
        } else if let Some(name) = explicit {
            self.aliases.get(name).copied().or_else(|| zone(name))?
        } else {
            inherited.or(self.default)?
        };
        let local = if text.len() == 8 {
            NaiveDate::parse_from_str(text, "%Y%m%d")
                .ok()?
                .and_hms_opt(0, 0, 0)?
        } else {
            NaiveDateTime::parse_from_str(text, "%Y%m%dT%H%M%S").ok()?
        };
        zone.from_local_datetime(&local).single()
    }
}

#[derive(Clone, Copy)]
enum Span {
    Days(u64),
    Exact(Duration),
}

impl Span {
    fn end(self, start: DateTime<Tz>) -> Option<DateTime<Tz>> {
        match self {
            Self::Days(days) => start.checked_add_days(Days::new(days)),
            Self::Exact(duration) => start.checked_add_signed(duration),
        }
        .filter(|end| *end > start)
    }

    fn lookback(self) -> Duration {
        match self {
            Self::Days(days) => Duration::days(days as i64) + Duration::hours(2),
            Self::Exact(duration) => duration,
        }
    }
}

fn duration(text: &str) -> Option<Span> {
    let mut body = text.strip_prefix('P')?;
    if let Some(weeks) = body.strip_suffix('W') {
        let days = weeks.parse::<u64>().ok()?.checked_mul(7)?;
        return (days > 0 && days <= 366).then_some(Span::Days(days));
    }
    let mut days = 0;
    if let Some((count, rest)) = body.split_once('D') {
        days = count.parse::<u64>().ok()?;
        body = rest;
    }
    if days > 366 {
        return None;
    }
    if body.is_empty() {
        return (days > 0).then_some(Span::Days(days));
    }
    let mut rest = body.strip_prefix('T')?;
    let mut seconds = 0i64;
    for (unit, multiplier) in [('H', 3600), ('M', 60), ('S', 1)] {
        if let Some((count, next)) = rest.split_once(unit) {
            seconds = seconds.checked_add(count.parse::<i64>().ok()?.checked_mul(multiplier)?)?;
            rest = next;
        }
    }
    if !rest.is_empty() || seconds <= 0 || seconds > 366 * 86400 {
        return None;
    }
    Some(Span::Exact(
        Duration::seconds(seconds) + Duration::days(days as i64),
    ))
}

fn timing(
    properties: &[Property],
    zones: &Zones<'_>,
    inherited: Option<Tz>,
    fallback: Option<Span>,
) -> Option<(DateTime<Tz>, Span)> {
    let prop = property(properties, "DTSTART")?;
    let raw = prop.value.as_deref()?;
    let start = zones.time(raw, prop, inherited)?;
    let span = if let Some(end) = property(properties, "DTEND") {
        let raw_end = end.value.as_deref()?;
        let stop = zones.time(raw_end, end, Some(start.timezone()))?;
        if stop <= start {
            return None;
        }
        if raw.len() == 8 && raw_end.len() == 8 {
            Span::Days(
                (stop.date_naive() - start.date_naive())
                    .num_days()
                    .try_into()
                    .ok()?,
            )
        } else {
            Span::Exact(stop - start)
        }
    } else if let Some(text) = value(properties, "DURATION") {
        duration(text)?
    } else {
        fallback.or_else(|| (raw.len() == 8).then_some(Span::Days(1)))?
    };
    span.end(start)?;
    Some((start, span))
}

fn title(properties: &[Property]) -> Option<String> {
    let original = value(properties, "SUMMARY")?;
    let mut output = String::new();
    let mut chars = original.chars();
    while let Some(c) = chars.next() {
        let c = if c == '\\' {
            match chars.next() {
                Some('n' | 'N') => ' ',
                Some(value) => value,
                None => '\\',
            }
        } else {
            c
        };
        if !c.is_control() {
            output.push(c);
        }
    }
    let output = output.trim();
    (!output.is_empty()).then(|| output[..output.floor_char_boundary(512)].to_owned())
}

fn cancelled(properties: &[Property]) -> bool {
    value(properties, "STATUS").is_some_and(|status| status.eq_ignore_ascii_case("CANCELLED"))
}

fn emit(
    output: &mut Vec<Event>,
    uid: &str,
    original: DateTime<Tz>,
    start: DateTime<Tz>,
    span: Span,
    title: String,
    window: Window,
) -> Result<(), Failure> {
    let Some(end) = span.end(start) else {
        return Err(Failure::parse());
    };
    if start >= window.end || end <= window.begin {
        return Ok(());
    }
    if output.len() >= MAX_EVENTS {
        return Err(Failure::limit());
    }
    let mut digest = Sha256::new();
    digest.update(uid);
    digest.update(original.timestamp().to_be_bytes());
    output.push(Event {
        id: format!("{:x}", digest.finalize()),
        title,
        starts_at: start.with_timezone(&Utc),
        ends_at: end.with_timezone(&Utc),
    });
    Ok(())
}

#[derive(Clone, Copy)]
struct Window {
    begin: DateTime<Utc>,
    end: DateTime<Utc>,
}

struct RuleDates {
    dates: Vec<DateTime<Tz>>,
    skipped: usize,
}

fn rule_bounds(text: &str, zone: Tz) -> Option<(String, Option<u32>, Option<DateTime<Utc>>)> {
    let mut parts = Vec::new();
    let mut count = None;
    let mut until = None;
    let normalized = text.to_ascii_uppercase();
    for part in normalized.split(';') {
        let (key, value) = part.split_once('=')?;
        match key {
            "COUNT" if count.is_none() => {
                count = Some(value.parse::<u32>().ok().filter(|n| *n > 0)?)
            }
            "UNTIL" if until.is_none() => {
                let property = Property {
                    value: Some(value.into()),
                    ..Property::default()
                };
                let zones = Zones {
                    aliases: BTreeMap::new(),
                    default: Some(zone),
                };
                until = Some(zones.time(value, &property, None)?.with_timezone(&Utc));
            }
            "COUNT" | "UNTIL" => return None,
            _ => parts.push(part),
        }
    }
    if count.is_some() && until.is_some() {
        return None;
    }
    Some((parts.join(";"), count, until))
}

fn rrule_dates(
    text: &str,
    start: DateTime<Tz>,
    span: Span,
    window: Window,
    budget: &mut u64,
) -> Result<Option<RuleDates>, Failure> {
    let zone = start.timezone();
    let Some((text, count, until)) = rule_bounds(text, zone) else {
        return Ok(None);
    };
    // The engine performs the recurrence math without resolving DST. Local
    // times in a DST gap or fold have no unique timestamp and are skipped here.
    let wall = |value: NaiveDateTime| rrule::Tz::UTC.from_utc_datetime(&value);
    let seed = wall(start.naive_local());
    let Some(rule) = text
        .parse::<RRule<Unvalidated>>()
        .ok()
        .and_then(|rule| rule.validate(seed).ok())
    else {
        return Ok(None);
    };
    let begin = window.begin - span.lookback();
    let end = until.map_or(window.end, |until| until.min(window.end));
    if end < begin || start.with_timezone(&Utc) > end {
        return Ok(Some(RuleDates {
            dates: Vec::new(),
            skipped: 0,
        }));
    }
    let period = match rule.get_freq() {
        Frequency::Yearly => 365 * 86400,
        Frequency::Monthly => 28 * 86400,
        Frequency::Weekly => 7 * 86400,
        Frequency::Daily => 86400,
        Frequency::Hourly => 3600,
        Frequency::Minutely => 60,
        Frequency::Secondly => 1,
    };
    let periods = ((end - start.with_timezone(&Utc)).num_seconds().max(0) as u64
        / period
        / u64::from(rule.get_interval().max(1)))
        + 2;
    let clock_choices = (rule.get_by_hour().len().max(1)
        * rule.get_by_minute().len().max(1)
        * rule.get_by_second().len().max(1)) as u64;
    let date_choices = match rule.get_freq() {
        Frequency::Yearly => 366,
        Frequency::Monthly => 31,
        Frequency::Weekly => 7,
        _ => 1,
    };
    *budget = budget
        .checked_sub(
            periods
                .saturating_mul(clock_choices)
                .saturating_mul(date_choices),
        )
        .ok_or_else(Failure::limit)?;
    let earliest_wall = wall(begin.with_timezone(&zone).naive_local()) - Duration::hours(24);
    let latest_wall = wall(end.with_timezone(&zone).naive_local()) + Duration::hours(24);
    let rule = RRuleSet::new(seed).rrule(rule).before(latest_wall);
    let rule = if count.is_some() {
        rule
    } else {
        rule.after(earliest_wall)
    };
    let result = rule.all(16_384);
    let mut parsed = RuleDates {
        dates: Vec::new(),
        skipped: 0,
    };
    let mut valid = 0;
    for candidate in result.dates {
        if count == Some(valid) {
            break;
        }
        let Some(local) = zone.from_local_datetime(&candidate.naive_utc()).single() else {
            if candidate >= earliest_wall
                && candidate <= wall(end.with_timezone(&zone).naive_local())
            {
                parsed.skipped += 1;
            }
            continue;
        };
        if local > end {
            break;
        }
        valid += 1;
        if local >= begin {
            parsed.dates.push(local);
        }
    }
    if result.limited && count != Some(valid) {
        return Err(Failure::limit());
    }
    Ok(Some(parsed))
}

fn extra_date(
    zones: &Zones<'_>,
    text: &str,
    prop: &Property,
    zone: Tz,
    span: Span,
) -> Option<(DateTime<Tz>, Span)> {
    let Some((raw, end)) = text.split_once('/') else {
        return Some((zones.time(text, prop, Some(zone))?, span));
    };
    let start = zones.time(raw, prop, Some(zone))?;
    let span = if end.starts_with('P') {
        duration(end)?
    } else {
        Span::Exact(zones.time(end, prop, Some(zone))? - start)
    };
    span.end(start)?;
    Some((start, span))
}

#[derive(Default)]
struct Series<'a> {
    master: Option<&'a IcalEvent>,
    overrides: Vec<&'a IcalEvent>,
}

pub(super) fn events(body: &[u8], now: DateTime<Utc>) -> Result<(Vec<Event>, usize), Failure> {
    let body = body.strip_prefix(b"\xef\xbb\xbf").unwrap_or(body);
    std::str::from_utf8(body).map_err(|_| Failure::parse())?;
    let mut parser = IcalParser::new(body);
    let calendar = parser
        .next()
        .ok_or_else(Failure::parse)?
        .map_err(|_| Failure::parse())?;
    if parser.next().is_some() {
        return Err(Failure::parse());
    }
    if calendar.events.len() > MAX_COMPONENTS {
        return Err(Failure::limit());
    }
    let zones = Zones::from_calendar(&calendar);
    let window = Window {
        begin: now - Duration::days(1),
        end: now + Duration::days(60),
    };
    let mut output = Vec::new();
    let mut skipped = calendar.free_busys.len();
    let mut budget = 5_000_000;
    let mut grouped = BTreeMap::<&str, Series<'_>>::new();
    for event in &calendar.events {
        let Some(uid) = value(&event.properties, "UID").filter(|uid| !uid.is_empty()) else {
            skipped += 1;
            continue;
        };
        let series = grouped.entry(uid).or_default();
        if property(&event.properties, "RECURRENCE-ID").is_some() {
            series.overrides.push(event);
        } else if series.master.is_none() {
            series.master = Some(event);
        } else {
            skipped += 1;
        }
    }
    for (uid, series) in grouped {
        let master = series.master.map(|event| &event.properties[..]);
        if master.is_some_and(cancelled) {
            continue;
        }
        let base = master.and_then(|p| timing(p, &zones, None, None));
        let inherited = base.map(|(start, _)| start.timezone());
        let base_title = master.and_then(title);
        let mut overridden = BTreeSet::new();
        for event in series.overrides {
            let props = &event.properties;
            let Some(prop) = property(props, "RECURRENCE-ID") else {
                continue;
            };
            let Some(original) = prop
                .value
                .as_deref()
                .and_then(|value| zones.time(value, prop, inherited))
            else {
                skipped += 1;
                continue;
            };
            if parameter(prop, "RANGE").is_some() || !overridden.insert(original.timestamp()) {
                skipped += 1;
                continue;
            }
            if cancelled(props) {
                continue;
            }
            let Some((start, span)) = timing(props, &zones, inherited, base.map(|(_, span)| span))
            else {
                skipped += 1;
                continue;
            };
            emit(
                &mut output,
                uid,
                original,
                start,
                span,
                title(props)
                    .or_else(|| base_title.clone())
                    .unwrap_or_else(|| "Busy".into()),
                window,
            )?;
        }
        let Some(props) = master else {
            continue;
        };
        let Some((start, span)) = base else {
            skipped += 1;
            continue;
        };
        if property(props, "EXRULE").is_some() {
            skipped += 1;
            continue;
        }
        let mut occurrences = BTreeMap::from([(start, span)]);
        let mut valid = true;
        for rule in props.iter().filter(|p| p.name == "RRULE") {
            let Some(raw) = rule.value.as_deref().filter(|raw| raw.len() <= 2048) else {
                valid = false;
                break;
            };
            let Some(dates) = rrule_dates(raw, start, span, window, &mut budget)? else {
                valid = false;
                break;
            };
            skipped += dates.skipped;
            occurrences.extend(dates.dates.into_iter().map(|date| (date, span)));
        }
        if !valid {
            skipped += 1;
            continue;
        }
        for prop in props
            .iter()
            .filter(|p| p.name == "RDATE" || p.name == "EXDATE")
        {
            for raw in prop.value.as_deref().unwrap_or_default().split(',') {
                if prop.name == "EXDATE" {
                    if let Some(date) = zones.time(raw, prop, Some(start.timezone())) {
                        overridden.insert(date.timestamp());
                    } else {
                        skipped += 1;
                    }
                } else if let Some((date, span)) =
                    extra_date(&zones, raw, prop, start.timezone(), span)
                {
                    occurrences.insert(date, span);
                } else {
                    skipped += 1;
                }
            }
        }
        let label = base_title.unwrap_or_else(|| "Busy".into());
        for (date, span) in occurrences {
            if overridden.contains(&date.timestamp()) {
                continue;
            }
            if span.end(date).is_none() {
                skipped += 1;
                continue;
            }
            emit(&mut output, uid, date, date, span, label.clone(), window)?;
        }
    }
    output.sort_unstable_by(|left, right| {
        (&left.starts_at, &left.id).cmp(&(&right.starts_at, &right.id))
    });
    Ok((output, skipped))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nonexistent_local_occurrence_is_skipped_without_consuming_count() {
        let zone = chrono_tz::Australia::Sydney;
        let start = zone
            .with_ymd_and_hms(2026, 10, 3, 2, 30, 0)
            .single()
            .unwrap();
        let window = Window {
            begin: "2026-10-02T00:00:00Z".parse().unwrap(),
            end: "2026-10-10T00:00:00Z".parse().unwrap(),
        };
        let dates = rrule_dates(
            "FREQ=DAILY;COUNT=3",
            start,
            Span::Exact(Duration::hours(1)),
            window,
            &mut 100,
        )
        .ok()
        .flatten()
        .unwrap();
        assert_eq!(dates.skipped, 1);
        assert_eq!(
            dates
                .dates
                .iter()
                .map(|date| date.naive_local().to_string())
                .collect::<Vec<_>>(),
            [
                "2026-10-03 02:30:00",
                "2026-10-05 02:30:00",
                "2026-10-06 02:30:00"
            ]
        );
    }

    #[test]
    fn outlook_windows_zone_and_recurrence_exceptions() {
        let date = |text: &str| text.parse::<DateTime<Utc>>().unwrap();
        let (events, skipped) = events(
            include_bytes!("fixtures/outlook.ics"),
            date("2026-09-30T00:00:00Z"),
        )
        .unwrap_or_else(|_| panic!("Outlook fixture must parse"));
        assert_eq!(skipped, 1);
        let observed: Vec<_> = events
            .iter()
            .map(|event| (event.title.as_str(), event.starts_at, event.ends_at))
            .collect();
        assert_eq!(
            observed,
            [
                (
                    "Weekly, seminar",
                    date("2026-09-30T23:00:00Z"),
                    date("2026-10-01T00:00:00Z")
                ),
                (
                    "Weekly, seminar",
                    date("2026-10-03T01:30:00Z"),
                    date("2026-10-03T02:30:00Z")
                ),
                (
                    "Field day",
                    date("2026-10-03T14:00:00Z"),
                    date("2026-10-04T13:00:00Z")
                ),
                (
                    "Moved seminar",
                    date("2026-10-15T23:00:00Z"),
                    date("2026-10-15T23:30:00Z")
                ),
                (
                    "Weekly, seminar",
                    date("2026-10-28T22:00:00Z"),
                    date("2026-10-28T23:00:00Z")
                ),
            ]
        );
        assert_eq!(
            events
                .iter()
                .map(|event| &event.id)
                .collect::<BTreeSet<_>>()
                .len(),
            events.len()
        );
    }
}

//! Recurring provider tariffs. All calculations use the record timestamp.
use chrono::{DateTime, Datelike, Days, FixedOffset, NaiveDate, NaiveTime, TimeZone, Utc};
use serde::Serialize;

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
enum Period {
    Standard,
    Offpeak,
}

pub(crate) struct Schedule {
    pub provider: &'static str,
    pub models: &'static [&'static str],
    effective_since: DateTime<Utc>,
    calendar_end: NaiveDate,
    utc_offset: i32,
    standard_weekdays: &'static [chrono::Weekday],
    standard_hours: &'static [(u32, u32)],
    holidays: &'static [(NaiveDate, NaiveDate)],
    offpeak_multiplier: f64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PricePeriod {
    period: Period,
    discount: f64,
    until: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_offpeak_at: Option<DateTime<Utc>>,
}

impl Schedule {
    fn standard_day(&self, date: NaiveDate) -> bool {
        self.standard_weekdays.contains(&date.weekday())
            && !self.holidays.iter().any(|(start, end)| (*start..=*end).contains(&date))
    }

    fn period(&self, at: DateTime<Utc>) -> Option<Period> {
        let local = at.with_timezone(&FixedOffset::east_opt(self.utc_offset)?);
        let date = local.date_naive();
        if at < self.effective_since || date > self.calendar_end {
            return None;
        }
        let hour = chrono::Timelike::hour(&local);
        let standard = self.standard_day(date)
            && self.standard_hours.iter().any(|&(start, end)| (start..end).contains(&hour));
        Some(if standard { Period::Standard } else { Period::Offpeak })
    }

    fn rate(&self, period: Period) -> f64 {
        match period {
            Period::Standard => 1.0,
            Period::Offpeak => self.offpeak_multiplier,
        }
    }

    pub(crate) fn multiplier(&self, at: DateTime<Utc>) -> f64 {
        self.period(at).map_or(1.0, |period| self.rate(period))
    }

    pub(crate) fn view(&self, at: DateTime<Utc>) -> Option<PricePeriod> {
        let period = self.period(at)?;
        let offset = FixedOffset::east_opt(self.utc_offset)?;
        let mut date = at.with_timezone(&offset).date_naive();
        for _ in 0..=16 {
            if date > self.calendar_end { break; }
            if self.standard_day(date) {
                for &(start, end) in self.standard_hours {
                    let hour = if period == Period::Standard { end } else { start };
                    let time = date.and_time(NaiveTime::from_hms_opt(hour, 0, 0)?);
                    let until = offset.from_local_datetime(&time).single()?.with_timezone(&Utc);
                    if until > at {
                        return Some(PricePeriod { period, discount: self.rate(period), until,
                            next_offpeak_at: (period == Period::Standard).then_some(until) });
                    }
                }
            }
            date = date.checked_add_days(Days::new(1))?;
        }
        None
    }

    pub(crate) fn matches_model(&self, model: &str) -> bool {
        super::catalog::model_candidates(model).iter()
            .any(|candidate| self.models.contains(&candidate.as_str()))
    }
}

const fn date(year: i32, month: u32, day: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(year, month, day).expect("valid published date")
}

// DeepSeek lists weekdays in Beijing and public holidays as off-peak.
// Holiday ranges follow the published State Council vacation notices.
// 2026: https://www.beijing.gov.cn/zhengce/zhengcefagui/202511/t20251104_4258873.html
// 2027: https://www.gov.cn/zhengce/content/202611/content_7085101.htm
const DEEPSEEK_HOLIDAYS: &[(NaiveDate, NaiveDate)] = &[
    (date(2026, 9, 25), date(2026, 9, 27)),
    (date(2026, 10, 1), date(2026, 10, 7)),
    (date(2027, 1, 1), date(2027, 1, 3)),
    (date(2027, 2, 5), date(2027, 2, 13)),
    (date(2027, 4, 3), date(2027, 4, 5)),
    (date(2027, 5, 1), date(2027, 5, 5)),
    (date(2027, 6, 9), date(2027, 6, 9)),
    (date(2027, 9, 15), date(2027, 9, 15)),
    (date(2027, 10, 1), date(2027, 10, 7)),
];

pub(crate) static SCHEDULES: &[Schedule] = &[Schedule {
    provider: "deepseek",
    models: &["deepseek-flash", "deepseek-v4.1-flash", "deepseek-v4-flash", "deepseek-v4-flash-vision-exp", "deepseek-v4-pro"],
    // https://api-docs.deepseek.com/news/news260813/
    effective_since: date(2026, 8, 16).and_hms_opt(16, 0, 0).expect("valid launch time").and_utc(),
    calendar_end: date(2027, 12, 31),
    utc_offset: 8 * 3600,
    standard_weekdays: &[chrono::Weekday::Mon, chrono::Weekday::Tue, chrono::Weekday::Wed, chrono::Weekday::Thu, chrono::Weekday::Fri],
    standard_hours: &[(9, 12), (14, 18)],
    holidays: DEEPSEEK_HOLIDAYS,
    offpeak_multiplier: 0.5,
}];

/// Identify official DeepSeek profiles without opening credential files.
pub(crate) fn profile_provider(account: &crate::profiles::model::StoredAccount) -> Option<&'static str> {
    use crate::profiles::{inspect, interface_urls::{is_official, InterfaceKind}, model::CliKind};
    let native = account.interface_base_urls.get(InterfaceKind::DeepseekNative.as_str());
    if native.is_some_and(|url| !is_official(Some("deepseek"), InterfaceKind::DeepseekNative, Some(url))) {
        return None;
    }
    match account.cli_kind {
        CliKind::Dsh => Some("deepseek"),
        CliKind::Codex => {
            let config = inspect::account_profile_config_table(account)?;
            let provider = config.get("model_provider")?.as_str()?;
            let url = config.get("model_providers")?.get(provider)?.get("base_url")?.as_str()?;
            is_official(Some("deepseek"), InterfaceKind::OpenaiCompatible, Some(url)).then_some("deepseek")
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn instant(text: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(text).unwrap().with_timezone(&Utc)
    }

    #[test]
    fn deepseek_switches_at_utc_boundaries_and_skips_weekends_and_holidays() {
        let schedule = &SCHEDULES[0];
        assert!(schedule.matches_model("deepseek-v4-flash"));
        assert!(schedule.matches_model("deepseek-v4-pro"));
        assert!(!schedule.matches_model("deepseek-chat"));
        for (at, period, discount, until) in [
            ("2026-12-11T00:59:59Z", "offpeak", 0.5, "2026-12-11T01:00:00Z"),
            ("2026-12-11T01:00:00Z", "standard", 1.0, "2026-12-11T04:00:00Z"),
            ("2026-12-11T04:00:00Z", "offpeak", 0.5, "2026-12-11T06:00:00Z"),
            ("2026-12-11T06:00:00Z", "standard", 1.0, "2026-12-11T10:00:00Z"),
            ("2026-12-11T10:00:00Z", "offpeak", 0.5, "2026-12-14T01:00:00Z"),
            ("2026-10-02T02:00:00Z", "offpeak", 0.5, "2026-10-08T01:00:00Z"),
            ("2027-05-03T02:00:00Z", "offpeak", 0.5, "2027-05-06T01:00:00Z"),
        ] {
            let at = instant(at);
            let view = json!(schedule.view(at).unwrap());
            assert_eq!(schedule.multiplier(at), discount);
            assert_eq!(view["period"], period);
            assert_eq!(view["discount"], discount);
            assert_eq!(view["until"], until);
            assert_eq!(view.get("nextOffpeakAt"), (period == "standard").then(|| &view["until"]));
        }
        assert_eq!(schedule.multiplier(instant("2026-08-16T15:59:59Z")), 1.0);
        assert!(schedule.view(instant("2028-01-03T01:00:00Z")).is_none());
    }
}

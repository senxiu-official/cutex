//! Temporary exceptions from the private test inventory. Each row names the
//! slow call and exact lock acquisition. A moved call must be reviewed again.
use super::{HeldLock, Lock, Site, SlowOperation};
use chrono::{NaiveDate, Utc};

struct KnownSite {
    operation: SlowOperation,
    call: (&'static str, u32, u32),
    lock: Lock,
    acquisition: (&'static str, u32, u32),
    until: (i32, u32, u32),
    reason: &'static str,
}

const KNOWN_SITES: &[KnownSite] = &[];

pub(super) fn reason(operation: SlowOperation, call: Site, held: &HeldLock) -> Option<&'static str> {
    KNOWN_SITES.iter().find_map(|site| {
        if site.operation != operation || site.lock != held.lock
            || !matches_site(call, site.call) || !matches_site(held.site, site.acquisition)
        {
            return None;
        }
        let (year, month, day) = site.until;
        let until = NaiveDate::from_ymd_opt(year, month, day)?;
        (Utc::now().date_naive() < until).then_some(site.reason)
    })
}

fn matches_site(actual: Site, (file, line, column): (&str, u32, u32)) -> bool {
    if actual.line() != line || actual.column() != column {
        return false;
    }
    let actual = actual.file().replace('\\', "/");
    actual == file || actual.strip_suffix(file).is_some_and(|prefix| prefix.ends_with('/'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn temporary_lock_exceptions_have_not_expired() {
        let today = Utc::now().date_naive();
        for site in KNOWN_SITES {
            let (year, month, day) = site.until;
            let until = NaiveDate::from_ymd_opt(year, month, day).expect("exception expiry date");
            assert!(today < until, "{}:{} expired {until}: {}", site.call.0, site.call.1, site.reason);
        }
    }
}

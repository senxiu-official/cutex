//! Observe existing refresh mutexes without wrapping them or changing lock
//! acquisition order. A holder publishes just its fixed call site, including
//! on background threads with no request. This is a hint at wait start,
//! not a claim that one thread held the lock for the entire wait.
use super::{edit, Guard, Step};
use std::{
    sync::atomic::{AtomicU8, Ordering::Relaxed},
    time::{Duration, Instant},
};

static SESSION: AtomicU8 = AtomicU8::new(0);
static ASK: AtomicU8 = AtomicU8::new(0);
static LOOKUP: AtomicU8 = AtomicU8::new(0);

#[derive(Clone, Copy)]
#[repr(u8)]
pub(crate) enum Site {
    SessionRead = 1,
    SessionCommit,
    SessionRows,
    SessionName,
    AskRead,
    AskTry,
    AskLookup,
}

const LABELS: &[&str] = &[
    "Unknown",
    "SessionRead",
    "SessionCommit",
    "SessionRows",
    "SessionName",
    "AskRead",
    "AskTry",
    "AskLookup",
];

pub(super) fn labels(bits: u16) -> Vec<&'static str> {
    LABELS
        .iter()
        .enumerate()
        .filter_map(|(index, &label)| (bits & (1 << index) != 0).then_some(label))
        .collect()
}

pub(crate) struct Wait {
    owner: &'static AtomicU8,
    site: Site,
    observed: u8,
    start: Option<Instant>,
    step: Guard,
    hold: Step,
}

pub(crate) struct Hold {
    owner: &'static AtomicU8,
    _step: Guard,
}

impl Site {
    pub(crate) fn wait(self) -> Wait {
        let (owner, waiting, hold) = match self {
            Self::SessionRead => (&SESSION, Step::RefreshWait, Step::SessionRefresh),
            Self::SessionCommit | Self::SessionRows | Self::SessionName => {
                (&SESSION, Step::RefreshWriteWait, Step::RefreshWriteHold)
            }
            Self::AskRead | Self::AskTry => (&ASK, Step::AskRefreshWait, Step::AskRefreshHold),
            Self::AskLookup => (&LOOKUP, Step::LookupRefreshWait, Step::LookupRefreshHold),
        };
        let step = waiting.enter();
        let start = step.previous.is_some().then(Instant::now);
        Wait {
            owner,
            site: self,
            observed: owner.load(Relaxed),
            start,
            step,
            hold,
        }
    }
}

impl Wait {
    // Bind the returned guard after acquiring the mutex, so it always drops
    // before unlock. A failed try_lock drops just the wait guard.
    pub(crate) fn acquired(mut self) -> Hold {
        self.owner.store(self.site as u8, Relaxed);
        self.step.next(self.hold);
        if self
            .start
            .is_some_and(|at| at.elapsed() >= Duration::from_millis(100))
        {
            edit(|t, _| t.refresh_holders |= 1 << self.observed);
        }
        Hold {
            owner: self.owner,
            _step: self.step,
        }
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        self.owner.store(0, Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slow_refresh_reports_only_a_fixed_local_holder_site() {
        static FIXTURE: AtomicU8 = AtomicU8::new(Site::SessionName as u8);
        let _root = crate::management::v2::control_timing::http::worker("private-holder");
        let mut wait = Site::SessionRead.wait();
        wait.owner = &FIXTURE;
        wait.observed = FIXTURE.load(Relaxed);
        wait.start = Some(Instant::now() - Duration::from_millis(150));
        let held = wait.acquired();
        assert_eq!(FIXTURE.load(Relaxed), Site::SessionRead as u8);
        drop(held);
        assert_eq!(FIXTURE.load(Relaxed), 0);
        super::super::super::update(|s| {
            let row = s
                .complete()
                .expect("retain refresh waits below the general slow threshold")
                .value();
            assert_eq!(
                row["refreshHoldersAtWaitStart"],
                serde_json::json!(["SessionName"])
            );
            assert!(!row.to_string().contains("private"));
        });
    }
}

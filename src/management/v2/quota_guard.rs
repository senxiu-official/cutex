//! Quota guard (capability `quota-guard`, owner request 2026-12-26).
//!
//! An opt-in, per-agent safety pause for Claude subscription accounts: when
//! the account's 5-hour window reaches the agent's threshold (default 98 %
//! used), Cutex pauses the agent at its next tool call and resumes it after
//! the window resets. While it waits, Cutex keeps the agent's 1-hour prompt
//! cache warm with a cheap side question every 50 minutes (adapter
//! `thread/cacheKeepalive`, capability `cacheKeepalive`), so the resumed turn
//! reads its cache instead of writing it again.
//!
//! - Only the 5-hour window counts (weekly windows never trip the guard).
//!   The guard never pauses for a remaining-quota percentage unless the
//!   owner or a Director enabled it for that agent.
//! - Detection: the usage the Claude runtime reports with its requests
//!   (`account/rateLimits/updated`, any agent on the same account) and the
//!   stored account usage reading (refreshed every few minutes). A trip
//!   pauses every guarded agent on that account.
//! - The pause is an owner pause (`by: "owner"`) whose `pauseId` starts with
//!   [`PAUSE_PREFIX`]: it holds at the next tool boundary like any owner
//!   pause, a Director's `agent_resume` cannot lift it, and it survives
//!   runtime restarts. An owner pause request on a guard-paused agent takes
//!   the pause over (the guard then never lifts it).
//! - Optional (default on): running subagents of a guard-paused agent are
//!   stopped at their next tool call (adapter `toolGateStopSubagents`).
//! - Resume: at the window's reset plus the agent's quota-continue jitter
//!   (30–119 s), after a fresh account reading, by pause identity only. A
//!   reading that shows the window still at the threshold moves the resume
//!   to its new reset.
//! - The owner resuming a guard pause (or a `resumeNow`) overrides the guard
//!   until that window resets.
//!
//! Routes (root, incl. client / device tokens):
//! - `GET /v2/quota-guard[?sessionId=]` → `{hostId, agents: [QuotaGuard]}`.
//! - `PUT /v2/quota-guard/{sessionId}` `{usedPercent?, keepalive?,
//!   stopSubagents?, note?}` → `{quotaGuard}` (enable or update).
//! - `DELETE /v2/quota-guard/{sessionId}` → `{quotaGuard}` (disable; lifts an
//!   active guard pause).
//! - `POST /v2/quota-guard/{sessionId}/resume` → `{quotaGuard}` (lift the
//!   active guard pause now; the guard stays off until that window resets).
//!
//! Host event `cutex/quotaGuard/changed` `{cutexSessionId, reason,
//! quotaGuard, hostId}`.
//!
//! State: `<runtime>/quota-guard/state-v1.json` (owner-private), written by
//! the Management process.

use std::collections::BTreeMap;
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::Mutex;

use chrono::{DateTime, TimeZone, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::http::server::{write_json_response, SimpleHttpRequest};

pub const FEATURE: &str = "quota-guard";
pub const PATH: &str = "/v2/quota-guard";
pub const CHANGED_EVENT: &str = "cutex/quotaGuard/changed";
/// Reserved `pauseId` prefix of a guard pause (an owner pause).
pub const PAUSE_PREFIX: &str = "quota-guard:";
pub const DEFAULT_USED_PERCENT: u8 = 98;
/// Keepalives are on by default once the owner turns the guard on (Director
/// 2026-12-29 after the live test: every keepalive read the cache, about
/// 1/20 of rewriting it). They still go out only for a 1-hour cache that would
/// not last until the resume, and stop after three failures.
pub const DEFAULT_KEEPALIVE: bool = true;
pub const MIN_USED_PERCENT: u8 = 50;
pub const MAX_USED_PERCENT: u8 = 99;
/// The adapter sends a keepalive only after this much main-thread idle time.
pub const KEEPALIVE_IDLE_SECS: i64 = 50 * 60;
/// Claude Code's main-conversation cache lifetime on a subscription.
pub const CACHE_TTL_SECS: i64 = 3600;
const MAX_NOTE_CHARS: usize = 300;
/// Re-check of a trip whose window reset is unknown.
const UNKNOWN_RESET_POLL_SECS: i64 = 10 * 60;
/// Without a known reset, the window has reset at most five hours later.
const WINDOW_SECS: i64 = 5 * 3600;
/// Two readings belong to different 5-hour windows when their resets are at
/// least this far apart (a new window starts after the old one reset, so its
/// reset is about five hours later; sources disagree by seconds or minutes).
const NEW_WINDOW_GAP_SECS: i64 = 3600;
/// Consecutive failed keepalives of one trip before keepalives stop.
pub const KEEPALIVE_MAX_FAILURES: u32 = 3;
/// First retry delay after a failed keepalive (doubled per failure).
const KEEPALIVE_RETRY_SECS: i64 = 120;
/// Retry of a guard pause lift that could not happen yet (active review,
/// store unavailable).
pub const LIFT_RETRY_SECS: i64 = 120;
const STATE_VERSION: u32 = 1;

pub const EXPORTED_SCHEMA: super::schema_export::ExportedSchema = super::schema_export::ExportedSchema {
    name: "quota-guard",
    title: "Quota guard",
    routes: &[
        "GET /v2/quota-guard",
        "PUT /v2/quota-guard/{sessionId}",
        "DELETE /v2/quota-guard/{sessionId}",
        "POST /v2/quota-guard/{sessionId}/resume",
        "host event cutex/quotaGuard/changed",
    ],
    text: include_str!("schema/export/quota-guard.json"),
};

pub fn is_guard_pause_id(id: &str) -> bool {
    id.starts_with(PAUSE_PREFIX)
}

pub fn is_guard_pause(pause: &crate::asks::store::AgentPause) -> bool {
    pause.by == "owner" && pause.by_cutex_session_id.is_none()
        && pause.pause_id.as_deref().is_some_and(is_guard_pause_id)
}

pub fn new_pause_id() -> String {
    format!("{PAUSE_PREFIX}{}", uuid::Uuid::new_v4())
}

// ---------------------------------------------------------------------------
// State

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct StateFile {
    pub version: u32,
    /// Guarded agents (an entry means enabled).
    pub agents: BTreeMap<String, Guard>,
    /// Active or overridden trips by agent.
    pub trips: BTreeMap<String, Trip>,
    /// Latest 5-hour window observation by Claude account.
    pub accounts: BTreeMap<String, Observation>,
    /// Cumulative keepalive metering by Claude account.
    pub metering: BTreeMap<String, Meter>,
    /// Last outcome by agent.
    pub last: BTreeMap<String, Outcome>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Guard {
    pub used_percent: u8,
    pub keepalive: bool,
    pub stop_subagents: bool,
    /// `owner` | `director`.
    pub set_by: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub set_by_session: Option<String>,
    pub set_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TripState {
    /// Recorded; the guard pause is being placed. Only a restart can leave a
    /// trip here (placement runs under [`pause_ops`]); the next reconcile then
    /// keeps it when the pause is current and drops it otherwise.
    Placing,
    /// The guard pause is current.
    Paused,
    /// The owner resumed (or took over) the pause: no trip until `resetAt`.
    Overridden,
}

/// A durable request to lift the guard pause, recorded before the lift and
/// finished once the pause is gone (a failed or interrupted lift is retried
/// by the worker, also after a restart).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Release {
    /// `clear` (the guard was disabled) | `resumeNow`.
    pub kind: String,
    pub by: String,
    pub at: i64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Trip {
    pub state: TripState,
    pub pause_id: String,
    pub account: String,
    /// The observed 5-hour usage that tripped the guard.
    pub used_percent: f64,
    pub threshold: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_at: Option<i64>,
    pub tripped_at: i64,
    /// When the quota window allows the next resume check.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_at: Option<i64>,
    /// Earliest retry after a lift failed or was deferred by a review.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lift_retry_at: Option<i64>,
    #[serde(default)]
    pub keepalives: u32,
    #[serde(default)]
    pub est_cache_read_tokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_keepalive_at: Option<i64>,
    /// Newest main request or keepalive the adapter reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_fresh_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keepalive_check_at: Option<i64>,
    /// Why keepalive stopped for this trip (`ttl_5m`, `unsupported`, …).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keepalive_off: Option<String>,
    /// Consecutive failed keepalives (reset by a sent one).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub keepalive_failures: u32,
    /// A lift of the guard pause that is recorded but not finished yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release: Option<Release>,
}

fn is_zero(value: &u32) -> bool {
    *value == 0
}

impl Trip {
    fn next_resume_at(&self) -> Option<i64> {
        self.resume_at.max(self.lift_retry_at)
    }

    /// The guard owns its pause: it is placed (or being placed) and no lift
    /// of it is pending.
    pub fn holds(&self) -> bool {
        matches!(self.state, TripState::Placing | TripState::Paused)
    }

    /// Whether `observation` belongs to a later 5-hour window than the one
    /// that tripped the guard (a window identity, never a lower percentage).
    pub fn later_window(&self, observation: &Observation) -> bool {
        let Some(reset) = observation.reset_at else {
            return false;
        };
        match self.reset_at {
            Some(old) => reset >= old + NEW_WINDOW_GAP_SECS,
            // Unknown reset: the observed window started after the trip.
            None => reset - WINDOW_SECS >= self.tripped_at,
        }
    }

    /// Keepalives stopped only because the cache outlived the old resume:
    /// check again once the resume moves later.
    fn rearm_keepalive(&mut self, now: i64) {
        if self.keepalive_off.is_none() && self.keepalive_check_at.is_none() && self.state == TripState::Paused {
            self.keepalive_check_at = Some(now + 60);
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Observation {
    pub used_percent: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_at: Option<i64>,
    pub observed_at: i64,
    /// `runtime` (a request's usage) | `usage` (the account reading).
    pub source: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Meter {
    pub keepalives: u64,
    pub est_cache_read_tokens: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Outcome {
    pub at: String,
    /// `tripped` | `resumed` | `overridden` | `rescheduled` | `enabled` |
    /// `updated` | `disabled` | `failed`.
    pub result: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

fn rfc3339(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

fn unix_rfc3339(secs: i64) -> Option<String> {
    Utc.timestamp_opt(secs, 0).single().map(rfc3339)
}

/// Requested settings (missing fields keep the current or default value).
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GuardPatch {
    #[serde(default)]
    pub used_percent: Option<u8>,
    #[serde(default)]
    pub keepalive: Option<bool>,
    #[serde(default)]
    pub stop_subagents: Option<bool>,
    #[serde(default)]
    pub note: Option<String>,
}

impl GuardPatch {
    pub fn validate(&self) -> Result<(), String> {
        if let Some(percent) = self.used_percent {
            if !(MIN_USED_PERCENT..=MAX_USED_PERCENT).contains(&percent) {
                return Err(format!("usedPercent must be {MIN_USED_PERCENT}..{MAX_USED_PERCENT}"));
            }
        }
        if self.note.as_ref().is_some_and(|note| note.chars().count() > MAX_NOTE_CHARS) {
            return Err(format!("note is limited to {MAX_NOTE_CHARS} characters"));
        }
        Ok(())
    }
}

/// What the worker should do for one trip whose resume time came.
#[derive(Debug, PartialEq)]
pub enum ResumeDecision {
    Resume,
    /// The window is still at the threshold: wait until this time.
    Wait(i64),
}

/// What a keepalive check should do now.
#[derive(Debug, PartialEq)]
pub enum KeepaliveStep {
    /// Ask the adapter (it sends only after [`KEEPALIVE_IDLE_SECS`]).
    Ask,
    /// The cache outlives the resume already; nothing more to do.
    Done,
}

impl StateFile {
    pub fn guard(&self, session: &str) -> Option<&Guard> {
        self.agents.get(session)
    }

    fn outcome(&mut self, session: &str, result: &str, reason: Option<&str>, now: DateTime<Utc>) {
        self.last.insert(session.to_string(), Outcome {
            at: rfc3339(now),
            result: result.into(),
            reason: reason.map(|reason| reason.chars().take(300).collect()),
        });
    }

    /// Who may change `session`'s guard. The owner always; a Director only
    /// another member's guard that the owner did not set (Director decision
    /// 2026-12-29, review P2-2).
    pub fn check_actor(&self, session: &str, by: &str, by_session: Option<&str>) -> Result<(), (&'static str, &'static str)> {
        if by == "owner" {
            return Ok(());
        }
        if by_session == Some(session) {
            return Err(("quota_guard_self", "an agent cannot change its own quota guard"));
        }
        if self.agents.get(session).is_some_and(|guard| guard.set_by == "owner") {
            return Err(("quota_guard_owner_set", "the owner set this quota guard; only the owner can change it"));
        }
        Ok(())
    }

    /// Enable or update the guard of `session`. Returns whether it changed and
    /// whether it was newly enabled.
    pub fn set(&mut self, session: &str, patch: &GuardPatch, by: &str, by_session: Option<&str>, now: DateTime<Utc>) -> (bool, bool) {
        let current = self.agents.get(session).cloned();
        let base = current.clone().unwrap_or(Guard {
            used_percent: DEFAULT_USED_PERCENT,
            keepalive: DEFAULT_KEEPALIVE,
            stop_subagents: true,
            set_by: by.into(),
            set_by_session: by_session.map(str::to_string),
            set_at: rfc3339(now),
            note: None,
        });
        let mut next = Guard {
            used_percent: patch.used_percent.unwrap_or(base.used_percent),
            keepalive: patch.keepalive.unwrap_or(base.keepalive),
            stop_subagents: patch.stop_subagents.unwrap_or(base.stop_subagents),
            note: match &patch.note {
                Some(note) if note.trim().is_empty() => None,
                Some(note) => Some(note.trim().to_string()),
                None => base.note.clone(),
            },
            ..base
        };
        let same = current.as_ref().is_some_and(|current| {
            current.used_percent == next.used_percent && current.keepalive == next.keepalive
                && current.stop_subagents == next.stop_subagents && current.note == next.note
        });
        // An owner save makes the guard the owner's, even with the same values
        // (a Director-set guard the owner saved unchanged): a Director can no
        // longer change or clear it (Director decision 2026-12-29).
        let adopted = by == "owner" && current.as_ref().is_some_and(|current| current.set_by != "owner");
        if same && !adopted {
            return (false, false);
        }
        next.set_by = by.into();
        next.set_by_session = by_session.map(str::to_string);
        next.set_at = rfc3339(now);
        let enabled = current.is_none();
        let keepalive_off = current.as_ref().is_some_and(|current| current.keepalive) && !next.keepalive;
        let keepalive_on = current.as_ref().is_some_and(|current| !current.keepalive) && next.keepalive;
        self.agents.insert(session.to_string(), next);
        if let Some(trip) = self.trips.get_mut(session) {
            if keepalive_off {
                trip.keepalive_check_at = None;
            } else if keepalive_on && trip.state == TripState::Paused && trip.release.is_none() {
                // Turned on again during the trip: keepalives resume for this
                // trip, starting over after an earlier stop (review P3).
                trip.keepalive_off = None;
                trip.keepalive_failures = 0;
                trip.keepalive_check_at = Some(now.timestamp() + 60);
            }
        }
        self.outcome(session, if enabled { "enabled" } else { "updated" }, Some(by), now);
        (true, enabled)
    }

    /// Disable the guard. A guard pause it holds is not dropped: the trip
    /// keeps a `clear` release until the pause is lifted ([`Self::released`]).
    /// Returns whether anything changed and the pause to lift, if any.
    pub fn clear(&mut self, session: &str, by: &str, now: DateTime<Utc>) -> (bool, Option<String>) {
        let removed = self.agents.remove(session).is_some();
        let mut lift = None;
        let mut changed = removed;
        match self.trips.get_mut(session) {
            Some(trip) if trip.holds() || trip.release.is_some() => {
                if trip.release.as_ref().is_none_or(|release| release.kind != "clear") {
                    trip.release = Some(Release { kind: "clear".into(), by: by.into(), at: now.timestamp() });
                    changed = true;
                }
                trip.keepalive_check_at = None;
                lift = Some(trip.pause_id.clone());
            }
            Some(_) => {
                self.trips.remove(session);
                changed = true;
            }
            None => {}
        }
        if changed {
            self.outcome(session, "disabled", Some(by), now);
        }
        (changed, lift)
    }

    /// `resumeNow`: record the lift of the guard pause (finished by
    /// [`Self::released`]); the guard then stays off until the reset.
    pub fn override_now(&mut self, session: &str, by: &str, now: DateTime<Utc>) -> Option<String> {
        let trip = self.trips.get_mut(session).filter(|trip| trip.holds())?;
        if trip.release.is_none() {
            trip.release = Some(Release { kind: "resumeNow".into(), by: by.into(), at: now.timestamp() });
        }
        trip.keepalive_check_at = None;
        Some(trip.pause_id.clone())
    }

    /// The guard pause of a trip with a release is gone: finish the release.
    pub fn released(&mut self, session: &str, now: DateTime<Utc>) -> Option<&'static str> {
        let trip = self.trips.get_mut(session)?;
        let release = trip.release.take()?;
        if release.kind == "clear" || !self.agents.contains_key(session) {
            self.trips.remove(session);
            return Some("disabled");
        }
        trip.state = TripState::Overridden;
        trip.resume_at = Some(trip.reset_at.unwrap_or(trip.tripped_at + WINDOW_SECS));
        trip.lift_retry_at = None;
        trip.keepalive_check_at = None;
        self.outcome(session, "overridden", Some(&release.by), now);
        Some("overridden")
    }

    /// Trips with a release still to finish.
    pub fn pending_releases(&self) -> Vec<(String, String)> {
        self.trips.iter()
            .filter(|(_, trip)| trip.release.is_some())
            .map(|(session, trip)| (session.clone(), trip.pause_id.clone()))
            .collect()
    }

    /// Whether `pause_id` (a guard pause current on `session`) is still owned
    /// by the guard. A guard pause nobody owns is lifted by the worker.
    pub fn owns_pause(&self, session: &str, pause_id: &str) -> bool {
        self.trips.get(session).is_some_and(|trip| trip.pause_id == pause_id && trip.holds() && trip.release.is_none())
    }

    /// Record an observation of `account`'s 5-hour window. Older readings and
    /// readings of an already reset window never replace a newer one.
    pub fn observe(&mut self, account: &str, used_percent: f64, reset_at: Option<i64>, observed_at: i64, source: &str) -> bool {
        if !used_percent.is_finite() || !(0.0..=100.0).contains(&used_percent) {
            return false;
        }
        if reset_at.is_some_and(|reset| reset <= observed_at) {
            return false;
        }
        if let Some(current) = self.accounts.get(account) {
            if current.observed_at > observed_at {
                return false;
            }
            if current.used_percent == used_percent && current.reset_at == reset_at && current.source == source
                && observed_at - current.observed_at < 60 {
                return false;
            }
        }
        self.accounts.insert(account.to_string(), Observation {
            used_percent,
            reset_at,
            observed_at,
            source: source.into(),
        });
        true
    }

    /// The current observation of `account`, if its window has not reset yet.
    pub fn current_observation(&self, account: &str, now: i64) -> Option<&Observation> {
        self.accounts.get(account).filter(|observation| match observation.reset_at {
            Some(reset) => reset > now,
            None => now - observation.observed_at < WINDOW_SECS,
        })
    }

    /// Whether `session` (guarded, on `account`) must be paused now; the
    /// caller has checked that it is not paused by anyone already.
    pub fn should_trip(&self, session: &str, account: &str, now: i64) -> Option<Observation> {
        let guard = self.agents.get(session)?;
        let observation = self.current_observation(account, now)?;
        if let Some(trip) = self.trips.get(session) {
            // An override lasts until its window resets: the reset time, or a
            // reading of a later window.
            let over = trip.state == TripState::Overridden
                && (trip.resume_at.is_none_or(|at| at <= now) || trip.later_window(observation));
            if !over {
                return None;
            }
        }
        (observation.used_percent >= f64::from(guard.used_percent)).then(|| observation.clone())
    }

    /// Record a trip whose guard pause `pause_id` is about to be placed
    /// ([`TripState::Placing`]; [`Self::placed`] or [`Self::not_placed`] next).
    pub fn trip(&mut self, session: &str, account: &str, pause_id: &str, observation: &Observation, jitter: i64, now: DateTime<Utc>) {
        let threshold = self.agents.get(session).map_or(DEFAULT_USED_PERCENT, |guard| guard.used_percent);
        let at = now.timestamp();
        self.trips.insert(session.to_string(), Trip {
            state: TripState::Placing,
            pause_id: pause_id.into(),
            account: account.into(),
            used_percent: observation.used_percent,
            threshold,
            reset_at: observation.reset_at,
            tripped_at: at,
            resume_at: Some(observation.reset_at.map_or(at + UNKNOWN_RESET_POLL_SECS, |reset| reset + jitter)),
            lift_retry_at: None,
            keepalives: 0,
            est_cache_read_tokens: 0,
            last_keepalive_at: None,
            cache_fresh_at: None,
            keepalive_check_at: Some(at + 60),
            keepalive_off: None,
            keepalive_failures: 0,
            release: None,
        });
    }

    /// The guard pause of a [`TripState::Placing`] trip is current.
    pub fn placed(&mut self, session: &str, now: DateTime<Utc>) -> bool {
        let Some(trip) = self.trips.get_mut(session).filter(|trip| trip.state == TripState::Placing) else {
            return false;
        };
        trip.state = TripState::Paused;
        let reason = format!("5h window {:.1}% used (threshold {}%)", trip.used_percent, trip.threshold);
        self.outcome(session, "tripped", Some(&reason), now);
        true
    }

    /// The guard pause of a [`TripState::Placing`] trip was not placed.
    pub fn not_placed(&mut self, session: &str) -> bool {
        if self.trips.get(session).is_some_and(|trip| trip.state == TripState::Placing) {
            self.trips.remove(session);
            return true;
        }
        false
    }

    /// Reconcile a trip with the agent's current pause. `current` is the
    /// current whole-agent pause ID (None: not paused). Callers hold
    /// [`pause_ops`], so a placement or lift is never half done here except
    /// after a restart. Returns whether the state changed.
    pub fn reconcile(&mut self, session: &str, current: Option<&str>, now: DateTime<Utc>) -> bool {
        let Some(trip) = self.trips.get_mut(session) else {
            return false;
        };
        let at = now.timestamp();
        let ours = current == Some(trip.pause_id.as_str());
        if trip.release.is_some() {
            // The worker finishes the lift (finish_releases).
            return false;
        }
        match trip.state {
            // Interrupted placement (a restart): keep a placed pause, drop the rest.
            TripState::Placing if ours => self.placed(session, now),
            TripState::Placing => self.not_placed(session),
            TripState::Overridden if ours => {
                // Our pause is current after all (it cannot come back once
                // gone, so it never left): the guard still owns it.
                trip.state = TripState::Paused;
                trip.resume_at = Some(trip.reset_at.map_or(at + UNKNOWN_RESET_POLL_SECS, |reset| reset.max(at)));
                true
            }
            TripState::Overridden => {
                if trip.resume_at.is_some_and(|resume| resume <= at) {
                    self.trips.remove(session);
                    return true;
                }
                false
            }
            // A maintenance pause placed on top of the guard pause is a
            // separate layer (r359): the guard pause stays the gate's identity
            // and the guard lifts only its own layer at the reset.
            TripState::Paused if ours => false,
            TripState::Paused => {
                // Anything else means the owner resumed the guard pause (a
                // maintenance layer under it was promoted) or took it over.
                trip.state = TripState::Overridden;
                trip.resume_at = Some(trip.reset_at.unwrap_or(trip.tripped_at + WINDOW_SECS));
                trip.lift_retry_at = None;
                trip.keepalive_check_at = None;
                self.outcome(session, "overridden", Some(if current.is_some() { "ownerPause" } else { "ownerResume" }), now);
                true
            }
        }
    }

    /// Trips whose resume time came.
    pub fn due_resumes(&self, now: i64) -> Vec<String> {
        self.trips.iter()
            .filter(|(_, trip)| trip.state == TripState::Paused && trip.release.is_none()
                && trip.next_resume_at().is_some_and(|at| at <= now))
            .map(|(session, _)| session.clone())
            .collect()
    }

    /// Decide a due resume. The guard resumes only once the window that
    /// tripped it has reset: its reset time passed, or a reading belongs to a
    /// later window ([`Trip::later_window`]). A lower reading inside the same
    /// window never resumes it (review P1-2).
    pub fn resume_decision(&self, session: &str, now: i64, jitter: i64) -> Option<ResumeDecision> {
        let trip = self.trips.get(session)?;
        let threshold = self.agents.get(session).map_or(trip.threshold, |guard| guard.used_percent);
        let newest = self.accounts.get(&trip.account).filter(|observation| trip.later_window(observation));
        if let Some(observation) = newest {
            // A later window that is already at the threshold: wait for its reset.
            if observation.used_percent >= f64::from(threshold) {
                if let Some(reset) = observation.reset_at.filter(|reset| *reset > now) {
                    return Some(ResumeDecision::Wait(reset + jitter));
                }
            }
            return Some(ResumeDecision::Resume);
        }
        // A newer reading of the same window may show a later reset.
        let corrected = self.accounts.get(&trip.account)
            .filter(|observation| observation.observed_at > trip.tripped_at)
            .and_then(|observation| observation.reset_at)
            .filter(|reset| *reset > now);
        if let Some(reset) = corrected {
            return Some(ResumeDecision::Wait(reset + jitter));
        }
        match trip.reset_at {
            Some(reset) if reset > now => Some(ResumeDecision::Wait(reset + jitter)),
            Some(_) => Some(ResumeDecision::Resume),
            None if now - trip.tripped_at >= WINDOW_SECS => Some(ResumeDecision::Resume),
            None => Some(ResumeDecision::Wait((now + UNKNOWN_RESET_POLL_SECS).min(trip.tripped_at + WINDOW_SECS))),
        }
    }

    /// Follow a reading newer than the trip. A reading of the same window may
    /// correct its reset (the resume moves with it); a reading of a later
    /// window resumes the agent now when it is below the threshold, or moves
    /// the trip to that window. A lower percentage alone changes nothing.
    /// Returns whether the trip changed.
    pub fn refresh_trip(&mut self, session: &str, now: i64, jitter: i64) -> bool {
        if self.trips.get(session).is_some_and(|trip| trip.state == TripState::Overridden) {
            return self.refresh_override(session, now);
        }
        let Some(trip) = self.trips.get(session).filter(|trip| trip.state == TripState::Paused && trip.release.is_none()) else {
            return false;
        };
        let threshold = self.agents.get(session).map_or(trip.threshold, |guard| guard.used_percent);
        let Some(observation) = self.accounts.get(&trip.account).cloned() else {
            return false;
        };
        if observation.observed_at <= trip.tripped_at {
            return false;
        }
        let trip = self.trips.get_mut(session).expect("trip checked above");
        let before = (trip.reset_at, trip.resume_at);
        let before_next = trip.next_resume_at();
        if trip.later_window(&observation) {
            if observation.used_percent < f64::from(threshold) {
                if trip.resume_at.is_none_or(|at| at > now) {
                    trip.resume_at = Some(now);
                }
            } else if let Some(reset) = observation.reset_at {
                trip.reset_at = Some(reset);
                trip.resume_at = Some(reset + jitter);
            }
        } else if let Some(reset) = observation.reset_at.filter(|reset| *reset > now && trip.reset_at != Some(*reset)) {
            trip.reset_at = Some(reset);
            trip.resume_at = Some(reset + jitter);
        }
        if (trip.reset_at, trip.resume_at) == before {
            return false;
        }
        if trip.next_resume_at() > before_next {
            trip.rearm_keepalive(now);
        }
        true
    }

    /// An override follows its window like a trip: a same-window reading
    /// corrects its end, a later window ends it.
    fn refresh_override(&mut self, session: &str, now: i64) -> bool {
        let Some(trip) = self.trips.get(session) else {
            return false;
        };
        let Some(observation) = self.accounts.get(&trip.account).filter(|observation| observation.observed_at > trip.tripped_at).cloned() else {
            return false;
        };
        if trip.later_window(&observation) {
            self.trips.remove(session);
            return true;
        }
        let trip = self.trips.get_mut(session).expect("trip checked above");
        match observation.reset_at.filter(|reset| *reset > now && trip.reset_at != Some(*reset)) {
            Some(reset) => {
                trip.reset_at = Some(reset);
                trip.resume_at = Some(reset);
                true
            }
            None => false,
        }
    }

    pub fn reschedule(&mut self, session: &str, until: i64, now: DateTime<Utc>) -> bool {
        let Some(trip) = self.trips.get_mut(session) else {
            return false;
        };
        if trip.resume_at == Some(until) {
            return false;
        }
        let before = trip.next_resume_at();
        trip.resume_at = Some(until);
        if trip.next_resume_at() > before {
            trip.rearm_keepalive(now.timestamp());
        }
        self.outcome(session, "rescheduled", unix_rfc3339(until).as_deref(), now);
        true
    }

    /// A lift that could not happen yet (active review, store error): try again later.
    pub fn retry_lift(&mut self, session: &str, now: i64) -> bool {
        let Some(trip) = self.trips.get_mut(session).filter(|trip| trip.state == TripState::Paused && trip.release.is_none()) else {
            return false;
        };
        let at = now + LIFT_RETRY_SECS;
        if trip.lift_retry_at.is_some_and(|retry| retry >= at) {
            return false;
        }
        trip.lift_retry_at = Some(at);
        true
    }

    /// The guard lifted its pause.
    pub fn resumed(&mut self, session: &str, reason: &str, now: DateTime<Utc>) {
        self.trips.remove(session);
        self.outcome(session, "resumed", Some(reason), now);
    }

    /// Whether `session`'s current guard pause stops its subagents.
    pub fn stops_subagents(&self, session: &str) -> bool {
        self.agents.get(session).is_some_and(|guard| guard.stop_subagents)
            && self.trips.get(session).is_some_and(|trip| trip.holds() && trip.release.is_none())
    }

    /// Whether a keepalive may go out for `session` now: the guard is on with
    /// keepalives, and its pause is current and still owned by it.
    pub fn keepalive_allowed(&self, session: &str, current: Option<&str>) -> bool {
        self.agents.get(session).is_some_and(|guard| guard.keepalive)
            && self.trips.get(session).is_some_and(|trip| trip.state == TripState::Paused && trip.release.is_none()
                && trip.keepalive_off.is_none() && current == Some(trip.pause_id.as_str()))
    }

    /// Trips due for a keepalive check.
    pub fn due_keepalives(&self, now: i64) -> Vec<String> {
        let mut due: Vec<_> = self.keepalive_checks()
            .filter(|(at, _)| *at <= now)
            .collect();
        due.sort_unstable();
        due.into_iter().map(|(_, session)| session.clone()).collect()
    }

    fn keepalive_checks(&self) -> impl Iterator<Item = (i64, &String)> {
        self.trips.iter()
            .filter(|(session, trip)| trip.state == TripState::Paused && trip.release.is_none()
                && trip.keepalive_off.is_none() && self.agents.get(*session).is_some_and(|guard| guard.keepalive))
            .filter_map(|(session, trip)| trip.keepalive_check_at.map(|at| (at, session)))
    }

    /// Whether a keepalive is still useful: the cache must outlive the resume.
    pub fn keepalive_step(&self, session: &str) -> Option<KeepaliveStep> {
        let trip = self.trips.get(session)?;
        Some(match (trip.cache_fresh_at, trip.next_resume_at()) {
            (Some(fresh), Some(resume)) if fresh + CACHE_TTL_SECS >= resume + 300 => KeepaliveStep::Done,
            _ => KeepaliveStep::Ask,
        })
    }

    /// Apply an adapter `thread/cacheKeepalive` result (or a transport error)
    /// for `session` and the original pause on `account`. A request that may have reached the API
    /// (`sent`, or `requested` with an uncertain end) is metered on the
    /// account even when the trip is gone by now (review P2-3). Failures back
    /// off and stop keepalives after [`KEEPALIVE_MAX_FAILURES`] (P2-4).
    pub fn keepalive_result(&mut self, session: &str, pause_id: &str, account: &str, result: Result<&Value, &str>, now: i64) -> bool {
        let sent = result.is_ok_and(|value| value.get("sent").and_then(Value::as_bool) == Some(true));
        let requested = sent || result.is_ok_and(|value| value.get("requested").and_then(Value::as_bool) == Some(true));
        let tokens = result.ok().and_then(|value| value.get("estimatedCacheReadTokens")).and_then(Value::as_u64).unwrap_or(0);
        let parse = |value: &Value, key: &str| {
            value.get(key).and_then(Value::as_str)
                .and_then(|at| DateTime::parse_from_rfc3339(at).ok())
                .map(|at| at.timestamp())
        };
        let adapter_keepalive = result.ok().and_then(|value| parse(value, "lastKeepaliveAt"));
        // A keepalive this host gave up on (its request timed out) may have
        // been answered later: the adapter then reports a newer
        // `lastKeepaliveAt` than any keepalive counted here (review P3-3).
        let matching = self.trips.get(session).filter(|trip| trip.pause_id == pause_id && trip.account == account);
        let late = !requested && matching.is_some_and(|trip| {
            adapter_keepalive.is_some_and(|at| at > trip.last_keepalive_at.unwrap_or(trip.tripped_at))
        });
        let mut changed = false;
        if requested || late {
            let meter = self.metering.entry(account.to_string()).or_default();
            meter.keepalives += 1;
            meter.est_cache_read_tokens += tokens;
            changed = true;
        }
        if matching.is_none() || !self.keepalive_allowed(session, Some(pause_id)) {
            return changed;
        }
        let trip = self.trips.get_mut(session).expect("matching trip checked above");
        let before = trip.clone();
        if requested || late {
            trip.keepalives += 1;
            trip.est_cache_read_tokens += tokens;
            trip.last_keepalive_at = Some(adapter_keepalive.unwrap_or(now));
        }
        if late {
            trip.keepalive_failures = 0;
        }
        let failure = |trip: &mut Trip, reason: &str| {
            trip.keepalive_failures += 1;
            if trip.keepalive_failures >= KEEPALIVE_MAX_FAILURES {
                trip.keepalive_off = Some(format!("failed: {}", reason.chars().take(120).collect::<String>()));
                trip.keepalive_check_at = None;
            } else {
                trip.keepalive_check_at = Some(now + KEEPALIVE_RETRY_SECS * (1 << (trip.keepalive_failures - 1)));
            }
        };
        match result {
            Err(error) => failure(trip, error),
            Ok(value) => {
                let fresh = [parse(value, "lastMainRequestAt"), parse(value, "lastKeepaliveAt")]
                    .into_iter().flatten().max();
                if fresh.is_some() {
                    trip.cache_fresh_at = fresh.max(trip.cache_fresh_at);
                }
                let reason = value.get("reason").and_then(Value::as_str).unwrap_or("");
                if sent {
                    trip.keepalive_failures = 0;
                    trip.cache_fresh_at = Some(now.max(trip.cache_fresh_at.unwrap_or(now)));
                    trip.keepalive_check_at = Some(now + KEEPALIVE_IDLE_SECS);
                } else {
                    match reason {
                        "not_idle_long_enough" => {
                            let next = trip.cache_fresh_at.map_or(now + 600, |fresh| fresh + KEEPALIVE_IDLE_SECS + 5);
                            trip.keepalive_check_at = Some(next.clamp(now + 60, now + KEEPALIVE_IDLE_SECS));
                        }
                        "no_runtime" => trip.keepalive_check_at = Some(now + 600),
                        "busy" => trip.keepalive_check_at = Some(now + 60),
                        "capabilities_unavailable" => trip.keepalive_check_at = Some(now + KEEPALIVE_RETRY_SECS),
                        "ttl_5m" | "unsupported" | "no_cache" => {
                            trip.keepalive_off = Some(reason.into());
                            trip.keepalive_check_at = None;
                        }
                        other => failure(trip, if other.is_empty() { "unknown" } else { other }),
                    }
                }
            }
        }
        changed || *trip != before
    }

    /// The current pause could not be verified. Check it again without using
    /// up a keepalive attempt or touching a replacement pause.
    pub fn retry_keepalive_check(&mut self, session: &str, pause_id: &str, now: i64) -> bool {
        if !self.keepalive_allowed(session, Some(pause_id)) {
            return false;
        }
        let Some(trip) = self.trips.get_mut(session).filter(|trip| trip.keepalive_check_at.is_some_and(|at| at <= now)) else {
            return false;
        };
        trip.keepalive_check_at = Some(now + KEEPALIVE_RETRY_SECS);
        true
    }

    /// End the check for this pause when the cache will suffice or the
    /// scheduled keepalive no longer applies.
    pub fn keepalive_done(&mut self, session: &str, pause_id: &str) -> bool {
        self.trips.get_mut(session).filter(|trip| trip.pause_id == pause_id)
            .is_some_and(|trip| trip.keepalive_check_at.take().is_some())
    }

    /// Next time the worker has something to do.
    pub fn next_at(&self) -> Option<i64> {
        self.next_resume_at().into_iter().chain(self.next_keepalive_at()).min()
    }

    pub fn next_resume_at(&self) -> Option<i64> {
        self.trips.values()
            // A pending release is retried on every pass (MAX_SLEEP).
            .filter(|trip| trip.state != TripState::Placing && trip.release.is_none())
            .filter_map(Trip::next_resume_at)
            .min()
    }

    pub fn next_keepalive_at(&self) -> Option<i64> {
        self.keepalive_checks().map(|(at, _)| at).min()
    }

    /// The guard's view of `session`. `account` is its Claude account and
    /// `unsupported` why the guard does not apply to it ([`unsupported_reason`];
    /// None: it applies).
    pub fn view(&self, session: &str, account: Option<&str>, unsupported: Option<&str>, now: i64) -> Value {
        let guard = self.agents.get(session);
        let trip = self.trips.get(session);
        let account = account.map(str::to_string).or_else(|| trip.map(|trip| trip.account.clone()));
        let observation = account.as_deref().and_then(|account| self.accounts.get(account));
        json!({
            "cutexSessionId": session,
            "enabled": guard.is_some(),
            "usedPercent": guard.map_or(DEFAULT_USED_PERCENT, |guard| guard.used_percent),
            "keepalive": guard.map_or(DEFAULT_KEEPALIVE, |guard| guard.keepalive),
            "stopSubagents": guard.is_none_or(|guard| guard.stop_subagents),
            "setBy": guard.map(|guard| guard.set_by.clone()),
            "setBySession": guard.and_then(|guard| guard.set_by_session.clone()),
            "setAt": guard.map(|guard| guard.set_at.clone()),
            "note": guard.and_then(|guard| guard.note.clone()),
            "supported": unsupported.is_none() && account.is_some(),
            "unsupportedReason": unsupported.or(account.is_none().then_some(UNSUPPORTED_NOT_CLAUDE)),
            "accountId": account,
            "window": observation.map(|observation| json!({
                "usedPercent": observation.used_percent,
                "resetAt": observation.reset_at.and_then(unix_rfc3339),
                "observedAt": unix_rfc3339(observation.observed_at),
                "source": observation.source,
                "current": observation.reset_at.is_none_or(|reset| reset > now),
            })),
            "trip": trip.map(|trip| json!({
                "state": trip.state,
                "pauseId": trip.pause_id,
                "usedPercent": trip.used_percent,
                "threshold": trip.threshold,
                "resetAt": trip.reset_at.and_then(unix_rfc3339),
                "trippedAt": unix_rfc3339(trip.tripped_at),
                "resumeAt": trip.next_resume_at().and_then(unix_rfc3339),
                "keepalives": trip.keepalives,
                "estimatedCacheReadTokens": trip.est_cache_read_tokens,
                "lastKeepaliveAt": trip.last_keepalive_at.and_then(unix_rfc3339),
                "cacheFreshAt": trip.cache_fresh_at.and_then(unix_rfc3339),
                "keepaliveOff": trip.keepalive_off,
                "keepaliveFailures": trip.keepalive_failures,
                "releasePending": trip.release.as_ref().map(|release| release.kind.clone()),
            })),
            "metering": account.as_deref().and_then(|account| self.metering.get(account)),
            "last": self.last.get(session),
        })
    }
}

// ---------------------------------------------------------------------------
// Runtime event parsing (pure)

/// The 5-hour window of an `account/rateLimits/updated` (or `read`) payload:
/// `(usedPercent, resetsAt)` of `rateLimits.primary` when it is the 300-minute
/// window.
pub fn five_hour_window(params: &Value) -> Option<(f64, Option<i64>)> {
    let primary = params.pointer("/rateLimits/primary")?;
    if primary.get("windowDurationMins").and_then(Value::as_i64) != Some(300) {
        return None;
    }
    // The adapter also reports the unrounded value (`usedPercentExact`).
    let used = primary.get("usedPercentExact").and_then(Value::as_f64)
        .or_else(|| primary.get("usedPercent").and_then(Value::as_f64))?;
    let reset = primary.get("resetsAt").and_then(Value::as_i64).filter(|reset| *reset > 0);
    Some((used, reset))
}

/// When the adapter observed the 5-hour window of an `account/rateLimits/read`
/// result (claude-r82: `providerRateLimits.rows[id = five_hour].observedAt`,
/// unix seconds). The adapter answers from its last reading, which can be up to
/// 15 minutes old, so this, not the time of the request, dates the reading.
pub fn five_hour_observed_at(params: &Value) -> Option<i64> {
    params.pointer("/providerRateLimits/rows")?.as_array()?.iter()
        .find(|row| row.get("id").and_then(Value::as_str) == Some("five_hour"))?
        .get("observedAt").and_then(Value::as_i64)
        .filter(|at| *at > 0)
}

/// The 5-hour window of a stored Claude account reading.
pub fn five_hour_from_snapshot(snapshot: &super::profile_quota_claude::ClaudeQuotaSnapshot) -> Option<(f64, Option<i64>, i64)> {
    let fetched = snapshot.fetched_at?;
    let window = snapshot.windows.iter().find(|window| window.label == "5h")?;
    Some((window.used_percent, window.reset_at, fetched))
}

// ---------------------------------------------------------------------------
// Store

/// Serialises this process's writers; [`Store::with_state`] also takes the
/// state file's cross-process lock, because the Director tool runs in the
/// Agent Bus process and the guard in the Management process.
static STORE_LOCK: Mutex<()> = Mutex::new(());

pub struct Store {
    path: PathBuf,
}

/// The exclusive cross-process lock of a state file (`<file>.lock` beside it).
fn lock_file(path: &std::path::Path) -> anyhow::Result<std::fs::File> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let lock = std::fs::OpenOptions::new().create(true).truncate(false).read(true).write(true)
        .open(path.with_extension("lock"))?;
    fs2::FileExt::lock_exclusive(&lock)?;
    Ok(lock)
}

/// A single committed view shared by the changed sessions. Publish it only
/// after the store and pause operation locks have been released.
pub struct TripChanges {
    pub state: StateFile,
    pub sessions: Vec<String>,
}

impl TripChanges {
    fn collect(state: &StateFile, sessions: Vec<String>) -> Option<Self> {
        (!sessions.is_empty()).then(|| Self { state: state.clone(), sessions })
    }
}

impl Store {
    pub fn open_default() -> anyhow::Result<Self> {
        Ok(Self::at(crate::config::paths::runtime_dir()?.join("quota-guard/state-v1.json")))
    }

    pub fn at(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    fn read(&self) -> anyhow::Result<StateFile> {
        #[cfg(test)]
        tests::STORE_COUNTS.with(|counts| {
            let (reads, locks, writes) = counts.get();
            counts.set((reads + 1, locks, writes));
        });
        match std::fs::read(&self.path) {
            Ok(bytes) => Ok(serde_json::from_slice(&bytes)?),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(StateFile::default()),
            Err(error) => Err(error.into()),
        }
    }

    pub fn snapshot(&self) -> anyhow::Result<StateFile> {
        let _guard = STORE_LOCK.lock().unwrap_or_else(|error| error.into_inner());
        self.read()
    }

    /// Caller holds pause_ops. A failed read is unknown, never a resume.
    /// Copy only IDs needed for this pass and release AskStore before the
    /// cross-process guard transaction.
    pub fn reconcile_trips(&self, asks: &crate::asks::store::AskStore) -> anyhow::Result<Option<TripChanges>> {
        self.reconcile_with(|snapshot| {
            let current = asks.peek_shared()?;
            Ok(snapshot.trips.keys().filter_map(|session| {
                let id = pause_id_in(current.as_deref()?, session)?;
                Some((session.clone(), id.to_owned()))
            }).collect())
        }, Utc::now())
    }

    fn reconcile_with(
        &self, load: impl FnOnce(&StateFile) -> anyhow::Result<BTreeMap<String, String>>, now: DateTime<Utc>,
    ) -> anyhow::Result<Option<TripChanges>> {
        let snapshot = self.snapshot()?;
        if snapshot.trips.is_empty() {
            return Ok(None);
        }
        let pauses = load(&snapshot)?;
        self.with_state(|state| {
            let mut changed = Vec::new();
            for (session, trip) in &snapshot.trips {
                // A cross-process clear, release or replacement supersedes
                // observations made against the old trip.
                if state.trips.get(session) == Some(trip)
                    && state.reconcile(session, pauses.get(session).map(String::as_str), now)
                {
                    changed.push(session.clone());
                }
            }
            TripChanges::collect(state, changed)
        })
    }

    pub fn refresh_trips(&self, now: i64) -> anyhow::Result<Option<TripChanges>> {
        if self.snapshot()?.trips.is_empty() {
            return Ok(None);
        }
        self.with_state(|state| {
            let mut sessions = state.trips.keys().cloned().collect::<Vec<_>>();
            sessions.retain(|session| state.refresh_trip(session, now, super::quota_continue::jitter_secs(session)));
            TripChanges::collect(state, sessions)
        })
    }

    /// Read, mutate and write under the process lock and the file's
    /// cross-process lock (no write when unchanged). `mutate` only changes
    /// the state in memory: nothing slow runs under the locks.
    pub fn with_state<T>(&self, mutate: impl FnOnce(&mut StateFile) -> T) -> anyhow::Result<T> {
        let _guard = STORE_LOCK.lock().unwrap_or_else(|error| error.into_inner());
        let _file = lock_file(&self.path)?;
        #[cfg(test)]
        tests::STORE_COUNTS.with(|counts| {
            let (reads, locks, writes) = counts.get();
            counts.set((reads, locks + 1, writes));
        });
        let mut state = self.read()?;
        let before = state.clone();
        let result = mutate(&mut state);
        if state != before {
            state.version = STATE_VERSION;
            crate::config::atomic::write_private_pretty_json_atomic(&self.path, &state, "quota guard state")?;
            #[cfg(test)]
            tests::STORE_COUNTS.with(|counts| {
                let (reads, locks, writes) = counts.get();
                counts.set((reads, locks, writes + 1));
            });
        }
        Ok(result)
    }
}

/// Publish `cutex/quotaGuard/changed` for `session`.
pub fn publish(state: &StateFile, session: &str, reason: &str) {
    let Ok(repository) = super::repository::management_v2_repository() else {
        return;
    };
    if let Err(error) = super::server::append_cutex_event(
        repository,
        super::services::HOST_EVENT_SESSION_ID,
        super::model::EventCorrelation::default(),
        CHANGED_EVENT,
        json!({
            "cutexSessionId": session,
            "reason": reason,
            "quotaGuard": view_of(state, session, Utc::now().timestamp()),
            "hostId": crate::platform::host::current_host_name(),
        }),
    ) {
        eprintln!("quota guard: could not publish event: {error:#}");
    }
}

/// The Claude account of `session` (None for other runtimes).
pub fn account_of(session: &str) -> Option<String> {
    let record = crate::session::store::shared_session_row(session).ok().flatten()?;
    crate::runtime::claude_accounts::session_account_id(&crate::runtime::claude_accounts::load_cached(), &record)
}

/// The agent has no Claude account (another runtime).
pub const UNSUPPORTED_NOT_CLAUDE: &str = "not_claude";
/// An API-key Claude account: no subscription windows.
pub const UNSUPPORTED_API_KEY: &str = "api_key";
/// The account's plan has no 5-hour window (for example Claude Ultra): its
/// latest usage reading lists windows, none of them the 5-hour one.
pub const UNSUPPORTED_NO_FIVE_HOUR: &str = "no_five_hour_window";

/// Why the guard does not apply to `account` (None: it applies, or no usage
/// reading says otherwise yet).
pub fn unsupported_reason(account: Option<&str>) -> Option<&'static str> {
    let Some(account) = account else {
        return Some(UNSUPPORTED_NOT_CLAUDE);
    };
    if is_api_account(&crate::runtime::claude_accounts::load_cached(), account) {
        return Some(UNSUPPORTED_API_KEY);
    }
    let reading = super::profile_quota_native::store_dir().ok()
        .and_then(|dir| super::profile_quota_claude::load_at(&dir, account));
    reading.as_ref().is_some_and(lacks_five_hour_window).then_some(UNSUPPORTED_NO_FIVE_HOUR)
}

/// A successful usage reading that lists windows but no 5-hour one.
pub fn lacks_five_hour_window(snapshot: &super::profile_quota_claude::ClaudeQuotaSnapshot) -> bool {
    snapshot.fetched_at.is_some() && !snapshot.windows.is_empty() && !snapshot.windows.iter().any(|window| window.label == "5h")
}

/// [`StateFile::view`] with `session`'s current account.
pub fn view_of(state: &StateFile, session: &str, now: i64) -> Value {
    let account = account_of(session);
    state.view(session, account.as_deref(), unsupported_reason(account.as_deref()), now)
}

/// Whether `account` is an API-key Claude account (no subscription windows).
pub fn is_api_account(registry: &crate::runtime::claude_accounts::ClaudeAccountsFile, account: &str) -> bool {
    registry.accounts.iter()
        .any(|entry| entry.id == account && entry.kind == crate::runtime::claude_accounts::ClaudeAccountKind::Api)
}

/// Whether `session`'s current guard pause stops its subagents (cheap read).
pub fn stops_subagents_default(session: &str) -> bool {
    Store::open_default().and_then(|store| store.snapshot()).is_ok_and(|state| state.stops_subagents(session))
}

// ---------------------------------------------------------------------------
// Pause operations

fn pause_id_in<'a>(state: &'a crate::asks::store::AskState, session: &str) -> Option<&'a str> {
    let pause = state.presence.get(session)?.agent_pause.as_ref()?;
    Some(pause.pause_id.as_deref().unwrap_or_default())
}

/// The current whole-agent pause ID of `session`.
/// `Some("")` stands for a legacy pause without an ID.
pub fn current_pause_id(asks: &crate::asks::store::AskStore, session: &str) -> anyhow::Result<Option<String>> {
    Ok(asks.peek_shared()?.and_then(|state| pause_id_in(&state, session).map(str::to_owned)))
}

/// Every session whose current whole-agent pause is a guard pause, with its ID.
pub fn current_guard_pauses(asks: &crate::asks::store::AskStore) -> anyhow::Result<BTreeMap<String, String>> {
    Ok(asks.peek_shared()?.map(|state| {
        state.presence.iter()
            .filter_map(|(session, presence)| {
                let pause = presence.agent_pause.as_ref().filter(|pause| is_guard_pause(pause))?;
                Some((session.clone(), pause.pause_id.clone()?))
            })
            .collect()
    }).unwrap_or_default())
}

fn after_pause_change(asks: &crate::asks::store::AskStore, session: &str) {
    super::admission::changed(session);
    super::asks::publish_pending_notices(asks);
}

/// Place the guard pause `pause_id` on `session` unless any whole-agent
/// pause is current. Returns whether this pause was placed.
pub fn place_pause(asks: &crate::asks::store::AskStore, session: &str, pause_id: &str, now: DateTime<Utc>) -> Result<bool, crate::asks::store::AskError> {
    debug_assert!(is_guard_pause_id(pause_id));
    let mut result = crate::asks::agent_pause::pause_intent(asks, session, "owner", None, now, Some(pause_id))?;
    crate::asks::automatic_gate::finish_agent(asks, session, &mut result);
    let placed = result["changed"] == true && result["agentPause"]["pauseId"] == pause_id;
    after_pause_change(asks, session);
    Ok(placed)
}

/// Result of lifting a guard pause.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lift {
    /// The guard pause was current and is lifted.
    Lifted,
    /// The guard pause is not current (nothing to lift).
    Gone,
    /// An incoming review holds the agent: try again later.
    Deferred,
}

/// Lift `session`'s guard pause `pause_id` (no effect on any other pause).
pub fn lift_pause(asks: &crate::asks::store::AskStore, session: &str, pause_id: &str) -> Result<Lift, crate::asks::store::AskError> {
    match crate::asks::agent_pause::resume_guard_pause_in_store(asks, session, pause_id) {
        Ok(result) => {
            let changed = result["changed"] == true;
            if changed {
                after_pause_change(asks, session);
            }
            Ok(if changed { Lift::Lifted } else { Lift::Gone })
        }
        Err(error) if error.code == "revert_review_active" => Ok(Lift::Deferred),
        Err(error) => Err(error),
    }
}

static PAUSE_OPS: Mutex<()> = Mutex::new(());

/// Serialises the guard's pause placements, lifts and reconciles in this
/// process, so a reconcile never sees a placement or a lift half done. Only a
/// restart can interrupt one; the durable [`TripState::Placing`] and
/// [`Release`] records let the worker finish it then.
pub fn pause_ops() -> std::sync::MutexGuard<'static, ()> {
    PAUSE_OPS.lock().unwrap_or_else(|error| error.into_inner())
}

/// Finish the recorded release of `session`'s guard pause: lift it and, once
/// it is gone, drop or override the trip. A deferred or failed lift stays
/// recorded for the worker. Caller holds [`pause_ops`]. Returns whether the
/// pause is gone (and the release finished).
pub fn finish_release(store: &Store, asks: &crate::asks::store::AskStore, session: &str, pause_id: &str) -> Result<bool, OpError> {
    let lift = lift_pause(asks, session, pause_id).map_err(|error| OpError::new(error.code, error.detail))?;
    if lift == Lift::Deferred {
        return Ok(false);
    }
    let now = Utc::now();
    let finished = store
        .with_state(|state| state.released(session, now).map(|reason| (reason, state.clone())))
        .map_err(unavailable)?;
    if let Some((reason, state)) = finished {
        publish(&state, session, reason);
    }
    Ok(true)
}

/// After a [`TripState::Placing`] trip settled (`state`, as written): a
/// release recorded meanwhile (a Director `clear` / `resumeNow` from the
/// Agent Bus process, which only records it) is finished at once, so the
/// pause just placed is not left for a later pass. Caller holds
/// [`pause_ops`]. Returns the state after the release, if there was one.
pub fn finish_pending_release(store: &Store, asks: &crate::asks::store::AskStore, session: &str, state: &StateFile) -> Option<StateFile> {
    let pause_id = state.trips.get(session).filter(|trip| trip.release.is_some())?.pause_id.clone();
    if let Err(error) = finish_release(store, asks, session, &pause_id) {
        eprintln!("quota guard: {session}: release failed ({}: {}); the worker retries", error.code, error.message);
    }
    store.snapshot().ok()
}

/// Where a recorded release (`clear`, `resumeNow`) is finished.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LiftBy {
    /// Here and now: the owner API, in the Management process, under
    /// [`pause_ops`].
    Here,
    /// By the guard worker in the Management process (at most one pass,
    /// about 20 seconds, later). The Director tool runs in the Agent Bus
    /// process, where [`pause_ops`] cannot serialise it with a placement.
    Worker,
}

/// Who changes a guard (`set_by`).
#[derive(Clone, Debug)]
pub struct Actor {
    pub by: &'static str,
    pub session: Option<String>,
}

pub fn owner() -> Actor {
    Actor { by: "owner", session: None }
}

#[derive(Debug)]
pub struct OpError {
    pub code: &'static str,
    pub message: String,
}

impl OpError {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self { code, message: message.into() }
    }
}

fn unavailable(error: impl std::fmt::Display) -> OpError {
    OpError::new("quota_guard_unavailable", error.to_string())
}

fn check_actor(state: &StateFile, session: &str, actor: &Actor) -> Result<(), OpError> {
    state.check_actor(session, actor.by, actor.session.as_deref()).map_err(|(code, message)| OpError::new(code, message))
}

/// Enable or update the guard (owner API and Director tool).
pub fn set_guard(session: &str, patch: &GuardPatch, actor: &Actor) -> Result<Value, OpError> {
    patch.validate().map_err(|message| OpError::new("invalid_arguments", message))?;
    let unsupported = |reason: &str| OpError::new("quota_guard_unsupported", match reason {
        UNSUPPORTED_NO_FIVE_HOUR => "this account's plan has no 5-hour window; the quota guard does not apply",
        UNSUPPORTED_API_KEY => "an API-key account has no 5-hour window; the quota guard does not apply",
        _ => "the quota guard covers Claude subscription agents only",
    });
    let account = account_of(session).ok_or_else(|| unsupported(UNSUPPORTED_NOT_CLAUDE))?;
    // Without a 5-hour window (an API-key account, a plan without one) the
    // guard would never trip: refuse instead (review P3-8, owner 2026-12-29).
    if let Some(reason) = unsupported_reason(Some(&account)) {
        return Err(unsupported(reason));
    }
    let store = Store::open_default().map_err(unavailable)?;
    let now = Utc::now();
    let (changed, enabled, state) = store
        .with_state(|state| {
            check_actor(state, session, actor)?;
            let (changed, enabled) = state.set(session, patch, actor.by, actor.session.as_deref(), now);
            Ok((changed, enabled, state.clone()))
        })
        .map_err(unavailable)??;
    if changed {
        publish(&state, session, if enabled { "enabled" } else { "updated" });
    }
    Ok(json!({"quotaGuard": state.view(session, Some(&account), None, now.timestamp()), "changed": changed}))
}

/// Lift a recorded release now when possible; otherwise the worker finishes it.
fn release_now(store: &Store, session: &str, pause_id: &str) -> (bool, bool) {
    let _ops = pause_ops();
    let lifted = crate::asks::store::AskStore::open_default()
        .map_err(unavailable)
        .and_then(|asks| finish_release(store, &asks, session, pause_id));
    match lifted {
        Ok(true) => (true, false),
        Ok(false) => (false, true),
        Err(error) => {
            eprintln!("quota guard: {session}: lift failed ({}: {}); the worker retries", error.code, error.message);
            (false, true)
        }
    }
}

/// Record a `clear`: the guard is off; a guard pause it holds (or is
/// placing) keeps a `clear` release until it is lifted.
pub fn record_clear(store: &Store, session: &str, actor: &Actor, now: DateTime<Utc>) -> Result<(bool, Option<String>, StateFile), OpError> {
    store
        .with_state(|state| {
            check_actor(state, session, actor)?;
            let (changed, lift) = state.clear(session, actor.by, now);
            Ok((changed, lift, state.clone()))
        })
        .map_err(unavailable)?
}

/// Disable the guard. A guard pause it holds is lifted now or, when that
/// cannot happen yet (an incoming review, a store error) or `lift_by` is
/// [`LiftBy::Worker`], by the worker.
pub fn clear_guard(session: &str, actor: &Actor, lift_by: LiftBy) -> Result<Value, OpError> {
    let store = Store::open_default().map_err(unavailable)?;
    let now = Utc::now();
    let (changed, lift, state) = record_clear(&store, session, actor, now)?;
    let (resumed, pending) = match (&lift, lift_by) {
        (Some(pause_id), LiftBy::Here) => release_now(&store, session, pause_id),
        (Some(_), LiftBy::Worker) => (false, true),
        (None, _) => (false, false),
    };
    let state = if lift.is_some() { store.snapshot().unwrap_or(state) } else { state };
    if changed && !resumed {
        publish(&state, session, if pending { "releasePending" } else { "disabled" });
    }
    Ok(json!({
        "quotaGuard": view_of(&state, session, now.timestamp()),
        "changed": changed, "resumed": resumed, "releasePending": pending,
    }))
}

/// Lift the active guard pause now (or record it for the worker, see
/// [`LiftBy`]); the guard stays off until the reset.
pub fn resume_now(session: &str, actor: &Actor, lift_by: LiftBy) -> Result<Value, OpError> {
    let store = Store::open_default().map_err(unavailable)?;
    let now = Utc::now();
    let lift = store
        .with_state(|state| {
            check_actor(state, session, actor)?;
            Ok(state.override_now(session, actor.by, now))
        })
        .map_err(unavailable)??;
    let Some(pause_id) = lift else {
        return Err(OpError::new("quota_guard_not_paused", "the quota guard has not paused this agent"));
    };
    let (resumed, pending) = match lift_by {
        LiftBy::Here => release_now(&store, session, &pause_id),
        LiftBy::Worker => (false, true),
    };
    let state = store.snapshot().map_err(unavailable)?;
    if pending {
        publish(&state, session, "releasePending");
    }
    Ok(json!({
        "quotaGuard": view_of(&state, session, now.timestamp()),
        "changed": true, "resumed": resumed, "releasePending": pending,
    }))
}

pub fn get_view(session: &str) -> Result<Value, OpError> {
    let state = Store::open_default().and_then(|store| store.snapshot()).map_err(unavailable)?;
    Ok(view_of(&state, session, Utc::now().timestamp()))
}

// ---------------------------------------------------------------------------
// HTTP

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Route {
    Collection,
    Item(String),
    Resume(String),
}

fn valid_session_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 200 && id.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
}

pub fn parse_path(path: &str) -> Option<Route> {
    if path == PATH {
        return Some(Route::Collection);
    }
    let rest = path.strip_prefix("/v2/quota-guard/")?;
    if let Some(id) = rest.strip_suffix("/resume") {
        return valid_session_id(id).then(|| Route::Resume(id.to_string()));
    }
    valid_session_id(rest).then(|| Route::Item(rest.to_string()))
}

pub fn is_path(path: &str) -> bool {
    path == PATH || path.starts_with("/v2/quota-guard/")
}

fn query_session(path: &str) -> Result<Option<String>, String> {
    let Some(query) = path.split_once('?').map(|(_, query)| query) else {
        return Ok(None);
    };
    let mut session = None;
    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        match key.as_ref() {
            "sessionId" if valid_session_id(&value) => session = Some(value.into_owned()),
            "sessionId" => return Err("invalid sessionId".into()),
            other => return Err(format!("unknown query parameter {other}")),
        }
    }
    Ok(session)
}

fn session_known(session: &str) -> bool {
    crate::session::store::load_cutex_session_store_shared()
        .map(|store| store.sessions.contains_key(session))
        .unwrap_or(false)
}

fn error(stream: &mut TcpStream, status: u16, code: &str, message: &str, retryable: bool) -> anyhow::Result<()> {
    let reason = match status {
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        _ => "Service Unavailable",
    };
    super::server::write_v2_error(stream, status, reason, code, message, retryable, json!({}))
}

fn op_error(stream: &mut TcpStream, error: OpError) -> anyhow::Result<()> {
    let status = match error.code {
        "invalid_arguments" => 400,
        "quota_guard_self" | "quota_guard_owner_set" => 403,
        "quota_guard_unsupported" | "quota_guard_not_paused" | "revert_review_active" => 409,
        _ => 503,
    };
    error_response(stream, status, &error)
}

fn error_response(stream: &mut TcpStream, status: u16, error: &OpError) -> anyhow::Result<()> {
    self::error(stream, status, error.code, &error.message, status == 503)
}

/// Socket entry point; the caller has already verified the root credential.
pub fn handle(stream: &mut TcpStream, request: &SimpleHttpRequest) -> anyhow::Result<()> {
    let path = request.path.split('?').next().unwrap_or(&request.path);
    let host = crate::platform::host::current_host_name();
    match (request.method.as_str(), parse_path(path)) {
        ("GET", Some(Route::Collection)) => {
            let session = match query_session(&request.path) {
                Ok(session) => session,
                Err(message) => return error(stream, 400, "invalid_request", &message, false),
            };
            let state = match Store::open_default().and_then(|store| store.snapshot()) {
                Ok(state) => state,
                Err(e) => return error(stream, 503, "quota_guard_unavailable", &format!("{e:#}"), true),
            };
            let now = Utc::now().timestamp();
            let sessions: Vec<String> = match session {
                Some(session) => vec![session],
                None => state.agents.keys().chain(state.trips.keys()).cloned()
                    .collect::<std::collections::BTreeSet<_>>().into_iter().collect(),
            };
            let agents: Vec<Value> = sessions.iter()
                .map(|session| view_of(&state, session, now))
                .collect();
            write_json_response(stream, 200, "OK", &json!({"hostId": host, "agents": agents}))
        }
        ("PUT", Some(Route::Item(session))) => {
            let body = if request.body.is_empty() { b"{}".as_slice() } else { request.body.as_slice() };
            let patch: GuardPatch = match serde_json::from_slice(body) {
                Ok(patch) => patch,
                Err(e) => return error(stream, 400, "invalid_request", &e.to_string(), false),
            };
            if !session_known(&session) {
                return error(stream, 404, "session_not_found", "no such agent on this host", false);
            }
            match set_guard(&session, &patch, &owner()) {
                Ok(result) => write_json_response(stream, 200, "OK", &result),
                Err(e) => op_error(stream, e),
            }
        }
        ("DELETE", Some(Route::Item(session))) => match clear_guard(&session, &owner(), LiftBy::Here) {
            Ok(result) => write_json_response(stream, 200, "OK", &result),
            Err(e) => op_error(stream, e),
        },
        ("POST", Some(Route::Resume(session))) => match resume_now(&session, &owner(), LiftBy::Here) {
            Ok(result) => write_json_response(stream, 200, "OK", &result),
            Err(e) => op_error(stream, e),
        },
        (_, Some(_)) => error(stream, 405, "method_not_allowed", "method not allowed for this route", false),
        (_, None) => error(stream, 404, "not_found", "unknown quota guard route", false),
    }
}

#[cfg(test)]
#[path = "quota_guard_tests.rs"]
mod tests;

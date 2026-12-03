//! Passive status only: no notice, continuation or proof that execution stopped.
use chrono::{DateTime, Duration, Utc};

use super::{DirectorRequest, RequestState};

pub(super) const INDEX: &str =
    "CREATE INDEX IF NOT EXISTS pa_requests_passive_pending ON pa_requests(seq)
    WHERE state IN ('queued','accepted') AND director IS NOT NULL AND json_extract(body,'$.staleSince') IS NULL";

pub(super) struct Marker {
    pub(super) since: DateTime<Utc>,
    pub(super) report_overdue: bool,
}

pub(super) fn marker(request: &DirectorRequest, now: DateTime<Utc>) -> Option<Marker> {
    if !matches!(request.state, RequestState::Queued | RequestState::Accepted)
        || request.stale_since.is_some()
        || request.detail.as_deref() == Some(super::lifecycle::REQUEST_HOLD)
    {
        return None;
    }
    // Accepted requests are updated only by acceptance or real progress.
    // Reconfirmation for a new seat instead returns them to Queued.
    let last_change = DateTime::parse_from_rfc3339(&request.updated_at)
        .ok()?
        .with_timezone(&Utc);
    let last_change = request
        .followup_resumed_at
        .map_or(last_change, |resumed| resumed.max(last_change));
    let since = last_change.checked_add_signed(Duration::hours(24))?;
    let since = request.due_at.map_or(since, |due| due.max(since));
    (now >= since).then_some(Marker {
        since,
        report_overdue: request.state == RequestState::Accepted,
    })
}

pub(super) fn clear(request: &mut DirectorRequest) {
    request.stale_since = None;
    request.report_overdue = false;
    request.not_picked_up = false;
    request.followup_resumed_at = None;
}

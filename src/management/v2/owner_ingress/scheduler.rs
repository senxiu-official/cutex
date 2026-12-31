//! Worker scheduling only. SQLite remains the durable queue. A wakeup
//! carries no payload and cannot grant the right to deliver a message.

use super::*;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

// Two slow Native calls must leave capacity for independent sessions.
// The extra slots are parked between bursts, not additional 250 ms pollers.
pub(super) const WORKERS: usize = 6;
// Slow image IO must leave at least two workers available for text.
const IMAGE_READERS: usize = WORKERS - 2;
const RETRY_POLL: Duration = Duration::from_millis(250);
static EMPTY: AtomicU64 = AtomicU64::new(0);
static BUSY_LANE: AtomicU64 = AtomicU64::new(0);
static BACKOFF: AtomicU64 = AtomicU64::new(0);
static LOADED: AtomicU64 = AtomicU64::new(0);
static CLAIMED: AtomicU64 = AtomicU64::new(0);

pub(super) fn counts() -> Value {
    json!({
        "workers": WORKERS,
        "emptyScans": EMPTY.load(Relaxed),
        "laneUnavailable": BUSY_LANE.load(Relaxed),
        "backoffSkips": BACKOFF.load(Relaxed),
        "payloadReads": LOADED.load(Relaxed),
        "claimed": CLAIMED.load(Relaxed),
    })
}

pub(super) fn claimed() {
    CLAIMED.fetch_add(1, Relaxed);
}

// A resumed receipt may have an earlier sequence than an in-flight send.
// Treat any in-flight claim as a barrier. Otherwise take the oldest eligible
// receipt, ignoring items held by Stop until explicit resume.
const HEAD_SEQ: &str = "COALESCE(MIN(CASE WHEN state='dispatching' THEN seq END), MIN(seq))";

pub(super) fn candidates() -> anyhow::Result<Vec<(String, i64, bool)>> {
    with_db(|db| {
        let mut stmt = db.prepare_cached(&format!(
            "SELECT i.session, i.seq, i.state='dispatching'
             FROM owner_ingress i JOIN (
                SELECT {HEAD_SEQ} AS first_seq
                FROM owner_ingress WHERE state='dispatching' OR ({IS_DISPATCHABLE}) GROUP BY session
             ) h ON i.seq=h.first_seq
             ORDER BY i.seq",
        ))?;
        let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    })
}

// Synchronous drain also has to settle stranded claims. Do not page before
// choosing the head: an explicit resume can put more than a page of lower
// sequences in front of the claim. Materialize only the selected row.
pub(super) fn drain_head(session: &str) -> anyhow::Result<Option<Pending>> {
    let raw = with_db(|db| {
        let mut stmt = db.prepare_cached(&format!(
            "SELECT {PENDING_COLUMNS}
             FROM owner_ingress WHERE session=?1
               AND seq=(SELECT {HEAD_SEQ} FROM owner_ingress WHERE session=?1
                        AND (state='dispatching' OR ({IS_DISPATCHABLE})))"
        ))?;
        Ok(stmt.query_row([session], pending_raw).optional()?)
    })?;
    Ok(raw.map(decode_pending))
}

fn delayed(session: &str) -> bool {
    retry_after()
        .lock()
        .ok()
        .and_then(|r| r.get(session).copied())
        .is_some_and(|at| at > Instant::now())
}

// Only a reserved worker reads the payload. Session, receipt sequence and
// state must still match. dispatch_head repeats the receipt CAS before IO.
pub(super) fn selected(session: &str, seq: i64) -> anyhow::Result<Option<Pending>> {
    let raw = with_db(|db| {
        let mut stmt = db.prepare_cached(&format!(
            "SELECT {PENDING_COLUMNS}
             FROM owner_ingress WHERE session=?1 AND seq=?2 AND {IS_DISPATCHABLE}
               AND seq=(SELECT {HEAD_SEQ} FROM owner_ingress WHERE session=?1
                        AND (state='dispatching' OR ({IS_DISPATCHABLE})))"
        ))?;
        Ok(stmt
            .query_row(params![session, seq], pending_raw)
            .optional()?)
    })?;
    Ok(raw.map(decode_pending))
}

// A process-local work hint only. No SQLite claim or mutex spans image IO.
// One slow head must not occupy all workers. Stop and synchronous requests
// never need this hint to acquire their session reservation.
struct Inspecting(i64);

fn inspecting() -> &'static Mutex<std::collections::HashSet<i64>> {
    static ACTIVE: OnceLock<Mutex<std::collections::HashSet<i64>>> = OnceLock::new();
    ACTIVE.get_or_init(Default::default)
}

impl Drop for Inspecting {
    fn drop(&mut self) {
        inspecting()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.0);
        wake();
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Scan {
    Empty,
    Blocked,
    Progress,
}

pub(super) fn scan(context: ManagementRequestContext) -> anyhow::Result<Scan> {
    let keys = candidates()?;
    if keys.is_empty() {
        EMPTY.fetch_add(1, Relaxed);
        return Ok(Scan::Empty);
    }
    // A restarted worker can run before the HTTP listener warms the
    // shared contract. Compile it before any session ticket, including
    // the first failure path. No event or receipt has been claimed yet.
    super::super::contract_validation::prepare_cutex_event_validation();
    let mut first_error = None;
    for (session, seq, in_flight) in keys {
        // A synchronous drain can give the claim back or expose the next
        // receipt. While it runs this session is blocked, never idle.
        if in_flight {
            continue;
        }
        if delayed(&session) {
            BACKOFF.fetch_add(1, Relaxed);
            continue;
        }
        if inspecting()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&seq)
        {
            continue;
        }
        let lane = super::super::session_coordination::session_lane(&session)?;
        let mut inspected: Option<(Pending, Inspection, Inspecting)> = None;
        loop {
            let Ok(reservation) = lane.try_ingress() else {
                BUSY_LANE.fetch_add(1, Relaxed);
                break;
            };
            #[cfg(test)]
            let _lane_time = super::tests::LaneTime(Instant::now());
            // Recheck on both attempts. Stop or a retry may have won.
            if delayed(&session) || stop_is_waiting(&session) {
                BACKOFF.fetch_add(1, Relaxed);
                break;
            }
            let head = match selected(&session, seq) {
                Ok(Some(head)) => head,
                Ok(None) => break,
                Err(error) => {
                    first_error.get_or_insert(error);
                    break;
                }
            };
            LOADED.fetch_add(1, Relaxed);
            let inspection = match inspected.take() {
                // Neither success nor failure may be applied to a different
                // request, sender, frozen payload, or resume epoch.
                Some((original, proof, _active)) if original == head => Some(proof),
                Some(_) => break,
                None if needs_inspection(&head) => {
                    // Inspecting wakes on drop. Avoid repeatedly reading the
                    // image while an existing projection blocks admission.
                    // Recheck atomically with reservation after inspection.
                    let fence = identity_fence(&session, &head.client_user_message_id);
                    let Some(projection) = fence.project(ProjectionMode::TryIngress) else { break };
                    // seq is unique across sessions. One worker reads this
                    // row. Stop, disposal and expiry still see it received.
                    let active = {
                        let mut readers = inspecting().lock().unwrap_or_else(|e| e.into_inner());
                        // No permit means skip this session, not a wait or a
                        // self-wake. Dropping a real permit wakes the scan.
                        if readers.len() >= IMAGE_READERS || !readers.insert(seq) {
                            break;
                        }
                        Inspecting(seq)
                    };
                    drop(projection);
                    #[cfg(test)]
                    drop(_lane_time);
                    drop(reservation);
                    // Cold opens include SQLite setup. Prime only the process
                    // handles, never a session snapshot or a Stop decision.
                    // A failed open is retried by the authoritative path in
                    // receipt order, after rechecking the head and its epoch.
                    let _ = super::super::repository::management_v2_repository();
                    let _ = super::super::user_input::user_input_repository();
                    let proof = std::panic::catch_unwind(|| {
                        super::super::owner_ingress_media::inspect(
                            &session,
                            &head.params,
                            head.client_token_id.as_deref(),
                        )
                    })
                    .unwrap_or_else(|_| {
                        Err(super::super::input_ledger::route_error(
                            "attachmentUnavailable",
                            "image inspection failed".into(),
                            false,
                        ))
                    });
                    inspected = Some((head, proof, active));
                    continue;
                }
                None => None,
            };
            let _dispatch = background(&head);
            match dispatch_head(context, &head, inspection, &reservation) {
                Ok(true) => return Ok(Scan::Progress),
                Ok(false) => break,
                Err(error) => {
                    first_error.get_or_insert(error);
                    break;
                }
            }
        }
    }
    if let Some(error) = first_error {
        return Err(error);
    }
    Ok(Scan::Blocked)
}

pub(super) fn worker(context: ManagementRequestContext, index: usize) {
    let mut swept = Instant::now();
    loop {
        if index == 0 && swept.elapsed() >= SWEEP_EVERY {
            swept = Instant::now();
            if let Err(error) = sweep() {
                eprintln!("owner ingress: sweep: {error:#}");
            }
        }
        // Snapshot before scanning. A commit between the scan and sleep
        // changes the generation, so a lost Condvar notification is safe.
        let seen = *signal().0.lock().unwrap_or_else(|e| e.into_inner());
        let mut timeout = match scan(context) {
            Ok(Scan::Progress) => continue,
            Ok(Scan::Empty) => SWEEP_EVERY,
            Ok(Scan::Blocked) => RETRY_POLL,
            Err(error) => {
                eprintln!("owner ingress: {error:#}");
                RETRY_POLL
            }
        };
        if index == 0 {
            timeout = timeout.min(SWEEP_EVERY.saturating_sub(swept.elapsed()));
        }
        wait(seen, timeout);
    }
}

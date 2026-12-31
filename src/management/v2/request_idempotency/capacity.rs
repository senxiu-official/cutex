//! Keep the primary replay key independent of quota classification. A method
//! change on a retry must still find the original receipt and conflict.
use super::*;

pub(super) fn class(scope: &str, method: &str) -> &'static str {
    if scope.starts_with("browser:") {
        "browser"
    } else if method.starts_with("cutex/userInput/")
        || method.starts_with("cutex/input/")
        || matches!(method, "turn/start" | "turn/steer" | "turn/interrupt")
    {
        "owner"
    } else {
        "other"
    }
}

/// Bound each write transaction and let SQLite checkpoint between batches.
/// PASSIVE does not wait for readers or writers. Leave automatic checkpoints
/// enabled as a fallback for large receipts or a pinned WAL.
pub(super) fn backfill(
    db: &mut Connection,
    step: impl Fn(&Connection) -> rusqlite::Result<bool>,
) -> anyhow::Result<()> {
    let mut batches = 0;
    loop {
        let tx = crate::platform::lock_accounting::runtime::Immediate::begin(
            db, "idempotency_maintenance",
        )?;
        let done = step(&tx)?;
        tx.commit()?;
        batches += 1;
        if batches % 8 == 0 {
            db.execute_batch("PRAGMA wal_checkpoint(PASSIVE)")?;
        }
        if done {
            return Ok(());
        }
    }
}

/// r354 stored only the canonical digest, so old non-browser keys cannot
/// safely be charged to either writer. Keep them until ordinary TTL expiry.
/// Seed the counts and publish the triggers together after the backfill.
pub(super) fn migrate(db: &mut Connection) -> anyhow::Result<()> {
    let exists = |db: &Connection, name: &str| {
        db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE tbl_name='requests' AND name=?1)",
            [name],
            |r| r.get::<_, bool>(0),
        )
    };
    if exists(db, "requests_lookup")? {
        return Ok(());
    }
    backfill(db, |tx| {
        if exists(tx, "request_added")? {
            return Ok(true);
        }
        if !exists(tx, "class_backfill")? {
            // The partial index is a durable work list. Inserts by r354
            // enter it even if they reuse a rowid from a committed batch.
            // Keep already classified rows current until browser_completed
            // takes over the clock.
            tx.execute_batch(
                "ALTER TABLE requests ADD COLUMN capacity_class TEXT NOT NULL DEFAULT 'legacy';
                 ALTER TABLE requests ADD COLUMN last_used INTEGER NOT NULL DEFAULT 0;
                 CREATE INDEX class_backfill ON requests(capacity_class)
                    WHERE capacity_class='legacy' AND cutex_session_id GLOB 'browser:*';
                 CREATE TRIGGER backfill_clock AFTER UPDATE OF updated_at ON requests
                 WHEN NEW.capacity_class='browser' BEGIN
                    UPDATE requests SET last_used=NEW.updated_at WHERE rowid=NEW.rowid;
                 END;",
            )?;
            return Ok(false);
        }
        // Updating a receipt can rewrite its entire response payload.
        if tx.execute(
            "UPDATE requests SET capacity_class='browser', last_used=updated_at
             WHERE rowid IN (SELECT rowid FROM requests INDEXED BY class_backfill
                WHERE capacity_class='legacy' AND cutex_session_id GLOB 'browser:*' LIMIT 12)",
            [],
        )? > 0 {
            return Ok(false);
        }
        if !exists(tx, "browser_lru")? {
            tx.execute_batch(
                "CREATE INDEX browser_lru ON requests(last_used)
                    WHERE capacity_class='browser' AND state='completed';",
            )?;
            return Ok(false);
        }
        // No writer can insert between the empty check and trigger install.
        tx.execute_batch(
            "DROP INDEX class_backfill;
             DROP TRIGGER backfill_clock;
             CREATE TABLE request_counts (domain TEXT PRIMARY KEY, n INTEGER NOT NULL CHECK(n>=0));
             INSERT INTO request_counts SELECT 'browser',count(*) FROM requests
                WHERE cutex_session_id GLOB 'browser:*';
             INSERT INTO request_counts SELECT 'legacy',count(*)-(SELECT n FROM request_counts WHERE domain='browser')
                FROM requests;

             -- Also classify browser rows imported by the JSON reader or
             -- inserted by a predecessor using the original column list.
             CREATE TRIGGER request_added AFTER INSERT ON requests BEGIN
                UPDATE requests SET capacity_class='browser',last_used=NEW.updated_at
                 WHERE NEW.capacity_class='legacy' AND NEW.cutex_session_id GLOB 'browser:*'
                   AND rowid=NEW.rowid;
                INSERT INTO request_counts SELECT capacity_class,1 FROM requests WHERE rowid=NEW.rowid
                  ON CONFLICT(domain) DO UPDATE SET n=n+1;
             END;
             CREATE TRIGGER request_removed AFTER DELETE ON requests BEGIN
                UPDATE request_counts SET n=n-1 WHERE domain=OLD.capacity_class;
             END;

             -- Use a logical clock under the SQLite writer lock. Millisecond
             -- timestamps tie under load and replay must not extend the TTL.
             CREATE TRIGGER browser_completed AFTER UPDATE OF state ON requests
             WHEN NEW.capacity_class='browser' AND NEW.state='completed' BEGIN
                UPDATE requests SET last_used=(SELECT coalesce(max(last_used),0)+1
                    FROM requests INDEXED BY browser_lru WHERE capacity_class='browser' AND state='completed')
                WHERE rowid=NEW.rowid;
             END;",
        )?;
        Ok(true)
    })?;

    // Release the writer between index builds on a populated r354 database.
    // Each step is restartable. The last index is the ready marker, so a
    // racing opener must also finish the list before it can admit writes.
    for (i, ddl) in [
        "CREATE INDEX IF NOT EXISTS requests_domain ON requests(capacity_class,state,cutex_session_id)",
        "CREATE INDEX IF NOT EXISTS requests_completed ON requests(capacity_class,updated_at)
           WHERE state='completed'",
        "CREATE INDEX IF NOT EXISTS requests_pending ON requests(capacity_class,updated_at)
           WHERE state<>'completed'",
        "CREATE INDEX IF NOT EXISTS requests_lookup ON requests(request_id,cutex_session_id)",
    ]
    .into_iter()
    .enumerate()
    {
        let tx = crate::platform::lock_accounting::runtime::Immediate::begin(
            db, "idempotency_maintenance",
        )?;
        tx.execute_batch(ddl)?;
        tx.commit()?;
        // On populated databases these four builds together can reach
        // SQLite's WAL threshold on the first browser backfill commit.
        // Checkpoint between the two pairs, outside the writer.
        if i == 1 && db.query_row("SELECT EXISTS(SELECT 1 FROM requests)", [], |r| r.get(0))? {
            db.execute_batch("PRAGMA wal_checkpoint(PASSIVE)")?;
        }
    }
    Ok(())
}

pub(super) fn touch(db: &Connection, scope: &str, id: &str, hash: &str) -> rusqlite::Result<()> {
    db.execute(
        "UPDATE requests SET last_used=(SELECT coalesce(max(last_used),0)+1 FROM requests INDEXED BY browser_lru
          WHERE capacity_class='browser' AND state='completed')
         WHERE cutex_session_id=?1 AND request_id=?2 AND body_sha256=?3
           AND capacity_class='browser' AND state='completed'",
        params![scope,id,hash],
    )?;
    Ok(())
}

fn count(db: &Connection, domain: &str) -> rusqlite::Result<i64> {
    db.query_row(
        "SELECT n FROM request_counts WHERE domain=?1",
        [domain],
        |r| r.get(0),
    )
    .optional()
    .map(|n| n.unwrap_or(0))
}

pub(super) fn trim(db: &Connection, domain: &str, limit: i64) -> rusqlite::Result<bool> {
    let excess = count(db, domain)? - limit;
    if excess <= 0 {
        return Ok(true);
    }
    let removed = db.execute(
        "DELETE FROM requests WHERE rowid IN (
         SELECT rowid FROM requests WHERE capacity_class=?1 AND state='completed'
          AND (response_status=200 OR NOT EXISTS (SELECT 1 FROM claude_fork_jobs j
               WHERE j.source=requests.cutex_session_id AND j.request_id=requests.request_id))
         ORDER BY updated_at,rowid LIMIT ?2)",
        params![domain, excess],
    )?;
    Ok(removed as i64 >= excess)
}

// The first 73 bytes scope lookups to a credential. The optional second
// digest shares the session quota across devices and credential rotation.
// Legacy and script scopes still consume the global browser quota.
pub(super) fn browser_session_group(scope: &str) -> Option<&str> {
    let suffix = scope.get(73..)?;
    let digest = suffix.strip_prefix("session:")?.get(..64)?;
    (digest.bytes().all(|b| b.is_ascii_hexdigit()) && suffix.as_bytes().get(72) == Some(&b':'))
        .then(|| &suffix[..73])
}

fn unresolved(
    db: &Connection,
    process: &str,
    now: i64,
    ttl: i64,
    domain: &str,
    cap: usize,
) -> rusqlite::Result<CapacityExceeded> {
    let (pending, live, oldest): (i64, i64, Option<i64>) = db.query_row(
        "SELECT count(*),coalesce(sum(state='forwarded' AND process_instance_id=?2),0),
                 min(CASE WHEN state<>'forwarded' OR process_instance_id<>?2 THEN updated_at END)
                 FROM requests WHERE capacity_class=?1 AND state<>'completed'",
        params![domain, process],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    let retry = oldest
        .map(|t| t.saturating_add(ttl).saturating_sub(now).max(1))
        .unwrap_or(1000);
    Ok(CapacityExceeded {
        max_records: cap,
        unresolved_records: pending as u64,
        in_flight_records: live as u64,
        retry_after_ms: retry as u64,
        quota_scope: if domain == "owner" { "owner" } else { "other" },
        recovery: if oldest.is_some() {
            "wait_for_expiry"
        } else {
            "wait_for_settlement"
        },
    })
}

/// All checks, evictions and the subsequent insert share BEGIN IMMEDIATE.
/// Capacity never permits a second dispatch of an unresolved write.
pub(super) fn reserve(
    db: &Connection,
    policy: &RetentionPolicy,
    process: &str,
    now: i64,
    domain: &str,
    lane: &str,
    group: Option<&str>,
) -> anyhow::Result<Option<CapacityExceeded>> {
    let cap = policy.max_records.max(1);
    if domain != "browser" {
        if trim(db, domain, cap as i64 - 1)? {
            return Ok(None);
        }
        let ttl = policy.pending_ttl.as_millis() as i64;
        // A pending expiry can fall between scheduled prunes.
        db.execute(
            "DELETE FROM requests WHERE capacity_class=?1 AND state<>'completed'
             AND updated_at<=?2 AND (state<>'forwarded' OR process_instance_id<>?3)
             AND NOT EXISTS (SELECT 1 FROM claude_fork_jobs j
                 WHERE j.source=requests.cutex_session_id AND j.request_id=requests.request_id)",
            params![domain, now - ttl, process],
        )?;
        if count(db, domain)? < cap as i64 {
            return Ok(None);
        }
        return Ok(Some(unresolved(db, process, now, ttl, domain, cap)?));
    }

    browser_capacity::reserve(db, process, now, lane, group, cap)
}

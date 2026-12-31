//! A live browser write reserves both execution capacity and a durable
//! tombstone. On uncertainty the state transition frees only the former.
//! The original key and digest remain authoritative across daemon restarts.
use super::*;

pub(super) fn lane(scope: &str, method: &str) -> &'static str {
    if method == "browser/release" {
        "release"
    } else if method == "browser/script" || scope.get(73..) == Some("script") {
        "script"
    } else {
        "write"
    }
}

pub(super) fn migrate(db: &mut Connection) -> anyhow::Result<()> {
    let exists = |db: &Connection, name: &str| {
        db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name=?1)",
            [name],
            |r| r.get::<_, bool>(0),
        )
    };
    if exists(db, "browser_expiry")? {
        return Ok(());
    }
    capacity::backfill(db, |tx| {
        if exists(tx, "browser_counts")? {
            return Ok(true);
        }
        if !exists(tx, "lane_backfill")? {
            // Only script and session scopes differ from the defaults.
            // request_added also puts old-client inserts in this work list
            // by setting capacity_class, regardless of their rowid.
            tx.execute_batch(
                "ALTER TABLE requests ADD COLUMN browser_lane TEXT NOT NULL DEFAULT 'write';
                 ALTER TABLE requests ADD COLUMN browser_session TEXT;
                 CREATE INDEX lane_backfill ON requests(browser_lane)
                    WHERE capacity_class='browser' AND browser_lane='write' AND browser_session IS NULL
                      AND (substr(cutex_session_id,74)='script' OR substr(cutex_session_id,74,8)='session:');",
            )?;
            return Ok(false);
        }
        if tx.execute(
            "UPDATE requests SET
                browser_lane=CASE WHEN substr(cutex_session_id,74)='script' THEN 'script' ELSE 'write' END,
                browser_session=CASE WHEN substr(cutex_session_id,74,8)='session:' THEN substr(cutex_session_id,74,73) END
             WHERE rowid IN (SELECT rowid FROM requests INDEXED BY lane_backfill
                WHERE capacity_class='browser' AND browser_lane='write' AND browser_session IS NULL
                  AND (substr(cutex_session_id,74)='script' OR substr(cutex_session_id,74,8)='session:') LIMIT 12)",
            [],
        )? > 0 {
            return Ok(false);
        }
        tx.execute_batch(
            "DROP INDEX lane_backfill;
             CREATE TABLE browser_counts (
                lane TEXT PRIMARY KEY, pending INTEGER NOT NULL CHECK(pending>=0),
                done INTEGER NOT NULL CHECK(done>=0));
             INSERT INTO browser_counts SELECT browser_lane,sum(state<>'completed'),sum(state='completed')
                FROM requests WHERE capacity_class='browser' GROUP BY browser_lane;

             -- Old clients and JSON import use the original column list. This
             -- trigger deliberately does not depend on trigger execution order.
             CREATE TRIGGER browser_added AFTER INSERT ON requests
             WHEN NEW.cutex_session_id GLOB 'browser:*' BEGIN
                UPDATE requests SET
                    browser_lane=CASE WHEN substr(NEW.cutex_session_id,74)='script' THEN 'script' ELSE NEW.browser_lane END,
                    browser_session=CASE WHEN substr(NEW.cutex_session_id,74,8)='session:' THEN substr(NEW.cutex_session_id,74,73) END
                    WHERE NEW.capacity_class='legacy' AND rowid=NEW.rowid;
                INSERT INTO browser_counts SELECT browser_lane,state<>'completed',state='completed'
                    FROM requests WHERE rowid=NEW.rowid
                    ON CONFLICT(lane) DO UPDATE SET pending=pending+excluded.pending,done=done+excluded.done;
             END;
             CREATE TRIGGER browser_removed AFTER DELETE ON requests
             WHEN OLD.capacity_class='browser' BEGIN
                UPDATE browser_counts SET pending=pending-(OLD.state<>'completed'),done=done-(OLD.state='completed')
                    WHERE lane=OLD.browser_lane;
             END;
             CREATE TRIGGER browser_settled AFTER UPDATE OF state ON requests
             WHEN NEW.capacity_class='browser' AND (OLD.state='completed')<>(NEW.state='completed') BEGIN
                UPDATE browser_counts SET pending=pending+(NEW.state<>'completed')-(OLD.state<>'completed'),
                    done=done+(NEW.state='completed')-(OLD.state='completed') WHERE lane=NEW.browser_lane;
             END;"
        )?;
        Ok(true)
    })?;
    for ddl in [
        "CREATE INDEX IF NOT EXISTS browser_lane_lru ON requests(browser_lane,last_used)
           WHERE capacity_class='browser' AND state='completed'",
        "CREATE INDEX IF NOT EXISTS browser_group_lru ON requests(browser_lane,browser_session,last_used)
           WHERE capacity_class='browser' AND state='completed'",
        "CREATE INDEX IF NOT EXISTS browser_live ON requests(browser_lane,process_instance_id,browser_session)
           WHERE capacity_class='browser' AND state='forwarded'",
        // Same 24h / 7d deadlines as prune. The predicate and expression
        // match the admission and retry queries so neither sorts the pool.
        "CREATE INDEX IF NOT EXISTS browser_expiry ON requests(browser_lane,
            updated_at + CASE WHEN state='completed' THEN 86400000 ELSE 604800000 END)
           WHERE capacity_class='browser' AND (browser_lane='release' OR state<>'completed')",
    ] {
        let tx = crate::platform::lock_accounting::runtime::Immediate::begin(db, "idempotency_maintenance")?;
        tx.execute_batch(ddl)?;
        tx.commit()?;
    }
    Ok(())
}

fn full(
    scope: &'static str,
    cap: usize,
    pending: i64,
    live: i64,
    wait: Option<i64>,
) -> Option<CapacityExceeded> {
    Some(CapacityExceeded {
        quota_scope: scope,
        max_records: cap,
        unresolved_records: pending as u64,
        in_flight_records: live as u64,
        recovery: if wait.is_some() {
            "wait_for_expiry"
        } else {
            "wait_for_settlement"
        },
        retry_after_ms: wait.map_or(0, |ms| ms.max(1) as u64),
    })
}

// The rare hard stop protects every still-valid tombstone. If an old
// database is already over budget, wait until enough rows actually expire.
fn history_full(
    db: &Connection,
    process: &str,
    now: i64,
    lane: &str,
    cap: usize,
    excess: i64,
    live: i64,
) -> anyhow::Result<Option<CapacityExceeded>> {
    let scope = match lane {
        "script" => "browser_script_history",
        "release" => "browser_release",
        _ => "browser_history",
    };
    let expiry = db
        .query_row(
            "SELECT updated_at + CASE WHEN state='completed' THEN 86400000 ELSE 604800000 END AS expiry
             FROM requests INDEXED BY browser_expiry WHERE capacity_class='browser' AND browser_lane=?1
             AND (browser_lane='release' OR state<>'completed')
             AND (state<>'forwarded' OR process_instance_id<>?2)
             ORDER BY expiry LIMIT 1 OFFSET ?3",
            params![lane, process, excess - 1],
            |r| r.get::<_, i64>(0),
        )
        .optional()?;
    let pending = db.query_row(
        "SELECT pending FROM browser_counts WHERE lane=?1",
        [lane],
        |r| r.get(0),
    )?;
    Ok(full(
        scope,
        cap,
        pending,
        live,
        expiry.map(|t| t.saturating_sub(now)),
    ))
}

pub(super) fn reserve(
    db: &Connection,
    process: &str,
    now: i64,
    lane: &str,
    group: Option<&str>,
    cap: usize,
) -> anyhow::Result<Option<CapacityExceeded>> {
    let release = lane == "release";
    let script = lane == "script";
    // Limit admission-time cleanup even when a whole burst expires together.
    // A release completion stays protected for the full 24h, independent of
    // action pressure. A delayed duplicate must not release a newer lease.
    db.execute(
        "DELETE FROM requests WHERE rowid IN (
            SELECT rowid FROM requests INDEXED BY browser_expiry WHERE capacity_class='browser' AND browser_lane=?1
            AND (browser_lane='release' OR state<>'completed')
            AND updated_at + CASE WHEN state='completed' THEN 86400000 ELSE 604800000 END <= ?2
            AND (state<>'forwarded' OR process_instance_id<>?3) LIMIT 32)",
        params![lane, now, process],
    )?;
    let (pending, done): (i64, i64) = db
        .query_row(
            "SELECT pending,done FROM browser_counts WHERE lane=?1",
            [lane],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?
        .unwrap_or_default();
    let live: i64 = db.query_row(
        "SELECT count(*) FROM requests INDEXED BY browser_live WHERE capacity_class='browser'
         AND state='forwarded' AND browser_lane=?1 AND process_instance_id=?2",
        params![lane, process],
        |r| r.get(0),
    )?;
    let history = match lane {
        "release" => MAX_BROWSER_RELEASE_RECORDS,
        "script" => MAX_BROWSER_SCRIPT_HISTORY,
        _ => MAX_BROWSER_HISTORY,
    };
    let excess = pending + if release { done } else { 0 } + 1 - history as i64;
    if excess > 0 {
        return history_full(db, process, now, lane, history, excess, live);
    }
    if release {
        return Ok(None);
    }
    let (global, session, active, global_scope, active_scope) = if script {
        (
            MAX_BROWSER_SCRIPT_RECORDS,
            MAX_BROWSER_SCRIPT_SESSION_RECORDS,
            MAX_BROWSER_SCRIPT_IN_FLIGHT,
            "browser_script",
            "browser_script_in_flight",
        )
    } else {
        (
            MAX_BROWSER_RECORDS,
            MAX_BROWSER_SESSION_RECORDS,
            MAX_BROWSER_SESSION_UNRESOLVED,
            "browser_global",
            "browser_session_in_flight",
        )
    };
    let global = global.min(cap);
    let mut removed = 0;
    if let Some(group) = group {
        let active = active.min(global);
        let in_flight:i64=db.query_row(
            "SELECT count(*) FROM requests INDEXED BY browser_live WHERE capacity_class='browser'
             AND state='forwarded' AND browser_lane=?1 AND process_instance_id=?2 AND browser_session=?3",
            params![lane,process,group], |r|r.get(0))?;
        if in_flight >= active as i64 {
            return Ok(full(active_scope, active, in_flight, in_flight, None));
        }
        if live >= global as i64 {
            return Ok(full(global_scope, global, live, live, None));
        }
        let completed:i64=db.query_row(
            "SELECT count(*) FROM requests INDEXED BY browser_group_lru WHERE capacity_class='browser'
             AND state='completed' AND browser_lane=?1 AND browser_session=?2",
            params![lane,group], |r|r.get(0))?;
        let excess = completed + in_flight + 1 - session.min(global) as i64;
        if excess > 0 {
            removed=db.execute(
                "DELETE FROM requests WHERE rowid IN (
                 SELECT rowid FROM requests INDEXED BY browser_group_lru WHERE capacity_class='browser'
                 AND state='completed' AND browser_lane=?1 AND browser_session=?2
                 ORDER BY last_used,rowid LIMIT ?3)",
                params![lane,group,excess])? as i64;
        }
    }
    if live >= global as i64 {
        return Ok(full(global_scope, global, live, live, None));
    }
    let excess = done - removed + live + 1 - global as i64;
    if excess > 0 {
        db.execute(
            "DELETE FROM requests WHERE rowid IN (
             SELECT rowid FROM requests INDEXED BY browser_lane_lru WHERE capacity_class='browser'
             AND state='completed' AND browser_lane=?1 ORDER BY last_used,rowid LIMIT ?2)",
            params![lane, excess],
        )?;
    }
    Ok(None)
}

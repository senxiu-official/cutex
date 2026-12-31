use super::*;

mod backfill;

fn admit(repo: &RequestIdempotencyRepository, method: &str, scope: &str, id: &str) -> RequestClaim {
    match repo
        .begin_for_method(method, scope, id, &json!({}))
        .unwrap()
    {
        BeginRequest::Forward(claim) => claim,
        outcome => panic!("{id}: {outcome:?}"),
    }
}

fn finish(repo: &RequestIdempotencyRepository, method: &str, scope: &str, id: &str) {
    let claim = admit(repo, method, scope, id);
    repo.complete(&claim, 200, "OK", json!({"status":"succeeded"}))
        .unwrap();
}

fn r354_db(path: &Path) -> Connection {
    create_private_file(path).unwrap();
    let db = Connection::open(path).unwrap();
    db.execute_batch(
        "CREATE TABLE requests (
        cutex_session_id TEXT NOT NULL, request_id TEXT NOT NULL, body_sha256 TEXT NOT NULL,
        state TEXT NOT NULL, process_instance_id TEXT NOT NULL, created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL, response_status INTEGER, response_reason TEXT,
        response_body TEXT, response_sha256 TEXT, PRIMARY KEY(cutex_session_id,request_id)
    )",
    )
    .unwrap();
    db
}

#[test]
fn browser_pressure_evicts_the_least_recently_used_completion() {
    let root = temp_root("browser-lru");
    let policy = RetentionPolicy {
        max_records: 3,
        ..Default::default()
    };
    let repo = RequestIdempotencyRepository::open_with_policy(&root, "p".into(), policy).unwrap();
    let scope = format!("browser:{}:script", "a".repeat(64));
    for id in ["hot", "cold", "recent"] {
        finish(&repo, "browser/write", &scope, id);
    }
    assert!(matches!(
        repo.begin(&scope, "hot", &json!({})).unwrap(),
        BeginRequest::Completed(_)
    ));
    admit(&repo, "browser/write", &scope, "new");
    assert_eq!(
        rows(&repo),
        vec![
            row("hot", "completed"),
            row("new", "forwarded"),
            row("recent", "completed")
        ]
    );
    drop(repo);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn owner_replays_survive_other_pressure_and_unknown_writes_do_not_reexecute() {
    let root = temp_root("owner-pressure");
    let policy = RetentionPolicy {
        max_records: 1,
        ..Default::default()
    };
    let repo = RequestIdempotencyRepository::open_with_policy(&root, "p".into(), policy).unwrap();
    finish(&repo, "cutex/userInput/submit", "session", "input");
    let lost = admit(&repo, "ordinary/write", "session", "lost");
    repo.mark_outcome_unknown(&lost).unwrap();
    backdate(&repo, "lost", 7200);
    assert!(matches!(
        repo.begin_for_method("cutex/userInput/submit", "session", "input", &json!({}))
            .unwrap(),
        BeginRequest::Completed(_)
    ));
    assert!(matches!(
        repo.begin("session", "next", &json!({})).unwrap(),
        BeginRequest::CapacityExceeded(_)
    ));
    assert_eq!(
        repo.begin("session", "lost", &json!({})).unwrap(),
        BeginRequest::OutcomeUnknown
    );
    drop(repo);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn browser_admits_after_25000_consecutive_completions() {
    let root = temp_root("pressure-25000");
    let repo = RequestIdempotencyRepository::open(&root, "p".into()).unwrap();
    let scope = format!(
        "browser:{}:session:{}:device",
        "a".repeat(64),
        "c".repeat(64)
    );
    for i in 0..25_000 {
        finish(&repo, "browser/write", &scope, &format!("write-{i}"));
    }
    finish(&repo, "browser/write", &scope, "after");
    assert_eq!(repo.record_count() as usize, MAX_BROWSER_SESSION_RECORDS);
    drop(repo);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn r354_upgrade_preserves_replay_and_session_lru_across_restart() {
    let root = temp_root("r354-upgrade");
    fs::create_dir_all(&root).unwrap();
    let path = root.join(IDEMPOTENCY_DB_FILE);
    let db = r354_db(&path);
    let prefix = format!("browser:{}:", "a".repeat(64));
    let scope = format!("{prefix}session:{}:device", "b".repeat(64));
    let now = now_ms();
    let hash = canonical_request_sha256(&json!({})).unwrap();
    for (scope, id, state) in [
        ("session", "old-owner", "completed"),
        ("session", "uncertain", "forwarded"),
        (scope.as_str(), "hot", "completed"),
        (scope.as_str(), "cold", "completed"),
        (scope.as_str(), "unknown", "outcome_unknown"),
    ] {
        db.execute(
            "INSERT INTO requests VALUES (?1,?2,?3,?4,'r354',?5,?5,200,'OK','{}',NULL)",
            params![scope, id, hash, state, now],
        )
        .unwrap();
    }
    drop(db);
    let policy = RetentionPolicy {
        max_records: 3,
        ..Default::default()
    };
    let repo = RequestIdempotencyRepository::open_with_policy(&root, "p".into(), policy).unwrap();
    assert_eq!(repo.browser_lookup(&prefix, "hot").unwrap().len(), 1);
    for i in 0..5 {
        finish(&repo, "ordinary/write", "session", &format!("ordinary-{i}"));
        finish(
            &repo,
            "cutex/userInput/submit",
            "session",
            &format!("input-{i}"),
        );
    }
    drop(repo);
    // Recreate the durable boundary between index builds. A second opener
    // must finish the migration without re-seeding or losing counters.
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "DROP INDEX requests_lookup; DROP INDEX browser_expiry; DROP INDEX browser_live; DROP INDEX browser_group_lru;",
    )
    .unwrap();
    drop(db);
    let repo = RequestIdempotencyRepository::open_with_policy(&root, "q".into(), policy).unwrap();
    finish(&repo, "browser/write", &scope, "free");
    finish(&repo, "browser/write", &scope, "new");
    assert!(repo.browser_lookup(&prefix, "cold").unwrap().is_empty());
    assert_eq!(
        repo.begin(&scope, "unknown", &json!({})).unwrap(),
        BeginRequest::OutcomeUnknown
    );
    assert_eq!(
        repo.begin("session", "uncertain", &json!({})).unwrap(),
        BeginRequest::OutcomeUnknown
    );
    assert!(matches!(
        repo.begin("session", "old-owner", &json!({})).unwrap(),
        BeginRequest::Completed(_)
    ));
    repo.with_connection(|db| {
        let updated: i64 = db.query_row(
            "SELECT updated_at FROM requests WHERE request_id='hot'",
            [],
            |r| r.get(0),
        )?;
        assert_eq!(updated, now, "recency must not extend TTL");
        for (domain, expected) in [("legacy", 2), ("other", 3), ("owner", 3), ("browser", 4)] {
            let (n, actual): (i64, i64) = db.query_row(
                "SELECT n,(SELECT count(*) FROM requests WHERE capacity_class=?1)
                 FROM request_counts WHERE domain=?1",
                [domain],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            assert_eq!((n, actual), (expected, expected), "{domain}");
        }
        Ok(())
    })
    .unwrap();
    drop(repo);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn owner_and_browser_admit_after_25000_other_completions() {
    let root = temp_root("other-25000");
    let repo = RequestIdempotencyRepository::open(&root, "p".into()).unwrap();
    finish(&repo, "turn/start", "session", "input");
    for i in 0..25_000 {
        finish(&repo, "ordinary/write", "session", &format!("other-{i}"));
    }
    assert!(matches!(
        repo.begin_for_method("turn/start", "session", "input", &json!({}))
            .unwrap(),
        BeginRequest::Completed(_)
    ));
    finish(&repo, "cutex/userInput/submit", "session", "after");
    finish(&repo, "browser/write", "browser:old", "after");
    assert_eq!(
        repo.record_count() as usize,
        RetentionPolicy::default().max_records + 3
    );
    drop(repo);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn live_browser_script_does_not_expire_or_displace_owner_input() {
    let root = temp_root("live-script");
    let policy = RetentionPolicy {
        max_records: 1,
        ..Default::default()
    };
    let repo = RequestIdempotencyRepository::open_with_policy(&root, "p".into(), policy).unwrap();
    let scope = format!("browser:{}:script", "f".repeat(64));
    let script = admit(&repo, "browser/write", &scope, "script");
    backdate(&repo, "script", 8 * 24 * 60 * 60);
    repo.prune_now().unwrap();
    let BeginRequest::CapacityExceeded(full) = repo.begin(&scope, "next", &json!({})).unwrap()
    else {
        panic!("a live script still holds the only slot");
    };
    assert_eq!((full.unresolved_records, full.in_flight_records), (1, 1));
    assert_eq!(
        repo.begin(&scope, "script", &json!({})).unwrap(),
        BeginRequest::InProgress
    );
    admit(&repo, "cutex/input/interruptSend", "session", "input");
    for method in [
        "cutex/userInput/submit",
        "cutex/userInput/queue/flush",
        "turn/start",
        "turn/interrupt",
        "turn/steer",
    ] {
        assert!(matches!(
            repo.begin_for_method(method, "session", "new-input", &json!({}))
                .unwrap(),
            BeginRequest::CapacityExceeded(_)
        ));
    }
    admit(&repo, "ordinary/write", "session", "other");
    repo.complete(&script, 200, "OK", json!({"status":"succeeded"}))
        .unwrap();
    finish(&repo, "browser/write", &scope, "next");
    drop(repo);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn session_with_240_done_and_16_unknown_keeps_working_across_restart() {
    let root = temp_root("browser-history");
    let scope = format!("browser:{}:session:{}:dev", "a".repeat(64), "b".repeat(64));
    let repo = RequestIdempotencyRepository::open(&root, "old".into()).unwrap();
    for n in 0..240 {
        finish(&repo, "browser/write", &scope, &format!("ok-{n}"));
    }
    for n in 0..16 {
        let lost = admit(&repo, "browser/write", &scope, &format!("lost-{n}"));
        repo.mark_outcome_unknown(&lost).unwrap();
    }
    finish(&repo, "browser/write", &scope, "after-16");
    assert_eq!(repo.record_count(), 257);
    for n in 0..16 {
        admit(&repo, "browser/write", &scope, &format!("abandoned-{n}"));
    }
    drop(repo);
    let repo = RequestIdempotencyRepository::open(&root, "new".into()).unwrap();
    finish(&repo, "browser/write", &scope, "after-restart");
    for id in ["lost-0", "abandoned-0"] {
        assert_eq!(
            repo.begin(&scope, id, &json!({})).unwrap(),
            BeginRequest::OutcomeUnknown
        );
        assert_eq!(
            repo.begin(&scope, id, &json!({"changed":true})).unwrap(),
            BeginRequest::Conflict
        );
    }
    drop(repo);
    fs::remove_dir_all(root).unwrap();
}

// Use the predecessor's column list, including for a writer concurrent with
// rollout. Historical rows share their old request IDs and canonical digest.
fn seed_history(repo: &RequestIdempotencyRepository, scope: &str, n: usize) {
    let hash = canonical_request_sha256(&json!({})).unwrap();
    repo.with_connection(|db| {
        db.execute("WITH RECURSIVE seq(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM seq WHERE i<?1)
            INSERT INTO requests(cutex_session_id,request_id,body_sha256,state,process_instance_id,created_at,updated_at)
            SELECT ?2,'seed-'||i,?3,CASE WHEN i%2=0 THEN 'outcome_unknown' ELSE 'forwarded' END,'old',?4,?4 FROM seq",
            params![n as i64,scope,hash,now_ms()])?;
        Ok(())
    }).unwrap();
}

#[test]
fn history_reserves_before_dispatch_and_only_expiry_releases_unknown_ids() {
    let root = temp_root("browser-hard-stop");
    let scope = format!("browser:{}:session:{}:dev", "c".repeat(64), "d".repeat(64));
    let repo = RequestIdempotencyRepository::open(&root, "old".into()).unwrap();
    seed_history(&repo, &scope, MAX_BROWSER_HISTORY - 1);
    drop(repo);
    let repo = RequestIdempotencyRepository::open(&root, "new".into()).unwrap();
    backdate(&repo, "seed-1", 7 * 86400 - 90);
    assert_eq!(
        repo.begin(&scope, "seed-1", &json!({})).unwrap(),
        BeginRequest::OutcomeUnknown
    );
    let last = admit(&repo, "browser/write", &scope, "last");
    let BeginRequest::CapacityExceeded(full) = repo.begin(&scope, "blocked", &json!({})).unwrap()
    else {
        panic!("history must reserve the last live write")
    };
    assert_eq!(full.details()["quotaScope"], "browser_history");
    assert_eq!(full.details()["recovery"], "wait_for_expiry");
    assert_eq!(full.unresolved_records, MAX_BROWSER_HISTORY as u64);
    assert_eq!(full.in_flight_records, 1);
    assert!((1..=90_000).contains(&full.retry_after_ms));
    finish(&repo, "browser/release", &scope, "release");
    finish(
        &repo,
        "browser/script",
        &format!("browser:{}:script", "e".repeat(64)),
        "script",
    );
    repo.mark_outcome_unknown(&last).unwrap();
    assert!(matches!(
        repo.begin(&scope, "blocked", &json!({})).unwrap(),
        BeginRequest::CapacityExceeded(_)
    ));
    backdate(&repo, "seed-1", 7 * 86400 + 1);
    finish(&repo, "browser/write", &scope, "blocked");
    assert_eq!(
        repo.begin(&scope, "last", &json!({})).unwrap(),
        BeginRequest::OutcomeUnknown
    );
    assert_eq!(
        repo.begin(&scope, "seed-2", &json!({})).unwrap(),
        BeginRequest::OutcomeUnknown
    );
    drop(repo);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn release_and_script_slots_remain_available_under_action_pressure() {
    let root = temp_root("browser-recovery");
    let repo = RequestIdempotencyRepository::open(&root, "p".into()).unwrap();
    let scope = format!("browser:{}:session:{}:dev", "a".repeat(64), "c".repeat(64));
    for i in 0..MAX_BROWSER_SESSION_UNRESOLVED {
        admit(&repo, "browser/write", &scope, &format!("live-{i}"));
    }
    let script = format!("browser:{}:script", "a".repeat(64));
    let rotated = format!("browser:{}:script", "b".repeat(64));
    for i in 0..MAX_BROWSER_SCRIPT_IN_FLIGHT {
        assert!(matches!(
            repo.begin_browser_script(&script, &format!("live-script-{i}"), &json!({}), "one")
                .unwrap(),
            BeginRequest::Forward(_)
        ));
    }
    let BeginRequest::CapacityExceeded(full) = repo
        .begin_browser_script(&rotated, "blocked", &json!({}), "one")
        .unwrap()
    else {
        panic!("script session cap")
    };
    assert_eq!(full.quota_scope, "browser_script_in_flight");
    assert!(full.details().get("retryAfterMs").is_none());
    assert!(matches!(
        repo.begin_browser_script(&rotated, "other", &json!({}), "two")
            .unwrap(),
        BeginRequest::Forward(_)
    ));
    finish(&repo, "browser/release", &scope, "release");
    assert!(matches!(
        repo.begin_for_method("browser/release", &scope, "release", &json!({}))
            .unwrap(),
        BeginRequest::Completed(_)
    ));
    drop(repo);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn successful_release_is_protected_until_expiry_even_at_the_hard_limit() {
    let root = temp_root("release-expiry");
    let scope = format!(
        "browser:{}:session:{}:device",
        "a".repeat(64),
        "b".repeat(64)
    );
    let repo = RequestIdempotencyRepository::open(&root, "current".into()).unwrap();
    finish(&repo, "browser/release", &scope, "protected");
    repo.with_connection(|db| {
        db.execute("WITH RECURSIVE seq(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM seq WHERE i<?1)
            INSERT INTO requests(cutex_session_id,request_id,body_sha256,state,process_instance_id,created_at,updated_at,capacity_class,browser_lane)
            SELECT ?2,'release-'||i,'digest','outcome_unknown','old',?3,?3,'browser','release' FROM seq",
            params![MAX_BROWSER_RELEASE_RECORDS as i64-1,scope,now_ms()])?;
        Ok(())
    }).unwrap();
    backdate(&repo, "protected", 86400 - 60);
    let BeginRequest::CapacityExceeded(full) = repo
        .begin_for_method("browser/release", &scope, "next", &json!({}))
        .unwrap()
    else {
        panic!("must not evict a successful release")
    };
    assert_eq!(full.quota_scope, "browser_release");
    assert!((1..=60_000).contains(&full.retry_after_ms));
    assert!(matches!(
        repo.begin_for_method("browser/release", &scope, "protected", &json!({}))
            .unwrap(),
        BeginRequest::Completed(_)
    ));
    finish(&repo, "browser/write", &scope, "regular");
    backdate(&repo, "protected", 86401);
    finish(&repo, "browser/release", &scope, "next");
    drop(repo);
    fs::remove_dir_all(root).unwrap();
}

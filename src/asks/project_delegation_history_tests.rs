#[test]
fn concurrent_history_readers_share_a_verified_snapshot_and_refresh_on_commit() {
    let (store, dir) = temp_store("history-shared-generation");
    store.with_state(|state| { state.next_seq = 31; }).unwrap();
    let start = std::sync::Barrier::new(8);
    let results = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..8).map(|_| {
            scope.spawn(|| {
                start.wait();
                store.readonly_history_shared(&mut HistoryReadTiming::default()).unwrap()
            })
        }).collect();
        workers.into_iter().map(|worker| worker.join().unwrap()).collect::<Vec<_>>()
    });
    assert!(results.iter().all(|state| Arc::ptr_eq(&results[0], state)));
    store.with_state(|state| { state.next_seq = 32; }).unwrap();
    let new = store.readonly_history_shared(&mut HistoryReadTiming::default()).unwrap();
    assert_eq!(new.next_seq, 32);
    assert_eq!(results[0].next_seq, 31);
    assert!(!Arc::ptr_eq(&results[0], &new));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
#[ignore = "generates a private synthetic AskStore for HTTP performance measurement"]
fn seed_project_delegation_history_fixture() {
    use std::collections::BTreeSet;
    use crate::management::v2::hot_store;
    let output = PathBuf::from(crate::config::env::var_os("CUTEX_DELEGATION_BENCH_SEED").expect("private seed destination"));
    assert!(!output.exists());
    let (store, dir) = temp_store("project-tree-seed");
    let cutoff = DateTime::parse_from_rfc3339("2026-01-03T00:00:00Z").unwrap().with_timezone(&Utc);
    let cold_at = "2026-01-02T00:00:00Z";
    let hot_at = "2026-12-15T00:00:00Z";
    let mut cold_keys = BTreeSet::new();
    store.with_state(|state| {
        let mut seed = new_ask("project-tree-fixture", "private generated history");
        seed.project_id = Some("bench-project-00".into());
        let (seed, _) = state.create_ask(seed, cutoff).unwrap();
        state.asks.clear();
        state.events.clear();
        state.actions.clear();
        state.lineage = Default::default();
        state.notices.clear();
        let ask_body = body(&"x".repeat(9_900));
        let host = crate::asks::routing_policy::integration::local_host_id();
        for n in 0..7_818 {
            let mut ask = seed.clone();
            let id = format!("bench-ask-{n:05}");
            let cold = n < 6_084;
            let at = if cold { cold_at } else { hot_at };
            ask.ask_id = id.clone();
            ask.action_id = format!("bench-action-{n:05}");
            ask.project_id = Some(format!("bench-project-{:02}", n % 24));
            ask.seq = n as u64 + 1;
            ask.body = ask_body.clone();
            ask.closed = Some(CloseOutcome::Completed);
            ask.closed_at = Some(at.into());
            ask.execution = ExecutionState::Answered;
            state.asks.insert(id.clone(), ask.into());
            let reference = super::super::lineage::DelegationRef::new(&host, &id).unwrap();
            state.lineage.records.insert(super::super::lineage::reference_key(&reference),
                super::super::lineage::LineageRecord {
                    root: Some(reference.clone()), reference,
                    parent: super::super::lineage::ParentFact::None, follow_up: None,
                });
            if cold { cold_keys.insert(("asks".into(), id.clone())); }
            let answer = format!("bench-answer-{n:05}");
            state.answers.insert(answer.clone(), AnswerRecord {
                answer_id: answer.clone(), ask_id: id, attempt: 1, revision: 1, status: AnswerStatus::Completed,
                artifact_id: None, bytes: 9_900, metadata: AnswerMetadata {
                    native_diff: Some("d".repeat(9_900)),
                    ..Default::default()
                }, created_at: at.into(), preview: Some("generated answer".into()),
            });
            if cold { cold_keys.insert(("answers".into(), answer)); }
        }
        for n in 0..78_937 {
            let id = format!("art-{n:064x}");
            let cold = n < 61_273;
            let at = if cold { cold_at } else { hot_at };
            state.artifacts.insert(id.clone(), ArtifactRecord {
                artifact_id: id.clone(), bytes: 64, media_type: "text/plain".into(),
                readers: vec!["cutex.private-fixture-reader".into()], asks: vec![format!("bench-ask-{:05}", if cold {n % 6_084} else {6_084 + n % 1_734})],
                created_at: at.into(),
            });
            if cold { cold_keys.insert(("artifacts".into(), id)); }
        }
        let mut rollback = seed;
        rollback.ask_id = "ask-private-rollback-check".into();
        rollback.project_id = Some("bench-rollback-check".into());
        state.asks.insert(rollback.ask_id.clone(), rollback.into());
        for n in 0..43_961 {
            state.actions.insert(format!("bench-receipt-{n:05}"), ActionRecord {
                tool: "fixture".into(), request_sha256: "generated".into(),
                result: Some(json!({"body": "r".repeat(580)})), at: hot_at.into(),
            });
        }
    }).unwrap();
    let database = store.database_path();
    let generation = hot_store::generation(&database, "asks").unwrap().unwrap();
    let moved = crate::asks::archive::move_rows(&database, generation, &cold_keys, cutoff, cutoff).unwrap();
    assert_eq!(moved.asks, 6_084);
    let source = rusqlite::Connection::open(&database).unwrap();
    source.execute("VACUUM INTO ?1", [output.to_str().unwrap()]).unwrap();
    println!("project-delegation-fixture asks=7818 cold_asks=6084 cold_records={} bytes={}", cold_keys.len(), std::fs::metadata(&output).unwrap().len());
    drop(source);
    std::fs::remove_dir_all(dir).unwrap();
}

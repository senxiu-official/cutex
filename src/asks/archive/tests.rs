use super::*;
use crate::asks::model::{ArtifactRecord, CloseOutcome, ExecutionState};
use crate::asks::store::tests::{body, new_ask, temp_store};

fn stamp(value: &str) -> DateTime<Utc> {
    crate::asks::parse_time(value).unwrap()
}
fn cutoff() -> DateTime<Utc> {
    stamp("2026-10-25T00:00:00Z")
}

fn closed(state: &mut AskState, action: &str) -> String {
    let at = stamp("2026-10-23T00:00:00Z");
    let id = state
        .create_ask(new_ask(action, "completed synthetic brief"), at)
        .unwrap()
        .0
        .ask_id;
    let ask = state.asks.get_mut(&id).unwrap();
    ask.execution = ExecutionState::Cancelled;
    ask.closed = Some(CloseOutcome::Abandoned);
    ask.closed_at = Some(crate::asks::now_rfc3339(at));
    state.notices.clear();
    id
}

#[test]
fn lookup_guard_allows_promotion_before_cold_match_without_losing_the_archived_row() {
    use std::time::Duration;
    for timed in [false, true] {
        let (store, dir) = temp_store("lookup-cold-fence");
        let id = store.with_state(|s| closed(s, "before-cold-read")).unwrap();
        assert_eq!(store.archive_before(Some(cutoff()), cutoff()).unwrap().asks, 1);
        assert!(store.shared().unwrap().asks.is_empty());
        let writer = store.clone();
        let key = id.clone();
        BEFORE_COLD_MATCH.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                assert!(writer.try_with_state(|_| ()).unwrap().is_some(), "cold match blocked an asks writer");
                writer.promote_history(&key).unwrap();
                writer.with_state(|s| s.asks.get_mut(&key).unwrap().title = "after promotion".into()).unwrap();
            }));
        });
        let old = if timed {
            store.lookup_snapshot_with_timeout(&[&id], Duration::ZERO).unwrap().unwrap()
        } else {
            store.lookup_snapshot(&[&id]).unwrap()
        };
        BEFORE_COLD_MATCH.with(|hook| assert!(hook.borrow().is_none()));
        assert_eq!(old.asks.len(), 1);
        assert_ne!(old.asks[&id].title, "after promotion");
        assert_eq!(store.lookup_snapshot(&[&id]).unwrap().asks[&id].title, "after promotion");
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn fixed_cutoff_mismatch_keeps_the_saved_policy() {
    let (store, directory) = temp_store("fixed-archive-cutoff-mismatch");
    store.archive_before(Some(cutoff()), cutoff()).unwrap();
    let requested = cutoff() + chrono::Duration::days(1);
    let error = store.archive_before_batch(Some(requested), requested).unwrap_err();
    let conflict = error.downcast_ref::<FixedCutoffMismatch>().expect("typed cutoff mismatch");
    assert_eq!(conflict.persisted, cutoff());
    assert_eq!(conflict.requested, requested);
    assert!(store.archive_before_batch(Some(cutoff()), requested).is_ok());
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn fixed_archive_scheduler_batches_and_preserves_complete_history() {
    let (store, directory) = temp_store("fixed-archive-batches");
    let mut state = AskState::default();
    for n in 0..130 {
        closed(&mut state, &format!("fixed-batch-{n}"));
    }
    store.with_state(|current| *current = state).unwrap();
    let mut moved = 0;
    for expected in [64, 64, 2, 0] {
        let report = store.archive_before_incremental(cutoff()).unwrap();
        assert_eq!(report.asks, expected);
        moved += report.asks;
    }
    assert_eq!(moved, 130);
    assert!(store.snapshot().unwrap().asks.is_empty());
    assert_eq!(store.readonly_history_snapshot().unwrap().asks.len(), 130);
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn timed_prune_and_sweep_do_not_wait_for_host_authority_during_writes() {
    use crate::asks::store::{AskStore, BEFORE_FIXED_ARCHIVE_COMMIT};
    use crate::documents::{DocumentSource, DocumentStore, archive::RecordArchive, sweep::{self, SweepStores}};
    use std::sync::mpsc;
    if crate::asks::store::tests::run_with_private_hot_cache() {
        return;
    }

    let (_, runtime) = temp_store("fixed-archive-timer-host");
    let store = AskStore::at_runtime(&runtime);
    let roster = crate::agent_management::AgentManagementStore::open(runtime.join("agent-management/v1")).unwrap();
    store.archive_before(Some(cutoff()), cutoff()).unwrap();
    let mut state = AskState::default();
    let archived_candidate = closed(&mut state, "timer-old-closed");
    let active = state.create_ask(new_ask("timer-active", "stay hot"), cutoff()).unwrap().0.ask_id;
    let initial_revision = state.asks[&active].revision;
    store.with_state(|current| *current = state).unwrap();

    let documents = DocumentStore::at(runtime.join("documents"));
    let mut document = crate::documents::tests::new_doc("keep this Ask's document", &["cutex.a"]);
    document.source = DocumentSource { kind: "ask".into(), id: archived_candidate.clone(), producer: "asks.brief".into() };
    documents.put(document, 1 << 30, cutoff() - chrono::Duration::days(2)).unwrap();

    let (write, requests) = mpsc::channel();
    let (written, commits) = mpsc::channel();
    let writing_store = store.clone();
    let writing_ask = active.clone();
    let writer = std::thread::spawn(move || {
        let mut writes = 0;
        while let Ok(()) = requests.recv() {
            writing_store.with_state(|state| {
                state.asks.get_mut(&writing_ask).unwrap().revision += 1;
            }).unwrap();
            writes += 1;
            written.send(()).unwrap();
        }
        writes
    });

    let fence = roster.lock_mutations().unwrap();
    let (done, completed) = mpsc::channel();
    let timed_store = store.clone();
    let timed_documents = DocumentStore::at(documents.dir());
    let archive = RecordArchive::at(runtime.join("archive"));
    let timer = std::thread::spawn(move || {
        // Commit a concurrent write between planning and every attempted
        // acquisition. The held host fence must make each batch defer.
        BEFORE_FIXED_ARCHIVE_COMMIT.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                write.send(()).unwrap();
                commits.recv_timeout(Duration::from_secs(5)).unwrap();
            }));
        });
        let pruned = timed_store.prune_with(None, cutoff());
        let settings = crate::config::documents::DocumentSettings {
            idle_reminder_days: 0, ..Default::default()
        };
        let report = sweep::run(&SweepStores {
            asks: &timed_store, documents: &timed_documents, archive: &archive,
            messages: None, owner_notify: None,
        }, &settings, cutoff());
        BEFORE_FIXED_ARCHIVE_COMMIT.with(|hook| { hook.borrow_mut().take(); });
        let _ = done.send((pruned, report));
    });
    let returned_while_locked = completed.recv_timeout(Duration::from_secs(5));
    drop(fence);
    timer.join().unwrap();
    let writes = writer.join().unwrap();
    let (pruned, report) = returned_while_locked.expect("timed prune and sweep waited for authority");
    pruned.unwrap();
    assert!(writes >= 2, "both timers must attempt a batch while there are eligible asks");
    assert_eq!(report.archived_asks, 0);
    assert_eq!(report.deleted_documents, 0);
    assert!(report.errors.is_empty(), "{report:?}");
    let hot = store.snapshot().unwrap();
    assert!(hot.asks.contains_key(&archived_candidate));
    assert_eq!(hot.asks[&active].revision, initial_revision + writes);
    assert_eq!(documents.all().unwrap().len(), 1);
    assert!(documents.dir().join("sweep.log").is_file(), "sweep reached its remaining steps");
    std::fs::remove_dir_all(runtime).unwrap();
}

#[test]
fn full_archive_drains_while_concurrent_writes_invalidate_every_optimistic_plan() {
    use crate::asks::store::BEFORE_FIXED_ARCHIVE_COMMIT;
    use std::sync::mpsc;
    if crate::asks::store::tests::run_with_private_hot_cache() {
        return;
    }

    let (store, directory) = temp_store("fixed-archive-writer-race");
    let mut state = AskState::default();
    for n in 0..130 {
        closed(&mut state, &format!("old-full-archive-{n}"));
    }
    let active = state.create_ask(new_ask("concurrent-active", "stay hot"), cutoff()).unwrap().0.ask_id;
    let initial_revision = state.asks[&active].revision;
    store.with_state(|current| *current = state).unwrap();

    let (request, requests) = mpsc::channel();
    let (done, completed) = mpsc::channel();
    let writer_store = store.clone();
    let writer_ask = active.clone();
    let writer = std::thread::spawn(move || {
        let mut count = 0;
        while let Ok(()) = requests.recv() {
            writer_store.with_state(|state| {
                state.asks.get_mut(&writer_ask).unwrap().revision += 1;
            }).unwrap();
            count += 1;
            done.send(()).unwrap();
        }
        count
    });
    // Every optimistic plan sees a real commit from the background writer
    // before it can validate its generation. Only the fallback can progress.
    BEFORE_FIXED_ARCHIVE_COMMIT.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            request.send(()).unwrap();
            completed.recv_timeout(Duration::from_secs(5)).unwrap();
        }));
    });
    let result = store.archive_before(Some(cutoff()), cutoff());
    BEFORE_FIXED_ARCHIVE_COMMIT.with(|hook| { hook.borrow_mut().take(); });
    let writes = writer.join().unwrap();
    assert_eq!(result.unwrap().asks, 130);
    assert!(writes >= 9, "each full-archive batch must hit the conflict fallback");
    let hot = store.snapshot().unwrap();
    assert_eq!(hot.asks.len(), 1);
    assert_eq!(hot.asks[&active].revision, initial_revision + writes);
    assert_eq!(store.readonly_history_snapshot().unwrap().asks.len(), 131);
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn closed_old_only_and_open_ancestry_are_protected() {
    let mut state = AskState::default();
    let old = closed(&mut state, "old");
    let ancestor = closed(&mut state, "ancestor");
    let today = closed(&mut state, "today");
    state.asks.get_mut(&today).unwrap().closed_at = Some(crate::asks::now_rfc3339(cutoff()));
    let mut new = new_ask("active", "active");
    new.parent_ask = Some(ancestor.clone());
    let active = state.create_ask(new, cutoff()).unwrap().0.ask_id;
    state.notices.clear();
    let keys = plan(&state, cutoff()).unwrap();
    assert!(keys.contains(&("asks".into(), old)));
    for id in [ancestor, today, active] {
        assert!(!keys.contains(&("asks".into(), id)));
    }
}

#[test]
fn retired_notice_recipient_unpins_archive_but_unknown_handover_does_not() {
    use crate::asks::{model::route,terminal_notices,tools};
    let mut state=AskState::default();let at=stamp("2026-10-23T00:00:00Z");
    let id=state.create_ask(new_ask("retired-archive","work"),at).unwrap().0.ask_id;
    tools::close_in_state(&mut state,None,&id,"abandoned",false,at).unwrap();
    // Management SSE has its own normal drain; isolate the critical outbox
    // as the only hot retention edge, as the other historical fixtures do.
    state.notices.clear();
    assert!(!plan(&state,cutoff()).unwrap().contains(&("asks".into(),id.clone())));
    route::pin(&id,route::Pin{controller:Err("handover_unknown"),history:vec![],questions:None});
    terminal_notices::retire_unreachable(&mut state,&[&id],|_|true,at);
    assert!(!plan(&state,cutoff()).unwrap().contains(&("asks".into(),id.clone())));
    route::pin(&id,route::Pin{controller:Ok(Some("cutex.successor".into())),history:vec![],questions:None});
    terminal_notices::retire_unreachable(&mut state,&[&id],|r|r!="cutex.successor",at);
    assert!(!plan(&state,cutoff()).unwrap().contains(&("asks".into(),id.clone())));
    terminal_notices::retire_unreachable(&mut state,&[&id],|_|true,at);
    assert!(state.deliveries.values().all(|d|d.state==crate::asks::model::DeliveryState::Acknowledged));
    assert!(plan(&state,cutoff()).unwrap().contains(&("asks".into(),id)));
}

#[test]
fn malformed_cutoff_hold_and_runtime_command_do_not_archive() {
    let mut state = AskState::default();
    let invalid = closed(&mut state, "invalid");
    state.asks.get_mut(&invalid).unwrap().closed_at = Some("not a timestamp".into());
    let command = closed(&mut state, "command");
    state.commands.push(crate::asks::store::QueuedCommand {
        command_id: "command".into(),
        created_at: crate::asks::now_rfc3339(cutoff()),
        command: crate::asks::store::RuntimeCommand::StopAttempt {
            ask_id: command.clone(),
            attempt: 1,
        },
    });
    assert!(plan(&state, cutoff()).unwrap().is_empty());
}

#[test]
fn shared_artifact_stays_hot_without_retaining_closed_reverse_owners() {
    let mut state = AskState::default();
    let old = closed(&mut state, "old");
    let active = state
        .create_ask(new_ask("active", "active"), cutoff())
        .unwrap()
        .0
        .ask_id;
    state.notices.clear();
    let artifact = format!("art-{}", "a".repeat(64));
    for id in [&old, &active] {
        state
            .asks
            .get_mut(id)
            .unwrap()
            .body
            .attachments
            .push(artifact.clone());
    }
    state.artifacts.insert(
        artifact.clone(),
        ArtifactRecord {
            artifact_id: artifact.clone(),
            bytes: 1,
            media_type: "application/octet-stream".into(),
            readers: vec![],
            asks: vec![old.clone(), active],
            created_at: "2026-10-23T00:00:00Z".into(),
        },
    );
    let keys = plan(&state, cutoff()).unwrap();
    assert!(!keys.contains(&("artifacts".into(), artifact)));
    assert!(keys.contains(&("asks".into(), old)));
}

#[test]
fn atomic_split_history_and_restore_preserve_latest_bytes() {
    let (store, dir) = temp_store("archive-roundtrip");
    let mut state = AskState::default();
    let id = closed(&mut state, "old");
    store.with_state(|value| *value = state.clone()).unwrap();
    let path = dir.join(crate::management::v2::hot_store::DATABASE_FILE);
    let original = crate::management::v2::hot_store::verified_rows(&path, "asks")
        .unwrap()
        .unwrap();
    let keys = plan(&state, cutoff()).unwrap();
    let report = move_rows(&path, original.generation, &keys, cutoff(), cutoff()).unwrap();
    assert_eq!(report.asks, 1);
    let db = open(&path).unwrap();
    let format: i64 = db
        .query_row(
            "SELECT format_version FROM hot_store_meta WHERE store='asks'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        format, 2,
        "r261/r260's format-1-only reader must refuse rather than hide history"
    );
    drop(db);
    let mut all = history_rows(&path).unwrap();
    assert_eq!(
        all.remove(&("asks".into(), id.clone())),
        original.rows.get(&("asks".into(), id.clone())).cloned()
    );
    // A post-activation input/answer is represented by a hot row. It must
    // survive rollback, rather than restoring a pre-activation snapshot.
    let db = open(&path).unwrap();
    db.execute("INSERT INTO hot_store_rows(store,collection,row_key,value_json) VALUES('asks','wait_cancel','new-input',?1)", [b"9".as_slice()]).unwrap();
    drop(db);
    assert!(restore_all(&path, report.generation, false).is_err());
    let restored = restore_all(&path, report.generation, true).unwrap();
    assert_eq!(restored.asks, 1);
    let after = crate::management::v2::hot_store::verified_rows(&path, "asks")
        .unwrap()
        .unwrap();
    assert_eq!(
        after.rows.get(&("asks".into(), id)),
        original
            .rows
            .get(&("asks".into(), state.asks.keys().next().unwrap().clone()))
    );
    assert_eq!(
        after.rows[&("wait_cancel".into(), "new-input".into())],
        b"9"
    );
    assert_eq!(
        restore_all(&path, restored.generation, true).unwrap().rows,
        0
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn conflict_or_digest_damage_is_atomic_and_refuses_rollback() {
    let (store, dir) = temp_store("archive-corruption");
    let mut state = AskState::default();
    let id = closed(&mut state, "old");
    store.with_state(|value| *value = state.clone()).unwrap();
    let path = dir.join(crate::management::v2::hot_store::DATABASE_FILE);
    let generation = crate::management::v2::hot_store::generation(&path, "asks")
        .unwrap()
        .unwrap();
    assert!(move_rows(
        &path,
        generation + 1,
        &plan(&state, cutoff()).unwrap(),
        cutoff(),
        cutoff()
    )
    .is_err());
    let report = move_rows(
        &path,
        generation,
        &plan(&state, cutoff()).unwrap(),
        cutoff(),
        cutoff(),
    )
    .unwrap();
    let db = open(&path).unwrap();
    db.execute(
        "UPDATE asks_archive_rows SET sha256='damaged' WHERE collection='asks' AND row_key=?1",
        [&id],
    )
    .unwrap();
    drop(db);
    assert!(history_rows(&path).is_err());
    assert!(restore_all(&path, report.generation, true).is_err());
    let db = open(&path).unwrap();
    let count: i64 = db
        .query_row("SELECT count(*) FROM asks_archive_rows", [], |r| r.get(0))
        .unwrap();
    assert!(count > 0);
    let count: i64 = db
        .query_row(
            "SELECT count(*) FROM hot_store_rows WHERE store='asks' AND collection='asks'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 0);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn missing_archive_policy_never_falls_back_to_legacy_cleanup() {
    let (store, dir) = temp_store("archive-missing-marker");
    let mut state = AskState::default();
    closed(&mut state, "old");
    store.with_state(|target| *target = state).unwrap();
    store.archive_before(Some(cutoff()), cutoff()).unwrap();
    let db = open(&dir.join(crate::management::v2::hot_store::DATABASE_FILE)).unwrap();
    db.execute("UPDATE asks_archive_meta SET active=0", [])
        .unwrap();
    assert!(
        store.snapshot().is_err(),
        "inactive marker must reject format 2"
    );
    db.execute(
        "UPDATE asks_archive_meta SET active=1,schema_version=99",
        [],
    )
    .unwrap();
    assert!(store.archive_configured().is_err());
    assert!(
        store.snapshot().is_err(),
        "unknown archive schema must fail closed"
    );
    db.execute("UPDATE asks_archive_meta SET schema_version=1", [])
        .unwrap();
    db.execute("DELETE FROM asks_archive_meta", []).unwrap();
    assert!(store.archive_configured().is_err());
    assert!(store.snapshot().is_err());
    assert!(store
        .prune_with(Some(0), cutoff() + chrono::Duration::days(4000))
        .is_err());
    let retained: i64 = db
        .query_row("SELECT count(*) FROM asks_archive_rows", [], |r| r.get(0))
        .unwrap();
    assert!(retained > 0);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn cutoff_is_fixed_and_empty_split_is_not_a_format_change() {
    let (store, dir) = temp_store("archive-policy");
    store
        .with_state(|state| {
            state.wait_cancel.insert("x".into(), 1);
        })
        .unwrap();
    let path = dir.join(crate::management::v2::hot_store::DATABASE_FILE);
    let generation = crate::management::v2::hot_store::generation(&path, "asks")
        .unwrap()
        .unwrap();
    assert_eq!(
        move_rows(&path, generation, &BTreeSet::new(), cutoff(), cutoff())
            .unwrap()
            .rows,
        0
    );
    assert!(
        crate::management::v2::hot_store::verified_rows(&path, "asks")
            .unwrap()
            .is_some()
    );
    assert!(move_rows(
        &path,
        generation,
        &BTreeSet::new(),
        cutoff() + chrono::Duration::days(1),
        cutoff()
    )
    .is_err());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn store_hooks_keep_artifact_bytes_acl_search_and_history() {
    use crate::asks::store::tests::{REQUESTER, TARGET};
    let (store, dir) = temp_store("archive-links");
    let old = stamp("2026-10-23T00:00:00Z");
    let bytes = b"\x00binary\xffretained forever";
    let artifact = store
        .put_artifact(
            bytes,
            "application/octet-stream",
            &[REQUESTER.into()],
            None,
            old,
        )
        .unwrap();
    let mut state = store.snapshot().unwrap();
    let id = closed(&mut state, "archive-links");
    state
        .asks
        .get_mut(&id)
        .unwrap()
        .body
        .attachments
        .push(artifact.clone());
    state
        .artifacts
        .get_mut(&artifact)
        .unwrap()
        .asks
        .push(id.clone());
    store.with_state(|value| *value = state).unwrap();
    let split = store.archive_before(Some(cutoff()), cutoff()).unwrap();
    assert_eq!(split.asks, 1);
    assert!(store.snapshot().unwrap().asks.is_empty());
    let copies = crate::asks::store::whole_state_copies_on_this_thread();
    assert_eq!(store.lookup_ask(&id).unwrap().unwrap().ask_id, id);
    assert_eq!(
        crate::asks::store::whole_state_copies_on_this_thread(),
        copies,
        "single-record projector read must not clone AskState"
    );
    assert!(store
        .lookup_snapshot(&[&id])
        .unwrap()
        .asks
        .contains_key(&id));
    assert_eq!(
        store
            .read_artifact(&artifact, Some(REQUESTER))
            .unwrap()
            .unwrap()
            .1,
        bytes
    );
    assert_eq!(
        store
            .read_artifact(&artifact, Some(TARGET))
            .unwrap()
            .unwrap()
            .1,
        bytes
    );
    assert!(store
        .read_artifact(&artifact, Some("cutex.stranger"))
        .unwrap()
        .is_none());
    assert_eq!(
        store
            .put_artifact(
                bytes,
                "application/octet-stream",
                &["cutex.new-reader".into()],
                None,
                cutoff()
            )
            .unwrap(),
        artifact
    );
    assert!(
        store.snapshot().unwrap().asks.is_empty(),
        "shared artifact reuse must not hydrate closed owners"
    );
    assert_eq!(
        store
            .read_artifact(&artifact, Some(TARGET))
            .unwrap()
            .unwrap()
            .1,
        bytes
    );
    store
        .prune_with(Some(0), cutoff() + chrono::Duration::days(4000))
        .unwrap();
    assert_eq!(
        store.read_artifact(&artifact, None).unwrap().unwrap().1,
        bytes
    );
    let archive = crate::documents::archive::RecordArchive::at(dir.join("legacy-archive"))
        .with_asks(store.clone());
    let filter = crate::documents::archive::ArchiveFilter {
        query: Some("completed synthetic".into()),
        ..Default::default()
    };
    let (entries, more) = archive.list(&filter, 10, 0).unwrap();
    assert!(!more);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].record_id, id);
    assert_eq!(
        archive.get(&id).unwrap().unwrap()["record"]["ask"]["askId"],
        id
    );
    let reply = crate::management::v2::asks::route_json(
        &store,
        "/v2/asks",
        &crate::management::v2::asks::Route::Ask(id.clone()),
    )
    .map_err(|error| error.message)
    .unwrap();
    assert_eq!(reply["ask"]["askId"], id);
    store.restore_archived_for_rollback(true).unwrap();
    assert!(store.archived_identities().unwrap().is_empty());
    assert_eq!(
        store.read_artifact(&artifact, None).unwrap().unwrap().1,
        bytes
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn promote_and_mutate_is_one_lock_and_other_handles_see_new_generation() {
    let (store, dir) = temp_store("archive-promote");
    let mut state = AskState::default();
    let id = closed(&mut state, "old");
    store.with_state(|target| *target = state).unwrap();
    store.archive_before(Some(cutoff()), cutoff()).unwrap();
    let old_snapshot = store.shared().unwrap();
    assert!(old_snapshot.asks.is_empty());
    let second = crate::asks::store::AskStore::at(&dir);
    second
        .with_records(&[&id], |state| {
            let ask = state.asks.get_mut(&id).unwrap();
            ask.closed = None;
            ask.closed_at = None;
            ask.execution = ExecutionState::Queued;
        })
        .unwrap();
    assert!(
        old_snapshot.asks.is_empty(),
        "published old Arc must stay immutable"
    );
    assert!(store.shared().unwrap().asks[&id].is_open());
    assert_eq!(
        store
            .archive_before(None, cutoff() + chrono::Duration::days(2))
            .unwrap()
            .rows,
        0
    );
    assert!(store.lookup_snapshot(&[&id]).unwrap().asks[&id].is_open());
    second.restore_archived_for_rollback(true).unwrap();
    assert!(store.shared().unwrap().asks[&id].is_open());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn empty_startup_persists_activation_cutoff_without_later_drift() {
    let (store, dir) = temp_store("archive-empty-startup");
    store.archive_before(Some(cutoff()), cutoff()).unwrap();
    assert!(store.archive_configured().unwrap());
    assert_eq!(
        persisted_cutoff(&dir.join(crate::management::v2::hot_store::DATABASE_FILE)).unwrap(),
        Some(cutoff())
    );
    assert!(store
        .archive_before(None, cutoff() + chrono::Duration::days(100))
        .is_ok());
    assert!(store
        .archive_before(Some(cutoff() + chrono::Duration::days(1)), cutoff())
        .is_err());
    let advanced = cutoff() + chrono::Duration::days(1);
    assert!(store.configure_archive_cutoff(advanced, false).is_err());
    store.configure_archive_cutoff(advanced, true).unwrap();
    assert_eq!(
        persisted_cutoff(&dir.join(crate::management::v2::hot_store::DATABASE_FILE)).unwrap(),
        Some(advanced)
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn cold_document_references_and_mixed_legacy_months_are_never_expired() {
    use crate::documents::archive::{NewArchiveRecord, RecordArchive};
    use crate::documents::{DocumentSource, DocumentStore, NewDocument};
    let (store, dir) = temp_store("archive-document-retention");
    let mut state = AskState::default();
    let id = closed(&mut state, "old");
    store.with_state(|target| *target = state).unwrap();
    let old = stamp("2026-10-23T00:00:00Z");
    let documents = DocumentStore::at(dir.join("documents"));
    let bytes = b"original document bytes".to_vec();
    let doc = documents
        .put(
            NewDocument {
                bytes: bytes.clone(),
                media_type: "text/plain".into(),
                source: DocumentSource {
                    kind: "ask".into(),
                    id: id.clone(),
                    producer: "asks.brief".into(),
                },
                readers: vec![],
                title: "retained".into(),
            },
            1 << 30,
            old,
        )
        .unwrap();
    let archive = RecordArchive::at(dir.join("legacy-archive"));
    archive
        .append(
            NewArchiveRecord {
                record_id: "legacy-message".into(),
                kind: "message".into(),
                title: "old mixed month".into(),
                participants: vec![],
                closed_at: old,
                record: serde_json::json!({"text":"do not delete"}),
                documents: vec![],
            },
            old,
        )
        .unwrap();
    store.archive_before(Some(cutoff()), cutoff()).unwrap();
    let mut settings = crate::config::documents::DocumentSettings::default();
    settings.archive_retention_days = 1;
    let report = crate::documents::sweep::run(
        &crate::documents::sweep::SweepStores {
            asks: &store,
            documents: &documents,
            archive: &archive,
            messages: None,
            owner_notify: None,
        },
        &settings,
        cutoff() + chrono::Duration::days(4000),
    );
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    assert_eq!(report.pruned_archive_months, 0);
    assert_eq!(report.deleted_documents, 0);
    assert_eq!(
        documents.read(&doc.document_id, None).unwrap().unwrap().1,
        bytes
    );
    assert!(archive.get("legacy-message").unwrap().is_some());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn idempotency_lookup_and_old_export_cannot_omit_cold_records() {
    let (store, dir) = temp_store("archive-idempotency");
    let mut state = AskState::default();
    let id = closed(&mut state, "existing-action");
    store.with_state(|target| *target = state).unwrap();
    store.archive_before(Some(cutoff()), cutoff()).unwrap();
    let new = new_ask("existing-action", "completed synthetic brief");
    assert_eq!(
        store
            .archived_by_action(&new.requester, &new.action_id)
            .unwrap()
            .unwrap()
            .ask_id,
        id
    );
    assert!(store
        .verify_legacy_export()
        .unwrap_err()
        .to_string()
        .contains("asks-archive-restore"));
    assert!(store
        .export_legacy_json()
        .unwrap_err()
        .to_string()
        .contains("asks-archive-restore"));
    let (existing, created) = store
        .with_new_ask_state(&new, |state| state.create_ask(new.clone(), cutoff()))
        .unwrap()
        .unwrap();
    assert!(!created);
    assert_eq!(existing.ask_id, id);
    assert_eq!(store.history_snapshot().unwrap().asks.len(), 1);
    store.restore_archived_for_rollback(true).unwrap();
    assert!(store.verify_legacy_export().unwrap());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn explicit_wait_and_revert_still_find_cold_records() {
    use crate::asks::model::{AttemptRecord, AttemptState};
    use crate::asks::store::tests::{REQUESTER, TARGET};
    let (store, dir) = temp_store("archive-wait-revert");
    let mut state = AskState::default();
    let id = closed(&mut state, "old");
    let mut attempt =
        AttemptRecord::submitting(1, "message".into(), 1, "2026-10-23T00:00:00Z".into());
    attempt.turn_id = Some("turn-old".into());
    attempt.state = AttemptState::Answered;
    state.asks.get_mut(&id).unwrap().attempts.push(attempt);
    store.with_state(|target| *target = state).unwrap();
    store.archive_before(Some(cutoff()), cutoff()).unwrap();
    assert!(store.snapshot().unwrap().asks.is_empty());
    let flagged = crate::asks::lifecycle::mark_reverted_in_store(
        &store,
        TARGET,
        &["turn-old".into()],
        cutoff(),
    )
    .unwrap();
    assert_eq!(flagged, vec![id.clone()]);
    assert!(store.history_snapshot().unwrap().asks[&id].target_reverted);
    // Retire the new transport notice, then explicitly cold-move again.
    store
        .with_state(|state| {
            state.notices.clear();
            for delivery in state.deliveries.values_mut() {
                delivery.state = crate::asks::model::DeliveryState::Acknowledged;
                delivery.updated_at = "2026-10-23T00:00:00Z".into();
            }
        })
        .unwrap();
    store.archive_before(None, cutoff()).unwrap();
    let request = crate::asks::waits::WaitRequest {
        asks: vec![id],
        all: false,
        timeout_ms: 100,
        action_id: "wait-old".into(),
    };
    let (wait, cyclic) = crate::asks::waits::begin(&store, REQUESTER, &request, cutoff()).unwrap();
    crate::asks::waits::finish(&store, &wait, "nothingPending", &cyclic, cutoff()).unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn reverting_only_the_explicit_delivery_turn_flags_the_cold_ask() {
    use crate::asks::model::{AnswerMetadata, AnswerRecord, AnswerStatus, AttemptRecord, AttemptState, DeliveryProvenance};
    use crate::asks::store::tests::{REQUESTER, TARGET};

    let (store, dir) = temp_store("archive-explicit-delivery-revert");
    let mut state = AskState::default();
    let id = closed(&mut state, "explicit-delivery");
    let answer_id = "explicit-answer".to_owned();
    let started_at = "2026-10-23T00:00:00Z";
    let delivered_at = "2026-10-23T00:02:00Z";
    let mut attempt = AttemptRecord::submitting(1, "message".into(), 1, started_at.into());
    attempt.turn_id = Some("kept-handling-turn".into());
    attempt.state = AttemptState::Answered;
    let ask = state.asks.get_mut(&id).unwrap();
    ask.attempts.push(attempt);
    ask.answer_id = Some(answer_id.clone());
    let answer = AnswerRecord {
        answer_id: answer_id.clone(),
        ask_id: id.clone(),
        attempt: 1,
        revision: 1,
        status: AnswerStatus::Completed,
        artifact_id: None,
        bytes: 0,
        metadata: AnswerMetadata {
            turn_id: Some("kept-handling-turn".into()),
            delivered_from: Some(DeliveryProvenance {
                turn_id: "removed-delivery-turn".into(),
                runtime_generation: 1,
                at: delivered_at.into(),
            }),
            ..Default::default()
        },
        created_at: delivered_at.into(),
        preview: None,
    };
    state.answers.insert(answer_id.clone(), answer);
    store.with_state(|target| *target = state).unwrap();
    store.archive_before(Some(cutoff()), cutoff()).unwrap();
    assert!(store.snapshot().unwrap().asks.is_empty());

    let removed = ["removed-delivery-turn".into()];
    let mark = |session| crate::asks::lifecycle::mark_reverted_in_store(&store, session, &removed, cutoff()).unwrap();
    assert!(mark(REQUESTER).is_empty());
    assert_eq!(mark(TARGET), vec![id.clone()]);
    assert!(mark(TARGET).is_empty(), "replay does not notify twice");
    let history = store.history_snapshot().unwrap();
    assert!(history.asks[&id].target_reverted);
    assert_eq!(history.asks[&id].answer_id.as_deref(), Some(answer_id.as_str()));
    assert_eq!(history.answers[&answer_id].metadata.turn_id.as_deref(), Some("kept-handling-turn"));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn unanswered_question_and_active_lease_keep_closed_records_hot() {
    use crate::asks::model::*;
    let mut state = AskState::default();
    let question_ask = closed(&mut state, "question");
    let lease_ask = closed(&mut state, "lease");
    state.questions.insert(
        "qst-fixture".into(),
        QuestionRecord {
            question_id: "qst-fixture".into(),
            ask_id: question_ask.clone(),
            attempt: 1,
            runtime_generation: 1,
            native: NativeQuestionRef {
                thread_id: "thread".into(),
                turn_id: "turn".into(),
                item_id: "item".into(),
                request_id: serde_json::json!(1),
            },
            questions: serde_json::json!([]),
            route: QuestionRoute::Requester,
            routed_to_owner_at: None,
            state: QuestionState::Open,
            resolution: None,
            created_at: "2026-10-23T00:00:00Z".into(),
        },
    );
    state.leases.insert(
        "target".into(),
        AdmissionLease {
            cutex_session_id: "target".into(),
            holder: LeaseHolder::Ask {
                ask_id: lease_ask.clone(),
                attempt: 1,
            },
            native_message_id: "message".into(),
            runtime_generation: 1,
            turn_id: Some("turn".into()),
            since: "2026-10-23T00:00:00Z".into(),
        },
    );
    let keys = plan(&state, cutoff()).unwrap();
    assert!(!keys.contains(&("asks".into(), question_ask)));
    assert!(!keys.contains(&("asks".into(), lease_ask)));
}

#[test]
fn authority_fenced_sidecar_roots_are_selective_and_release_when_settled() {
    use crate::asks::store::tests::REQUESTER;
    use crate::director_address::{HandoverReview, Store};
    let (asks, dir) = temp_store("archive-sidecar-roots");
    let roster =
        crate::agent_management::AgentManagementStore::open(dir.join("authority")).unwrap();
    let sidecar = Store::at(dir.join("sidecar"));
    let mut state = AskState::default();
    let ids: Vec<_> = (0..5)
        .map(|n| closed(&mut state, &format!("old-{n}")))
        .collect();
    for id in &ids {
        sidecar
            .stamp_at(&state.asks[id], REQUESTER, "alpha", 1)
            .unwrap();
    }
    asks.with_state(|target| *target = state).unwrap();
    sidecar
        .update(|state| {
            state.asks.get_mut(&ids[0]).unwrap().pending_reconcile = true;
            state.asks.get_mut(&ids[1]).unwrap().owner_hold = true;
            state.asks.get_mut(&ids[2]).unwrap().summary_pending = true;
            state.reviews.insert(
                "pending-review".into(),
                HandoverReview {
                    id: "pending-review".into(),
                    project_id: "alpha".into(),
                    ask_id: ids[3].clone(),
                    from: REQUESTER.into(),
                    to: "next".into(),
                    change_id: "change".into(),
                    revision: 0,
                    state: "pending".into(),
                    reason: "test".into(),
                    provenance_known: true,
                    actor: None,
                    owner_only: false,
                    resolved_to: None,
                },
            );
            Ok(())
        })
        .unwrap();
    let report = asks
        .archive_before_with_authority(&roster, &sidecar, Some(cutoff()), cutoff())
        .unwrap();
    assert_eq!(report.asks, 1);
    assert_eq!(asks.snapshot().unwrap().asks.len(), 4);
    assert!(asks.lookup_ask(&ids[4]).unwrap().is_some());
    sidecar
        .update(|state| {
            state.asks.get_mut(&ids[4]).unwrap().summary_pending = true;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        asks.archive_before_with_authority(&roster, &sidecar, None, cutoff())
            .unwrap()
            .asks,
        0
    );
    assert_eq!(
        asks.snapshot().unwrap().asks.len(),
        5,
        "an existing cold sidecar obligation must be promoted and protected"
    );
    sidecar
        .update(|state| {
            for item in state.asks.values_mut() {
                item.pending_reconcile = false;
                item.owner_hold = false;
                item.summary_pending = false;
            }
            state.reviews.get_mut("pending-review").unwrap().state = "accepted".into();
            Ok(())
        })
        .unwrap();
    assert_eq!(
        asks.archive_before_with_authority(&roster, &sidecar, None, cutoff())
            .unwrap()
            .asks,
        5
    );
    assert!(asks.snapshot().unwrap().asks.is_empty());
    assert_eq!(asks.history_snapshot().unwrap().asks.len(), 5);
    assert_eq!(sidecar.snapshot().unwrap().asks.len(), 5);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn unsupported_sidecar_is_not_treated_as_an_empty_protection_set() {
    let (asks, dir) = temp_store("archive-sidecar-invalid");
    let roster =
        crate::agent_management::AgentManagementStore::open(dir.join("authority")).unwrap();
    let sidecar = crate::director_address::Store::at(dir.join("sidecar"));
    let mut state = AskState::default();
    let id = closed(&mut state, "old");
    asks.with_state(|target| *target = state).unwrap();
    let mut unsupported = crate::director_address::OwnershipState::default();
    unsupported.version = 99;
    crate::config::atomic::write_private_pretty_json_atomic(
        &sidecar.root().join("ownership-v1.json"),
        &unsupported,
        "Unsupported test ownership",
    )
    .unwrap();
    assert!(asks
        .archive_before_with_authority(&roster, &sidecar, Some(cutoff()), cutoff())
        .is_err());
    assert!(asks.snapshot().unwrap().asks.contains_key(&id));
    assert!(!asks.archive_configured().unwrap());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn cold_pending_review_and_summary_repair_keep_the_business_record() {
    use crate::asks::model::route::{self, Pin};
    use crate::asks::store::tests::REQUESTER;
    use crate::director_address::{HandoverReview, Store};
    let (asks, dir) = temp_store("archive-sidecar-repair");
    let sidecar = Store::at(dir.join("sidecar"));
    let mut state = AskState::default();
    let id = closed(&mut state, "old");
    let original = state.asks[&id].clone();
    sidecar.stamp_at(&original, REQUESTER, "alpha", 1).unwrap();
    asks.with_state(|target| *target = state).unwrap();
    asks.archive_before(Some(cutoff()), cutoff()).unwrap();
    sidecar
        .update(|state| {
            state.reviews.insert(
                "cold-review".into(),
                HandoverReview {
                    id: "cold-review".into(),
                    project_id: "alpha".into(),
                    ask_id: id.clone(),
                    from: REQUESTER.into(),
                    to: "next".into(),
                    change_id: "change".into(),
                    revision: 0,
                    state: "pending".into(),
                    reason: "test".into(),
                    provenance_known: true,
                    actor: None,
                    owner_only: false,
                    resolved_to: None,
                },
            );
            Ok(())
        })
        .unwrap();
    let cold = asks.lookup_ask(&id).unwrap().unwrap();
    sidecar
        .decide_review(
            "cold-review",
            0,
            "owner",
            true,
            &cold,
            "alpha",
            "next",
            2,
            true,
            true,
        )
        .unwrap();
    assert!(sidecar.snapshot().unwrap().asks[&id].summary_pending);
    // Failed/unavailable authority does not consume summary_pending.
    assert_eq!(sidecar.repair_summaries_for(&asks, |_| false).unwrap(), 0);
    assert!(sidecar.snapshot().unwrap().asks[&id].summary_pending);
    route::pin(
        &id,
        Pin {
            controller: Ok(Some("next".into())),
            history: vec![REQUESTER.into()],
            questions: None,
        },
    );
    assert_eq!(sidecar.repair_summaries_for(&asks, |_| true).unwrap(), 1);
    assert!(!sidecar.snapshot().unwrap().asks[&id].summary_pending);
    let hot = asks.snapshot().unwrap();
    assert!(hot.asks.contains_key(&id));
    assert_eq!(hot.asks[&id].closed, original.closed);
    assert!(hot
        .deliveries
        .values()
        .any(|delivery| delivery.ask_id == id));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn cold_business_reference_is_not_an_uncreated_intent() {
    use crate::asks::store::tests::REQUESTER;
    let (asks, dir) = temp_store("archive-sidecar-intent");
    let sidecar = crate::director_address::Store::at(dir.join("sidecar"));
    let mut state = AskState::default();
    let id = closed(&mut state, "old");
    let ask = state.asks[&id].clone();
    sidecar.stamp_at(&ask, REQUESTER, "alpha", 1).unwrap();
    asks.with_state(|target| *target = state).unwrap();
    asks.archive_before(Some(cutoff()), cutoff()).unwrap();
    assert!(asks.snapshot().unwrap().asks.is_empty());
    assert!(!sidecar
        .discard_uncreated_intent(&asks, &ask, "alpha", None, true, false)
        .unwrap());
    assert!(sidecar.snapshot().unwrap().asks.contains_key(&id));
    assert!(asks.lookup_ask(&id).unwrap().is_some());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn archiver_waits_for_authority_before_asks_and_sees_pending_changes() {
    use crate::asks::store::tests::REQUESTER;
    use std::sync::mpsc;
    let (asks, dir) = temp_store("archive-sidecar-race");
    let roster =
        crate::agent_management::AgentManagementStore::open(dir.join("authority")).unwrap();
    let sidecar = crate::director_address::Store::at(dir.join("sidecar"));
    let mut state = AskState::default();
    let id = closed(&mut state, "old");
    sidecar
        .stamp_at(&state.asks[&id], REQUESTER, "alpha", 1)
        .unwrap();
    asks.with_state(|target| *target = state).unwrap();
    let guard = roster.lock_mutations().unwrap();
    let (started_tx, started_rx) = mpsc::channel();
    let (archive_done_tx, archive_done_rx) = mpsc::channel();
    let thread_asks = asks.clone();
    let thread_roster = roster.clone();
    let thread_sidecar = sidecar.clone();
    let archiver = std::thread::spawn(move || {
        started_tx.send(()).unwrap();
        let result = thread_asks.archive_before_with_authority(
            &thread_roster,
            &thread_sidecar,
            Some(cutoff()),
            cutoff(),
        );
        archive_done_tx.send(result).unwrap();
    });
    started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let (write_tx, write_rx) = mpsc::channel();
    let writer_asks = asks.clone();
    let writer = std::thread::spawn(move || {
        write_tx
            .send(writer_asks.with_state(|state| {
                state.wait_cancel.insert("probe".into(), 1);
            }))
            .unwrap();
    });
    let write = write_rx.recv_timeout(Duration::from_secs(5));
    if write.is_err() {
        drop(guard);
        archiver.join().unwrap();
        writer.join().unwrap();
        panic!("archiver acquired asks before authority mutation fence");
    }
    write.unwrap().unwrap();
    assert!(
        archive_done_rx.try_recv().is_err(),
        "authority fence must still block archival"
    );
    sidecar
        .update(|state| {
            state.asks.get_mut(&id).unwrap().summary_pending = true;
            Ok(())
        })
        .unwrap();
    drop(guard);
    let report = archive_done_rx
        .recv_timeout(Duration::from_secs(5))
        .unwrap()
        .unwrap();
    archiver.join().unwrap();
    writer.join().unwrap();
    assert_eq!(report.asks, 0);
    assert!(asks.snapshot().unwrap().asks.contains_key(&id));
    assert!(sidecar.snapshot().unwrap().asks[&id].summary_pending);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
#[ignore = "synthetic EVA-shaped 17.2 MB payload benchmark; run in an isolated process"]
fn benchmark_eva_shaped_split() {
    let (store, dir) = temp_store("archive-eva-shape");
    let mut state = AskState::default();
    // Separate collections reproduce retained serde work, not real owner text.
    for n in 0..881 {
        let id = closed(&mut state, &format!("old-{n}"));
        state.asks.get_mut(&id).unwrap().body = body(&"a".repeat(4_600_000 / 881));
    }
    let ask_overhead: usize = state
        .asks
        .values()
        .map(|ask| serde_json::to_vec(ask).unwrap().len() - ask.body.text.len())
        .sum();
    let brief_bytes = 4_600_000_usize.saturating_sub(ask_overhead) / 881;
    state.asks.for_each_value_mut(|_, ask| ask.body = body(&"a".repeat(brief_bytes)));
    let seed = state.asks.values().next().unwrap().clone();
    let mut ids = state.asks.keys().cloned().cycle();
    for n in 0..878 {
        let id = ids.next().unwrap();
        state.answers.insert(
            format!("ans-{n}"),
            crate::asks::model::AnswerRecord {
                answer_id: format!("ans-{n}"),
                ask_id: id,
                attempt: 1,
                revision: 1,
                status: crate::asks::model::AnswerStatus::Completed,
                artifact_id: None,
                bytes: 0,
                metadata: crate::asks::model::AnswerMetadata {
                    native_diff: Some("b".repeat(10_300_000 / 878)),
                    ..Default::default()
                },
                created_at: "2026-10-23T00:00:00Z".into(),
                preview: None,
            },
        );
    }
    for n in 0..8773 {
        let id = format!("art-{n:064x}");
        state.artifacts.insert(
            id.clone(),
            ArtifactRecord {
                artifact_id: id,
                bytes: 1,
                media_type: "application/octet-stream".into(),
                readers: vec![],
                asks: vec![seed.ask_id.clone()],
                created_at: "2026-10-23T00:00:00Z".into(),
            },
        );
    }
    // Keep eight genuinely open/queued old records hot, plus their answers.
    // An age-only filter would incorrectly archive these too.
    let newest: Vec<_> = state.asks.keys().rev().take(8).cloned().collect();
    for id in newest {
        let ask = state.asks.get_mut(&id).unwrap();
        ask.closed = None;
        ask.closed_at = None;
        ask.execution = ExecutionState::Queued;
    }
    state.notices.clear();
    store.with_state(|target| *target = state).unwrap();
    let path = dir.join(crate::management::v2::hot_store::DATABASE_FILE);
    let loaded = crate::management::v2::hot_store::verified_rows(&path, "asks")
        .unwrap()
        .unwrap();
    // Match r261's owned-row production rebuild, not the compatibility
    // wrapper which first clones all raw bytes. Clone fixture input before
    // starting the timer; this is serde rebuild, not SQLite fetch or send.
    let owned_before = loaded.rows.clone();
    let start = std::time::Instant::now();
    let state = crate::asks::store::ask_state_from_owned_rows(owned_before).unwrap();
    let before_us = start.elapsed().as_micros();
    let before_bytes: usize = loaded.rows.values().map(Vec::len).sum();
    let collection_bytes: BTreeMap<String, usize> =
        loaded
            .rows
            .iter()
            .fold(BTreeMap::new(), |mut acc, ((kind, _), value)| {
                *acc.entry(kind.clone()).or_default() += value.len();
                acc
            });
    let keys = plan(&state, cutoff()).unwrap();
    let moved = move_rows(&path, loaded.generation, &keys, cutoff(), cutoff()).unwrap();
    let db = open(&path).unwrap();
    let mut hot = Rows::new();
    {
        let mut q = db
            .prepare("SELECT collection,row_key,value_json FROM hot_store_rows WHERE store='asks'")
            .unwrap();
        for r in q
            .query_map([], |r| {
                Ok((
                    (r.get::<_, String>(0)?, r.get::<_, String>(1)?),
                    r.get::<_, Vec<u8>>(2)?,
                ))
            })
            .unwrap()
        {
            let (k, v) = r.unwrap();
            hot.insert(k, v);
        }
    }
    let owned_after = hot.clone();
    let start = std::time::Instant::now();
    let small = crate::asks::store::ask_state_from_owned_rows(owned_after).unwrap();
    let after_us = start.elapsed().as_micros();
    let after_bytes: usize = hot.values().map(Vec::len).sum();
    println!("ASK_ARCHIVE_BENCH before_bytes={before_bytes} after_bytes={after_bytes} before_rebuild_us={before_us} after_rebuild_us={after_us} moved_rows={} moved_asks={} hot_asks={} collections={collection_bytes:?}",moved.rows,moved.asks,small.asks.len());
    assert_eq!(small.asks.len(), 8);
    assert!(after_bytes * 20 < before_bytes);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

// ---- r273 rolling archive and indexed cold lookup ----

fn closed_at(state: &mut AskState, action: &str, at: &str, parent: Option<&str>) -> String {
    let mut request = new_ask(action, "completed synthetic brief");
    request.parent_ask = parent.map(str::to_string);
    let id = state.create_ask(request, stamp(at)).unwrap().0.ask_id;
    let ask = state.asks.get_mut(&id).unwrap();
    ask.execution = ExecutionState::Cancelled;
    ask.closed = Some(CloseOutcome::Abandoned);
    ask.closed_at = Some(crate::asks::now_rfc3339(stamp(at)));
    state.notices.clear();
    id
}

fn cold_ask_ids(path: &Path) -> BTreeSet<String> {
    identities(path).unwrap().into_iter().filter(|(kind, _)| kind == "asks").map(|(_, id)| id).collect()
}

fn rolling_now() -> DateTime<Utc> {
    stamp("2026-11-01T12:00:00Z")
}

#[test]
fn rolling_pass_moves_only_closed_older_than_the_age_and_keeps_the_fixed_cutoff() {
    let (store, dir) = temp_store("archive-rolling");
    let path = dir.join(crate::management::v2::hot_store::DATABASE_FILE);
    let mut state = AskState::default();
    let before_cutoff = closed_at(&mut state, "a", "2026-10-23T00:00:00Z", None);
    let rolling = closed_at(&mut state, "b", "2026-10-28T00:00:00Z", None);
    let recent = closed_at(&mut state, "c", "2026-10-31T00:00:00Z", None);
    let open_ask = state.create_ask(new_ask("open", "open"), stamp("2026-10-20T00:00:00Z")).unwrap().0.ask_id;
    state.notices.clear();
    store.with_state(|target| *target = state).unwrap();
    // Without a policy (no startup split yet) nothing rolls.
    let report = store.rolling_archive_pass(chrono::Duration::hours(48), 200, rolling_now()).unwrap();
    assert_eq!(report.moved.rows, 0);
    assert!(!store.archive_configured().unwrap());
    store.archive_before(Some(cutoff()), cutoff()).unwrap();
    assert_eq!(cold_ask_ids(&path), BTreeSet::from([before_cutoff.clone()]));

    let table_names = || {
        let db = open(&path).unwrap();
        let names: BTreeSet<String> = db
            .prepare("SELECT name FROM sqlite_master WHERE type='table'").unwrap()
            .query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
        names
    };
    let tables_before = table_names();
    let archive_tables = BTreeSet::from(["hot_store_meta", "hot_store_rows", "asks_archive_meta", "asks_archive_rows"].map(String::from));
    assert!(archive_tables.is_subset(&tables_before));

    let report = store.rolling_archive_pass(chrono::Duration::hours(48), 200, rolling_now()).unwrap();
    assert_eq!(report.moved.asks, 1, "{report:?}");
    assert_eq!(report.deferred_asks, 0);
    assert_eq!(cold_ask_ids(&path), BTreeSet::from([before_cutoff.clone(), rolling.clone()]));
    let hot = store.shared().unwrap();
    assert!(hot.asks.contains_key(&recent) && hot.asks.contains_key(&open_ask));
    assert!(!hot.asks.contains_key(&rolling));
    // History and single lookups still see it.
    assert_eq!(store.lookup_ask(&rolling).unwrap().unwrap().ask_id, rolling);
    assert!(store.history_snapshot().unwrap().asks.contains_key(&rolling));
    // The fixed cutoff policy is untouched: r271.x reads the same policy and
    // its own startup pass neither fails nor re-plans these rows.
    assert_eq!(persisted_cutoff(&path).unwrap(), Some(cutoff()));
    assert!(store.archive_before(None, rolling_now()).is_ok());
    // The shared database can contain other features' tables already, but
    // rolling archival only adds rows to the existing cold tables.
    assert_eq!(table_names(), tables_before);
    // Idempotent: a second pass finds nothing; the outgoing restore brings
    // rolled rows back like any other cold rows.
    assert_eq!(store.rolling_archive_pass(chrono::Duration::hours(48), 200, rolling_now()).unwrap().moved.rows, 0);
    store.restore_archived_for_rollback(true).unwrap();
    assert!(store.shared().unwrap().asks.contains_key(&rolling));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn rolling_pass_is_bounded_and_moves_whole_reference_components() {
    let (store, dir) = temp_store("archive-rolling-bounded");
    let path = dir.join(crate::management::v2::hot_store::DATABASE_FILE);
    let mut state = AskState::default();
    let parent = closed_at(&mut state, "p", "2026-10-26T00:00:00Z", None);
    let child = closed_at(&mut state, "c", "2026-10-27T00:00:00Z", Some(&parent));
    let mut singles = Vec::new();
    for (index, day) in ["26", "27", "28"].iter().enumerate() {
        singles.push(closed_at(&mut state, &format!("s{index}"), &format!("2026-10-{day}T06:00:00Z"), None));
    }
    store.with_state(|target| *target = state).unwrap();
    store.archive_before(Some(cutoff()), cutoff()).unwrap();
    assert!(cold_ask_ids(&path).is_empty());
    let mut passes = 0;
    loop {
        let before = cold_ask_ids(&path);
        let report = store.rolling_archive_pass(chrono::Duration::hours(48), 1, rolling_now()).unwrap();
        if report.moved.rows == 0 { break; }
        passes += 1;
        let after = cold_ask_ids(&path);
        // Parent and child always move in the same pass.
        assert_eq!(after.contains(&parent), after.contains(&child), "{report:?}");
        assert!(report.moved.asks <= 2);
        assert_eq!(report.moved.asks, after.len() - before.len());
        // No hot row names a cold ask.
        let hot = store.shared().unwrap();
        for ask in hot.asks.values() {
            assert!(ask.parent_ask.as_ref().is_none_or(|p| !after.contains(p)));
        }
        assert!(passes < 10);
    }
    assert_eq!(passes, 4, "3 single delegations + one parent/child component");
    assert_eq!(cold_ask_ids(&path).len(), 5);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn rolling_statement_reuse_rolls_back_the_whole_batch_on_a_late_byte_mismatch() {
    use crate::management::v2::hot_store::ask_changes;
    let (store, dir) = temp_store("archive-reuse-rollback");
    let path = dir.join(crate::management::v2::hot_store::DATABASE_FILE);
    let ids = store.with_state(|s| BTreeSet::from([
        closed_at(s, "first", "2026-10-26T00:00:00Z", None),
        closed_at(s, "second", "2026-10-27T00:00:00Z", None),
    ])).unwrap();
    store.archive_before(Some(cutoff()), cutoff()).unwrap();
    let position = ask_changes::current(&path).unwrap().unwrap();
    let keys = ids.iter().map(|id| ("asks".to_owned(), id.clone())).collect();
    let mut rows = super::prepare_rolling_rows(&path, &keys).unwrap();
    let mut writer = super::prepare_rolling_writer(&path).unwrap();
    // Valid JSON, different bytes. The first move must roll back along with
    // the second insert when the second guarded DELETE matches no hot row.
    rows[1].bytes.push(b' ');
    let error = super::commit_rolling_move(&mut writer, &position, &rows, rolling_now()).unwrap_err();
    assert!(error.to_string().contains("prepared ask archive row is missing or has changed"));
    assert_eq!(ask_changes::current(&path).unwrap().as_ref(), Some(&position));
    assert!(cold_ask_ids(&path).is_empty());
    assert!(ids.iter().all(|id| store.shared().unwrap().asks.contains_key(id)));
    rows[1].bytes.pop();
    let report = super::commit_rolling_move(&mut writer, &position, &rows, rolling_now()).unwrap().unwrap();
    assert_eq!((report.rows, report.asks), (2, 2));
    assert_eq!(cold_ask_ids(&path), ids);
    assert!(store.shared().unwrap().asks.is_empty());
    drop(writer);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn rolling_revalidation_rebases_unrelated_writes_and_rejects_new_inbound_references() {
    use crate::management::v2::hot_store::ask_changes;
    let (store, dir) = temp_store("archive-revalidate");
    let database = dir.join(crate::management::v2::hot_store::DATABASE_FILE);
    let now = rolling_now();
    let (old, unrelated) = store.with_state(|state| {
        let old = closed_at(state, "old", "2026-10-27T00:00:00Z", None);
        let unrelated = state.create_ask(new_ask("new", "new"), now).unwrap().0.ask_id;
        state.notices.clear();
        (old, unrelated)
    }).unwrap();
    let position = ask_changes::current(&database).unwrap().unwrap();
    let keys = BTreeSet::from([("asks".into(), old.clone())]);
    let rows = super::prepare_rolling_rows(&database, &keys).unwrap();
    let mut writer = super::prepare_rolling_writer(&database).unwrap();
    store.with_state(|state| state.asks.get_mut(&unrelated).unwrap().revision += 1).unwrap();
    assert!(super::commit_rolling_move(&mut writer, &position, &rows, Utc::now()).unwrap().is_none());
    drop(writer);
    let latest = ask_changes::current(&database).unwrap().unwrap();
    assert_ne!(position.generation, latest.generation);
    assert_eq!(super::revalidate_rolling_move(&database, &position, &keys).unwrap(), Ok(latest));
    store.with_state(|state| state.asks.get_mut(&unrelated).unwrap().parent_ask = Some(old.clone())).unwrap();
    assert_eq!(super::revalidate_rolling_move(&database, &position, &keys).unwrap(), Err("new_inbound_reference"));
    let position = ask_changes::current(&database).unwrap().unwrap();
    store.with_state(|state| state.asks.get_mut(&old).unwrap().revision += 1).unwrap();
    assert_eq!(super::revalidate_rolling_move(&database, &position, &keys).unwrap(), Err("selected_identity_changed"));
    let position = ask_changes::current(&database).unwrap().unwrap();
    store.with_state(|state| state.asks.get_mut(&unrelated).unwrap().body.text = "x".repeat(65_536)).unwrap();
    assert_eq!(super::revalidate_rolling_move(&database, &position, &keys).unwrap(), Err("row_over_64_kib"));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn rolling_pass_is_safe_under_concurrent_writes() {
    let (store, dir) = temp_store("archive-rolling-concurrent");
    let path = dir.join(crate::management::v2::hot_store::DATABASE_FILE);
    let mut state = AskState::default();
    let mut old = BTreeSet::new();
    for index in 0..30 {
        old.insert(closed_at(&mut state, &format!("old{index}"), "2026-10-27T00:00:00Z", None));
    }
    let open_ask = state.create_ask(new_ask("open", "open"), stamp("2026-10-27T00:00:00Z")).unwrap().0.ask_id;
    state.notices.clear();
    let initial_revision = state.asks[&open_ask].revision;
    store.with_state(|target| *target = state).unwrap();
    store.archive_before(Some(cutoff()), cutoff()).unwrap();
    const WRITES: u64 = 150;
    let stop = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            let writer = crate::asks::store::AskStore::at(&dir);
            for index in 0..WRITES {
                writer.with_state(|state| {
                    let _ = index;
                    state.asks.get_mut(&open_ask).unwrap().revision += 1;
                }).unwrap();
            }
            stop.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        let mut replans = 0;
        while cold_ask_ids(&path).len() < old.len() || !stop.load(std::sync::atomic::Ordering::SeqCst) {
            let report = store.rolling_archive_pass(chrono::Duration::hours(48), 7, rolling_now()).unwrap();
            replans += report.replans;
            assert!(report.moved.asks <= 7);
        }
        writer.join().unwrap();
        eprintln!("rolling archive under writes: {replans} replans");
    });
    assert_eq!(cold_ask_ids(&path), old);
    let hot = store.shared().unwrap();
    assert_eq!(hot.asks.len(), 1);
    assert_eq!(hot.asks[&open_ask].revision, initial_revision + WRITES, "no write lost");
    let history = store.history_snapshot().unwrap();
    assert_eq!(history.asks.len(), old.len() + 1);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn indexed_cold_lookup_matches_the_full_identity_scan_and_is_not_rebuilt_per_lookup() {
    // This asserts the exact count on the real process-wide cache.
    if crate::test_support::test_runs_in_private_home(
        "asks::archive::tests::indexed_cold_lookup_matches_the_full_identity_scan_and_is_not_rebuilt_per_lookup",
    ) {
        return;
    }
    let (store, dir) = temp_store("archive-index");
    let path = dir.join(crate::management::v2::hot_store::DATABASE_FILE);
    let mut state = AskState::default();
    let mut ids = Vec::new();
    for index in 0..12 {
        ids.push(closed_at(&mut state, &format!("x{index}"), "2026-10-23T00:00:00Z", None));
    }
    let open_ask = state.create_ask(new_ask("open", "open"), stamp("2026-10-27T00:00:00Z")).unwrap().0.ask_id;
    state.notices.clear();
    store.with_state(|target| *target = state).unwrap();
    store.archive_before(Some(cutoff()), cutoff()).unwrap();
    let brute = |inputs: &[&str]| -> BTreeSet<RowKey> {
        let mut seeds = VecDeque::new();
        for (kind, id) in identities(&path).unwrap() {
            if inputs.iter().any(|input| identity_matches(input, &id)) {
                let _ = kind;
                seeds.push_back(id);
            }
        }
        let db = Connection::open(&path).unwrap();
        connected_rows(&db, seeds, false).unwrap().into_keys().collect()
    };
    let target = &ids[3];
    let hex = &target["ask-".len()..];
    let inputs: Vec<String> = vec![
        target.clone(),
        format!("delegation-{}", &hex[..8]),
        format!("ask-{}", &hex[..6]),
        hex[..10].to_string(),
        format!("…{}", &hex[hex.len() - 6..]),
        hex[hex.len() - 7..].to_string(),
        "worker-name".into(),
        "ans-nothing".into(),
    ];
    for input in &inputs {
        let indexed: BTreeSet<RowKey> = matching_rows(&path, &[input]).unwrap().into_keys().collect();
        assert_eq!(indexed, brute(&[input]), "input {input}");
    }
    assert!(matching_rows(&path, &[target]).unwrap().contains_key(&("asks".to_string(), target.clone())));
    // Hot writes move the generation, not the cold set: no rebuild.
    let builds = IDENTITY_INDEX_BUILDS.load(std::sync::atomic::Ordering::Relaxed);
    for index in 0..5 {
        let _ = index;
        store.with_state(|state| state.asks.get_mut(&open_ask).unwrap().revision += 1).unwrap();
        matching_rows(&path, &[&hex[..8]]).unwrap();
    }
    assert_eq!(IDENTITY_INDEX_BUILDS.load(std::sync::atomic::Ordering::Relaxed), builds);
    // A promotion changes the cold set: the next short lookup sees it.
    store.promote_history(target).unwrap();
    assert!(matching_rows(&path, &[&hex[..8]]).unwrap().is_empty());
    assert_eq!(brute(&[&hex[..8]]), BTreeSet::new());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn board_day_counts_use_indexed_hot_and_cold_without_loading_old_history() {
    let (store,dir)=temp_store("board-counts");
    let start=stamp("2026-11-16T16:00:00Z");let end=stamp("2026-11-17T16:00:00Z");
    let mut state=AskState::default();
    let cold=closed(&mut state,"board-cold");state.asks.get_mut(&cold).unwrap().closed_at=Some(start.to_rfc3339());
    let hot=closed(&mut state,"board-hot");state.asks.get_mut(&hot).unwrap().closed_at=Some((end-chrono::Duration::seconds(1)).to_rfc3339());
    let before=closed(&mut state,"board-before");state.asks.get_mut(&before).unwrap().closed_at=Some((start-chrono::Duration::seconds(1)).to_rfc3339());
    let boundary=closed(&mut state,"board-end");state.asks.get_mut(&boundary).unwrap().closed_at=Some(end.to_rfc3339());
    let fine=closed(&mut state,"board-fine");state.asks.get_mut(&fine).unwrap().closed_at=Some((end-chrono::Duration::nanoseconds(1)).to_rfc3339());
    let outside=closed(&mut state,"board-outside");state.asks.get_mut(&outside).unwrap().closed_at=Some((start-chrono::Duration::nanoseconds(1)).to_rfc3339());
    let malformed=closed(&mut state,"board-malformed");state.asks.get_mut(&malformed).unwrap().closed_at=Some("now".into());
    store.with_state(|s|*s=state).unwrap();
    let path=dir.join(crate::management::v2::hot_store::DATABASE_FILE);
    let generation=crate::management::v2::hot_store::generation(&path,"asks").unwrap().unwrap();
    move_rows(&path,generation,&BTreeSet::from([("asks".into(),cold.clone())]),end+chrono::Duration::days(1),end).unwrap();
    // Dedupe by ask identity even when a stale cold copy changes project/date.
    let db=Connection::open(&path).unwrap();
    for id in [&hot,&boundary] {
        let mut duplicate=serde_json::to_value(&store.snapshot().unwrap().asks[id]).unwrap();
        duplicate["projectId"]=serde_json::json!("stale-cold-project");
        duplicate["closedAt"]=serde_json::json!((start+chrono::Duration::seconds(1)).to_rfc3339());
        let bytes=serde_json::to_vec(&duplicate).unwrap();
        db.execute("INSERT INTO asks_archive_rows(collection,row_key,value_json,sha256,archived_at,ask_group) VALUES('asks',?1,?2,?3,?4,?1)",params![id,bytes,super::super::sha256_hex(&bytes),super::super::now_rfc3339(end)]).unwrap();
    }
    drop(db);
    let counts=store.board_closed_counts(start,end).unwrap();
    assert_eq!(counts.get("alpha"),Some(&3));
    assert!(!counts.contains_key("stale-cold-project"));
    assert!(store.prepare_project_history_indexes().unwrap());
    assert_eq!(store.board_closed_counts(start,end).unwrap(),counts);
    let connection=Connection::open_with_flags(&path,rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    for (table,index,prefix) in [("hot_store_rows","asks_board_closed_time","store='asks' AND "),("asks_archive_rows","asks_archive_board_closed_time","")] {
        let sql=format!("EXPLAIN QUERY PLAN SELECT row_key FROM {table} INDEXED BY {index} WHERE {prefix}collection='asks' AND json_valid(CAST(value_json AS TEXT)) AND json_extract(CAST(value_json AS TEXT),'$.closed') IS NOT NULL AND (CASE WHEN json_extract(CAST(value_json AS TEXT),'$.closedAt') GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9][Tt]*' THEN julianday(json_extract(CAST(value_json AS TEXT),'$.closedAt')) ELSE NULL END)>=julianday(?1) AND (CASE WHEN json_extract(CAST(value_json AS TEXT),'$.closedAt') GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9][Tt]*' THEN julianday(json_extract(CAST(value_json AS TEXT),'$.closedAt')) ELSE NULL END)<julianday(?2)");
        let detail:String=connection.query_row(&sql,params![start.to_rfc3339(),end.to_rfc3339()],|r|r.get(3)).unwrap();
        assert!(detail.contains("SEARCH") && detail.contains(index),"{detail}");
    }
    drop(connection);drop(store);std::fs::remove_dir_all(dir).unwrap();
}

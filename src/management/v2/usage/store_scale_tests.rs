use super::*;
use crate::test_support::waste_runtime_scale as scale;
use std::io::BufWriter;

fn boundary(id: &str) -> UsageLedgerEntry {
    serde_json::from_value(serde_json::json!({
        "kind":"reset_boundary","entryId":id,"eventId":id,
        "observedAt":"2026-10-31T00:00:00Z","hostId":"scale-host",
        "profile":null,"limitId":null,"windowKind":"primary",
        "windowDurationMins":300,"resetsAt":1793404800i64
    }))
    .unwrap()
}

#[test]
fn monthly_batch_preserves_individual_append_framing() {
    let root = scale::Root::new("monthly-batch");
    let before = root.path().join("individual");
    let after = root.path().join("batch");
    let entries: Vec<_> = (0..64).map(|n| boundary(&format!("batch-{n}"))).collect();
    let start = std::time::Instant::now();
    with_usage_store_lock(root.path(), |_, _| {
        for entry in &entries { append_ledger_entry(&before, entry)?; }
        Ok(())
    }).unwrap();
    let individual = start.elapsed();
    let batch = MonthlyBatches::encode(&entries).unwrap();
    let start = std::time::Instant::now();
    let months = with_usage_store_lock(root.path(), |_, _| batch.append(&after)).unwrap();
    assert_eq!(months, ["2026-10"]);
    eprintln!("usage-batch fixture rows={} individual_us={} batched_us={}", entries.len(), individual.as_micros(), start.elapsed().as_micros());
    assert_eq!(fs::read(before.join("2026-10.jsonl")).unwrap(), fs::read(after.join("2026-10.jsonl")).unwrap());
}

#[test]
fn waste_guard_b4_snapshot_excludes_later_appends_and_parser_never_holds_writer_lock() {
    let root = scale::Root::new("b4-cut");
    let dir = root.path().join(USAGE_LEDGER_DIR);
    with_usage_store_lock(root.path(), |_, _| {
        append_ledger_entry(&dir, &boundary("first"))
    })
    .unwrap();
    let files = snapshot_legacy_ledger_files(root.path(), None, None).unwrap();
    with_usage_store_lock(root.path(), |_, _| {
        append_ledger_entry(&dir, &boundary("second"))
    })
    .unwrap();
    let old = read_captured_ledger(files).unwrap();
    assert_eq!(
        old.entries.iter().map(|e| e.entry_id()).collect::<Vec<_>>(),
        vec!["first"]
    );
    LOCKED_PARSE_BYTES.with(|n| n.set(0));
    let (_, latest) = load_usage_data_at(root.path()).unwrap();
    assert_eq!(latest.entries.len(), 2);
    let monthly =
        load_usage_ledger_months_at(root.path(), "2026-10", "2026-10", &HashSet::new()).unwrap();
    assert_eq!(monthly, latest);
    assert_eq!(LOCKED_PARSE_BYTES.with(|n| n.get()), 0);
}

#[test]
fn captured_external_source_survives_purge_and_reimport() {
    let root = scale::Root::new("b4-purge");
    append_external_entries(root.path(), "source", &[boundary("original")]).unwrap();
    let files = snapshot_legacy_ledger_files(root.path(), None, Some(&HashSet::new())).unwrap();
    purge_external_source(root.path(), "source").unwrap();
    append_external_entries(root.path(), "source", &[boundary("replacement")]).unwrap();
    let captured = read_captured_ledger(files).unwrap();
    assert_eq!(captured.entries[0].entry_id(), "original");
    let latest =
        load_usage_ledger_months_at(root.path(), "2026-10", "2026-10", &HashSet::new()).unwrap();
    assert_eq!(latest.entries[0].entry_id(), "replacement");
}

#[cfg(windows)]
#[test]
fn windows_purge_falls_back_to_moving_files_with_open_readers() {
    let fixture = scale::Root::new("usage-purge-sharing");
    let root = fixture.path();
    append_external_entries(root, "source", &[boundary("original")]).unwrap();
    let source = root.join(USAGE_EXTERNAL_DIR).join("source");
    let mut reader = File::open(source.join("2026-10.jsonl")).unwrap();

    // Make the dispatch into the Windows fallback explicit.
    let error = fs::rename(&source, root.join("rename-probe")).unwrap_err();
    assert_eq!(error.raw_os_error(), Some(5));
    assert!(purge_external_source(root, "source").unwrap());
    assert!(!source.exists());
    append_external_entries(root, "source", &[boundary("replacement")]).unwrap();

    let mut pinned = String::new();
    reader.read_to_string(&mut pinned).unwrap();
    let pinned: UsageLedgerEntry = serde_json::from_str(&pinned).unwrap();
    assert_eq!(pinned, boundary("original"));
    let latest =
        load_usage_ledger_months_at(root, "2026-10", "2026-10", &HashSet::new()).unwrap();
    assert_eq!(latest.entries, vec![boundary("replacement")]);
}

#[cfg(windows)]
#[test]
fn source_trash_sweep_retries_busy_entries_without_skipping_others() {
    use std::os::windows::fs::OpenOptionsExt;

    let fixture = scale::Root::new("usage-trash-sweep");
    let trash = fixture.path().join(USAGE_SOURCE_TRASH_DIR);
    crate::management::client_tokens::ensure_private_dir(&trash).unwrap();
    let busy = trash.join(uuid::Uuid::new_v4().to_string());
    let other = trash.join(uuid::Uuid::new_v4().to_string());
    fs::write(&busy, b"detached").unwrap();
    fs::write(&other, b"also detached").unwrap();
    let reader = OpenOptions::new().read(true).share_mode(0).open(&busy).unwrap();

    sweep_source_trash(fixture.path()).unwrap();
    assert!(busy.exists());
    assert!(!other.exists());
    drop(reader);
    sweep_source_trash(fixture.path()).unwrap();
    assert!(!busy.exists());
}

#[test]
fn a_concurrent_purge_rolls_back_the_staged_index() {
    let root = scale::Root::new("usage-version-race");
    let root = root.path();
    let dir = root.join(USAGE_EXTERNAL_DIR).join("source");
    let first = boundary("first");
    with_usage_store_lock(root, |_, _| {
        mark_new_ledger_files(root, &dir, &MonthlyBatches::encode(std::slice::from_ref(&first))?)?;
        append_ledger_entry(&dir, &first)
    }).unwrap();
    let index = UsageIndex::open(root).unwrap();
    let (version, _) = begin_ledger_snapshot(root).unwrap();

    let result = index.sync_checked(
        root,
        &SyncFiles::All,
        true,
        &version,
        |keys| capture_index_prefixes(root, &version, keys, false),
        || {
            assert!(purge_external_source(root, "source")?);
            confirm_index_commit(root, &version)
        },
    );
    match result {
        Err(error) => assert!(error.is::<LedgerChanged>(), "{error:#}"),
        Ok(_) => panic!("a superseded index must roll back"),
    }
    let (count, _) = index.read(root, (), &|_| true, None, |reader| {
        let mut count = 0;
        reader.for_each_entry(|_| { count += 1; Ok(()) })?;
        Ok(count)
    }).unwrap();
    assert_eq!(count, 0);
    assert_eq!(verify_usage_index_at(root).unwrap().entries, 0);
}

#[test]
fn cold_index_publishes_the_captured_prefix_during_continuous_appends() {
    use std::sync::{mpsc, atomic::{AtomicBool, Ordering}};
    use std::time::Duration;

    let root = scale::Root::new("usage-busy-prefix");
    let root = root.path();
    let initial = boundary("initial");
    with_usage_store_lock(root, |_, dir| {
        mark_new_ledger_files(root, dir, &MonthlyBatches::encode(std::slice::from_ref(&initial))?)?;
        append_ledger_entry(dir, &initial)
    }).unwrap();
    let index = UsageIndex::open(root).unwrap();
    let (version, _) = begin_ledger_snapshot(root).unwrap();
    let stop = AtomicBool::new(false);
    let captured = std::thread::scope(|scope| -> anyhow::Result<_> {
        let (start, requested) = mpsc::channel();
        let (wrote, first_append) = mpsc::channel();
        let stop = &stop;
        let writer = scope.spawn(move || -> anyhow::Result<usize> {
            requested.recv_timeout(Duration::from_secs(5))?;
            let mut count = 0;
            while !stop.load(Ordering::Relaxed) {
                let entry = boundary(&format!("concurrent-{count}"));
                with_usage_store_lock(root, |_, dir| {
                    mark_new_ledger_files(root, dir, &MonthlyBatches::encode(std::slice::from_ref(&entry))?)?;
                    append_ledger_entry(dir, &entry)
                })?;
                count += 1;
                if count == 1 {
                    wrote.send(())?;
                }
                std::thread::sleep(Duration::from_millis(2));
            }
            Ok(count)
        });
        let synced = index.sync_checked(
            root,
            &SyncFiles::All,
            true,
            &version,
            |keys| {
                let prefix = capture_index_prefixes(root, &version, keys, false)?;
                start.send(())?;
                first_append.recv_timeout(Duration::from_secs(5))?;
                Ok(prefix)
            },
            || confirm_index_commit(root, &version),
        );
        stop.store(true, Ordering::Relaxed);
        // Release the commit guard before joining a writer that may be in
        // the process of taking Usage for its next append.
        let captured = synced.and_then(|(_, guard, _)| {
            index.read(root, guard, &|_| true, None, |reader| {
                let mut entries = Vec::new();
                reader.for_each_entry(|entry| { entries.push(entry); Ok(()) })?;
                Ok(entries)
            }).map(|(entries, _)| entries)
        });
        let appended = writer.join().unwrap()?;
        Ok((captured?, appended))
    }).unwrap();

    assert_eq!(captured.0, vec![initial]);
    assert!(captured.1 >= 1);
    let expected = captured.1 + 1;
    assert_eq!(load_usage_ledger_at(root).unwrap().entries.len(), expected);
    assert_eq!(verify_usage_index_at(root).unwrap().own_entries, expected as u64);
}

#[test]
fn pending_write_is_recovered_once_after_its_ledger_append() {
    let root = scale::Root::new("usage-pending-replay");
    let root = root.path();
    let replayed = boundary("replayed");
    with_usage_store_lock(root, |state, ledger| {
        let state_file = UsageStateFile {
            pending_entries: vec![replayed.clone()],
            ..UsageStateFile::default()
        };
        write_usage_state(state, &state_file)?;
        mark_new_ledger_files(root, ledger, &MonthlyBatches::encode(std::slice::from_ref(&replayed))?)?;
        append_ledger_entry(ledger, &replayed)
    }).unwrap();
    let (_, found) = load_usage_data_at(root).unwrap();
    assert_eq!(found.entries, vec![replayed]);
    assert!(load_usage_state(&state_path(root)).unwrap().pending_entries.is_empty());
    assert_eq!(verify_usage_index_at(root).unwrap().entries, 1);
}

#[test]
fn purge_revision_detects_reimport_with_the_same_length_and_prefix() {
    let root = scale::Root::new("usage-purge-reimport");
    let root = root.path();
    let dir = root.join(USAGE_EXTERNAL_DIR).join("source");
    let write_row = |id| {
        fs::create_dir_all(&dir).unwrap();
        // The prefix hashed by the old index is identical in both
        // generations, as is the length. Only the durable purge differs.
        let mut bytes = vec![b'\n'; 5_000];
        serde_json::to_writer(&mut bytes, &boundary(id)).unwrap();
        fs::write(dir.join("2026-10.jsonl"), bytes).unwrap();
    };
    write_row("first");
    assert_eq!(verify_usage_index_at(root).unwrap().entries, 1);
    assert!(purge_external_source(root, "source").unwrap());
    assert!(read_ledger_version(root).unwrap().purges.contains_key("source"));

    // Reimport before any report has caught up the index or seen an empty source.
    write_row("later");
    let ledger = load_usage_ledger_months_at(root, "2026-10", "2026-10", &HashSet::new()).unwrap();
    assert_eq!(ledger.entries, vec![boundary("later")]);
    assert!(read_ledger_version(root).unwrap().purges.is_empty());
    assert_eq!(verify_usage_index_at(root).unwrap().entries, 1);
}

#[test]
fn interrupted_purge_is_invisible_and_recovered_before_reimport() {
    let root = scale::Root::new("usage-purge-resume");
    let root = root.path();
    append_external_entries(root, "source", &[boundary("original")]).unwrap();
    append_external_entries(root, "other", &[boundary("keep")]).unwrap();
    with_usage_store_lock(root, |_, _| {
        let mut version = read_ledger_version(root)?;
        version.revision = uuid::Uuid::new_v4().to_string();
        version.purges.insert("source".into(), version.revision.clone());
        version.removing.insert("source".into());
        write_ledger_version(root, &version)
    }).unwrap();

    // The process stopped before touching the source's old directory.
    assert!(root.join(USAGE_EXTERNAL_DIR).join("source").is_dir());
    let report = |root| load_usage_ledger_months_at(root, "2026-10", "2026-10", &HashSet::new()).unwrap();
    assert_eq!(report(root).entries, vec![boundary("keep")]);
    assert_eq!(verify_usage_index_at(root).unwrap().entries, 1);

    append_external_entries(root, "source", &[boundary("replacement")]).unwrap();
    assert_eq!(report(root).entries, vec![boundary("keep"), boundary("replacement")]);
    assert!(!read_ledger_version(root).unwrap().removing.contains("source"));
}

#[test]
fn crash_after_purge_rename_preserves_reimport_and_reclaims_old_generation() {
    for commit_detach in [false, true] {
        let root = scale::Root::new("usage-purge-after-rename");
        let root = root.path();
        append_external_entries(root, "source", &[boundary("original")]).unwrap();
        let source_guard = lock_usage_source(root, "source").unwrap();
        with_usage_store_lock(root, |_, _| {
            let mut version = read_ledger_version(root)?;
            version.revision = uuid::Uuid::new_v4().to_string();
            version.purges.insert("source".into(), version.revision.clone());
            version.removing.insert("source".into());
            write_ledger_version(root, &version)
        }).unwrap();
        let staged = if commit_detach {
            let (source_guard, staged) = detach_source_purge(root, "source", source_guard).unwrap();
            drop(source_guard);
            assert_eq!(staged.len(), 1);
            staged.into_iter().next().unwrap()
        } else {
            let trash = root.join(USAGE_SOURCE_TRASH_DIR);
            crate::management::client_tokens::ensure_private_dir(&trash).unwrap();
            let staged = stage_source_path(&root.join(USAGE_EXTERNAL_DIR).join("source"), &trash)
                .unwrap().unwrap();
            drop(source_guard);
            staged
        };
        // Simulate process exit on either side of the detach commit, with
        // the old month's files still intact in the private trash.
        assert!(staged.join("2026-10.jsonl").is_file());
        assert!(!root.join(USAGE_EXTERNAL_DIR).join("source").exists());

        append_external_entries(root, "source", &[boundary("replacement")]).unwrap();
        sync_usage_index_at(root).unwrap();
        assert!(!staged.exists());
        assert!(!read_ledger_version(root).unwrap().removing.contains("source"));
        let ledger = load_usage_ledger_months_at(root, "2026-10", "2026-10", &HashSet::new()).unwrap();
        assert_eq!(ledger.entries, vec![boundary("replacement")]);
        assert_eq!(verify_usage_index_at(root).unwrap().entries, 1);
    }
}

#[test]
#[ignore = "67MB usage fixture; scripts/perf/waste-runtime.ps1"]
fn waste_scale_b4_usage_parse_outside_lock() {
    let root = scale::Root::new("b4");
    let dir = root.path().join(USAGE_LEDGER_DIR);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("2026-10.jsonl");
    let mut writer = BufWriter::new(File::create(&path).unwrap());
    let mut bytes = 0;
    let mut rows = 0;
    while bytes < 67_185_980 {
        let value = serde_json::json!({
            "kind":"usage","entryId":format!("usage:{rows}"),"eventId":format!("event:{rows}"),
            "observedAt":"2026-10-31T00:00:00Z","hostId":"scale-host","cutexSessionId":"cutex.scale",
            "threadId":"thread-scale","turnId":format!("turn-{rows}"),"runtimeGeneration":1,
            "profile":null,"tokenSource":"native_last","modelContextWindow":null,"compactionCount":null,
            "tokens":{"totalTokens":10,"inputTokens":8,"cachedInputTokens":0,"cacheWriteInputTokens":0,"outputTokens":2,"reasoningOutputTokens":0},
            "cumulativeTotal":{"totalTokens":10,"inputTokens":8,"cachedInputTokens":0,"cacheWriteInputTokens":0,"outputTokens":2,"reasoningOutputTokens":0}
        });
        let encoded = serde_json::to_vec(&value).unwrap();
        writer.write_all(&encoded).unwrap();
        writer.write_all(b"\n").unwrap();
        bytes += encoded.len() + 1;
        rows += 1;
    }
    writer.flush().unwrap();
    drop(writer);
    LOCKED_PARSE_BYTES.with(|n| n.set(0));
    let mut samples = Vec::new();
    let mut holds = Vec::new();
    let mut tickets = HashSet::new();
    for _ in 0..8 {
        let start = std::time::Instant::now();
        let ledger = load_usage_ledger_at(root.path()).unwrap();
        assert_eq!(
            ledger.entries.len(),
            rows,
            "valid full-size entries, not padding-only IO"
        );
        assert!(ledger.warnings.is_empty(), "{:?}", ledger.warnings.first());
        samples.push(start.elapsed());
        let accounting = crate::platform::lock_accounting::snapshot();
        if let Some(recent) = accounting["recent"].as_array() {
            for sample in recent.iter().filter(|sample| sample["lock"] == "usage") {
                if tickets.insert(sample["ticket"].as_u64().unwrap()) {
                    holds.push(std::time::Duration::from_nanos(sample["holdNs"].as_u64().unwrap()));
                }
            }
        }
    }
    let locked = LOCKED_PARSE_BYTES.with(|n| n.get());
    scale::emit(
        "B4",
        serde_json::json!({"ledger_bytes":bytes,"entries":rows}),
        &samples,
        serde_json::json!({"bytes_parsed_under_writer_lock":locked}),
    );
    if !holds.is_empty() {
        scale::emit(
            "B4-lock",
            serde_json::json!({"ledger_bytes":bytes,"entries":rows}),
            &holds,
            serde_json::json!({"bytes_parsed_under_writer_lock":locked, "holds_at_least_250_ms":holds.iter().filter(|hold| hold.as_millis() >= 250).count()}),
        );
    }
    if !scale::before() {
        assert_eq!(locked, 0, "ledger decoding must not hold writer lock");
    }
}

use std::time::Duration;

fn admission_trace() -> super::super::control_timing::Trace {
    use super::super::control_timing::{Path, Trace};
    Trace::new(Path::AdmissionProjection)
}

#[test]
fn admission_unchanged_refresh_does_not_contend_with_writer_and_rechecks_migration() {
    let root = std::env::temp_dir().join(format!("cutex-bus-warm-{}", uuid::Uuid::new_v4()));
    let reader = AgentBusMessageRepository::open(&root).unwrap();
    let writer = AgentBusMessageRepository::open(&root).unwrap();
    reader.refresh_admission_if_changed().unwrap();
    let unchanged = || std::thread::scope(|scope| {
        let fence = writer.open_alarm_bus_fence().unwrap();
        fence.lock().unwrap();
        let (send, result) = std::sync::mpsc::channel();
        let reader = &reader;
        scope.spawn(move || send.send(reader.refresh_admission_if_changed()).unwrap());
        let outcome = result.recv_timeout(Duration::from_secs(3));
        fence.unlock().unwrap();
        assert!(!outcome.expect("unchanged poll waited on the Bus writer").unwrap());
    });
    unchanged();
    fs::write(root.join(AGENT_BUS_STATE_FILE), b"{").unwrap();
    assert!(reader.refresh_admission_if_changed().is_err());
    fs::remove_file(root.join(AGENT_BUS_STATE_FILE)).unwrap();
    writer.record_queued_isolated(system_queued_message("new work")).unwrap();
    assert!(reader.refresh_admission_if_changed().unwrap());
    unchanged();
    drop(reader);
    drop(writer);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn admission_empty_schema_observes_legacy_and_first_commit_without_a_writer_lock() {
    use super::super::hot_store;
    let root = std::env::temp_dir().join(format!("cutex-bus-empty-{}", uuid::Uuid::new_v4()));
    let reader = AgentBusMessageRepository::open(&root).unwrap();
    hot_store::prepare(&root.join(hot_store::DATABASE_FILE)).unwrap();
    let queued = system_queued_message("pending");
    let target = queued.to_cutex_session_id.clone();
    let read = || reader.admission_snapshot_rows(&target, &mut admission_trace());
    assert!(read().unwrap().is_empty());
    assert!(!root.join(AGENT_BUS_LOCK_FILE).exists(), "empty admission took writer lock");
    fs::write(root.join(AGENT_BUS_STATE_FILE), b"{").unwrap();
    assert!(read().is_err());
    fs::remove_file(root.join(AGENT_BUS_STATE_FILE)).unwrap();
    let writer = AgentBusMessageRepository::open(&root).unwrap();
    writer.record_queued_isolated(queued).unwrap();
    assert_eq!(read().unwrap().len(), 1);
    drop(reader);
    drop(writer);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn admission_reader_slow_snapshot_does_not_serialize_new_polls() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    use std::sync::mpsc;
    let root = std::env::temp_dir().join(format!("cutex-bus-overlap-{}", uuid::Uuid::new_v4()));
    let writer = AgentBusMessageRepository::open(&root).unwrap();
    let reader = AgentBusMessageRepository::open(&root).unwrap();
    let queued = system_queued_message("pending");
    let target = queued.to_cutex_session_id.clone();
    let id = queued.message_id.clone();
    writer.record_queued_isolated(queued).unwrap();
    let read = || reader.admission_snapshot_rows(&target, &mut admission_trace());
    assert_eq!(read().unwrap().len(), 1);

    // Pause after the metadata SELECT pinned the first reader's WAL view.
    // Only this connection has the hook. Concurrent reads must see later commits.
    let (entered, paused) = mpsc::channel();
    let (resume, released) = mpsc::channel();
    let mut signal = Some(entered);
    let mut db = reader.admission_reader.lock().unwrap().take().unwrap();
    db.flush_prepared_statement_cache();
    db.authorizer(Some(move |ctx: AuthContext<'_>| {
        if matches!(ctx.action, AuthAction::Read { table_name: "hot_store_rows", .. }) {
            if let Some(tx) = signal.take() {
                let _ = tx.send(());
                if released.recv_timeout(Duration::from_secs(15)).is_err() {
                    return Authorization::Deny;
                }
            }
        }
        Authorization::Allow
    })).unwrap();
    *reader.admission_reader.lock().unwrap() = Some(db);
    std::thread::scope(|scope| {
        let slow = scope.spawn(&read);
        paused.recv_timeout(Duration::from_secs(3)).expect("first reader never reached recipient rows");
        let slot_free = reader.admission_reader.try_lock().is_ok();
        writer.mutate_message(&id, |store| {
            store.messages.get_mut(&id).unwrap().snapshot.state = "delivered".into();
            Ok(())
        }).unwrap();
        let (done, observed) = mpsc::channel();
        let poll = &read;
        scope.spawn(move || { let _ = done.send(poll()); });
        let latest = observed.recv_timeout(Duration::from_secs(3));
        resume.send(()).unwrap();
        assert_eq!(slow.join().unwrap().unwrap().len(), 1);
        assert!(latest.expect("second poll waited for the first reader").unwrap().is_empty());
        assert!(slot_free, "slot mutex held during SQLite work");
    });
    assert!(read().unwrap().is_empty());
    drop(reader);
    drop(writer);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn admission_reader_reuses_idle_handle_and_discards_failed_reads() {
    use super::super::hot_store;
    let root = std::env::temp_dir().join(format!("cutex-bus-poll-{}", uuid::Uuid::new_v4()));
    let reader = AgentBusMessageRepository::open(&root).unwrap();
    hot_store::prepare(&reader.database_path()).unwrap();
    let read = || reader.admission_snapshot_rows("idle", &mut admission_trace());
    assert!(read().unwrap().is_empty());
    // A connection-local marker detects reopening even when all results are empty.
    let db = reader.admission_reader.lock().unwrap().take().unwrap();
    db.pragma_update(None, "cache_size", -2718).unwrap();
    *reader.admission_reader.lock().unwrap() = Some(db);
    for _ in 0..64 {
        assert!(read().unwrap().is_empty());
    }
    let mut db = reader.admission_reader.lock().unwrap().take().unwrap();
    assert!(db.is_autocommit());
    assert_eq!(db.query_row("PRAGMA cache_size", [], |r| r.get::<_, i64>(0)).unwrap(), -2718);
    db.progress_handler(1, Some(|| true)).unwrap();
    *reader.admission_reader.lock().unwrap() = Some(db);
    assert!(read().is_err());
    assert!(reader.admission_reader.lock().unwrap().is_none());
    assert!(read().unwrap().is_empty());
    assert!(!root.join(AGENT_BUS_LOCK_FILE).exists());
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn admission_snapshot_reads_committed_rows_while_bus_writer_fence_is_held() {
    let root = std::env::temp_dir().join(format!("cutex-bus-projection-{}", uuid::Uuid::new_v4()));
    let writer = AgentBusMessageRepository::open(&root).unwrap();
    let reader = AgentBusMessageRepository::open(&root).unwrap();
    let queued = system_queued_message("pending");
    let target = queued.to_cutex_session_id.clone();
    let id = queued.message_id.clone();
    writer.record_queued_isolated(queued).unwrap();
    let expected = reader.locked_admission_snapshot_rows(&target, &mut admission_trace()).unwrap();
    assert_eq!(expected.len(), 1);
    std::thread::scope(|scope| {
        let fence = writer.open_alarm_bus_fence().unwrap();
        fence.lock().unwrap();
        let (complete, result) = std::sync::mpsc::channel();
        let target = &target;
        let reader = &reader;
        scope.spawn(move || {
            complete.send(reader.admission_snapshot_rows(target, &mut admission_trace())).unwrap();
        });
        let observed = result.recv_timeout(Duration::from_secs(3));
        fence.unlock().unwrap();
        let observed = observed.expect("verified reader blocked on the Bus writer").unwrap();
        assert_eq!(serde_json::to_value(observed).unwrap(), serde_json::to_value(expected).unwrap());
    });
    writer.mutate_message(&id, |store| {
        store.messages.get_mut(&id).unwrap().snapshot.state = "delivered".into();
        Ok(())
    }).unwrap();
    assert!(reader.admission_snapshot_rows(&target, &mut admission_trace()).unwrap().is_empty());
    drop(reader);
    drop(writer);
    fs::remove_dir_all(root).unwrap();
}

#[cfg(windows)]
#[test]
#[ignore = "private synthetic Bus load, run alone with --nocapture"]
fn admission_snapshot_private_load_comparison() {
    use std::sync::Barrier;
    use std::time::Instant;
    use windows_sys::Win32::Foundation::FILETIME;
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, GetProcessTimes};

    fn cpu_millis() -> (f64, f64) {
        unsafe {
            let mut birth = FILETIME { dwLowDateTime: 0, dwHighDateTime: 0 };
            let mut exit = birth;
            let mut kernel = birth;
            let mut user = birth;
            assert_ne!(GetProcessTimes(GetCurrentProcess(), &mut birth, &mut exit, &mut kernel, &mut user), 0);
            let millis = |t: FILETIME| ((u64::from(t.dwHighDateTime) << 32) | u64::from(t.dwLowDateTime)) as f64 / 10_000.0;
            (millis(user), millis(kernel))
        }
    }

    fn recipient(index: usize) -> String {
        format!("cutex.00000000-0000-4000-8000-{index:012}")
    }

    const READERS: usize = 8;
    const PER_READER: usize = 90;
    const WRITES: usize = 90;
    const PER_TARGET: usize = 12;
    let root = std::env::temp_dir().join(format!("cutex-bus-projection-load-{}", uuid::Uuid::new_v4()));
    let writer = AgentBusMessageRepository::open(&root).unwrap();
    let reader = AgentBusMessageRepository::open(&root).unwrap();
    writer.record_queued_isolated(system_queued_message(&"private synthetic text ".repeat(80))).unwrap();
    writer.mutate(|store| {
        let seed = store.messages.remove("jsc_stable").unwrap();
        for index in 0..12_000 {
            let mut row = seed.clone();
            let target = recipient(index % READERS);
            let id = format!("load-{index:06}");
            row.owner_cutex_session_id = target.clone();
            row.snapshot.to_cutex_session_id = target.clone();
            row.snapshot.message_id = id.clone();
            let message = row.canonical_envelope.as_mut().unwrap();
            message.id = id.clone();
            message.to = target.clone();
            message.to_cutex_session_id = Some(target);
            if index >= PER_TARGET * READERS {
                row.snapshot.state = "delivered".into();
            }
            store.messages.insert(id, row);
        }
        Ok(())
    }).unwrap();

    for (round, locked) in [true, false, false, true].into_iter().enumerate() {
        // Warm both paths before measurement, including the old cursor.
        for index in 0..READERS {
            let target = recipient(index);
            assert_eq!(reader.locked_admission_snapshot_rows(&target, &mut admission_trace()).unwrap().len(), PER_TARGET);
            assert_eq!(reader.admission_snapshot_rows(&target, &mut admission_trace()).unwrap().len(), PER_TARGET);
        }
        let barrier = Barrier::new(READERS + 2);
        let (mut latencies, elapsed, cpu, writer_time) = std::thread::scope(|scope| {
            let workers: Vec<_> = (0..READERS).map(|index| {
                let barrier = &barrier;
                let reader = &reader;
                scope.spawn(move || {
                    let target = recipient(index);
                    let mut times = Vec::with_capacity(PER_READER);
                    barrier.wait();
                    for _ in 0..PER_READER {
                        let started = Instant::now();
                        let mut trace = admission_trace();
                        let rows = if locked {
                            reader.locked_admission_snapshot_rows(&target, &mut trace)
                        } else {
                            reader.admission_snapshot_rows(&target, &mut trace)
                        }.unwrap();
                        times.push(started.elapsed().as_secs_f64() * 1000.0);
                        assert_eq!(rows.len(), PER_TARGET);
                    }
                    times
                })
            }).collect();
            let producer = scope.spawn(|| {
                barrier.wait();
                let started = Instant::now();
                for tick in 0..WRITES {
                    writer.mutate_message("load-000000", |store| {
                        store.messages.get_mut("load-000000").unwrap().snapshot.error = Some(json!({"round": round, "tick": tick}));
                        Ok(())
                    }).unwrap();
                    std::thread::sleep(Duration::from_millis(2));
                }
                started.elapsed().as_secs_f64() * 1000.0
            });
            let cpu0 = cpu_millis();
            let start = Instant::now();
            barrier.wait();
            let latencies = workers.into_iter().flat_map(|worker| worker.join().unwrap()).collect::<Vec<_>>();
            let writer_time = producer.join().unwrap();
            let cpu1 = cpu_millis();
            (latencies, start.elapsed().as_secs_f64() * 1000.0, (cpu1.0 - cpu0.0, cpu1.1 - cpu0.1), writer_time)
        });
        latencies.sort_by(f64::total_cmp);
        let percentile = |num: usize| latencies[(latencies.len() - 1) * num / 100];
        println!(
            "admission-snapshot-load round={round} locked={locked} reads={} writes={WRITES} p50_ms={:.3} p95_ms={:.3} p99_ms={:.3} max_ms={:.3} wall_ms={elapsed:.3} cpu_user_ms={:.3} cpu_kernel_ms={:.3} writer_wall_ms={writer_time:.3}",
            latencies.len(), percentile(50), percentile(95), percentile(99), latencies.last().unwrap(), cpu.0, cpu.1,
        );
    }
    drop(reader);
    drop(writer);
    fs::remove_dir_all(root).unwrap();
}

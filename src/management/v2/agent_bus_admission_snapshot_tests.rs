use std::time::Duration;

fn admission_trace() -> super::super::control_timing::Trace {
    use super::super::control_timing::{Path, Trace};
    Trace::new(Path::AdmissionProjection)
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

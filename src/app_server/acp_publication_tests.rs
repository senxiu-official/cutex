use super::*;
use std::collections::BTreeMap as Map;
use std::sync::Mutex as M;

fn test_transport(session: &str, pid: u32) -> AcpDaemonTransport {
    AcpDaemonTransport {
        session_id: session.into(),
        pid,
        token: "fixture".into(),
        _lease: test_lease().unwrap(),
    }
}

fn test_binding(root: &Path, endpoint: &str, pid: u32) -> CutexAppServerRuntimeBinding {
    let url = endpoint.to_owned();
    AppServerRuntimeLayout {
        runtime_dir: root.join(APP_SERVER_RUNTIME_DIR_NAME).join("fixture"),
        endpoint: AppServerEndpoint::LoopbackWebSocket {
            url: url.clone(),
            bearer_token: None,
        },
        listen_url: url,
        auth_token_path: None,
        auth_token: None,
        diagnostic_journal_path: PathBuf::new(),
    }
    .binding(pid, "fixture".into())
}

// Commit succeeds (store row durable) but the exact PID is forgotten
// while committing: register reports an error, nothing is published,
// nothing stays pending, and the endpoint is reusable.
#[test]
fn revoked_after_successful_commit_leaves_nothing_behind() {
    let registry = acp_transports::Registry::new();
    let runtime = RuntimeRoot::new();
    let b = test_binding(&runtime.0, "ws://rv/revoked", 901);
    let result = registry.register(&b.endpoint, test_transport("S", 901), || {
        registry.forget(&b.endpoint, 901);
        Ok(())
    });
    let message = format!("{:#}", result.unwrap_err());
    assert!(message.contains("revoked"), "{message}");
    assert!(!registry.owns(&b));
    assert!(registry.token(&b).is_err());
    assert!(registry.require_unclaimed(&b).is_ok());
    assert!(registry.sessions().unwrap().is_empty());
    registry
        .register(&b.endpoint, test_transport("S", 902), || Ok(()))
        .unwrap();
    assert!(registry.owns(&test_binding(&runtime.0, "ws://rv/revoked", 902)));
}

// One session replaced onto a new endpoint while shutdown runs:
// cleanup waits for the replacement and visits the session once.
#[test]
fn same_session_replacement_is_cleaned_once_after_settlement() {
    for succeeds in [true, false] {
        let registry = acp_transports::Registry::new();
        registry
            .register("e1", test_transport("A", 911), || Ok(()))
            .unwrap();
        registry
            .register("e3", test_transport("B", 913), || Ok(()))
            .unwrap();
        std::thread::scope(|scope| {
            let registry = &registry;
            let (entered, waiting) = mpsc::channel();
            let (release, resume) = mpsc::channel::<()>();
            let (cleaned, receive) = mpsc::channel();
            let publisher = scope.spawn(move || {
                registry.register("e2", test_transport("A", 912), || {
                    entered.send(()).unwrap();
                    resume.recv_timeout(WATCHDOG * 3)?;
                    anyhow::ensure!(succeeds, "synthetic commit failed");
                    Ok(())
                })
            });
            waiting.recv_timeout(WATCHDOG).unwrap();
            registry.begin_shutdown();
            let shutdown = scope.spawn(move || {
                registry.shutdown_sessions(|id| {
                    match id.as_str() {
                        "A" => {
                            registry.forget("e1", 911);
                            registry.forget("e2", 912);
                        }
                        _ => registry.forget("e3", 913),
                    }
                    cleaned.send(id).unwrap();
                })
            });
            let first = receive.recv_timeout(WATCHDOG).unwrap();
            std::thread::sleep(Duration::from_millis(50));
            let early = receive.try_recv();
            release.send(()).unwrap();
            assert_eq!(publisher.join().unwrap().is_ok(), succeeds);
            shutdown.join().unwrap().unwrap();
            assert_eq!(first, "B");
            assert_eq!(
                early,
                Err(mpsc::TryRecvError::Empty),
                "A cleaned before its replacement settled"
            );
            let rest: Vec<_> = receive.into_iter().collect();
            assert_eq!(rest, ["A"], "succeeds={succeeds}");
            assert!(registry.sessions().unwrap().is_empty());
        });
    }
}

// Many publishers race begin_shutdown. Invariant: shutdown cleans exactly
// the sessions whose register returned Ok, each once; failed or refused
// publications are never cleaned; the table ends empty.
#[test]
fn shutdown_race_cleans_exactly_published_sessions() {
    let mut seed: u64 = 0x179;
    let mut next = move || {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        seed >> 33
    };
    for round in 0..150u32 {
        let registry = acp_transports::Registry::new();
        let n = 8u32;
        let plan: Vec<(u64, bool)> = (0..n).map(|_| (next() % 4000, next() % 3 != 0)).collect();
        let stop_after = next() % 4000;
        let outcome: M<Map<String, bool>> = M::new(Map::new());
        let cleaned: M<Vec<String>> = M::new(Vec::new());
        std::thread::scope(|scope| {
            for (i, (delay, ok)) in plan.iter().copied().enumerate() {
                let registry = &registry;
                let outcome = &outcome;
                scope.spawn(move || {
                    let session = format!("s{i}");
                    let endpoint = format!("e{i}");
                    std::thread::sleep(Duration::from_micros(delay / 2));
                    let result = registry.register(
                        &endpoint,
                        test_transport(&session, 1000 + i as u32),
                        || {
                            std::thread::sleep(Duration::from_micros(delay));
                            anyhow::ensure!(ok, "synthetic commit failed");
                            Ok(())
                        },
                    );
                    outcome.lock().unwrap().insert(session, result.is_ok());
                });
            }
            std::thread::sleep(Duration::from_micros(stop_after));
            registry.begin_shutdown();
            registry
                .shutdown_sessions(|id| {
                    let i: u32 = id[1..].parse().unwrap();
                    registry.forget(&format!("e{i}"), 1000 + i);
                    cleaned.lock().unwrap().push(id);
                })
                .unwrap();
        });
        // Publishers that finished after the shutdown drain are a bug only
        // if they published: registration closes before the snapshot.
        let outcome = outcome.into_inner().unwrap();
        let mut cleaned = cleaned.into_inner().unwrap();
        cleaned.sort();
        let mut expected: Vec<_> = outcome
            .iter()
            .filter(|(_, ok)| **ok)
            .map(|(s, _)| s.clone())
            .collect();
        expected.sort();
        assert_eq!(cleaned, expected, "round {round}");
        assert!(registry.sessions().unwrap().is_empty(), "round {round}");
    }
}

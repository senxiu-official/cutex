mod external_receipt {
    use super::*;
    use crate::agent_management::AgentManagementStore;
    use crate::app_server::bus_bridge::external_receipt_guard;
    use crate::app_server::external_input::{Envelope, Receipt};
    use crate::management::v2::hot_store::bus_changes;
    use crate::session::store;
    use std::time::{Duration, Instant};

    fn make_receipt(frozen: &Envelope) -> Receipt {
        let mut receipt = Receipt {
            schema: "codex.external-input-receipt.v1".into(),
            receipt_id: String::new(),
            owner_id: frozen.owner_id.clone(),
            thread_id: frozen.thread_id.clone(),
            message_id: frozen.message.id.clone(),
            semantic_sha256: frozen.semantic_sha256.clone(),
            response_item_id: frozen.message.id.clone(),
            turn_id: "turn-test".into(),
            ordinal: 1,
        };
        receipt.receipt_id = receipt.digest_id();
        receipt
    }

    #[test]
    fn external_receipt_bus_wait_leaves_other_session_writers_free() {
        let root =
            std::env::temp_dir().join(format!("cutex-external-wait-{}", uuid::Uuid::new_v4()));
        let (owner, frozen) = frozen_receipt_fixture(&root);
        let receipt = make_receipt(&frozen);
        let repo = AgentBusMessageRepository::open(&root).unwrap();
        let sessions = root.join("sessions.json");
        let management = AgentManagementStore::open(root.join("roster")).unwrap();
        let template = persisted_store(&root).messages["jsc_stable"].clone();
        repo.mutate(|s| {
            for n in 0..2048 {
                let mut row = template.clone();
                let id = format!("retained-{n}");
                row.snapshot.message_id = id.clone();
                row.snapshot.content = "x".repeat(1024);
                row.snapshot.external_input = None;
                row.canonical_envelope.as_mut().unwrap().id = id.clone();
                s.messages.insert(id, row);
            }
            Ok(())
        })
        .unwrap();

        let bus = open_private_lock(&root.join(AGENT_BUS_LOCK_FILE)).unwrap();
        bus.lock().unwrap();
        let free = std::thread::scope(|scope| {
            let writer = scope.spawn(|| {
                let file = store::cleanup_lock_file(&sessions).unwrap();
                repo.commit_external_input_delivered(
                    &owner,
                    "jsc_stable",
                    &frozen,
                    &receipt,
                    2,
                    || external_receipt_guard(&management, file, || Ok(()), || Ok(())),
                )
                .unwrap()
            });
            // This repository has only one other caller. Its process mutex
            // establishes that it reached the deliberately blocked OS lock.
            let start = Instant::now();
            while repo.process_lock.try_lock().is_ok() {
                if start.elapsed() > Duration::from_secs(10) {
                    bus.unlock().unwrap();
                    panic!("receipt writer did not reach bus lock");
                }
                std::thread::yield_now();
            }
            let free = store::try_with_session_store_lock(&sessions, || Ok(()))
                .unwrap()
                .is_some();
            let authority_free = management.try_lock_delivery_mutations().unwrap().is_some();
            bus.unlock().unwrap();
            assert!(authority_free);
            writer.join().unwrap();
            free
        });
        eprintln!("retained=2048 bus_blocked=true unrelated_session_writer_free={free}");
        assert!(
            free,
            "receipt worker monopolized the global session lock while queued behind Bus"
        );
        assert_eq!(
            repo.snapshot_by_message_id("jsc_stable")
                .unwrap()
                .unwrap()
                .external_input_receipt,
            Some(receipt)
        );
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn external_receipt_guard_rolls_back_busy_changed_and_replayed_occurrences() {
        let root =
            std::env::temp_dir().join(format!("cutex-external-rollback-{}", uuid::Uuid::new_v4()));
        let (owner, frozen) = frozen_receipt_fixture(&root);
        let receipt = make_receipt(&frozen);
        let repo = AgentBusMessageRepository::open(&root).unwrap();
        // Give this row an agent sender so a first commit produces an event.
        repo.mutate_message("jsc_stable", |s| {
            s.messages
                .get_mut("jsc_stable")
                .unwrap()
                .snapshot
                .from_cutex_session_id = Some("cutex.22222222-2222-4222-8222-222222222222".into());
            Ok(())
        })
        .unwrap();
        let sessions = root.join("sessions.json");
        let management = AgentManagementStore::open(root.join("roster")).unwrap();
        let db = bus_changes::open(&repo.database_path()).unwrap();
        let position = || {
            db.read(|tx| bus_changes::position(tx, &db, "agent_bus"))
                .unwrap()
        };
        let initial = position();
        let commit = |generation, fail: &str| {
            let file = store::cleanup_lock_file(&sessions).unwrap();
            repo.commit_external_input_delivered(
                &owner,
                "jsc_stable",
                &frozen,
                &receipt,
                generation,
                || {
                    external_receipt_guard(
                        &management,
                        file,
                        || {
                            anyhow::ensure!(fail != "roster", "authority changed");
                            Ok(())
                        },
                        || {
                            anyhow::ensure!(fail != "session", "generation changed");
                            Ok(())
                        },
                    )
                },
            )
        };
        // The holder releases on timeout too, so a regression to blocking
        // acquisition fails the test without hanging the entire suite.
        for authority in [true, false] {
            std::thread::scope(|scope| {
                let (ready, wait) = std::sync::mpsc::channel();
                let (release, hold) = std::sync::mpsc::channel();
                let manager = &management;
                let path = &sessions;
                scope.spawn(move || {
                    let _held = if authority {
                        manager.try_lock_delivery_mutations().unwrap().unwrap()
                    } else {
                        use crate::platform::lock_accounting::{FileGuard, Lock};
                        FileGuard::try_acquire(
                            store::cleanup_lock_file(path).unwrap(),
                            Lock::SessionStore,
                        )
                        .unwrap()
                        .unwrap()
                    };
                    ready.send(()).unwrap();
                    let _ = hold.recv_timeout(Duration::from_secs(5));
                });
                wait.recv_timeout(Duration::from_secs(5)).unwrap();
                let result = commit(2, "");
                release.send(()).unwrap();
                let err = result
                    .err()
                    .expect("busy fence must not publish")
                    .to_string();
                assert!(err.contains(if authority {
                    "lifecycle transition"
                } else {
                    "session store busy"
                }));
            });
            assert_eq!(position(), initial);
        }
        for (fail, expected) in [
            ("roster", "authority changed"),
            ("session", "generation changed"),
        ] {
            assert_eq!(commit(2, fail).err().unwrap().to_string(), expected);
            assert_eq!(position(), initial);
            assert!(management.try_lock_delivery_mutations().unwrap().is_some());
            assert!(store::try_with_session_store_lock(&sessions, || Ok(()))
                .unwrap()
                .is_some());
        }
        let reopened = AgentBusMessageRepository::open(&root).unwrap();
        assert_eq!(
            reopened.pending_native_envelopes(&owner).unwrap(),
            vec![frozen.clone()]
        );
        // Check the cross-database visibility boundary at guard drop, before
        // any refresh. The separate WAL reader must already see the new head.
        struct Published<'a>(&'a dyn Fn());
        impl Drop for Published<'_> {
            fn drop(&mut self) {
                if !std::thread::panicking() {
                    (self.0)();
                }
            }
        }
        let observe = || {
            assert_ne!(position(), initial);
            assert!(management.try_lock_delivery_mutations().unwrap().is_none());
            assert!(store::try_with_session_store_lock(&sessions, || Ok(()))
                .unwrap()
                .is_none());
        };
        let file = store::cleanup_lock_file(&sessions).unwrap();
        let event = reopened
            .commit_external_input_delivered(&owner, "jsc_stable", &frozen, &receipt, 3, || {
                let guard = external_receipt_guard(&management, file, || Ok(()), || Ok(()))?;
                Ok((Published(&observe), guard))
            })
            .unwrap();
        assert!(event.is_some());
        // Lost acknowledgement, late retry and a different receipt after
        // restart must neither replace generation 3 nor repeat delivery.
        let published = position();
        assert!(commit(4, "session").is_err());
        assert_eq!(position(), published);
        assert!(commit(4, "").unwrap().is_none());
        let mut late = receipt.clone();
        late.ordinal += 1;
        late.receipt_id = late.digest_id();
        assert!(repo
            .commit_external_input_delivered(&owner, "jsc_stable", &frozen, &late, 2, || Ok(()))
            .is_err());
        let snapshot = AgentBusMessageRepository::open(&root)
            .unwrap()
            .snapshot_by_message_id("jsc_stable")
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.external_input_commit_generation, Some(3));
        assert_eq!(snapshot.external_input_receipt, Some(receipt));
        assert_eq!(snapshot.state, "delivered");
        drop(db);
        let _ = fs::remove_dir_all(root);
    }
}

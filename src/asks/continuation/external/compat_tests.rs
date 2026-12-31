use super::*;

#[test]
fn external_wake_storage_covers_history_and_stays_inert_without_extensions() {
    for (kind, wake) in conditions() {
        let f = Fixture::new(kind);
        let (request, _) = declare(&f, wake.clone(), f.now);
        f.finish(1, f.now, "completed");
        let data = &f.store.snapshot().unwrap().asks[&f.ask].bounded_continuation;
        let mut stored = json!(data);
        let barrier = json!({"kind":"children","children":[],"until":"any"});
        assert_eq!(json!(request)["wake"], json!(wake));
        assert_eq!(
            serde_json::from_value::<ContinuationData>(stored.clone()).unwrap(),
            *data
        );
        let mut mixed = stored.clone();
        mixed["current"]["declaration"]["wake"] = Value::Null;
        let recovered: ContinuationData = serde_json::from_value(mixed).unwrap();
        let current = recovered.current.as_ref().unwrap();
        assert_eq!(json!(current.declaration.wake), barrier);
        assert!(current.external.is_none());
        let mut inline = stored.clone();
        for (path, field) in [
            ("/current/declaration", "/wake"),
            ("/actions/0/request", "/request/wake"),
            ("/actions/0/receipt/continuation/declaration", "/wake"),
        ] {
            let value = stored.pointer_mut(path).unwrap();
            assert_eq!(*value.pointer(field).unwrap(), barrier);
            assert_eq!(
                value.as_object_mut().unwrap().remove("externalWake"),
                Some(json!(wake))
            );
            let original = inline.pointer_mut(path).unwrap();
            original.as_object_mut().unwrap().remove("externalWake");
            *original.pointer_mut(field).unwrap() = json!(wake);
        }
        assert_eq!(
            serde_json::from_value::<ContinuationData>(inline).unwrap(),
            *data
        );
        for path in ["/current", "/actions/0/receipt/continuation"] {
            stored
                .pointer_mut(path)
                .unwrap()
                .as_object_mut()
                .unwrap()
                .remove("external");
        }
        let mut legacy: ContinuationData = serde_json::from_value(stored).unwrap();
        legacy.current.as_mut().unwrap().next_wake_at = Some(f.now);
        assert_eq!(legacy.evaluate(guards(), f.now, None), Eligibility::Waiting);
    }
}

// Used by the cross-version smoke test only. Require a fresh, marked home.
#[test]
#[ignore = "requires a disposable private HOME"]
fn compat_legacy_reader_fixture() {
    let home = std::path::PathBuf::from(crate::config::env::var_os("CUTEX_COMPAT_FIXTURE").unwrap());
    assert_eq!(std::env::var_os("HOME").as_deref(), Some(home.as_os_str()));
    assert!(home.join(".cutex-test-private-home").is_file());
    let runtime = home.join(".cutex/runtime");
    std::fs::create_dir(&runtime).unwrap();
    let store = AskStore::at_runtime(&runtime);
    let mut ids = serde_json::Map::new();
    for (kind, wake) in conditions() {
        let mut ask = {
            let f = Fixture::new(kind);
            declare(&f, wake.clone(), f.now);
            f.finish(1, f.now, "completed");
            f.store.snapshot().unwrap().asks.remove(&f.ask).unwrap()
        };
        ask.title = format!("compat-r357-{kind}");
        ids.insert(kind.into(), json!(ask.ask_id));
        store
            .with_state(|state| {
                assert!(state.asks.insert(ask.ask_id.clone(), ask).is_none());
            })
            .unwrap();
    }
    store.clear_test_snapshot();
    let state = AskStore::at_runtime(runtime).snapshot().unwrap();
    for (kind, wake) in conditions() {
        let ask = &state.asks[ids[kind].as_str().unwrap()];
        assert_eq!(
            ask.bounded_continuation
                .current
                .as_ref()
                .unwrap()
                .declaration
                .wake,
            Some(wake)
        );
        assert_eq!(crate::asks::view::continuation_wait(ask)["kind"], kind);
    }
    std::fs::write(
        home.join("expected.json"),
        serde_json::to_vec(&ids).unwrap(),
    )
    .unwrap();
}

// Change the private on-disk row with the writer stopped. In particular, do
// not run r357 serialization between the legacy rewrite and the first read.
fn rewrite(f: &Fixture, edit: impl FnOnce(&mut Value)) {
    let db = rusqlite::Connection::open(f.store.database_path()).unwrap();
    let mut raw: Value = db.query_row(
        "SELECT value_json FROM hot_store_rows WHERE store='asks' AND collection='asks' AND row_key=?1",
        [&f.ask], |row| Ok(serde_json::from_slice(&row.get::<_,Vec<u8>>(0)?).unwrap())).unwrap();
    edit(&mut raw["boundedContinuation"]);
    assert_eq!(db.execute(
        "UPDATE hot_store_rows SET value_json=?1 WHERE store='asks' AND collection='asks' AND row_key=?2",
        rusqlite::params![serde_json::to_vec(&raw).unwrap(), &f.ask]).unwrap(),1);
    drop(db);
    f.store.clear_test_snapshot();
}

#[test]
fn lost_external_wake_interrupts_once_without_io_or_credit() {
    #[derive(Clone, Copy)]
    enum Fault {
        Missing,
        Unknown,
        Mismatched,
    }
    use Fault::*;
    for (future, fault, backoff, spacing) in [
        (true, Missing, 0, false),
        (false, Missing, 0, false),
        (false, Unknown, 0, false),
        (false, Unknown, 1, false),
        (false, Missing, 0, true),
        (true, Mismatched, 0, false),
    ] {
        let f = Fixture::new("rollback-interrupt");
        declare(&f, command(), f.now);
        f.finish(1, f.now, "completed");
        let op = Operation::at(&f.store, &f.ask);
        let deadline = f.now + Duration::seconds(if future { 90 } else { -1 });
        rewrite(&f, |data| {
            data["current"]["deadlineAt"] = json!(deadline);
            data["current"]["emptyWakes"] = json!(backoff);
            data["waitedExternalWake"] = data["current"]["wake"]["id"].clone();
            if spacing {
                data["lastExternalAdmission"] = json!(f.now);
            }
            for path in [
                "/current/declaration",
                "/actions/0/request",
                "/actions/0/receipt/continuation/declaration",
            ] {
                let row = data.pointer_mut(path).unwrap().as_object_mut().unwrap();
                if matches!(fault, Mismatched) {
                    assert_eq!(row["externalWake"]["kind"], "command");
                    let placeholder = if path == "/actions/0/request" {
                        &mut row.get_mut("request").unwrap()["wake"]
                    } else {
                        row.get_mut("wake").unwrap()
                    };
                    *placeholder = json!({"kind":"after","delaySeconds":1});
                } else if matches!(fault, Unknown) {
                    row.insert(
                        "externalWake".into(),
                        json!({"kind":"futureAdapter","private":"do-not-publish"}),
                    );
                } else {
                    row.remove("externalWake").unwrap();
                }
            }
            if matches!(fault, Missing) {
                data["current"].as_object_mut().unwrap().remove("external");
            }
        });
        let store = AskStore::at(f.store.dir());
        let loaded = store.snapshot().unwrap();
        let ask = &loaded.asks[&f.ask];
        assert_eq!(
            crate::asks::view::continuation_wait(ask)["kind"],
            "interrupted"
        );
        assert!(!json!(ask).to_string().contains("do-not-publish"));
        assert_eq!(op.claim(&store), None);
        let seconds = if future {
            90
        } else if backoff == 1 {
            120
        } else if spacing {
            60
        } else {
            3
        };
        tick_due(&f.world, &f.runtime, &store, f.now + Duration::seconds(3)).unwrap();
        store.clear_test_snapshot();
        let first = store.snapshot().unwrap();
        let data = &first.asks[&f.ask].bounded_continuation;
        let record = data.current.as_ref().unwrap();
        assert_eq!(
            record.next_wake_at,
            Some(f.now + Duration::seconds(seconds))
        );
        assert!(record.interruption_scheduled());
        assert!(data.waited_external_wake.is_none());
        assert!(!op.finish(&store, Outcome::Satisfied));
        if seconds > 3 {
            f.tick(seconds - 1);
            assert_eq!(f.runtime.submitted.borrow().len(), 1);
            assert_eq!(
                store.snapshot().unwrap().asks[&f.ask].bounded_continuation,
                *data
            );
        }
        tick_due(
            &f.world,
            &f.runtime,
            &store,
            f.now + Duration::seconds(seconds),
        )
        .unwrap();
        store.clear_test_snapshot();
        let ready = store.snapshot().unwrap();
        let ask = &ready.asks[&f.ask];
        assert!(ask.resume_pending());
        let stored = json!(ask);
        assert_eq!(stored["boundedContinuation"]["current"]["state"], "waiting");
        assert_eq!(
            stored["boundedContinuation"]["current"]["externalReady"],
            true
        );
        assert_eq!(
            crate::asks::view::owner_view(&ready, ask)["boundedContinuation"]["current"]["state"],
            "ready"
        );
        f.tick(seconds);
        f.store.clear_test_snapshot();
        f.tick(seconds + 1);
        assert_eq!(f.runtime.submitted.borrow().len(), 2);
        assert!(f.runtime.submitted.borrow()[1]
            .1
            .text
            .contains("interrupted, outcome unknown"));
        let now = f.now + Duration::seconds(seconds + 2);
        declare_round(&f, 2, command(), now);
        f.finish(2, now, "completed");
        assert_eq!(
            store.snapshot().unwrap().asks[&f.ask]
                .bounded_continuation
                .current
                .as_ref()
                .unwrap()
                .empty_wakes,
            backoff + 1
        );
    }
}

use super::*;
use crate::peers::{store::Peer, Error};

fn fixture() -> (Instance, Store, Peer) {
    fixture_with_agents(&[(LOCAL, "worker")])
}

fn fixture_with_agents(agents: &[(&str, &str)]) -> (Instance, Store, Peer) {
    let instance = Instance::new(true);
    instance.agents(agents);
    let store = Store::open().unwrap();
    let mut source = peer();
    source.policy.inbound.exports = vec![policy::Export::Agent {
        agent: LOCAL.into(),
    }];
    source.policy.inbound.review = policy::Review::Never;
    source.policy.inbound.tell_wake = true;
    source.policy.inbound.asks_per_hour = 2;
    source.policy.inbound.tell_wakes_per_hour = 1;
    (instance, store, source)
}

fn usage(store: &Store, source: &Peer) -> (u64, u64) {
    let view = tells::quota::view(store, source, &format!("?senderSessionId={REMOTE}")).unwrap();
    (
        view["rateLimit"]["count"].as_u64().unwrap(),
        view["wakeRateLimit"]["count"].as_u64().unwrap(),
    )
}

fn unlocked(store: &Store) {
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(store.dir.join("tell-receipts.lock"))
        .unwrap();
    fs2::FileExt::try_lock_exclusive(&file)
        .expect("no receipt lock across authorization or delivery");
}

#[test]
fn in_flight_retry_conflict_and_other_tell_share_only_the_reserved_counts() {
    let _home = crate::config::paths::test_home_env_lock();
    let (_instance, store, source) = fixture();
    let wake = |i| wake_request(&tell_id(i), LOCAL, "wake");
    let send = |request| tells::receive(&store, &source, request, &|_| panic!("duplicate"));
    let first = tells::receive(&store, &source, wake(1), &|delivery| {
        unlocked(&store);
        assert!(delivery.wake);
        assert_eq!(usage(&store, &source), (1, 1));
        let pending = send(wake(1)).unwrap_err();
        assert_eq!(
            (pending.code.as_str(), pending.status),
            ("receiptPending", 503)
        );
        let conflict = send(request(&tell_id(1), LOCAL, "wake")).unwrap_err();
        assert_eq!(
            (conflict.code.as_str(), conflict.status),
            ("idempotency_conflict", 409)
        );
        let next = tells::receive(&store, &source, wake(2), &|delivery| {
            assert!(!delivery.wake);
            Ok("next".into())
        })
        .unwrap();
        assert_eq!(next["wakeRateLimit"]["count"], 1);
        assert_eq!(send(wake(3)).unwrap_err().status, 429);
        Err(Error::new("bus_unavailable", 503))
    });
    assert_eq!(first.unwrap_err().code, "bus_unavailable");
    assert_eq!(usage(&store, &source), (1, 0));
    assert_eq!(send(wake(2)).unwrap()["messageId"], "next");
    let retry = tells::receive(&store, &source, wake(1), &|_| Ok("first".into())).unwrap();
    assert_eq!(retry["deliveryKind"], "wake");
    assert_eq!(usage(&store, &source), (2, 1));
}

#[test]
fn changed_authority_after_reservation_refunds_both_slots() {
    let _home = crate::config::paths::test_home_env_lock();
    let (_instance, store, mut source) = fixture();
    source.policy.inbound.review = policy::Review::IfTargetWider;
    source.inbound_token_sha256 = token::hash(&token::generate());
    store.insert(source.clone(), &token::generate()).unwrap();
    let check = |_: &str| {
        if usage(&store, &source) == (1, 1) {
            unlocked(&store);
            store.remove(&source.peer_id).unwrap();
        }
        Some(source.policy.inbound.assumed_caps.clone())
    };
    let error = tells::receive_with(
        &store,
        &source,
        wake_request(&tell_id(1), LOCAL, "wake"),
        &|_| panic!("revoked"),
        &check,
    )
    .unwrap_err();
    assert_eq!(error.code, "peer_unavailable");
    assert_eq!(usage(&store, &source), (0, 0));
}

fn enqueue(d: &tells::Delivery<'_>, id: &str) {
    use crate::agent_bus::peer_tell;
    use crate::management::v2::agent_bus_state::{
        agent_bus_message_repository, AgentBusQueuedMessage,
    };
    let mode = if d.wake { "after_turn" } else { "passive" };
    let control = if d.wake {
        peer_tell::CONTROL_TYPE_V2
    } else {
        peer_tell::CONTROL_TYPE
    };
    let envelope = serde_json::from_value(json!({
        "id":id, "from":d.facts.sender_label(), "to":"rt-worker","content":d.text,
        "toCutexSessionId":d.target, "deliveryMode":mode, "triggerTurn":d.wake,
        "createdAtEpochSecs":1234, "senderKind":"agent","controlType":control,
        "controlPayload":d.facts, "externalMessageId":d.message_id
    }))
    .unwrap();
    peer_tell::validated_facts(&envelope).unwrap();
    agent_bus_message_repository()
        .unwrap()
        .record_queued_with_meta(
            AgentBusQueuedMessage {
                owner_cutex_session_id: d.target.into(),
                message_id: id.into(),
                from_cutex_session_id: None,
                to_cutex_session_id: d.target.into(),
                from_runtime_agent_id: None,
                to_runtime_agent_id: Some("rt-worker".into()),
                delivery_mode: mode.into(),
                content: d.text.into(),
                queued_at: chrono::Utc::now(),
                canonical_envelope: envelope,
                semantic_sha256: crate::asks::sha256_hex(d.text.as_bytes()),
            },
            Default::default(),
        )
        .unwrap();
}

#[test]
fn restart_before_or_after_enqueue_and_lost_response_reconcile_the_same_hold() {
    let _home = crate::config::paths::test_home_env_lock();
    let (_instance, store, source) = fixture();
    let path = store.dir.join("tell-receipts.json");
    let wake = |i| wake_request(&tell_id(i), LOCAL, "wake");
    let send = |request| tells::receive(&store, &source, request, &|_| panic!("duplicate"));
    let pending = RefCell::new(Vec::new());
    // Restore the exact bytes left by a crash before the Bus write.
    tells::receive(&store, &source, wake(1), &|_| {
        *pending.borrow_mut() = std::fs::read(&path).unwrap();
        Err(Error::new("bus_unavailable", 503))
    })
    .unwrap_err();
    std::fs::write(&path, pending.borrow().as_slice()).unwrap();
    assert_eq!(
        send(wake_request(&tell_id(1), LOCAL, "changed"))
            .unwrap_err()
            .status,
        409
    );
    let first = tells::receive(&store, &source, wake(1), &|delivery| {
        assert!(delivery.wake);
        enqueue(delivery, "bus-first");
        Err(Error::new("bus_unavailable", 503))
    })
    .unwrap();
    assert_eq!(first["messageId"], "bus-first");
    assert_eq!(usage(&store, &source), (1, 1));
    // A crash after enqueue must recover the *downgraded* note at quota.
    tells::receive(&store, &source, wake(2), &|delivery| {
        assert!(!delivery.wake);
        *pending.borrow_mut() = std::fs::read(&path).unwrap();
        enqueue(delivery, "bus-next");
        Ok("bus-next".into())
    })
    .unwrap();
    std::fs::write(&path, pending.into_inner()).unwrap();
    for _ in 0..2 {
        let recovered = send(wake(2)).unwrap();
        assert_eq!(recovered["messageId"], "bus-next");
        assert_eq!(recovered["deduplicated"], true);
        assert_eq!(recovered["wakeRateLimit"]["count"], 1);
        assert_eq!(recovered["deliveryKind"], "note");
        assert_eq!(usage(&store, &source), (2, 1));
    }
}

#[test]
fn lost_reply_after_receipt_eviction_replays_original_delivery_across_reopen() {
    let _home = crate::config::paths::test_home_env_lock();
    let (_instance, store, mut source) =
        fixture_with_agents(&[(LOCAL, "worker"), (OTHER, "another")]);
    source.policy.inbound.exports.push(policy::Export::Agent { agent: OTHER.into() });
    source.policy.inbound.asks_per_hour = 3000;
    let original = [
        wake_request(&tell_id(1), LOCAL, "wake once"),
        request(&tell_id(2), LOCAL, "passive"),
        wake_request(&tell_id(3), LOCAL, "downgraded"),
    ];
    let queued = RefCell::new(Vec::new());
    let send = |d: &tells::Delivery<'_>| {
        let mut calls = queued.borrow_mut();
        let id = format!("bus-eviction-{}", calls.len());
        enqueue(d, &id);
        calls.push(d.wake);
        Ok(id)
    };
    // The remote caller lost these responses. Keep copies only for comparison.
    let replies = original.each_ref().map(|wire| {
        tells::receive(&store, &source, wire.clone(), &send).unwrap()
    });
    assert_eq!(queued.borrow().as_slice(), &[true, false, false]);
    assert_eq!(replies[2]["wakeRateLimit"]["count"], 1);

    // Fill to the existing limit without 1997 syncs. The next three normal
    // commits must perform the evictions, including the downgraded wake.
    let path = store.dir.join("tell-receipts.json");
    let read = || serde_json::from_slice::<Value>(&std::fs::read(&path).unwrap()).unwrap();
    let mut data = read();
    let rows = data["peers"][&source.peer_id].as_object_mut().unwrap();
    let now = chrono::Utc::now();
    for receipt in rows.values_mut() {
        receipt["at"] = json!((now - chrono::Duration::minutes(5)).to_rfc3339());
    }
    for i in 100..2097 {
        rows.insert(format!("ptl-{i:032x}"), json!({
            "at": (now - chrono::Duration::minutes(1)).to_rfc3339(),
            "digest": "fixture", "response": {"deliveryKind":"note"}
        }));
    }
    std::fs::write(&path, data.to_string()).unwrap();
    for i in 4..=6 {
        tells::receive(&store, &source, request(&tell_id(i), LOCAL, "newer"), &|_| {
            Ok(format!("newer-{i}"))
        }).unwrap();
    }
    drop(store);
    let store = Store::open().unwrap();
    let data = read();
    let rows = data["peers"][&source.peer_id].as_object().unwrap();
    assert_eq!(rows.len(), 2000);
    // One more wake is allowed now. Replaying a committed wake must not
    // start another turn or promote a previously downgraded note.
    source.policy.inbound.tell_wakes_per_hour = 2;
    let before = usage(&store, &source);
    for (wire, first) in original.iter().zip(&replies) {
        assert!(!rows.contains_key(wire["tellId"].as_str().unwrap()));
        let replay = tells::receive(&store, &source, wire.clone(), &send).unwrap();
        assert_eq!(queued.borrow().as_slice(), &[true, false, false], "unexpected enqueue on replay");
        assert_eq!(replay["deduplicated"], true);
        assert_eq!(replay["target"], first["target"]);
        assert_eq!(replay["tellId"], first["tellId"]);
        for field in ["messageId", "deliveryKind", "wakeRateLimit", "wakeDowngradedReason", "reason"] {
            assert_eq!(replay[field], first[field], "{field}");
        }
    }
    assert_eq!(usage(&store, &source), before);
    assert_eq!(queued.borrow().as_slice(), &[true, false, false]);
    let mut sender = original[0].clone();
    sender["requester"]["cutexSessionId"] = json!(OTHER);
    for conflict in [
        sender,
        wake_request(&tell_id(1), OTHER, "wake once"),
        wake_request(&tell_id(1), LOCAL, "changed"),
        request(&tell_id(1), LOCAL, "wake once"),
    ] {
        let error = tells::receive(&store, &source, conflict, &|_| panic!("collision")).unwrap_err();
        assert_eq!((error.code.as_str(), error.status), ("idempotency_conflict", 409));
    }
    let mut independent = peer();
    independent.policy = source.policy.clone();
    let other = tells::receive(&store, &independent, original[0].clone(), &send).unwrap();
    assert_ne!(other["messageId"], replies[0]["messageId"]);
    assert_eq!(queued.borrow().as_slice(), &[true, false, false, true]);

    // Eviction doesn't extend retention. Expire only the original note.
    let mut data = read();
    let expiry = &mut data["ordinaryCommits"][&source.peer_id][tell_id(2)]["at"];
    assert!(expiry.is_i64());
    *expiry = json!((now - chrono::Duration::days(8)).timestamp_millis());
    std::fs::write(&path, data.to_string()).unwrap();
    let fresh = tells::receive(&store, &source, original[1].clone(), &send).unwrap();
    assert_ne!(fresh["messageId"], replies[1]["messageId"]);
    assert!(read()["ordinaryCommits"][&source.peer_id][tell_id(2)].is_null());
}

#[test]
fn ambiguous_bus_evidence_preserves_both_slots_and_blocks_resend() {
    let _home = crate::config::paths::test_home_env_lock();
    let (_instance, store, source) = fixture();
    let wake = wake_request(&tell_id(1), LOCAL, "wake");
    let first = tells::receive(&store, &source, wake.clone(), &|delivery| {
        enqueue(delivery, "bus-a");
        enqueue(delivery, "bus-b");
        Err(Error::new("bus_unavailable", 503))
    });
    assert_eq!(first.unwrap_err().code, "persistence_unavailable");
    let retry = tells::receive(&store, &source, wake, &|_| panic!("ambiguous evidence"));
    assert_eq!(retry.unwrap_err().code, "persistence_unavailable");
    assert_eq!(usage(&store, &source), (1, 1));
}

#[test]
fn competing_atomic_publications_recompute_both_edits_without_resending() {
    use crate::config::atomic::test_hook::{observe, Stage};
    use std::cell::Cell;
    use std::rc::Rc;

    let _home = crate::config::paths::test_home_env_lock();
    let (_instance, store, source) = fixture();
    let path = store.dir.join("tell-receipts.json");
    let dir = store.dir.clone();
    let writes = Rc::new(Cell::new(0));
    let count = writes.clone();
    let _observe = observe(move |stage, temp| {
        if stage != Stage::Written
            || temp.parent() != Some(dir.as_path())
            || !temp
                .file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with(".tell-receipts.json.tmp-")
        {
            return;
        }
        let lock = std::fs::OpenOptions::new()
            .write(true)
            .open(dir.join("tell-receipts.lock"))
            .unwrap();
        fs2::FileExt::try_lock_exclusive(&lock)
            .expect("temp write and sync run outside receipt lock");
        let n = count.get() + 1;
        count.set(n);
        if n != 1 && n != 3 {
            return;
        }
        // A second writer wins the first publication at admission (absent
        // file) and settlement (same-size replacement). It must survive both.
        let dest = dir.join("tell-receipts.json");
        let mut db = if n == 1 {
            json!({"peers":{}})
        } else {
            serde_json::from_slice(&std::fs::read(&dest).unwrap()).unwrap()
        };
        db["peers"]["other"]["id"] = json!({
            "digest":"other", "at":"2026-12-27T10:00:00Z", "response":{"sequence":n}
        });
        let candidate = dir.join("competing-write");
        std::fs::write(&candidate, serde_json::to_vec(&db).unwrap()).unwrap();
        std::fs::rename(&candidate, &dest).unwrap();
    });
    let calls = Cell::new(0);
    let wake = wake_request(&tell_id(1), LOCAL, "once");
    let first = tells::receive(&store, &source, wake.clone(), &|_| {
        calls.set(calls.get() + 1);
        Ok("bus-once".into())
    })
    .unwrap();
    assert_eq!(first["messageId"], "bus-once");
    let replay = tells::receive(&store, &source, wake, &|_| panic!("duplicate")).unwrap();
    assert_eq!(replay["deduplicated"], true);
    assert_eq!(calls.get(), 1);
    assert_eq!(writes.get(), 4, "replay must not republish");
    let db: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(db["peers"]["other"]["id"]["response"]["sequence"], 3);
    assert!(db.get("ordinaryHolds").is_none());
    assert_eq!(usage(&store, &source), (1, 1));
    assert!(!std::fs::read_dir(&store.dir).unwrap().any(|item| item
        .unwrap()
        .file_name()
        .to_string_lossy()
        .starts_with(".tell-receipts.json.tmp-")));
}

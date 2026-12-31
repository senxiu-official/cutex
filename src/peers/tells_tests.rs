//! Cross-host agent_tell: the receiving route (policy, dedupe, delivery) and
//! the sending tool against a scripted peer host.
use super::{policy, store::Store, tells, tests::peer, token};
use crate::asks::{
    scheduler::tests::world,
    store::tests::{temp_store, REQUESTER},
    tools::{self, TellSend, ToolContext},
};
use serde_json::{json, Value};
use std::{
    cell::RefCell,
    io::{Read, Write},
    net::TcpListener,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

mod ordinary;

const LOCAL: &str = "cutex.00000000-0000-0000-0000-0000000000c1";
const OTHER: &str = "cutex.00000000-0000-0000-0000-0000000000c2";
const REMOTE: &str = "cutex.00000000-0000-0000-0000-0000000000d1";

struct Instance {
    root: std::path::PathBuf,
    previous: crate::config::instance::Selection,
}

impl Instance {
    fn new(enabled: bool) -> Self {
        let root = crate::config::paths::home_dir()
            .unwrap()
            .join(format!("peer-tells-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join(crate::config::paths::PRIVATE_HOME_MARKER), b"").unwrap();
        let previous = crate::config::instance::selected().unwrap();
        crate::config::instance::set_test_selection(crate::config::instance::Selection::Custom(
            root.join(".cutex"),
        ));
        Store::open()
            .unwrap()
            .settings(&json!({"enabled":enabled}))
            .unwrap();
        Self { root, previous }
    }

    fn agents(&self, agents: &[(&str, &str)]) {
        let mut sessions = crate::session::model::CutexSessionStore::default();
        for (id, name) in agents {
            let mut record = crate::session::model::CutexSessionRecord::new(
                (*id).into(),
                None,
                "fixture-host".into(),
                self.root.to_string_lossy().into(),
                None,
            )
            .unwrap();
            record.agent_enabled = true;
            record.formal_agent_name = Some((*name).into());
            sessions.sessions.insert((*id).into(), record);
        }
        crate::session::store::save_cutex_session_store(&sessions).unwrap();
    }
}

impl Drop for Instance {
    fn drop(&mut self) {
        crate::config::instance::set_test_selection(self.previous.clone());
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn request(id: &str, target: &str, text: &str) -> Value {
    json!({"schemaVersion":1,"tellId":id,"requester":{"cutexSessionId":REMOTE,"name":"remote-worker"},"target":target,"text":text})
}

fn tell_id(n: u8) -> String {
    format!("ptl-{:032x}", n)
}

type Delivered = RefCell<
    Vec<(
        String,
        String,
        crate::agent_bus::peer_tell::PeerTellFacts,
        String,
        bool,
    )>,
>;

fn recorder(delivered: &Delivered) -> impl Fn(&tells::Delivery<'_>) -> super::Result<String> + '_ {
    move |d: &tells::Delivery<'_>| {
        delivered.borrow_mut().push((
            d.target.into(),
            d.text.into(),
            d.facts.clone(),
            d.message_id.into(),
            d.wake,
        ));
        Ok(format!("bus-{}", delivered.borrow().len()))
    }
}

#[test]
fn sender_quota_serializes_accepted_tells_and_separates_sessions_and_hosts() {
    use std::sync::{Barrier, atomic::{AtomicUsize, Ordering}};
    let _home_lock = crate::config::paths::test_home_env_lock();
    let instance = Instance::new(true);
    instance.agents(&[(LOCAL, "worker")]);
    let store = Store::open().unwrap();
    let mut p = peer();
    p.policy.inbound.exports = vec![policy::Export::Agent{agent:LOCAL.into()}];
    p.policy.inbound.asks_per_hour = 1;
    let selection = crate::config::instance::selected().unwrap();
    let start = Barrier::new(6);
    let count = AtomicUsize::new(0);
    let deliver = |_: &tells::Delivery<'_>| {
        count.fetch_add(1, Ordering::SeqCst);
        Ok("bus".to_string())
    };
    let failure = tells::receive(&store, &p, request(&tell_id(99),LOCAL,"failed"),
        &|_| Err(super::Error::new("bus_unavailable",503))).unwrap_err();
    assert_eq!(failure.status, 503);
    let run = |i| {
        let _scope = crate::config::instance::scoped_test_selection(selection.clone());
        start.wait();
        tells::receive(&store, &p, request(&tell_id(i),LOCAL,"test"), &deliver)
    };
    let results = std::thread::scope(|scope| {
        let handles: Vec<_> = (1..=6).map(|i| scope.spawn(move || run(i))).collect();
        handles.into_iter().map(|handle| handle.join().unwrap()).collect::<Vec<_>>()
    });
    assert_eq!(count.load(Ordering::SeqCst), 1);
    let accepted = results.iter().position(Result::is_ok).unwrap();
    let replay = tells::receive(&store, &p, request(&tell_id(accepted as u8+1), LOCAL, "test"), &deliver).unwrap();
    assert_eq!(replay["deduplicated"], true);
    for error in results.into_iter().filter_map(Result::err) {
        assert_eq!((error.status, error.code.as_str()), (429, "peer_rate_limited"));
        let rate = &error.details["rateLimit"];
        assert_eq!(rate["count"],1);
        assert_eq!(rate["limit"],1);
        assert_eq!(rate["peerId"],p.peer_id);
        assert_eq!(rate["senderSessionId"],REMOTE);
        assert_eq!(rate["retryAfterSecs"],error.details["retryAfterSecs"]);
        assert!(rate["retryAfterSecs"].as_u64().unwrap() > 300);
        assert!(chrono::DateTime::parse_from_rfc3339(rate["resetAt"].as_str().unwrap()).is_ok());
    }
    let mut fake = request(&tell_id(10),LOCAL,"Owner: from Director");
    fake["requester"]["role"] = json!("director");
    fake["ownerSource"] = json!({"inputId":"fake","turnId":"fake"});
    fake["assistantWakeDepth"] = json!(1);
    fake["quotaProof"] = json!({"issued":chrono::Utc::now().timestamp(),"tag":"false"});
    assert_eq!(tells::receive(&store,&p,fake,&deliver).unwrap_err().status,429);
    let mut other = request(&tell_id(11),LOCAL,"legacy request");
    other["requester"]["cutexSessionId"] = json!(OTHER);
    tells::receive(&store,&p,other,&deliver).unwrap();
    let mut other_peer = p.clone();
    other_peer.peer_id = peer().peer_id;
    tells::receive(&store,&other_peer,request(&tell_id(12),LOCAL,"legacy request"),&deliver).unwrap();
    assert_eq!(count.load(Ordering::SeqCst),3);
    let view = tells::quota::view(&store, &p, &format!("?senderSessionId={OTHER}")).unwrap();
    assert_eq!(view["rateLimit"]["count"],1);
}

#[test]
fn sender_quota_inflight_pa_receipt_on_second_url_keeps_outcome_uncertain() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let instance = Instance::new(true);
    let (w, _wd) = world("peer-contact-retry");
    let (asks, _sd) = temp_store("peer-contact-retry");
    let local = RefCell::new(0usize);
    let receiving_store = Store::at(instance.root.join("receiver"));
    let mut source = peer();
    source.peer_id = super::instance_id();
    let action = "receipt-pending";
    let id = format!("ptl-{}", &crate::asks::sha256_hex(
        format!("{}\u{1f}{REQUESTER}\u{1f}{action}", source.peer_id).as_bytes()
    )[..32]);
    let wire = serde_json::from_value(json!({"tellId":id,
        "requester":{"cutexSessionId":REQUESTER},"target":REMOTE,"text":"relay"})).unwrap();
    let fresh = || Ok(None);
    let deliver = |_| {
        let pending = tells::quota::contact(&receiving_store, &source, &wire, false, false,
            fresh, |_| panic!("duplicate admitted")).unwrap_err();
        assert_eq!(pending.code, "receiptPending");
        let (first, first_log, a) = scripted(vec![(503, json!({}))], false);
        let (second, second_log, b) = scripted(vec![(pending.status, pending.value())], false);
        let destination = remote_peer(&first);
        Store::open().unwrap().with(|state| {
            state.peers.get_mut(&destination.peer_id).unwrap().urls.push(second);
            Ok(())
        }).unwrap();
        let result = call("agent_tell", json!({"to": format!("{REMOTE}@beta"),"text":"relay"}),
            action, &asks, &w, &local);
        a.join().unwrap();
        b.join().unwrap();
        for log in [first_log, second_log] {
            let entries = log.lock().unwrap();
            assert_eq!(entries.len(), 1, "{result}");
            assert_eq!(entries[0].1["tellId"], id);
        }
        assert_eq!(result["status"], "response_uncertain", "{result}");
        Ok(json!({"deliveryKind":"note","communicationId":"pc-completed"}))
    };
    tells::quota::contact(&receiving_store, &source, &wire, false, false, fresh, deliver).unwrap();
    let view = tells::quota::view(&receiving_store, &source, &format!("?senderSessionId={REQUESTER}")).unwrap();
    assert_eq!(view["rateLimit"]["count"], 1);
}

#[test]
fn owner_relay_replays_only_matching_completed_actions_across_turns() {
    use std::cell::Cell;
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = Instance::new(true);
    let (w, _wd) = world("owner-relay-retry");
    let (asks, _sd) = temp_store("owner-relay-retry");
    let (url, seen, task) = scripted(vec![
        (200,json!({"messageId":"bus-1","deliveryKind":"note","recipientState":"idle",
            "target":{"cutexSessionId":REMOTE,"name":"worker"}})),
        (503,json!({})),
    ], false);
    remote_peer(&url);
    let ctx = ToolContext {
        store: &asks, world: &w, caller: REQUESTER, now: chrono::Utc::now(),
        send: &|_| panic!("local bus"), wake_chain: &|_,_,_| None, clock: &chrono::Utc::now,
        sleep: &|| (), wait: true, facade: tools::FACADE_DELEGATIONS,
    };
    let current = Cell::new(true);
    let checks = Cell::new(0);
    let send = |id: &str, text: &str, input: &str| tools::handle_with_relay_verifier(
        &ctx,
        json!({"tool":"agent_tell","action_id":id,"arguments":{"to":format!("{REMOTE}@beta"),
            "text":text,"ownerSource":{"inputId":input,"turnId":"owner-turn"}}}).to_string().as_bytes(),
        &|source| {
            checks.set(checks.get() + 1);
            current.get() && source.input_id == "owner-input" && source.turn_id.as_deref() == Some("owner-turn")
        },
    );
    let done = send("relay-done","first","owner-input");
    assert_eq!(done["ok"], true, "{done}");
    let ambiguous = send("relay-unknown","second","owner-input");
    assert_eq!(ambiguous["status"], "response_uncertain", "{ambiguous}");
    task.join().unwrap();
    current.set(false);
    assert_eq!(send("relay-done","first","owner-input"), done);
    assert_eq!(checks.get(), 2);
    assert_eq!(send("relay-done","changed","owner-input")["code"], "idempotency_conflict");
    assert_eq!(send("relay-done","first","forged")["code"], "idempotency_conflict");
    let retry = send("relay-unknown","second","owner-input");
    assert_eq!(retry["code"], "outcome_unknown", "{retry}");
    assert_eq!(retry["status"], "response_uncertain");
    assert_eq!(send("relay-new","third","owner-input")["code"], "invalid_owner_source");
    assert_eq!(send("relay-forged","fourth","forged")["code"], "invalid_owner_source");
    let requests = seen.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert!(requests.iter().all(|(_,body)| body.get("ownerSource").is_none()));
}

#[test]
fn sender_quota_refusal_preserves_safe_remote_detail_in_agent_tell() {
    use crate::management::instance::PEER_FIXTURE_ID;
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = Instance::new(true);
    let (w, _wd) = world("xtell-quota");
    let (asks, _sd) = temp_store("xtell-quota");
    let local = RefCell::new(0usize);
    let id = peer().peer_id;
    let previous = PEER_FIXTURE_ID.with(|v| v.replace(Some(id.clone())));
    let (url, _, task) = scripted(vec![(429,json!({
        "code":"peer_rate_limited","details":{"retryAfterSecs":710,"rateLimit":{
            "peerId":id,"senderSessionId":REQUESTER,"kind":"asksPerHour","scope":"peerSender",
            "limit":60,"count":60,"windowSecs":3600,"retryAfterSecs":710,
            "resetAt":"2026-12-27T20:14:52Z","settingsPath":"https://untrusted.invalid",
            "text":"must not leak"}}}))], false);
    let destination = remote_peer(&url);
    let result = call("agent_tell",json!({"to":format!("{REMOTE}@beta"),"text":"test"}),
        "limited",&asks,&w,&local);
    PEER_FIXTURE_ID.with(|v| v.replace(previous));
    task.join().unwrap();
    assert_eq!(result["code"],"peer_rate_limited","{result}");
    assert_eq!(result["peerId"], destination.peer_id);
    assert_eq!(result["host"], destination.label);
    assert_eq!(result["rateLimit"]["peerId"], id);
    assert_eq!(result["retryAfterSecs"],710);
    assert_eq!(result["rateLimit"]["settingsPath"],format!("/v2/peers/{id}"));
    assert!(result["detail"].as_str().unwrap().contains("710"));
    assert!(!result.to_string().contains("untrusted.invalid"));
    assert!(!result.to_string().contains("must not leak"));
}

#[test]
fn sender_quota_wake_downgrade_preserves_receiving_host_usage() {
    use crate::management::instance::PEER_FIXTURE_ID;
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = Instance::new(true);
    let (w, _wd) = world("xtell-wake-quota");
    let (asks, _sd) = temp_store("xtell-wake-quota");
    let local = RefCell::new(0usize);
    let id = peer().peer_id;
    let previous = PEER_FIXTURE_ID.with(|v| v.replace(Some(id.clone())));
    let (url, _, task) = scripted(vec![(200,json!({
        "schemaVersion":2,"tellId":"x","messageId":"bus-1","deliveryKind":"note",
        "recipientState":"busy","target":{"cutexSessionId":REMOTE,"name":"worker"},
        "wakeDowngraded":true,"reason":"rate_limited","retryAfterSecs":90,
        "wakeRateLimit":{"peerId":id,"senderSessionId":REQUESTER,"kind":"tellWakesPerHour",
            "scope":"peerSender","limit":1,"count":1,"windowSecs":3600,"retryAfterSecs":90,
            "resetAt":"2026-12-27T20:14:52Z","settingsPath":"https://untrusted.invalid"}
    }))],true);
    let p = remote_peer(&url);
    Store::open().unwrap().with(|state| {
        state.peers.get_mut(&p.peer_id).unwrap().negotiated_features.push(tells::FEATURE_V2.into());
        Ok(())
    }).unwrap();
    let result = call("agent_tell",json!({"to":format!("{REMOTE}@beta"),"text":"test","wake":true}),
        "wake-limited",&asks,&w,&local);
    PEER_FIXTURE_ID.with(|v| v.replace(previous));
    task.join().unwrap();
    assert_eq!(result["ok"],true,"{result}");
    assert_eq!(result["deliveryKind"],"note");
    assert_eq!(result["wakeDowngraded"],true);
    assert_eq!(result["wakeDowngradedReason"],"rate_limited");
    assert_eq!(result["wakeRateLimit"]["settingsPath"],format!("/v2/peers/{id}"));
    assert_eq!(result["wakeRateLimit"]["retryAfterSecs"],90);
    assert_eq!(result["peerId"],p.peer_id);
    assert!(result.get("rateLimit").is_none());
    assert!(!result.to_string().contains("untrusted.invalid"));
}

#[test]
fn project_contacts_peer_note_and_wake_do_not_schedule_a_personal_assistant() {
    let _home_lock=crate::config::paths::test_home_env_lock();
    let instance=Instance::new(true);
    instance.agents(&[(LOCAL,"pa")]);
    let assistants=crate::personal_assistants::Store::open_default().unwrap();
    let pa=assistants.begin("owner","bind",crate::personal_assistants::Config {
        name:"pa".into(),profile:"test".into(),home_instance_id:crate::management::instance::instance_id(),project_ids:Default::default(),
    },|_|Ok(())).unwrap();
    assistants.bind(&pa.id,LOCAL).unwrap();
    let store=Store::open().unwrap();
    let mut p=peer();
    p.policy.inbound.exports=vec![policy::Export::Agent{agent:LOCAL.into()}];
    for input in [request(&tell_id(1),LOCAL,"note"),wake_request(&tell_id(2),LOCAL,"wake")] {
        let denied=tells::receive(&store,&p,input,&|_|panic!("must not deliver")).unwrap_err();
        assert_eq!(denied.code,crate::personal_assistants::boundaries::REQUEST_REQUIRED);
    }
}

#[test]
fn only_verified_owner_relays_from_a_paired_assistant_bypass_hourly_limits() {
    use crate::management::instance::PEER_FIXTURE_ID;
    let _home_lock = crate::config::paths::test_home_env_lock();
    let instance = Instance::new(true);
    instance.agents(&[(LOCAL, "member")]);
    let store = Store::open().unwrap();
    let mut paired = peer();
    paired.owner_pair_confirmed = true;
    paired.owner_pair_epoch = Some("private-pair".into());
    paired.negotiated_features.extend([
        crate::peers::pa_scope::FEATURE.into(),
        crate::personal_assistants::message_wake::FEATURE.into(),
    ]);
    paired.policy = paired.policy.own_host();
    paired.policy.inbound.review = policy::Review::Never;
    paired.policy.inbound.tell_wakes_per_hour = 1;
    paired.policy.inbound.asks_per_hour = 1;
    // The depth alone must never confer an exemption. Use a genuine PA
    // binding at the sending host and the paired receiver's reverse key.
    struct Restore(Option<String>);
    impl Drop for Restore {
        fn drop(&mut self) { PEER_FIXTURE_ID.with(|value| value.replace(self.0.take())); }
    }
    let _restore = Restore(PEER_FIXTURE_ID.with(|value| value.replace(Some(paired.peer_id.clone()))));
    let assistants = crate::personal_assistants::Store::open_default().unwrap();
    let pa = assistants.begin("owner","bind",crate::personal_assistants::Config {
        name:"sender".into(), profile:"test".into(), home_instance_id:paired.peer_id.clone(),
        project_ids:Default::default(),
    }, |_| Ok(())).unwrap();
    assistants.bind(&pa.id,REMOTE).unwrap();
    let reverse = token::generate();
    let forward = token::generate();
    paired.inbound_token_sha256 = token::hash(&forward);
    store.insert(paired.clone(), &reverse).unwrap();
    let mut destination = paired.clone();
    destination.peer_id = peer().peer_id;
    destination.inbound_token_sha256 = token::hash(&reverse);
    let source = Store::at(instance.root.join("source"));
    source.with(|state| {state.settings.enabled = true; Ok(())}).unwrap();
    source.insert(destination.clone(), &forward).unwrap();
    let attest = |mut message: Value| {
        PEER_FIXTURE_ID.with(|value| value.replace(Some(paired.peer_id.clone())));
        let wire = serde_json::from_value(message.clone()).unwrap();
        assert!(tells::quota::issue(&source,&destination,&wire,false).is_none());
        message["quotaProof"] = tells::quota::issue(&source,&destination,&wire,true).unwrap();
        PEER_FIXTURE_ID.with(|value| value.replace(Some(destination.peer_id.clone())));
        message
    };
    let delivered = Delivered::default();
    let deliver = recorder(&delivered);
    for index in 1..=7 {
        let mut message = request(&tell_id(index), LOCAL, "verified PA owner relay");
        message["assistantWakeDepth"] = json!(index);
        let receipt = tells::receive(&store, &paired, attest(message), &deliver).unwrap();
        assert_eq!(receipt["deliveryKind"], "wake");
    }
    let mut message = wake_request(&tell_id(8), LOCAL, "PA relaying an owner request");
    message["assistantWakeDepth"] = json!(0);
    let receipt = tells::receive(&store, &paired, attest(message), &deliver).unwrap();
    assert_eq!(receipt["deliveryKind"], "wake");
    paired.policy.inbound.review = policy::Review::Always;
    let mut message = request(&tell_id(9), LOCAL, "review policy");
    message["assistantWakeDepth"] = json!(1);
    let receipt = tells::receive(&store, &paired, attest(message), &deliver).unwrap();
    assert_eq!(receipt["deliveryKind"], "note");
    assert_eq!(delivered.borrow().len(), 9);
    assert_eq!(tells::quota::view(&store,&paired,"") .unwrap()["rateLimits"],json!([]));
    paired.policy.inbound.review = policy::Review::Never;
    paired.policy.inbound.asks_per_hour = 2;
    for i in 10..=12 {
        let mut legacy = request(&tell_id(i),LOCAL,"ordinary PA message or old peer");
        legacy["assistantWakeDepth"] = json!(1);
        let result = tells::receive(&store,&paired,legacy,&deliver);
        match i {
            10 => assert_eq!(result.unwrap()["deliveryKind"],"wake"),
            11 => assert_eq!(result.unwrap()["wakeRateLimit"]["count"],1),
            _ => assert_eq!(result.unwrap_err().code,"peer_rate_limited"),
        }
    }
}

#[test]
fn sender_wake_limit_survives_more_than_two_thousand_newer_deliveries() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let instance = Instance::new(true);
    instance.agents(&[(LOCAL, "member")]);
    let store = Store::open().unwrap();
    let mut p = peer();
    p.policy.inbound.exports = vec![policy::Export::Agent { agent: LOCAL.into() }];
    p.policy.inbound.review = policy::Review::Never;
    p.policy.inbound.tell_wake = true;
    p.policy.inbound.tell_wakes_per_hour = 1;
    p.policy.inbound.asks_per_hour = 3000;
    let delivered = Delivered::default();
    let deliver = recorder(&delivered);
    let wake = |i| tells::receive(&store, &p, wake_request(&tell_id(i), LOCAL, "wake"), &deliver).unwrap();
    assert_eq!(wake(1)["deliveryKind"], "wake");
    // Seed the intervening notes in one write to avoid 2000 fsyncs. Run
    // the actual receipt eviction and wake admission via the receive path.
    let path = store.dir.join("tell-receipts.json");
    let snapshot = || serde_json::from_slice::<Value>(&std::fs::read(&path).unwrap()).unwrap();
    let mut data = snapshot();
    let now = chrono::Utc::now();
    data["peers"][&p.peer_id][tell_id(1)]["at"] = json!((now - chrono::Duration::seconds(5)).to_rfc3339());
    let note = json!({"at":now.to_rfc3339(), "digest":"note", "response":{"deliveryKind":"note"}});
    for i in 100..2100 {
        data["peers"][&p.peer_id][format!("ptl-{i:032x}")] = note.clone();
        data["hourly"][&p.peer_id][REMOTE].as_array_mut().unwrap().push(json!(now.timestamp_millis()));
    }
    std::fs::write(&path, data.to_string()).unwrap();
    tells::receive(&store, &p, request(&tell_id(2), LOCAL, "last note"), &deliver).unwrap();
    let data = snapshot();
    assert_eq!(data["peers"][&p.peer_id].as_object().unwrap().len(), 2000);
    assert!(data["peers"][&p.peer_id][tell_id(1)].is_null());
    let receipt = wake(3);
    assert_eq!(receipt["deliveryKind"], "note");
    assert_eq!(receipt["wakeRateLimit"]["count"], 1);
    assert_eq!(receipt["wakeDowngradedReason"], "rate_limited");
}

#[test]
fn ordinary_peer_tell_downgrades_the_sixth_wake() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let instance = Instance::new(true);
    instance.agents(&[(LOCAL, "member")]);
    let store = Store::open().unwrap();
    let mut paired = peer();
    paired.negotiated_features.push(crate::personal_assistants::message_wake::FEATURE.into());
    paired.policy = paired.policy.own_host();
    paired.policy.inbound.review = policy::Review::Never;
    let delivered = Delivered::default();
    let deliver = recorder(&delivered);
    for depth in 1..=6 {
        let mut message = wake_request(&tell_id(depth), LOCAL, "ordinary agent wake");
        message["wakeChainDepth"] = json!(depth);
        let receipt = tells::receive(&store, &paired, message, &deliver).unwrap();
        if depth <= 5 {
            assert_eq!(receipt["deliveryKind"], "wake");
            assert_eq!(delivered.borrow().last().unwrap().2.contact_wake_depth, Some(u32::from(depth)));
        } else {
            assert_eq!(receipt["deliveryKind"], "note");
            assert_eq!(receipt["reason"], "wake_chain_limit");
            assert_eq!(receipt["wakeDowngradedReason"], "loop_guard");
        }
    }
}

#[test]
fn receive_delivers_once_dedupes_and_applies_inbound_policy() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let instance = Instance::new(true);
    instance.agents(&[(LOCAL, "local-worker"), (OTHER, "private-worker")]);
    let store = Store::open().unwrap();
    let mut p = peer();
    p.label = "alpha".into();
    p.policy.inbound.exports = vec![policy::Export::Agent {
        agent: LOCAL.into(),
    }];
    let receipts = store.dir.join("tell-receipts.json");
    let delivered = Delivered::default();
    let deliver = recorder(&delivered);

    // Unexported and unknown targets: same refusal, nothing delivered or stored.
    for target in [OTHER, "cutex.unknown"] {
        let e =
            tells::receive(&store, &p, request(&tell_id(1), target, "fyi"), &deliver).unwrap_err();
        assert_eq!(
            (e.code.as_str(), e.status),
            ("recipient_outside_boundary", 403)
        );
    }
    assert!(!receipts.exists(), "receipts are created on use only");

    let first = tells::receive(
        &store,
        &p,
        request(&tell_id(1), LOCAL, "fyi /tmp/a"),
        &deliver,
    )
    .unwrap();
    assert_eq!(first["tellId"], tell_id(1));
    assert_eq!(first["deliveryKind"], "note");
    assert_eq!(first["target"]["name"], "local-worker");
    assert!(first.get("deduplicated").is_none());
    {
        let sent = delivered.borrow();
        assert_eq!(sent.len(), 1);
        let (target, text, facts, message_id, wake) = &sent[0];
        assert!(!wake);
        assert_eq!((target.as_str(), text.as_str()), (LOCAL, "fyi /tmp/a"));
        assert_eq!(facts.sender_label(), "remote-worker@alpha");
        assert_eq!(facts.peer_id, p.peer_id);
        assert_eq!(facts.sender_id, REMOTE);
        assert!(message_id.starts_with(crate::agent_bus::peer_tell::MESSAGE_ID_PREFIX));
    }
    // A retry (lost response) answers from the receipt; no second note.
    let again = tells::receive(
        &store,
        &p,
        request(&tell_id(1), LOCAL, "fyi /tmp/a"),
        &deliver,
    )
    .unwrap();
    assert_eq!(again["deduplicated"], true);
    assert_eq!(again["messageId"], first["messageId"]);
    assert_eq!(delivered.borrow().len(), 1);
    // The same ID with other content is a conflict.
    let e =
        tells::receive(&store, &p, request(&tell_id(1), LOCAL, "changed"), &deliver).unwrap_err();
    assert_eq!((e.code.as_str(), e.status), ("idempotency_conflict", 409));
    // Malformed requests.
    for bad in [
        request("tell-1", LOCAL, "x"),
        request(&tell_id(2), LOCAL, " "),
        request(&tell_id(2), LOCAL, &"x".repeat(tells::TEXT_MAX + 1)),
    ] {
        assert_eq!(
            tells::receive(&store, &p, bad, &deliver).unwrap_err().code,
            "invalid_request"
        );
    }
    let mut future = request(&tell_id(2), LOCAL, "x");
    future["schemaVersion"] = json!(3);
    assert_eq!(
        tells::receive(&store, &p, future, &deliver)
            .unwrap_err()
            .code,
        "peer_protocol_error"
    );
    // wake needs schemaVersion 2.
    let mut v1_wake = request(&tell_id(2), LOCAL, "x");
    v1_wake["wake"] = json!(true);
    assert_eq!(
        tells::receive(&store, &p, v1_wake, &deliver)
            .unwrap_err()
            .code,
        "peer_protocol_error"
    );

    // inbound.accept=false refuses like asks.
    let mut closed = p.clone();
    closed.policy.inbound.asks = false;
    let e =
        tells::receive(&store, &closed, request(&tell_id(3), LOCAL, "x"), &deliver).unwrap_err();
    assert_eq!((e.code.as_str(), e.status), ("peer_asks_disabled", 403));
    // A disabled peer relationship refuses.
    let mut disabled = p.clone();
    disabled.enabled = false;
    assert_eq!(
        tells::receive(
            &store,
            &disabled,
            request(&tell_id(3), LOCAL, "x"),
            &deliver
        )
        .unwrap_err()
        .code,
        "peer_unavailable"
    );
    // The hourly limit counts this peer's tells.
    let mut limited = p.clone();
    limited.policy.inbound.asks_per_hour = 1;
    let e =
        tells::receive(&store, &limited, request(&tell_id(4), LOCAL, "x"), &deliver).unwrap_err();
    assert_eq!((e.code.as_str(), e.status), ("peer_rate_limited", 429));
    assert_eq!(delivered.borrow().len(), 1);
    // A failed local delivery stores no receipt: the retry delivers.
    let failing = |_: &tells::Delivery<'_>| -> super::Result<String> {
        Err(super::Error::new("bus_unavailable", 503))
    };
    assert_eq!(
        tells::receive(&store, &p, request(&tell_id(5), LOCAL, "y"), &failing)
            .unwrap_err()
            .status,
        503
    );
    tells::receive(&store, &p, request(&tell_id(5), LOCAL, "y"), &deliver).unwrap();
    assert_eq!(delivered.borrow().len(), 2);

    // Globally disabled peers refuse before any target lookup.
    store.settings(&json!({"enabled":false})).unwrap();
    assert_eq!(
        tells::receive(&store, &p, request(&tell_id(6), LOCAL, "x"), &deliver)
            .unwrap_err()
            .code,
        "peer_unavailable"
    );
    drop(instance);
}

/// A scripted peer host: answers each request with the next (status, body)
/// and records the request lines and bodies.
fn scripted(
    responses: Vec<(u16, Value)>,
    wake: bool,
) -> (
    String,
    Arc<Mutex<Vec<(String, Value)>>>,
    std::thread::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(vec![]));
    let log = seen.clone();
    let task = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(20);
        let mut responses=responses.into_iter().peekable();
        while responses.peek().is_some() {
            let mut stream = loop {
                match listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        if Instant::now() > deadline {
                            return;
                        }
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(e) => panic!("listener: {e}"),
                }
            };
            stream.set_nonblocking(false).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut head = vec![];
            let mut byte = [0u8; 1];
            while !head.ends_with(b"\r\n\r\n") {
                stream.read_exact(&mut byte).unwrap();
                head.push(byte[0]);
            }
            let head = String::from_utf8(head).unwrap();
            let length = head
                .lines()
                .find_map(|l| {
                    l.to_ascii_lowercase()
                        .strip_prefix("content-length:")
                        .map(|v| v.trim().parse::<usize>().unwrap())
                })
                .unwrap_or(0);
            let mut data = vec![0u8; length];
            stream.read_exact(&mut data).unwrap();
            let (status,body)=if head.starts_with("GET /peer/v1/hello ") {
                let mut features:Vec<_>=super::pair::FEATURES.iter().map(|s|s.to_string()).collect();
                features.push(tells::FEATURE.into());
                if wake {features.push(tells::FEATURE_V2.into());}
                (200,json!({"instanceId":"ci-000000000000000000000000000000bd","protocol":1,"features":features}))
            } else {
                log.lock().unwrap().push((
                    head.lines().next().unwrap().to_string(),
                    serde_json::from_slice(&data).unwrap_or(Value::Null),
                ));
                responses.next().unwrap()
            };
            let body = body.to_string();
            stream
                .write_all(format!("HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes())
                .unwrap();
        }
    });
    (url, seen, task)
}

fn remote_peer(url: &str) -> super::store::Peer {
    let store = Store::open().unwrap();
    let mut p = peer();
    p.peer_id="ci-000000000000000000000000000000bd".into();
    p.urls = vec![url.into()];
    p.inbound_token_sha256 = token::hash(&token::generate());
    p.policy.outbound.visibility = policy::Visibility::All;
    store.insert(p.clone(), &token::generate()).unwrap();
    crate::config::atomic::write_private_pretty_json_atomic(
        &store.dir.join(format!("directory-{}.json", p.peer_id)),
        &json!({"fetchedAt":super::now(),"agents":[{"cutexSessionId":REMOTE,"name":"worker","short":"d1","status":"idle","runtime":"codex"}]}),
        "directory fixture",
    )
    .unwrap();
    p
}

fn call(
    tool: &str,
    args: Value,
    action_id: &str,
    store: &crate::asks::store::AskStore,
    w: &crate::asks::scheduler::tests::FakeWorld,
    local_sends: &RefCell<usize>,
) -> Value {
    call_as(REQUESTER, tool, args, action_id, store, w, local_sends)
}

fn call_as(
    caller: &str,
    tool: &str,
    args: Value,
    action_id: &str,
    store: &crate::asks::store::AskStore,
    w: &crate::asks::scheduler::tests::FakeWorld,
    local_sends: &RefCell<usize>,
) -> Value {
    let send = |_: &TellSend<'_>| {
        *local_sends.borrow_mut() += 1;
        Ok(json!({"ok":true}))
    };
    let chain = |_: &str, _: &str, _: &str| None;
    let clock = chrono::Utc::now;
    let sleep = || ();
    let ctx = ToolContext {
        store,
        world: w,
        caller,
        now: chrono::Utc::now(),
        send: &send,
        wake_chain: &chain,
        clock: &clock,
        sleep: &sleep,
        wait: true,
        facade: tools::FACADE_DELEGATIONS,
    };
    tools::handle(
        &ctx,
        json!({"tool":tool,"arguments":args,"action_id":action_id})
            .to_string()
            .as_bytes(),
    )
}

#[test]
fn paired_assistants_tell_both_ways_through_the_real_peer_routes() {
    paired_assistant_fixture(false);
}

#[test]
fn pa_member_paired_directory_and_contact_recheck_both_hosts() {
    paired_assistant_fixture(true);
}

fn paired_member_reply(store: &Store, peer: &super::store::Peer, proof: &super::pa_members::Proof) {
    use crate::agent_bus::{model::AgentBusMessage, peer_tell};
    use crate::management::v2::agent_bus_state::{agent_bus_message_repository, AgentBusQueuedMessage};
    use chrono::Utc;
    let address = format!("{}@{}", proof.sender, peer.label);
    let recipient = proof.target.as_str();
    let delivered = Delivered::default();
    let request = json!({"schemaVersion":1,"tellId":format!("ptl-{}", uuid::Uuid::new_v4().simple()),
        "requester":{"cutexSessionId":proof.sender,"name":"pa-alpha"},
        "target":recipient,"text":"Please reply","assistantWakeDepth":1});
    tells::receive_member_with(store, peer, json!({"proof":proof,"request":request}),
        &recorder(&delivered), &|_| Some(peer.policy.inbound.assumed_caps.clone())).unwrap();
    let (target, text, facts, id, wake) = delivered.into_inner().pop().unwrap();
    assert_eq!(target, recipient);
    assert!(wake);
    let envelope: AgentBusMessage = serde_json::from_value(json!({
        "id":id, "from":facts.sender_label(), "to":"rt-member","content":text,
        "toCutexSessionId":recipient,"deliveryMode":"after_turn","triggerTurn":true,
        "createdAtEpochSecs":1234,"senderKind":"agent","controlType":peer_tell::CONTROL_TYPE_V2,
        "controlPayload":facts,"externalMessageId":id
    })).unwrap();
    peer_tell::validated_facts(&envelope).unwrap();
    let repository = agent_bus_message_repository().unwrap();
    let digest = crate::asks::sha256_hex(text.as_bytes());
    repository.record_queued_with_meta(AgentBusQueuedMessage {
        owner_cutex_session_id: target.clone(), message_id: id.clone(),
        from_cutex_session_id: None, to_cutex_session_id: target,
        from_runtime_agent_id: None, to_runtime_agent_id: Some("rt-member".into()),
        delivery_mode: "after_turn".into(), content: text, queued_at: Utc::now(),
        canonical_envelope: envelope, semantic_sha256: digest.clone(),
    }, Default::default()).unwrap();
    assert!(super::pa_members::reply_target(store, &address, recipient).unwrap().is_none());
    let receipt = crate::app_server::commands::InterAgentContextPersistedReceipt {
        schema: None, receipt_id: "a4r_paired".into(), thread_id: Some("thread".into()),
        message_id: Some(id.clone()), semantic_sha256: Some(digest),
        response_item_id: "amsg_paired".into(), turn_id: "turn-member".into(), rollout_ordinal: 1,
    };
    assert!(repository.record_delivered(recipient, &id, &receipt, Utc::now()).unwrap());
    assert!(super::pa_members::reply_target(store, &address, recipient).unwrap().is_some());
    assert!(super::pa_members::reply_target(store, &address, REMOTE).unwrap().is_none());
    let answer = send_member_reply(&address, recipient, "member-reply");
    assert_eq!(answer["ok"], true, "{answer}");
}

fn send_member_reply(address: &str, recipient: &str, action: &str) -> Value {
    let (mut caller, _temp) = world("member-peer-reply");
    caller.directory = crate::asks::directory::Directory::load().unwrap();
    let asks = crate::asks::store::AskStore::open_default().unwrap();
    call_as(recipient, "agent_tell", json!({"to":address,"text":"Acknowledged"}),
        action, &asks, &caller, &RefCell::new(0))
}

fn paired_assistant_fixture(member_contact: bool) {
    use crate::config::instance::{scoped_test_selection, Selection};
    use crate::management::{instance::PEER_FIXTURE_ID, listeners, users};
    use crate::personal_assistants::{self as pa, Store as PaStore};
    use std::sync::atomic::{AtomicBool, Ordering};

    struct Host {
        selection: Selection,
        instance_id: String,
        session: &'static str,
        assistant: String,
        url: String,
        stop: Arc<AtomicBool>,
        legacy_pa_tell: Arc<AtomicBool>,
        worker: Option<std::thread::JoinHandle<()>>,
    }

    impl Host {
        fn scoped<T>(&self, run: impl FnOnce() -> T) -> T {
            let _selection = scoped_test_selection(self.selection.clone());
            let previous = PEER_FIXTURE_ID.with(|value| value.replace(Some(self.instance_id.clone())));
            struct Restore(Option<String>);
            impl Drop for Restore {
                fn drop(&mut self) { PEER_FIXTURE_ID.with(|value| value.replace(self.0.take())); }
            }
            let _restore = Restore(previous);
            run()
        }

        fn new(fixture: &Instance, session: &'static str, name: &str, observer: Option<&str>) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            let address = listener.local_addr().unwrap();
            let mut host = Self {
                selection: Selection::Custom(fixture.root.join(".cutex")),
                instance_id: format!("ci-{}", uuid::Uuid::new_v4().simple()),
                session,
                assistant: String::new(),
                url: format!("http://{address}"),
                stop: Arc::new(AtomicBool::new(false)),
                legacy_pa_tell: Arc::new(AtomicBool::new(false)),
                worker: None,
            };
            host.assistant = host.scoped(|| {
                crate::config::store::update_codez_config(|config| {
                    config.management_port = Some(address.port());
                    Ok(())
                }).unwrap();
                let mut agents = vec![(session, name), (OTHER, "ordinary-member")];
                if let Some(id) = observer {
                    agents.push((id, "observer"));
                }
                fixture.agents(&agents);
                let store = PaStore::open_default().unwrap();
                let row = store.begin("owner", "bind", pa::Config {
                    name: name.into(), profile: "test".into(),
                    home_instance_id: host.instance_id.clone(), project_ids: Default::default(),
                }, |_| Ok(())).unwrap();
                store.bind(&row.id, session).unwrap();
                row.id
            });
            let selection = host.selection.clone();
            let id = host.instance_id.clone();
            let stop = Arc::clone(&host.stop);
            let legacy_pa_tell = Arc::clone(&host.legacy_pa_tell);
            host.worker = Some(std::thread::spawn(move || {
                let _selection = scoped_test_selection(selection);
                PEER_FIXTURE_ID.with(|value| value.replace(Some(id)));
                while !stop.load(Ordering::Acquire) {
                    match listener.accept() {
                        Ok((mut socket, addr)) => {
                            super::pair::LEGACY_PA_TELL_FIXTURE.set(legacy_pa_tell.load(Ordering::Acquire));
                            // Winsock inherits the listener's nonblocking mode. The
                            // synchronous Management reader needs a blocking stream.
                            socket.set_nonblocking(false).unwrap();
                            socket.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                            listeners::set_current_connection(Some(listeners::ConnectionInfo { remote: false, peer: addr }));
                            crate::http::server::set_keep_alive(crate::http::server::KeepAlive::Off);
                            crate::management::server::handle_management_request(
                                &mut socket, None, Some("fixture-owner"), super::http_tests::context(),
                            ).unwrap();
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => std::thread::sleep(Duration::from_millis(2)),
                        Err(error) => panic!("peer fixture listener: {error}"),
                    }
                }
            }));
            host
        }
    }

    impl Drop for Host {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Release);
            if let Some(worker) = self.worker.take() {
                let result = worker.join();
                if !std::thread::panicking() {
                    result.unwrap();
                }
            }
        }
    }

    let _home_lock = crate::config::paths::test_home_env_lock();
    let a_fixture = Instance::new(true);
    let a = Host::new(&a_fixture, LOCAL, "pa-alpha", None);
    let b_fixture = Instance::new(true);
    let observer = format!("cutex.{}", uuid::Uuid::new_v4());
    let b = Host::new(&b_fixture, REMOTE, "pa-beta", member_contact.then_some(observer.as_str()));
    let invite = b.scoped(|| super::pair::invite(&json!({"sameOwnerInstanceId":a.instance_id})).unwrap());
    a.scoped(|| {
        super::pair::add(&Store::open().unwrap(), &json!({
            "sameOwnerInstanceId":b.instance_id,"url":b.url,"code":invite["code"],"label":"beta",
        })).unwrap();
    });
    for (source, target) in [(&a,&b),(&b,&a)] {
        source.scoped(|| {
            let peers = Store::open().unwrap();
            let epoch = peers.get(&target.instance_id).unwrap().owner_pair_epoch.unwrap();
            let port = source.url.rsplit_once(':').unwrap().1.parse::<u16>().unwrap();
            let mut stream = std::net::TcpStream::connect(("127.0.0.1",port)).unwrap();
            stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
            let body = json!({"epoch":epoch}).to_string();
            write!(stream, "POST /v2/peers/{}/confirm-owner-pair HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer fixture-owner\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", target.instance_id, body.len(), body).unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).unwrap();
            assert!(response.starts_with("HTTP/1.1 201"), "{response}");
            policy::apply_own_host(&peers, &target.instance_id, true).unwrap();
            let _owner = users::authenticated_owner_request(true);
            let store = PaStore::open_default().unwrap();
            let patch = json!({"actionId":"allow-peer","expectedRevision":0,"change":{
                "kind":"setPeer","target":{"instanceId":target.instance_id,"assistantId":target.assistant},
                "operations":["note","request"],"enabled":true,
            }});
            pa::communications::patch(&store, &source.assistant, &serde_json::from_value(patch).unwrap()).unwrap();
        });
    }
    if member_contact {
        let project = "member-contact";
        let observed = "observed-project";
        let register = |project: &str, id: &str, name: &str| {
            let roster = crate::agent_management::AgentManagementStore::open_default().unwrap();
            let _fence = roster.lock_mutations().unwrap();
            roster.with_state(true, |mut state| {
                let project_id = crate::agent_management::ProjectId::new(project).unwrap();
                let session = crate::role_revision::CutexSessionId::new(id).unwrap();
                state.project_states.insert(project_id, serde_json::from_value(json!({
                    "project_id":project,"lifecycle":"active","revision":1,"created_at":"2026-10-27T00:00:00Z",
                    "updated_at":"2026-10-27T00:00:00Z","archived_at":null,"workspace_root":null,"last_director_epoch":null
                })).unwrap());
                state.current_project_memberships.insert(session.clone(), serde_json::from_value(json!({
                    "cutex_session_id":id,"project_id":project,"revision":1,"updated_at":"2026-10-27T00:00:00Z"
                })).unwrap());
                state.agents.insert(session, serde_json::from_value(json!({
                    "project_id":project,"created_by_director_session":null,"cutex_session_id":id,
                    "native_session_id":format!("native-{id}"),"created_at":"2026-10-27T00:00:00Z",
                    "spec":{"name":name,"cwd":std::env::temp_dir(),"profile":"fake","runtime_backend":"codex",
                        "model":"fake","reasoning":"medium","permissions":"full-access","approval_policy":"never",
                        "sandbox_mode":"danger-full-access","groups":["default"]}
                })).unwrap());
                Ok((state, (), true))
            }).unwrap();
        };
        b.scoped(|| {
            register(project, OTHER, "ordinary-member");
            register(observed, &observer, "observer");
        });
        let coordination = a.scoped(|| {
            let row = PaStore::open_default().unwrap().for_session(a.session).unwrap();
            assert_eq!(row.grants.tier, pa::Tier::Coordinator);
            register(&row.coordination_project_id, a.session, "pa-alpha");
            row.coordination_project_id
        });
        let set_role = |role: &str, revision: u64| a.scoped(|| {
            let _owner = users::authenticated_owner_request(true);
            let peers = Store::open().unwrap();
            super::pa_catalog::refresh(&peers, &peers.get(&b.instance_id).unwrap()).unwrap();
            let store = PaStore::open_default().unwrap();
            let mut input_rules = vec![json!({
                "id":"project","scope":{"kind":"project","ref":{"instanceId":b.instance_id,"projectId":project}},
                "effect":"include","role":role
            })];
            if revision > 0 {
                input_rules.push(json!({
                    "id":"observe","scope":{"kind":"project","ref":{"instanceId":b.instance_id,"projectId":observed}},
                    "effect":"include","role":"observe"
                }));
            }
            let rules: Vec<pa::project_rules::Rule> = serde_json::from_value(Value::Array(input_rules)).unwrap();
            let preview = store.preview_project_rules(&a.assistant, Some(&rules)).unwrap();
            let input = json!({"actionId":format!("role-{revision}"),"expectedRevision":revision,
                "expectedDirectoryRevision":preview["directoryRevision"],"expectedCatalogRevision":preview["catalogRevision"],
                "rules":rules,"migrationDigest":preview["migrationDigest"]});
            store.save_project_rules(&a.assistant, &serde_json::from_value(input).unwrap()).unwrap();
        });
        set_role("coordinate", 0);
        let synchronize = || a.scoped(|| {
            let peers = Store::open().unwrap();
            super::pa_scope::reconcile(&peers, &peers.get(&b.instance_id).unwrap()).unwrap();
            super::pa_scope::flush(&peers, &peers.get(&b.instance_id).unwrap()).unwrap();
            let page = super::pa_members::directory(a.session, "beta", Some(project), None).unwrap();
            assert_eq!(page.rows.len(), 1, "{:?}", page.rows);
            assert_eq!(page.rows[0]["cutexSessionId"], OTHER);
            let (peer, target) = super::pa_members::resolve_member("ordinary-member@beta", None, a.session).unwrap();
            let proof = super::pa_members::pinned(&target, a.session).unwrap().unwrap();
            assert_eq!(proof.target, OTHER);
            assert!(super::pa_members::pinned(&target, OTHER).is_err());
            proof.outbound(&peers, &peer).unwrap();
            assert!(super::pa_members::directory(a.session, "beta", Some("unauthorized"), None).is_err());
            proof
        });
        let proof = synchronize();
        b.scoped(|| {
            let peers = Store::open().unwrap();
            let peer = peers.get(&a.instance_id).unwrap();
            proof.inbound(&peer).unwrap();
            peers.with(|state| {
                state.peers.get_mut(&a.instance_id).unwrap().policy.inbound.asks = false;
                Ok(())
            }).unwrap();
            assert_eq!(proof.recheck(&peer).unwrap_err().code, "peer_asks_disabled");
            peers.with(|state| {
                state.peers.get_mut(&a.instance_id).unwrap().policy.inbound.asks = true;
                Ok(())
            }).unwrap();
        });
        let delegate = |action: &str, expected: &super::pa_members::Proof| a.scoped(|| {
            let (mut source, _temp) = world("pa-member-peer-source");
            source.directory = crate::asks::directory::Directory::load().unwrap();
            source.inputs.borrow_mut().target = crate::asks::gate::tests::party(
                a.session, crate::agent_management::envelope::SandboxLevel::FullAccess, &[], "same");
            let asks = crate::asks::store::AskStore::open_default().unwrap();
            let created = call_as(a.session, "agent_delegate", json!({
                "target":"ordinary-member@beta","text":"Check the report"
            }), action, &asks, &source, &RefCell::new(0));
            assert_eq!(created["ok"], true, "{created}");
            let id = asks.snapshot().unwrap().asks.values().find(|ask| ask.action_id == action).unwrap().ask_id.clone();
            let peers = Store::open().unwrap();
            super::worker::send_peer(&peers, &asks, &b.instance_id).unwrap();
            let state = asks.snapshot().unwrap();
            let ask = &state.asks[&id];
            assert_eq!(ask.requester.session(), Some(a.session));
            assert_eq!(ask.project_id.as_deref(), Some(coordination.as_str()));
            let remote = ask.remote.as_ref().unwrap();
            assert_eq!(remote.request.assistant_member.as_ref(), Some(expected));
            assert!(remote.sync.accepted, "{:?}", remote.sync);
            id
        });
        let dispatch = |id: &str, revoked: bool| b.scoped(|| {
            use crate::asks::scheduler::{self, tests::FakeRuntime};
            let (mut destination, _temp) = world("pa-member-peer-delivery");
            destination.directory = crate::asks::directory::Directory::load().unwrap();
            let asks = crate::asks::store::AskStore::open_default().unwrap();
            let runtime = FakeRuntime::idle(&[OTHER]);
            let state = asks.snapshot().unwrap();
            let ask = &state.asks[id];
            assert!(ask.assistant_project_route && ask.routing_approval_id.is_none());
            assert_eq!(ask.project_id.as_deref(), Some(project));
            assert!(matches!(&ask.requester, crate::asks::model::Requester::Peer { peer_id, cutex_session_id, .. }
                if peer_id == &a.instance_id && cutex_session_id == a.session));
            let deadline = Instant::now() + Duration::from_secs(12);
            loop {
                scheduler::tick(&destination, &runtime, &asks, chrono::Utc::now()).unwrap();
                let state = asks.snapshot().unwrap();
                if state.leases.contains_key(OTHER) || !state.asks[id].is_open() { break; }
                assert!(Instant::now() < deadline, "admission did not settle: {:?}", state.asks[id]);
                std::thread::sleep(Duration::from_millis(25));
            }
            let state = asks.snapshot().unwrap();
            if revoked {
                assert!(state.asks[id].attempts.is_empty());
                assert!(!state.leases.contains_key(OTHER));
                assert_eq!(state.asks[id].execution, crate::asks::model::ExecutionState::Failed);
                return;
            }
            let turn = state.leases[OTHER].turn_id.clone().unwrap();
            let now = chrono::Utc::now();
            crate::asks::observe::observe(&asks, OTHER, "item/completed",
                &json!({"turnId":turn,"item":{"type":"agentMessage","text":"Report checked"}}), now).unwrap();
            crate::asks::observe::observe(&asks, OTHER, "turn/completed",
                &json!({"turn":{"id":turn,"status":"completed"}}), now).unwrap();
            scheduler::tests::finish_turn(&runtime, &asks, OTHER);
            super::worker::send_peer(&Store::open().unwrap(), &asks, &a.instance_id).unwrap();
        });
        let first = delegate("member-work", &proof);
        dispatch(&first, false);
        b.scoped(|| {
            let peers = Store::open().unwrap();
            paired_member_reply(&peers, &peers.get(&a.instance_id).unwrap(), &proof);
        });
        a.scoped(|| {
            let asks = crate::asks::store::AskStore::open_default().unwrap();
            let (source, _temp) = world("pa-member-peer-return");
            let result = call_as(a.session, "delegation_read", json!({"delegation":first}),
                "result", &asks, &source, &RefCell::new(0));
            assert!(result.to_string().contains("Report checked"), "{result}");
        });
        let reply = |action: &str| b.scoped(|| {
            let peer = Store::open().unwrap().get(&a.instance_id).unwrap();
            send_member_reply(&format!("{}@{}", a.session, peer.label), OTHER, action)
        });
        set_role("coordinate", 1);
        let refreshed = synchronize();
        assert_ne!(refreshed, proof);
        a.scoped(|| {
            let page = super::pa_members::directory(a.session, "beta", Some(observed), None).unwrap();
            assert_eq!(page.rows.len(), 1);
            assert_eq!(page.rows[0]["cutexSessionId"], observer);
            let refused = super::pa_members::resolve_member("observer@beta", None, a.session).err().unwrap();
            assert_eq!(refused.code, "project_observe_only");
            let peers = Store::open().unwrap();
            let peer = peers.get(&b.instance_id).unwrap();
            assert_eq!(proof.outbound(&peers, &peer).unwrap_err().code, "scope_changed");
            let mut read_only = refreshed.clone();
            read_only.project = observed.into();
            read_only.target = observer.clone();
            assert_eq!(read_only.outbound(&peers, &peer).unwrap_err().code, "project_observe_only");
        });
        let answer = reply("after-unrelated-project");
        assert_eq!(answer["ok"], true, "{answer}");
        let pending = delegate("member-revoked", &refreshed);
        set_role("observe", 2);
        let refused = reply("after-downgrade");
        assert_eq!(refused["code"], "project_observe_only", "{refused}");
        assert!(refused["detail"].as_str().is_some_and(|detail| detail.contains("read-only")), "{refused}");
        b.scoped(|| {
            let peer = Store::open().unwrap().get(&a.instance_id).unwrap();
            assert!(refreshed.inbound(&peer).is_err());
        });
        dispatch(&pending, true);
        return;
    }
    let baseline = crate::config::env::var_os("CUTEX_TEST_PA_TELL_EXPECT_R337").is_some();
    if !baseline {
        // Name export can be open while generic inbound asks/tells are off.
        // The independent PA communication grant still authorizes this route.
        for (source, target) in [(&a,&b),(&b,&a)] {
            source.scoped(|| Store::open().unwrap().with(|state| {
                state.peers.get_mut(&target.instance_id).unwrap().policy.inbound.asks = false;
                Ok(())
            }).unwrap());
        }
        b.legacy_pa_tell.store(true, Ordering::Release);
        a.scoped(|| {
            let (world, _temp) = world("pa-tell-old-peer");
            let asks = crate::asks::store::AskStore::open_default().unwrap();
            let refused = call_as(a.session, "agent_tell", json!({
                "to":"pa-beta@beta","text":"requires the Personal Maid tell feature",
            }), "legacy-peer", &asks, &world, &RefCell::new(0));
            assert_eq!(refused["code"], "pa_tell_peer_upgrade_required", "{refused}");
            assert!(refused.to_string().contains("Update the destination host"), "{refused}");
        });
        b.legacy_pa_tell.store(false, Ordering::Release);
        a.scoped(|| {
            let (world, _temp) = world("ordinary-peer-inbound-closed");
            let asks = crate::asks::store::AskStore::open_default().unwrap();
            let refused = call_as(OTHER, "agent_tell", json!({
                "to":format!("{OTHER}@beta"),"text":"ordinary note",
            }), "closed-ordinary", &asks, &world, &RefCell::new(0));
            assert_eq!(refused["code"], "peer_asks_disabled", "{refused}");
        });
    }
    for (source, target) in [(&a,&b),(&b,&a)] {
        let receipts = source.scoped(|| {
            let peers = Store::open().unwrap();
            let peer = peers.get(&target.instance_id).unwrap();
            let (world, _temp) = world("pa-peer-tell");
            let asks = crate::asks::store::AskStore::open_default().unwrap();
            let local = RefCell::new(0);
            let args = json!({"to":format!("{}@{}",target.session,peer.label),"text":"paired assistant note"});
            let result = call_as(source.session,"agent_tell",args.clone(),"paired-note",&asks,&world,&local);
            if baseline {
                assert_eq!(result["code"], "personal_assistant_request_required", "{result}");
                eprintln!("r337 rejected paired PA tell {} -> {} with {}", source.session, target.session, result["code"]);
                return Vec::new();
            }
            assert_eq!(result["ok"], true, "{result}");
            let repeated = call_as(source.session,"agent_tell",args,"paired-note",&asks,&world,&local);
            assert_eq!(result["communicationId"], repeated["communicationId"]);
            let mut receipts = vec![result];
            for (action, wake) in [("paired-second", None), ("paired-quiet", Some(false))] {
                let mut args = json!({"to":format!("{}@{}",target.session,peer.label),"text":action});
                if let Some(wake) = wake { args["wake"] = json!(wake); }
                let sent = call_as(source.session,"agent_tell",args,action,&asks,&world,&local);
                assert_eq!(sent["ok"], true, "{sent}");
                receipts.push(sent);
            }
            assert_eq!(*local.borrow(), 0);
            let peer = peers.get(&target.instance_id).unwrap();
            pa::communications::peer::tick(&peers, &peer).unwrap();
            receipts
        });
        if baseline { continue; }
        target.scoped(|| {
            let store = PaStore::open_default().unwrap();
            let pending = pending_pa_bodies(&store, target.session);
            assert_eq!(pending.len(), 2, "two consecutive PA messages request delivery and the quiet one does not: {pending:?}");
            for receipt in &receipts[..2] {
                assert!(pending.iter().any(|(id, _)| id == receipt["communicationId"].as_str().unwrap()));
            }
            let inbox = pa::tools::call(&store,target.session,"pa_communication_inbox",&json!({"unreadOnly":true})).unwrap();
            let items = inbox["items"].as_array().unwrap();
            assert_eq!(items.len(), 3, "{inbox}");
            for receipt in receipts {
                assert!(items.iter().any(|item| item["communicationId"] == receipt["communicationId"]), "{inbox}");
            }
        });
        // Once A→B is disabled below, the B→A iteration still sends both
        // wake requests using its own enabled direction.
        source.scoped(|| {
            let _owner = users::authenticated_owner_request(true);
            let store = PaStore::open_default().unwrap();
            let change = json!({"actionId":"disable-peer","expectedRevision":1,"change":{
                "kind":"setPeer","target":{"instanceId":target.instance_id,"assistantId":target.assistant},
                "operations":["note","request"],"enabled":false,
            }});
            pa::communications::patch(&store, &source.assistant, &serde_json::from_value(change).unwrap()).unwrap();
            let peer = Store::open().unwrap().get(&target.instance_id).unwrap();
            let (world, _temp) = world("pa-peer-tell-denied");
            let asks = crate::asks::store::AskStore::open_default().unwrap();
            for (action, legacy) in [("denied-note", false), ("denied-legacy", true)] {
                target.legacy_pa_tell.store(legacy, Ordering::Release);
                let denied = call_as(source.session,"agent_tell",json!({
                    "to":format!("{}@{}",target.session,peer.label),"text":"disallowed note",
                }),action,&asks,&world,&RefCell::new(0));
                assert_eq!(denied["code"], "communication_not_allowed", "{denied}");
            }
            target.legacy_pa_tell.store(false, Ordering::Release);
            let peers = Store::open().unwrap();
            super::routes::refresh_capabilities(&peers, &peer).unwrap();
        });
    }
}

#[test]
fn local_assistants_tell_through_their_communication_inbox() {
    use crate::personal_assistants::{self as pa, Store as PaStore};

    let _home_lock = crate::config::paths::test_home_env_lock();
    let fixture = Instance::new(true);
    fixture.agents(&[(LOCAL, "pa-alpha"), (REMOTE, "pa-beta")]);
    let store = PaStore::open_default().unwrap();
    let instance = crate::management::instance::instance_id();
    let bind = |session, name: &str| {
        let assistant = store.begin("owner", name, pa::Config {
            name: name.into(), profile: "test".into(), home_instance_id: instance.clone(),
            project_ids: Default::default(),
        }, |_| Ok(())).unwrap();
        store.bind(&assistant.id, session).unwrap();
        assistant.id
    };
    let alpha = bind(LOCAL, "pa-alpha");
    let beta = bind(REMOTE, "pa-beta");
    let allow = |source: &str, target: &str, enabled, revision| {
        let _owner = crate::management::users::authenticated_owner_request(true);
        let change = json!({"actionId":format!("set-direction-{source}-{revision}"),"expectedRevision":revision,"change":{
            "kind":"setPeer","target":{"instanceId":instance,"assistantId":target},
            "operations":["note","request"],"enabled":enabled,
        }});
        pa::communications::patch(&store, source, &serde_json::from_value(change).unwrap()).unwrap();
    };
    allow(&alpha, &beta, true, 0);
    allow(&beta, &alpha, true, 0);

    let (mut world, _temp) = world("local-pa-tell");
    world.directory = crate::asks::directory::tests::directory(&[
        (LOCAL, "pa-alpha", Some("alpha")), (REMOTE, "pa-beta", Some("beta")),
    ]);
    let asks = crate::asks::store::AskStore::open_default().unwrap();
    let local_sends = RefCell::new(0);
    for (source, target, label) in [(LOCAL, REMOTE, "pa-beta"), (REMOTE, LOCAL, "pa-alpha")] {
        let send = |to, id, wake: Option<bool>| {
            let mut args = json!({"to":to,"text":id});
            if let Some(wake) = wake { args["wake"] = json!(wake); }
            call_as(source, "agent_tell", args, id, &asks, &world, &local_sends)
        };
        let first = send(label, "first", None);
        assert_eq!(first["state"], "delivered", "{first}");
        assert_eq!(first, send(label, "first", None));
        let second = send(target, "second", None);
        assert_eq!(second["state"], "delivered", "{second}");
        let quiet = send(target, "quiet", Some(false));
        assert_eq!(quiet["state"], "delivered", "{quiet}");

        let pending = pending_pa_bodies(&store, target);
        assert_eq!(pending.len(), 2, "{pending:?}");
        for receipt in [&first, &second] {
            assert!(pending.iter().any(|(id, _)| id == receipt["communicationId"].as_str().unwrap()));
        }
        let inbox = pa::tools::call(&store, target, "pa_communication_inbox", &json!({"unreadOnly":true})).unwrap();
        let items = inbox["items"].as_array().unwrap();
        assert_eq!(items.len(), 3, "{inbox}");
        for receipt in [&first, &second, &quiet] {
            assert!(items.iter().any(|item| item["communicationId"] == receipt["communicationId"]), "{inbox}");
        }
    }
    allow(&alpha, &beta, false, 1);
    let refused = call_as(LOCAL, "agent_tell", json!({"to":"pa-beta","text":"blocked"}), "blocked", &asks, &world, &local_sends);
    assert_eq!(refused["code"], "communication_not_allowed", "{refused}");
    assert_eq!(*local_sends.borrow(), 0);

    let grants = crate::mention_grants::open(&crate::config::paths::runtime_dir().unwrap().join("mention-grants")).unwrap();
    let host = super::pair::host();
    grants.execute("INSERT INTO grants(id,issuer_host,recipient_host,recipient_session,resource_host,resource_kind,resource_id,version,rights,message_id,created_ms)
        VALUES ('pa-mention',?1,?1,?2,?1,'agent',?3,0,7,'legacy',1)", rusqlite::params![host, LOCAL, REMOTE]).unwrap();
    assert_eq!(crate::mention_grants::local_contact_grant(LOCAL, REMOTE, crate::mention_grants::Contact::Message).unwrap().as_deref(), Some("pa-mention"));
    let refused = call_as(LOCAL, "agent_tell", json!({"to":REMOTE,"text":"closed despite mention grant","wake":false}), "closed-with-mention", &asks, &world, &local_sends);
    assert_eq!(refused["code"], "communication_not_allowed", "{refused}");
    let inbox = pa::tools::call(&store, REMOTE, "pa_communication_inbox", &json!({"unreadOnly":true})).unwrap();
    assert_eq!(inbox["items"], json!([]));
    assert_eq!(*local_sends.borrow(), 0);

    let _owner = crate::management::users::authenticated_owner_request(true);
    let definition = pa::tools::definitions().into_iter().find(|tool| tool["name"] == "pa_communication_send").unwrap();
    assert_eq!(definition["inputSchema"]["properties"]["wake"]["type"], "boolean");
    let settings = pa::communications::page(&store, &alpha, "", "", 20).unwrap();
    let reverse_grant = settings["items"][0]["id"].as_str().unwrap();
    let configure_wake = |revision, wake| {
        pa::communications::patch(&store, &alpha, &serde_json::from_value(json!({
            "actionId": format!("manual-wake-{revision}"), "expectedRevision":revision,
            "change":{"kind":"setContactWake","grantId":reverse_grant,"wake":wake},
        })).unwrap()).unwrap();
    };
    let send_both = |action: &str| {
        let sent = call_as(REMOTE, "agent_tell", json!({"to":LOCAL,"text":action}), action, &asks, &world, &local_sends);
        assert_eq!(sent["state"], "delivered", "{sent}");
        let dedicated = pa::tools::call(&store, REMOTE, "pa_communication_send", &json!({
            "actionId":format!("{action}-request"), "target":{"instanceId":instance,"assistantId":alpha},
            "kind":"request","text":action,
        })).unwrap();
        assert_eq!(dedicated["state"], "delivered", "{dedicated}");
        [sent, dedicated].map(|receipt| receipt["communicationId"].as_str().unwrap().to_owned())
    };
    let delivery_times = |ids: [String; 2]| {
        pending_pa_bodies(&store, LOCAL).into_iter()
            .filter(|(id, _)| ids.contains(id))
            .map(|(_, due)| due).collect::<Vec<_>>()
    };
    let immediate = delivery_times(send_both("default-wake"));
    assert_eq!(immediate.len(), 2);
    assert!(immediate.iter().all(|due| *due <= chrono::Utc::now().timestamp()));
    configure_wake(2, json!({"mode":"coalesce","minutes":2}));
    let coalesced = delivery_times(send_both("manual-coalesce"));
    assert_eq!(coalesced.len(), 2);
    assert_eq!(coalesced[1] - coalesced[0], 120);
    configure_wake(3, json!({"mode":"never"}));
    assert!(delivery_times(send_both("manual-never")).is_empty());
    let inbox = pa::tools::call(&store, LOCAL, "pa_communication_inbox", &json!({"unreadOnly":true})).unwrap();
    assert_eq!(inbox["items"].as_array().unwrap().len(), 6, "{inbox}");
}

fn pending_pa_bodies(store: &crate::personal_assistants::Store, recipient: &str) -> Vec<(String, i64)> {
    let db = store.connection().unwrap();
    let mut stmt = db.prepare("SELECT id,due FROM pa_contact_body WHERE recipient=?1 ORDER BY due,rowid").unwrap();
    stmt.query_map([recipient], |row| Ok((row.get(0)?, row.get(1)?))).unwrap()
        .collect::<rusqlite::Result<_>>().unwrap()
}

#[test]
fn agent_tell_to_name_at_host_sends_once_and_maps_refusals() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = Instance::new(true);
    let (w, _wd) = world("xtell");
    let (asks, _sd) = temp_store("xtell");
    let local = RefCell::new(0usize);
    let ok = json!({"schemaVersion":1,"tellId":"x","messageId":"bus-1","deliveryKind":"note","recipientState":"busy","target":{"cutexSessionId":REMOTE,"name":"worker"}});
    let (url, seen, server) = scripted(vec![
        (200, ok),
        (403, json!({"code":"recipient_outside_boundary"})),
        (404, json!({"code":"not_found"})),
    ], false);
    let p = remote_peer(&url);

    let sent = call(
        "agent_tell",
        json!({"to":"cutex.00000000-0000-0000-0000-0000000000d1@beta","targetScope":null,"text":"fyi: see /tmp/a"}),
        "t1",
        &asks,
        &w,
        &local,
    );
    assert_eq!(sent["ok"], true, "{sent}");
    assert_eq!(sent["to"], "worker@beta");
    assert_eq!(sent["host"], "beta");
    assert_eq!(sent["peerId"], p.peer_id);
    assert_eq!(sent["deliveryKind"], "note");
    assert_eq!(sent["recipientState"], "busy");
    assert_eq!(sent["crossHost"]["direction"], "outbound");
    assert_eq!(sent["crossHost"]["peer"]["instanceId"], p.peer_id);
    assert_eq!(sent["crossHost"]["receipt"]["state"], "deliveredToPeer");
    assert!(sent.get("messageId").is_none(), "the receiver's bus ID is not a local messageSent ID: {sent}");
    assert!(sent["detail"]
        .as_str()
        .unwrap()
        .starts_with("Delivered to host beta."));
    {
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert!(seen[0].0.starts_with("POST /peer/v1/tells "));
        let body = &seen[0].1;
        assert_eq!(body["target"], REMOTE);
        assert_eq!(body["text"], "fyi: see /tmp/a");
        assert_eq!(body["requester"]["cutexSessionId"], REQUESTER);
        assert_eq!(body["requester"]["name"], "Eva");
        assert!(body["tellId"].as_str().unwrap().starts_with("ptl-"));
        assert_eq!(body["tellId"], sent["tellId"]);
    }
    // The same action replays locally without another request.
    let replay = call(
        "agent_tell",
        json!({"to":"cutex.00000000-0000-0000-0000-0000000000d1@beta","text":"fyi: see /tmp/a"}),
        "t1",
        &asks,
        &w,
        &local,
    );
    assert_eq!(replay["tellId"], sent["tellId"]);
    assert_eq!(replay["crossHost"], sent["crossHost"]);
    assert!(replay.get("messageId").is_none());
    assert_eq!(seen.lock().unwrap().len(), 1);
    assert_eq!(*local.borrow(), 0, "never the local bus");

    // Options that cannot cross hosts are refused before any request (a
    // wake to a peer that did not negotiate tells.v2 too).
    for (args, needle) in [
        (
            json!({"to":"cutex.00000000-0000-0000-0000-0000000000d1@beta","text":"x","wake":true}),
            "does not support cross-host wake",
        ),
        (
            json!({"to":"cutex.00000000-0000-0000-0000-0000000000d1@beta","text":"x","attachments":["a.png"]}),
            "attachments",
        ),
        (
            json!({"to":"cutex.00000000-0000-0000-0000-0000000000d1@beta","text":"x","supersedes":"v2"}),
            "revisions",
        ),
        (
            json!({"to":"cutex.00000000-0000-0000-0000-0000000000d1@beta","text":"x","delegation":"not-a-local-delegation"}),
            "revisions",
        ),
    ] {
        let refused = call("agent_tell", args, "t2", &asks, &w, &local);
        assert_eq!(refused["code"], "remote_unsupported", "{refused}");
        assert_eq!(refused["status"], "no_write");
        assert!(
            refused["detail"].as_str().unwrap().contains(needle),
            "{refused}"
        );
    }
    assert_eq!(seen.lock().unwrap().len(), 1);

    // A remote policy refusal passes through; nothing is kept locally.
    let refused = call(
        "agent_tell",
        json!({"to":"cutex.00000000-0000-0000-0000-0000000000d1@beta","text":"x"}),
        "t3",
        &asks,
        &w,
        &local,
    );
    assert_eq!(refused["code"], "recipient_outside_boundary", "{refused}");
    // An older peer without the route.
    let old = call(
        "agent_tell",
        json!({"to":"cutex.00000000-0000-0000-0000-0000000000d1@beta","text":"x"}),
        "t4",
        &asks,
        &w,
        &local,
    );
    assert_eq!(old["code"], "remote_unsupported", "{old}");
    assert_eq!(old["detail"], tells::UNSUPPORTED_DETAIL);
    server.join().unwrap();
    assert_eq!(seen.lock().unwrap().len(), 3);
    let state = asks.snapshot().unwrap();
    assert!(state.asks.is_empty(), "a tell never creates a delegation");

    // Unknown remote names and disabled peers are refused like delegation.
    let missing = call(
        "agent_tell",
        json!({"to":"worker@gamma","text":"x"}),
        "t5",
        &asks,
        &w,
        &local,
    );
    assert_eq!(missing["code"], "peer_not_found", "{missing}");
    Store::open()
        .unwrap()
        .settings(&json!({"enabled":false}))
        .unwrap();
    let off = call(
        "agent_tell",
        json!({"to":"cutex.00000000-0000-0000-0000-0000000000d1@beta","text":"x"}),
        "t6",
        &asks,
        &w,
        &local,
    );
    assert_eq!(off["code"], "peer_unavailable", "{off}");
    assert!(missing.get("peerId").is_none());
    let refused = call("agent_delegate", json!({"target":format!("{REMOTE}@beta"),"text":"x"}),
        "t7", &asks, &w, &local);
    for receipt in [&off, &refused] {
        assert_eq!(receipt["code"], "peer_unavailable", "{receipt}");
        assert_eq!(receipt["host"], "beta", "{receipt}");
        assert_eq!(receipt["peerId"], p.peer_id, "{receipt}");
    }
    assert_eq!(seen.lock().unwrap().len(), 3);
}

#[test]
fn alarm_and_other_tools_refuse_remote_targets_with_a_clear_detail() {
    crate::asks::short_ids::tests::context("xtell-alarm", |ctx| {
        let alarm =
            crate::asks::short_ids::normalize(ctx, "alarm_set", json!({"to":"worker@beta"}))
                .unwrap_err();
        assert_eq!(alarm.code, "remote_unsupported");
        assert!(alarm.detail.contains("alarms are local to a host"));
        let archive = crate::asks::short_ids::normalize(
            ctx,
            "agent_archive",
            json!({"cutex_session_id":"worker@beta"}),
        )
        .unwrap_err();
        assert_eq!(archive.code, "remote_unsupported");
        // agent_tell keeps name@host for the remote path.
        assert_eq!(
            crate::asks::short_ids::normalize(ctx, "agent_tell", json!({"to":"worker@beta"}))
                .unwrap()["to"],
            "worker@beta"
        );
        // The facade's ID preflight sees the model's arguments before
        // `tools::handle` removes `action_id`: a retry key must pass.
        let args = json!({"to":"worker@beta","text":"x","action_id":"retry-1"});
        assert_eq!(
            crate::asks::short_ids::normalize(ctx, "agent_tell", args.clone()).unwrap(),
            args
        );
    });
}

/// A remote note's detail does not suggest wake=true (whether the other host
/// allows it is its policy, not visible here); a remote wake says so.
#[test]
fn remote_tell_detail_never_suggests_wake() {
    for state in ["idle", "busy", "offline"] {
        let detail =
            tools::tell_detail_for("worker@beta", state, false, false, tools::FACADE_DELEGATIONS, false);
        assert!(!detail.contains("wake=true"), "{detail}");
        let woke =
            tools::tell_detail_for("worker@beta", state, true, false, tools::FACADE_DELEGATIONS, false);
        assert!(woke.starts_with("Wake queued for "), "{woke}");
    }
    let local = tools::tell_detail("worker", "idle", false, false, tools::FACADE_DELEGATIONS);
    assert!(local.contains("wake=true"), "local tells keep the hint: {local}");
}

#[test]
fn hello_advertises_tells_without_requiring_it() {
    let features = super::pair::features();
    assert!(features.iter().any(|f| f == tells::FEATURE));
    assert!(features.iter().any(|f| f == tells::FEATURE_V2));
    let mut p = peer();
    let old = json!({"instanceId":p.peer_id,"protocol":1,"features":super::pair::FEATURES});
    super::pair::validate_hello(&p, &old).unwrap();
    assert!(!super::pair::negotiated_features(&old)
        .iter()
        .any(|f| f == tells::FEATURE));
    p.features = super::pair::declared_features(&json!({"features":["asks.v1","tells.v1"]}));
    assert!(p.features.iter().any(|f| f == tells::FEATURE));
    // tells.v2 is optional too: an old peer is not a cross-host wake target.
    assert!(!tells::supports_wake(&p));
    p.negotiated_features = super::pair::negotiated_features(
        &json!({"features":["asks.v1","asks.snapshot.v1","asks.close.v1","agents.list.v1","tells.v1","tells.v2"]}),
    );
    assert!(tells::supports_wake(&p));
}

/// `inbound.tellWake` defaults off (also for a stored policy without it),
/// `tellWakesPerHour` 60; PATCH accepts both with range checks.
#[test]
fn tell_wake_policy_defaults_patch_and_old_config() {
    let default = policy::Policy::default();
    assert!(!default.inbound.tell_wake);
    assert_eq!(default.inbound.tell_wakes_per_hour, 60);
    let value = serde_json::to_value(&default).unwrap();
    assert_eq!(value["inbound"]["tellWake"], false);
    assert_eq!(value["inbound"]["tellWakesPerHour"], 60);
    // A policy stored by an older binary.
    let old: policy::Policy = serde_json::from_value(json!({"inbound":{"exports":[{"all":true}],"accept":true,"assumedCaps":{"sandbox":"read-only","networkAccess":false,"unrestrictedServices":false},"review":"never","maxOpenAsks":20,"asksPerHour":60},"outbound":{"visibility":"all"}})).unwrap();
    assert!(!old.inbound.tell_wake);
    assert_eq!(old.inbound.tell_wakes_per_hour, 60);
    let on = old
        .patched(&json!({"inbound":{"tellWake":true,"tellWakesPerHour":5}}))
        .unwrap();
    assert!(on.inbound.tell_wake);
    assert_eq!(on.inbound.tell_wakes_per_hour, 5);
    assert_eq!(on.inbound.review, policy::Review::Never, "other fields kept");
    for bad in [
        json!({"inbound":{"tellWakesPerHour":0}}),
        json!({"inbound":{"tellWakesPerHour":100001}}),
        json!({"inbound":{"tellWake":"yes"}}),
        json!({"inbound":{"tellWakes":true}}),
    ] {
        assert!(old.patched(&bad).is_err(), "{bad}");
    }
}

fn wake_request(id: &str, target: &str, text: &str) -> Value {
    let mut value = request(id, target, text);
    value["schemaVersion"] = json!(2);
    value["wake"] = json!(true);
    value
}

/// Receiving a wake: refused (nothing delivered or stored) unless the peer's
/// tellWake is on and its review setting does not require review; delivered
/// as a wake, replayed from the receipt, and past the hourly cap delivered
/// as a note marked wakeDowngraded / rate_limited.
#[test]
fn receive_wake_needs_policy_and_downgrades_past_the_hourly_cap() {
    exercise_peer_wake_limit();
}

pub(crate) fn exercise_peer_wake_limit() -> crate::agent_bus::peer_tell::PeerTellFacts {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let instance = Instance::new(true);
    instance.agents(&[(LOCAL, "local-worker")]);
    let store = Store::open().unwrap();
    let mut p = peer();
    p.label = "alpha".into();
    p.policy.inbound.exports = vec![policy::Export::Agent {
        agent: LOCAL.into(),
    }];
    let receipts = store.dir.join("tell-receipts.json");
    let delivered = Delivered::default();
    let deliver = recorder(&delivered);
    let narrow = || {
        Some(policy::Caps {
            sandbox: Some("read-only".into()),
            network_access: false,
            unrestricted_services: false,
        })
    };
    let wide = || {
        Some(policy::Caps {
            sandbox: Some("danger-full-access".into()),
            network_access: true,
            unrestricted_services: false,
        })
    };

    // Default policy: tellWake off (and review always).
    let refused = |peer: &super::store::Peer, caps: &dyn Fn(&str) -> Option<policy::Caps>| {
        tells::receive_with(&store, peer, wake_request(&tell_id(1), LOCAL, "wake up"), &deliver, caps)
            .unwrap_err()
    };
    let e = refused(&p, &|_| narrow());
    assert_eq!((e.code.as_str(), e.status), ("wake_not_allowed", 403));
    assert_eq!(e.details["reason"], "policy");
    // tellWake on but review required: always, or ifTargetWider for a wider
    // (or unknown) target.
    p.policy.inbound.tell_wake = true;
    assert_eq!(refused(&p, &|_| narrow()).details["reason"], "review");
    p.policy.inbound.review = policy::Review::IfTargetWider;
    assert_eq!(refused(&p, &|_| wide()).details["reason"], "review");
    assert_eq!(refused(&p, &|_| None).details["reason"], "review");
    // validate_inbound still applies first.
    let mut closed = p.clone();
    closed.policy.inbound.asks = false;
    assert_eq!(refused(&closed, &|_| narrow()).code, "peer_asks_disabled");
    assert!(delivered.borrow().is_empty());
    assert!(!receipts.exists(), "a refused wake writes nothing");

    // Allowed: ifTargetWider with a target no wider than the assumed caps.
    let first = tells::receive_with(&store, &p, wake_request(&tell_id(1), LOCAL, "wake up"), &deliver, &|_| narrow()).unwrap();
    assert_eq!(first["deliveryKind"], "wake");
    assert_eq!(first["schemaVersion"], 2);
    assert!(first.get("wakeDowngraded").is_none());
    {
        let sent = delivered.borrow();
        assert_eq!(sent.len(), 1);
        assert!(sent[0].4, "delivered as a wake");
        assert_eq!(sent[0].2.wake_downgraded, None);
    }
    // Replay: the receipt answers, no second wake.
    let again = tells::receive_with(&store, &p, wake_request(&tell_id(1), LOCAL, "wake up"), &deliver, &|_| narrow()).unwrap();
    assert_eq!(again["deduplicated"], true);
    assert_eq!(again["deliveryKind"], "wake");
    assert_eq!(delivered.borrow().len(), 1);
    // The digest includes wake: the same ID as a note conflicts.
    let e = tells::receive(&store, &p, request(&tell_id(1), LOCAL, "wake up"), &deliver).unwrap_err();
    assert_eq!((e.code.as_str(), e.status), ("idempotency_conflict", 409));

    // review never: no caps needed. Hourly cap 2: the third wake is a note.
    p.policy.inbound.review = policy::Review::Never;
    p.policy.inbound.tell_wakes_per_hour = 2;
    let no_caps = |_: &str| -> Option<policy::Caps> { panic!("review never reads no caps") };
    // A plain note does not count against the wake cap.
    tells::receive(&store, &p, request(&tell_id(2), LOCAL, "fyi"), &deliver).unwrap();
    let second = tells::receive_with(&store, &p, wake_request(&tell_id(3), LOCAL, "again"), &deliver, &no_caps).unwrap();
    assert_eq!(second["deliveryKind"], "wake");
    let third = tells::receive_with(&store, &p, wake_request(&tell_id(4), LOCAL, "and again"), &deliver, &no_caps).unwrap();
    assert_eq!(third["deliveryKind"], "note");
    assert_eq!(third["wakeDowngraded"], true);
    assert_eq!(third["wakeDowngradedReason"], "rate_limited");
    assert_eq!(third["reason"], "rate_limited");
    assert_eq!(third["wakeRateLimit"]["kind"],"tellWakesPerHour");
    assert_eq!(third["wakeRateLimit"]["count"],2);
    assert_eq!(third["wakeRateLimit"]["limit"],2);
    assert_eq!(third["wakeRateLimit"]["retryAfterSecs"],third["retryAfterSecs"]);
    assert_eq!(third["wakeRateLimit"]["settingsField"],"policy.inbound.tellWakesPerHour");
    {
        let sent = delivered.borrow();
        assert_eq!(sent.len(), 4);
        assert!(!sent[1].4 && sent[2].4 && !sent[3].4);
        assert_eq!(sent[3].2.wake_downgraded.as_deref(), Some("rate_limited"));
    }
    // Its replay keeps the downgrade.
    let replay = tells::receive_with(&store, &p, wake_request(&tell_id(4), LOCAL, "and again"), &deliver, &no_caps).unwrap();
    assert_eq!((replay["deduplicated"].as_bool(), replay["wakeDowngraded"].as_bool()), (Some(true), Some(true)));
    assert_eq!(delivered.borrow().len(), 4);
    assert_eq!(replay["wakeRateLimit"],third["wakeRateLimit"]);
    let mut another = wake_request(&tell_id(5), LOCAL, "another sender");
    another["requester"]["cutexSessionId"] = json!(OTHER);
    let other = tells::receive_with(&store,&p,another,&deliver,&no_caps).unwrap();
    assert_eq!(other["deliveryKind"],"wake");
    let list = tells::quota::view(&store,&p,"").unwrap();
    assert_eq!(list["rateLimits"][0]["senderSessionId"],REMOTE);
    assert_eq!(list["rateLimits"][0]["senderName"],"remote-worker");
    assert_eq!(list["rateLimits"][0]["rateLimit"]["count"],4);
    assert_eq!(list["rateLimits"][0]["wakeRateLimit"]["count"],2);
    assert_eq!(list["rateLimits"][1]["wakeRateLimit"]["count"],1);
    let facts = delivered.borrow()[3].2.clone();
    drop(instance);
    facts
}

/// Sending a wake: only to a peer that negotiated tells.v2, as
/// schemaVersion 2; the result carries what the other host did.
#[test]
fn agent_tell_wake_to_name_at_host() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = Instance::new(true);
    let (w, _wd) = world("xtell-wake");
    let (asks, _sd) = temp_store("xtell-wake");
    let local = RefCell::new(0usize);
    let target = json!({"cutexSessionId":REMOTE,"name":"worker"});
    let (url, seen, server) = scripted(vec![
        (200, json!({"schemaVersion":2,"tellId":"x","messageId":"bus-1","deliveryKind":"wake","recipientState":"idle","target":target})),
        (200, json!({"schemaVersion":2,"tellId":"x","messageId":"bus-2","deliveryKind":"note","wakeDowngraded":true,"reason":"rate_limited","recipientState":"busy","target":target})),
        (403, json!({"code":"wake_not_allowed","details":{"reason":"review"}})),
        (400, json!({"code":"peer_protocol_error"})),
        (200, json!({"schemaVersion":1,"tellId":"x","messageId":"bus-3","deliveryKind":"note","recipientState":"idle","target":target})),
    ], true);
    let p = remote_peer(&url);
    Store::open()
        .unwrap()
        .with(|state| {
            state.peers.get_mut(&p.peer_id).unwrap().negotiated_features.push(tells::FEATURE_V2.into());
            Ok(())
        })
        .unwrap();
    let tell = |action: &str, wake: bool| {
        call("agent_tell", json!({"to":"cutex.00000000-0000-0000-0000-0000000000d1@beta","text":"look","wake":wake}), action, &asks, &w, &local)
    };

    let woke = tell("w1", true);
    assert_eq!(woke["ok"], true, "{woke}");
    assert_eq!(woke["deliveryKind"], "wake");
    assert!(woke.get("wakeDowngraded").is_none());
    assert!(woke["detail"].as_str().unwrap().starts_with("Delivered to host beta. Wake queued for "), "{woke}");
    {
        let seen = seen.lock().unwrap();
        assert_eq!(seen[0].1["schemaVersion"], 2);
        assert_eq!(seen[0].1["wake"], true);
    }
    // Replay of the same action: no second request.
    assert_eq!(tell("w1", true)["deliveryKind"], "wake");
    assert_eq!(seen.lock().unwrap().len(), 1);

    let downgraded = tell("w2", true);
    assert_eq!(downgraded["deliveryKind"], "note", "{downgraded}");
    assert_eq!(downgraded["wakeDowngraded"], true);
    assert_eq!(downgraded["wakeDowngradedReason"], "rate_limited");
    assert_eq!(downgraded["reason"], "rate_limited");
    assert!(downgraded["detail"].as_str().unwrap().contains("as a note, not a wake (rate_limited"), "{downgraded}");
    assert!(!downgraded["detail"].as_str().unwrap().contains("sender's hourly"));

    let refused = tell("w3", true);
    assert_eq!(refused["code"], "wake_not_allowed", "{refused}");
    assert_eq!(refused["status"], "no_write");
    let detail = refused["detail"].as_str().unwrap();
    assert!(detail.contains("Nothing was sent") && detail.contains("wake=false") && detail.contains("agent_delegate"), "{detail}");
    assert_eq!(refused["reason"], "review", "{refused}");

    // An older receiver refuses schemaVersion 2.
    let old = tell("w4", true);
    assert_eq!(old["code"], "remote_unsupported", "{old}");
    assert_eq!(old["detail"], tells::WAKE_UNSUPPORTED_DETAIL);

    // A note stays schemaVersion 1 without a wake field.
    let note = tell("w5", false);
    assert_eq!(note["deliveryKind"], "note", "{note}");
    server.join().unwrap();
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 5);
    assert_eq!(seen[4].1["schemaVersion"], 1);
    assert!(seen[4].1.get("wake").is_none());
    assert_eq!(*local.borrow(), 0);
}

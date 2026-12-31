//! Run via scripts/service-inbox-rollback.py. Only private synthetic identities.
//! The registry is outside the daemon config, so no service is ever started.
use super::daemon::{seed_sessions, Daemon, DaemonOptions, PrivateHome, SeededAgentSpec, Sleeper};
use super::fake_runtime::{FakeRuntime, Kind, Script};
use chrono::{TimeDelta, Utc};
use cutex::{
    agent_bus::{
        delivery::AgentDeliveryMode,
        model::{AgentBusEnvelopeKind, AgentBusMessage, AgentMessageKind},
    },
    app_server::bus_bridge::{inter_agent_params, inter_agent_semantic_sha256},
    management::v2::agent_bus_state::{AgentBusMessageRepository as Repo, AgentBusQueuedMessage},
    services::{change_notice, store::Caller, ServiceStore},
};
use serde_json::{json, Value};
use std::{
    fs,
    path::Path,
    time::{Duration, Instant},
};

fn service_edit(store: &ServiceStore, recipient: &str, slug: &str) {
    store
        .register(
            serde_json::from_value(json!({
                "slug":slug,"runtime":"managed","command":"never-run-synthetic",
                "ownerCutexSessionId":recipient,"lifetime":"persistent"
            }))
            .unwrap(),
            &Caller::Owner,
        )
        .unwrap();
    store
        .update(
            slug,
            serde_json::from_value(json!({"displayName":format!("updated {slug}")})).unwrap(),
            &Caller::Owner,
        )
        .unwrap();
}

fn ordinary(repo: &Repo, to: &str, from: &str) -> String {
    let id = format!("ordinary-{}", uuid::Uuid::new_v4().simple());
    let now = Utc::now();
    let msg = AgentBusMessage {
        id: id.clone(),
        kind: AgentBusEnvelopeKind::Message,
        from: "fixture-sender".into(),
        to: to.into(),
        from_cutex_session_id: Some(from.into()),
        to_cutex_session_id: Some(to.into()),
        content: format!("ordinary unread {id}"),
        trigger_turn: false,
        delivery_mode: AgentDeliveryMode::Passive,
        created_at_epoch_secs: now.timestamp() as u64,
        sender_kind: AgentMessageKind::Agent,
        display_source: None,
        submit_mode: None,
        control_type: None,
        control_payload: None,
        external_action_id: None,
        external_message_id: None,
    };
    let label = "fixture-target";
    let params = inter_agent_params("", label, to, &msg).unwrap();
    assert!(repo
        .record_queued_with_meta_and_recipient_label(
            AgentBusQueuedMessage {
                owner_cutex_session_id: to.into(),
                message_id: id.clone(),
                from_cutex_session_id: Some(from.into()),
                to_cutex_session_id: to.into(),
                from_runtime_agent_id: None,
                to_runtime_agent_id: None,
                queued_at: now,
                content: msg.content.clone(),
                delivery_mode: "passive".into(),
                semantic_sha256: inter_agent_semantic_sha256(&params),
                canonical_envelope: msg,
            },
            Default::default(),
            label.into()
        )
        .unwrap());
    id
}

fn merge(home: &PrivateHome, target: &str) -> String {
    let repo = Repo::open(home.config_dir.join("runtime/management-v2")).unwrap();
    let store = ServiceStore::new(home.root.join("fixture-registry"), "loopback");
    for slug in ["first-web", "second-web"] {
        service_edit(&store, target, slug);
    }
    let pending = store.load().unwrap().pending_service_notices;
    assert_eq!(pending.len(), 2);
    let drain = || change_notice::drain(&store, &repo, Utc::now() + TimeDelta::minutes(3)).unwrap();
    assert_eq!(drain(), 2);
    let merged = pending[0].id.clone();
    let msg = repo.canonical_message(&merged).unwrap();
    let payload = msg.control_payload.as_ref().unwrap();
    assert_eq!(payload["schemaVersion"], 2);
    assert_eq!(payload["noticeIds"], json!([merged, pending[1].id]));
    assert_eq!(payload["services"].as_array().unwrap().len(), 2);
    assert!(change_notice::model_text(&msg).is_ok());
    assert!(repo
        .snapshot_by_message_id(&pending[1].id)
        .unwrap()
        .is_none());
    merged
}

fn controls(home: &PrivateHome, target: &str, sender: &str, merged: String) -> [String; 3] {
    let repo = Repo::open(home.config_dir.join("runtime/management-v2")).unwrap();
    let store = ServiceStore::new(home.root.join("fixture-registry"), "loopback");
    let msg = repo.canonical_message(&merged).unwrap();
    let drain = || change_notice::drain(&store, &repo, Utc::now() + TimeDelta::minutes(3)).unwrap();
    // Separate creation times even at second resolution. Startup replay
    // can still reorder them. Staged mode controls the actual queue order.
    std::thread::sleep(Duration::from_millis(1100));
    let plain = ordinary(&repo, target, sender);
    service_edit(&store, target, "single-web");
    let single = store.load().unwrap().pending_service_notices[0].id.clone();
    assert_eq!(drain(), 1);
    assert_eq!(
        repo.canonical_message(&single)
            .unwrap()
            .control_payload
            .unwrap()["schemaVersion"],
        1
    );
    assert!(store.load().unwrap().pending_service_notices.is_empty());
    // The writer's settings are in its private parent, separate from both
    // the synthetic registry and the child legacy daemon.
    let config = Path::new(&std::env::var("HOME").unwrap()).join(".cutex/config.json");
    fs::create_dir_all(config.parent().unwrap()).unwrap();
    let mut file = fs::File::create_new(config).unwrap();
    serde_json::to_writer(
        &mut file,
        &json!({"agent_bus":{"operation_notices":{"service_changes":false}}}),
    )
    .unwrap();
    drop(file);
    assert!(
        !cutex::config::agent_bus::current()
            .operation_notices
            .service_changes
    );
    service_edit(&store, target, "disabled-web");
    let disabled = store.load().unwrap().pending_service_notices[0].id.clone();
    assert_eq!(drain(), 1);
    assert!(repo.snapshot_by_message_id(&disabled).unwrap().is_none());
    assert!(store.load().unwrap().pending_service_notices.is_empty());
    assert_eq!(json!(repo.canonical_message(&merged).unwrap()), json!(msg));
    println!("serviceChanges on: two edits merged, off: next notice skipped, queued v2 unchanged");
    [merged, plain, single]
}

fn inspect(d: &Daemon, ids: &[String; 3], originals: &[String; 3]) -> Vec<String> {
    let repo = Repo::open(d.home.config_dir.join("runtime/management-v2")).unwrap();
    let mut states = vec![];
    for ((label, id), original) in ["merged-v2", "plain", "single-v1"]
        .into_iter()
        .zip(ids)
        .zip(originals)
    {
        let row = repo.snapshot_by_message_id(id).unwrap().unwrap();
        let path = format!("/v2/agent-bus/stuck-messages/content?messageId={id}");
        let (status, body) = d.http("GET", &path, None).unwrap();
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["messageId"], *id);
        assert_eq!(body["durable"], true);
        assert_eq!(body["text"], *original);
        assert_eq!(body["text"], row.content);
        let msg = repo.canonical_message(id).unwrap();
        assert_eq!(msg.content, row.content);
        if label == "plain" {
            assert_eq!(msg.content, format!("ordinary unread {id}"));
        } else {
            let payload = msg.control_payload.as_ref().unwrap();
            assert_eq!(
                payload["schemaVersion"],
                if label == "merged-v2" { 2 } else { 1 }
            );
            assert_eq!(payload["type"], "SERVICE_CHANGED");
            assert_eq!(msg.from, "cutex-services");
            assert!(msg.from_cutex_session_id.is_none());
            assert!(change_notice::model_text(&msg).is_ok());
        }
        println!(
            "legacy {label} GET=200 durable=true id={id} state={} error={:?} native={} local={}",
            row.state,
            row.error,
            row.external_input_receipt.is_some(),
            row.local_inbox_receipt.is_some()
        );
        states.push(row.state);
    }
    states
}

#[test]
#[ignore = "requires explicit pinned legacy executable in a disposable HOME"]
fn legacy_service_inbox() {
    let base = cutex::config::env::var("CUTEX_TEST_PRIVATE_HOME").unwrap();
    assert_eq!(base, std::env::var("HOME").unwrap());
    assert!(Path::new(&base).join(".cutex-test-private-home").is_file());
    let executable = std::env::var("INPUT_LEDGER_E2E_DAEMON").unwrap();
    assert!(Path::new(&executable).is_absolute());
    let mode = std::env::var("SERVICE_INBOX_MODE").unwrap();
    assert_eq!(std::env::current_dir().unwrap(), Path::new(&base));
    assert!(!Path::new(&base).join(".cutex").exists());
    let home = PrivateHome::create("service-inbox");
    let kind = match mode.as_str() {
        "claude" | "staged" | "pre-r8" => Kind::Claude,
        "codex" | "offline" => Kind::Codex,
        _ => panic!("bad mode"),
    };
    let fake = FakeRuntime::start_with(
        kind,
        home.workspace.to_str().unwrap(),
        Script {
            claude_native_ingress: mode != "pre-r8",
            ..Default::default()
        },
    );
    let sleeper = match kind {
        Kind::Codex => Sleeper::forwarding_in(
            fake.port,
            home.config_dir.join("runtime/app-server/il-e2e-0-codex"),
        ),
        Kind::Claude => Sleeper::spawn(),
    };
    let spec = SeededAgentSpec {
        kind,
        runtime_agent_id: match kind {
            Kind::Codex => "inbox-target".into(),
            Kind::Claude => format!("claude.{}", fake.connection_id),
        },
        thread_name: Some("fixture-target".into()),
        persistent: true,
        profile: None,
    };
    let target = seed_sessions(&home, &[(&spec, &fake, &sleeper)], None).remove(0);
    let sessions = home.config_dir.join("cutex-sessions.json");
    let mut seeded: Value = serde_json::from_slice(&fs::read(&sessions).unwrap()).unwrap();
    let sender = format!("cutex.{}", uuid::Uuid::new_v4());
    let mut offline = seeded["sessions"][&target].clone();
    for key in [
        "runtime_pid",
        "app_server_runtime",
        "claude_session",
        "current_runtime_agent_id",
        "codex_session_id",
    ] {
        offline.as_object_mut().unwrap().remove(key);
    }
    if mode == "offline" {
        seeded["sessions"][&target] = offline.clone();
    }
    offline["cutex_session_id"] = json!(sender);
    offline["thread_name"] = json!("fixture-sender");
    seeded["sessions"][&sender] = offline;
    fs::write(&sessions, serde_json::to_vec(&seeded).unwrap()).unwrap();
    assert!(
        cutex::config::agent_bus::current()
            .operation_notices
            .service_changes
    );
    let staged = matches!(mode.as_str(), "staged" | "pre-r8");
    let merged = merge(&home, &target);
    let repo = Repo::open(home.config_dir.join("runtime/management-v2")).unwrap();
    let original_merged = repo.canonical_message(&merged).unwrap().content;
    let mut daemon = Daemon::configure(
        home,
        DaemonOptions {
            executable: Some(executable.into()),
            bus: true,
            ..Default::default()
        },
    );
    if staged {
        daemon.start();
        let start = Instant::now();
        loop {
            let row = repo.snapshot_by_message_id(&merged).unwrap().unwrap();
            if let Some(error) = row.error {
                assert_eq!(error["attempts"], 1);
                assert_eq!(error["code"], "external_projection_failed");
                println!(
                    "staged initial attempt at {} before controls",
                    error["lastAttemptAt"]
                );
                break;
            }
            assert!(start.elapsed() < Duration::from_secs(18));
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    let ids = controls(&daemon.home, &target, &sender, merged);
    for id in &ids {
        assert_eq!(
            repo.snapshot_by_message_id(id).unwrap().unwrap().state,
            "pending"
        );
    }
    println!("mode={mode} writer=three-unread recipient={target}");
    let originals = ids
        .each_ref()
        .map(|id| repo.canonical_message(id).unwrap().content);
    assert_eq!(originals[0], original_merged);
    if staged {
        let client = cutex::agent_bus::client::AgentBusHttpClient::new(
            format!("http://127.0.0.1:{}", daemon.bus_port),
            Some(daemon.bus_token_from_config()),
        );
        let n = client.redrive_durable_messages().unwrap();
        println!("staged one explicit durable redrive, count={n}");
    } else {
        daemon.start();
    }
    // No send, owner action, restart, HTTP query or runtime nudge during
    // observation. Read only the private persisted rows and fake's memory.
    let duration = Duration::from_secs(match mode.as_str() {
        "offline" => 2,
        "claude" => 45,
        "staged" | "pre-r8" => 22,
        _ => 10,
    });
    let start = Instant::now();
    let mut last = u64::from(staged);
    let mut saw_ordinary = false;
    while start.elapsed() < duration {
        if matches!(mode.as_str(), "claude" | "staged" | "pre-r8") {
            let row = repo.snapshot_by_message_id(&ids[0]).unwrap().unwrap();
            if let Some(error) = row.error {
                let n = error["attempts"].as_u64().unwrap_or(0);
                if n > last {
                    println!(
                        "auto t={:.3} attempts={n} lastAttemptAt={} fakeTurns={}",
                        start.elapsed().as_secs_f64(),
                        error["lastAttemptAt"],
                        fake.turns().len()
                    );
                    last = n;
                }
            }
            if !saw_ordinary && fake.inbox().iter().any(|entry| entry.id == ids[1]) {
                println!(
                    "ordinary reached fake inbox at t={:.3}",
                    start.elapsed().as_secs_f64()
                );
                saw_ordinary = true;
            }
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    println!(
        "observation={}s turns={} turn/start={} turn/steer={} passivePlainCount={}",
        duration.as_secs(),
        fake.turns().len(),
        fake.calls_of("turn/start").len(),
        fake.calls_of("turn/steer").len(),
        fake.inbox()
            .iter()
            .filter(|e| e.id == ids[1] && e.delivery == "passive")
            .count()
    );
    assert!(
        fake.turns().is_empty()
            && fake.calls_of("turn/start").is_empty()
            && fake.calls_of("turn/steer").is_empty()
    );
    if matches!(mode.as_str(), "claude" | "staged" | "pre-r8") {
        assert!(last >= 3 && saw_ordinary);
        // The mock deduplicates inbox entries. Also count transport calls.
        let local = fake.calls_of("claude/input/submit");
        let external = fake.calls_of("thread/externalInput/submit");
        let submitted: Vec<_> = local
            .iter()
            .map(|c| &c.params["messageId"])
            .chain(external.iter().map(|c| &c.params["message"]["id"]))
            .collect();
        println!(
            "Claude submit RPCs local={} external={} ids={submitted:?}",
            local.len(),
            external.len()
        );
        assert_eq!(
            submitted
                .iter()
                .filter(|id| id.as_str() == Some(ids[1].as_str()))
                .count(),
            1
        );
        assert!(submitted
            .iter()
            .all(|id| id.as_str() != Some(ids[0].as_str())));
        if staged {
            assert_eq!(submitted.len(), 1);
        }
        if mode == "pre-r8" {
            assert!(external.is_empty());
        }
        assert_eq!(
            fake.inbox()
                .iter()
                .filter(|e| e.id == ids[1] && e.delivery == "passive")
                .count(),
            1
        );
    }
    let states = inspect(&daemon, &ids, &originals);
    let merged = repo.snapshot_by_message_id(&ids[0]).unwrap().unwrap();
    let inbox = fake.inbox();
    assert!(inbox.iter().all(|entry| entry.id != ids[0]));
    assert!(merged.local_inbox_receipt.is_none() && merged.external_input_receipt.is_none());
    match mode.as_str() {
        "offline" => assert_eq!(states, ["pending"; 3]),
        "codex" => {
            assert!(fake.connections() > 0);
            assert_eq!(states, ["quarantined", "pending", "pending"]);
            let err = merged.error.unwrap();
            assert_eq!(err["code"], "canonical_envelope_invalid");
            assert_eq!(err["message"], "invalid service-change notice payload");
        }
        "claude" | "staged" | "pre-r8" => {
            assert_eq!(states[0], "pending");
            let err = merged.error.unwrap();
            assert_eq!(err["code"], "external_projection_failed");
            assert_eq!(err["retryable"], true);
            assert_eq!(err["message"], "invalid service-change notice payload");
            assert_eq!(states[1], "inbox_accepted");
            assert!(inbox.iter().any(|entry| entry.id == ids[1]));
            if staged {
                assert_eq!(states[2], "pending");
            }
            if states[2] == "pending" {
                let err = repo
                    .snapshot_by_message_id(&ids[2])
                    .unwrap()
                    .unwrap()
                    .error
                    .unwrap();
                assert_eq!(err["code"], "external_projection_blocked");
                assert_eq!(err["blockedByInputId"], ids[0]);
                assert_eq!(err["attempts"], 0);
                assert!(inbox.iter().all(|entry| entry.id != ids[2]));
            } else {
                assert_eq!(states[2], "inbox_accepted");
                assert!(inbox.iter().any(|entry| entry.id == ids[2]));
            }
        }
        _ => unreachable!(),
    }
    println!(
        "fake connections={} inbox={:?}",
        fake.connections(),
        fake.inbox()
            .iter()
            .map(|e| (&e.id, &e.state))
            .collect::<Vec<_>>()
    );
    daemon.stop_all();
    for port in [daemon.port, daemon.bus_port] {
        assert!(std::net::TcpStream::connect(("127.0.0.1", port)).is_err());
    }
    drop(daemon);
    drop(sleeper);
    drop(fake);
}

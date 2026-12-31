use super::*;
use crate::agent_bus::model::{AgentBusEnvelopeKind, AgentBusMessage, AgentMessageKind};
use crate::agent_management::AgentManagementStore;
use crate::app_server::client::{AppServerClient, AppServerClientOptions, AppServerEndpoint};
use crate::management::control_plane::HumanManagementPrincipal;
use crate::management::v2::agent_bus_state::{agent_bus_message_repository, AgentBusQueuedMessage};
use crate::session::{model::CutexSessionRecord, store};
use serde_json::json;

const OWNER: &str = "cutex.11111111-1111-4111-8111-111111111111";
const MESSAGE: &str = "held-recovery-test";

fn seed() -> anyhow::Result<()> {
    let mut row = CutexSessionRecord::new(
        OWNER.into(),
        None,
        "private".into(),
        "/private".into(),
        None,
    )?;
    row.runtime_generation = 3;
    store::with_locked_session_rows(&store::cutex_sessions_path()?, |rows| {
        rows.insert_session(OWNER, row);
        rows.commit().map(drop)
    })?;
    let bus = agent_bus_message_repository()?;
    let canonical = AgentBusMessage {
        id: MESSAGE.into(),
        kind: AgentBusEnvelopeKind::Message,
        from: "sender".into(),
        to: OWNER.into(),
        from_cutex_session_id: Some("cutex.sender".into()),
        to_cutex_session_id: Some(OWNER.into()),
        content: "test".into(),
        delivery_mode: crate::agent_bus::delivery::AgentDeliveryMode::AfterTurn,
        trigger_turn: true,
        created_at_epoch_secs: 123,
        sender_kind: AgentMessageKind::Agent,
        display_source: None,
        submit_mode: None,
        control_type: None,
        control_payload: None,
        external_action_id: None,
        external_message_id: None,
    };
    bus.record_queued(AgentBusQueuedMessage {
        owner_cutex_session_id: OWNER.into(),
        message_id: MESSAGE.into(),
        from_cutex_session_id: canonical.from_cutex_session_id.clone(),
        to_cutex_session_id: OWNER.into(),
        from_runtime_agent_id: Some("sender".into()),
        to_runtime_agent_id: Some("receiver".into()),
        delivery_mode: "after_turn".into(),
        content: canonical.content.clone(),
        queued_at: chrono::Utc::now(),
        semantic_sha256: crate::role_revision::sha256_bytes(b"test").as_str().into(),
        canonical_envelope: canonical,
    })?;
    bus.freeze_external_input(OWNER, MESSAGE, |_| {
        let mut envelope: Envelope = serde_json::from_value(json!({
            "version":1,"ownerId":OWNER,"threadId":"thread","runtimeGeneration":3,
            "message":{"id":MESSAGE,"source":{"kind":"agent","id":"cutex.sender"},
                "type":"message","delivery":"after_turn","text":"test"},"semanticSha256":""
        }))?;
        envelope.semantic_sha256 = envelope.digest();
        Ok(envelope)
    })?;
    Ok(())
}

fn probe(stage: &str) -> anyhow::Result<()> {
    let authority = AgentManagementStore::open_default()?.try_lock_delivery_mutations()?;
    let session = store::try_with_session_store_lock(&store::cutex_sessions_path()?, || Ok(()))?;
    ensure!(
        authority.is_some() && session.is_some(),
        "{stage} blocked authority={} session={}",
        authority.is_none(),
        session.is_none()
    );
    Ok(())
}

// Run after staging the receipt and change log, before the final revision reads.
// The hook is thread-local to the isolated dispatcher, never a process flag.
thread_local! {
    static RACE: std::cell::Cell<&'static str> = const { std::cell::Cell::new("") };
}
pub(super) fn before_guard(receipt: Option<&RecoveryReceipt>) {
    let Some(receipt) = receipt else { return };
    match (RACE.get(), receipt.result.is_some()) {
        ("staged-generation", false) => std::thread::spawn(change_generation).join().unwrap(),
        ("retire", true) => std::thread::spawn(retire).join().unwrap(),
        _ => {}
    }
}

fn retire() {
    use crate::agent_management::{ManagedAgentRecord, ManagedAgentSpec};
    use crate::role_revision::{CutexSessionId, Rfc3339};
    let store = AgentManagementStore::open_default().unwrap();
    let _authority = store.try_lock_delivery_mutations().unwrap().unwrap();
    store
        .with_state(true, |mut s| {
            let id = CutexSessionId::new(OWNER.to_string()).unwrap();
            let stamp = Rfc3339::new("2026-10-27T00:00:00Z").unwrap();
            s.agents.insert(
                id.clone(),
                ManagedAgentRecord {
                    project_id: None,
                    created_by_director_session: None,
                    created_by_operator_session: None,
                    cutex_session_id: id,
                    native_session_id: "thread".into(),
                    spec: ManagedAgentSpec {
                        memory_injection: true,
                        name: "retired".into(),
                        cwd: "/private".into(),
                        profile: Some("test".into()),
                        runtime_backend: "host".into(),
                        model: "test".into(),
                        reasoning: "low".into(),
                        permissions: "default".into(),
                        approval_policy: "never".into(),
                        sandbox_mode: "read-only".into(),
                        groups: vec![],
                        expose_to_im: false,
                        pin: false,
                    },
                    created_at: stamp.clone(),
                    retired_at: Some(stamp),
                },
            );
            Ok((s, (), true))
        })
        .unwrap();
}

pub(super) fn assert_pinned() {
    if RACE.get() == "observe" {
        std::thread::spawn(|| {
            let store = AgentManagementStore::open_default().unwrap();
            assert!(store.try_lock_delivery_mutations().unwrap().is_none());
            assert!(store::try_with_session_store_lock(
                &store::cutex_sessions_path().unwrap(),
                || Ok(())
            )
            .unwrap()
            .is_none());
        })
        .join()
        .unwrap();
    }
}

fn dispatch(request: &RecoveryRequest, change: &'static str) -> anyhow::Result<Value> {
    let snapshot = crate::platform::lock_accounting::snapshot();
    let first = snapshot["recent"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|entry| entry["ticket"].as_u64())
        .max()
        .unwrap_or(0);
    RACE.set(change);
    let mut peer = None;
    let result = handle_with(
        &HumanManagementPrincipal::authenticated(),
        request,
        |_, owner, generation| {
            probe("connect")?;
            let binding: ExternalInputBinding = serde_json::from_value(json!({
                "version":1,"ownerId":owner,"threadId":"thread","runtimeGeneration":generation
            }))?;
            let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
            let address = listener.local_addr()?;
            peer = Some(std::thread::spawn(move || {
                let (stream, _) = listener.accept().unwrap();
                stream
                    .set_read_timeout(Some(std::time::Duration::from_secs(5)))
                    .unwrap();
                let mut ws = tungstenite::accept(stream).unwrap();
                while let Ok(tungstenite::Message::Text(text)) = ws.read() {
                    let request: Value = serde_json::from_str(text.as_ref()).unwrap();
                    if request.get("id").is_none() {
                        continue;
                    }
                    let method = request["method"].as_str().unwrap();
                    probe(method).unwrap();
                    let mut p = request["params"].clone();
                    let result = match method {
                        "initialize" => json!({"externalInputVersion":1}),
                        "thread/externalInput/status" => {
                            if change == "status" {
                                change_generation();
                            }
                            if change == "authority" {
                                AgentManagementStore::open_default()
                                    .unwrap()
                                    .with_state(true, |mut s| {
                                        s.extra.insert("authority-changed".into(), json!(true));
                                        Ok((s, (), true))
                                    })
                                    .unwrap();
                            }
                            let mut status = p["messages"][0].clone();
                            status["deliveryState"] = json!("pending");
                            status["receipt"] = Value::Null;
                            status["processing"] =
                                json!({"state":"held","attemptId":null,"reason":"interrupted"});
                            p.as_object_mut().unwrap().remove("messages");
                            p["statuses"] = json!([status]);
                            p
                        }
                        "thread/externalInput/retry" => {
                            let receipt = agent_bus_message_repository()
                                .unwrap()
                                .recovery_action(match change {
                                    "retry" => "action",
                                    "retire" => "retired",
                                    _ => "success",
                                })
                                .unwrap()
                                .unwrap();
                            assert_eq!(p["retryId"], receipt.retry_id);
                            assert!(receipt.result.is_none());
                            if change == "drop" {
                                break;
                            }
                            if change == "retry" {
                                change_generation();
                            }
                            p["disposition"] = json!("released");
                            p
                        }
                        _ => panic!("unexpected RPC {method}"),
                    };
                    if ws
                        .send(tungstenite::Message::Text(
                            json!({"id":request["id"], "result":result})
                                .to_string()
                                .into(),
                        ))
                        .is_err()
                    {
                        break;
                    }
                }
            }));
            let client = AppServerClient::connect(AppServerClientOptions::new(
                AppServerEndpoint::LoopbackWebSocket {
                    url: format!("ws://{address}/"),
                    bearer_token: None,
                },
            ))?;
            Ok(ExternalInputClient::disposal_loopback(binding, client))
        },
    );
    RACE.set("");
    if let Some(peer) = peer {
        peer.join().expect("native recovery peer panicked");
    }
    let snapshot = crate::platform::lock_accounting::snapshot();
    let thread = format!("{:?}", std::thread::current().id());
    for sample in snapshot["recent"].as_array().unwrap() {
        if sample["ticket"].as_u64().unwrap() > first
            && sample["thread"] == thread
            && sample["acquired"] == true
        {
            eprintln!(
                "recovery {change:?} {} holdNs={}",
                sample["lock"], sample["holdNs"]
            );
        }
    }
    result
}

fn change_generation() {
    store::update_session_row(&store::cutex_sessions_path().unwrap(), OWNER, |row| {
        row.runtime_generation += 1;
        Ok(())
    })
    .unwrap()
    .unwrap();
}

#[test]
fn recovery_rpcs_release_both_fences_and_revalidate() -> anyhow::Result<()> {
    // Private subprocess so neither global repository nor HOME is shared with other tests.
    if crate::config::env::var_os("CUTEX_RECOVERY_RPC_CHILD").is_none() {
        let root = std::env::temp_dir().join(format!("recovery-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root)?;
        std::fs::write(root.join(".cutex-test-private-home"), "")?;
        let output = std::process::Command::new(std::env::current_exe()?)
            .args(["--exact", "app_server::external_recovery::rpc_tests::recovery_rpcs_release_both_fences_and_revalidate", "--nocapture"])
            .env_remove("TETHYS_UNE_RECOVERY_RPC_CHILD")
            .env("CUTEX_RECOVERY_RPC_CHILD", "1").env("HOME", &root)
            .env_remove("TETHYS_UNE_TEST_PRIVATE_HOME").env("CUTEX_TEST_PRIVATE_HOME", &root).env_remove("TETHYS_UNE_HOME").env_remove("CUTEX_HOME").output()?;
        std::fs::remove_dir_all(root)?;
        ensure!(
            output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "child {} {} {}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        eprint!("{}", String::from_utf8_lossy(&output.stderr));
        return Ok(());
    }
    seed()?;
    let review = RecoveryRequest::Review {
        cutex_session_id: OWNER.into(),
        message_id: MESSAGE.into(),
    };
    let confirm = || -> anyhow::Result<_> {
        Ok(RecoveryRequest::Confirm {
            action_id: "action".into(),
            retry_id: "retry".into(),
            confirm_repeat: true,
            review: serde_json::from_value(dispatch(&review, "")?)?,
        })
    };
    let bus = agent_bus_message_repository()?;
    let before = confirm()?;
    assert!(dispatch(&before, "authority")
        .unwrap_err()
        .to_string()
        .contains("recovery authority changed"));
    assert!(bus.recovery_action("action")?.is_none());
    let next = confirm()?;
    assert!(dispatch(&next, "status")
        .unwrap_err()
        .to_string()
        .contains("recovery owner changed"));
    assert!(bus.recovery_action("action")?.is_none());
    let staged = confirm()?;
    assert!(dispatch(&staged, "staged-generation")
        .unwrap_err()
        .to_string()
        .contains("recovery owner changed"));
    assert!(bus.recovery_action("action")?.is_none());
    let last = confirm()?;
    assert!(dispatch(&last, "retry")
        .unwrap_err()
        .to_string()
        .contains("recovery owner changed"));
    assert!(bus.recovery_action("action")?.unwrap().result.is_none());
    assert!(dispatch(&last, "")
        .unwrap_err()
        .to_string()
        .contains("uncertain retry occurrence/authority changed"));
    let mut success = confirm()?;
    if let RecoveryRequest::Confirm { action_id, .. } = &mut success {
        *action_id = "success".into();
    }
    assert!(dispatch(&success, "drop").is_err());
    assert!(bus.recovery_action("success")?.unwrap().result.is_none());
    let done: RecoveryReceipt = serde_json::from_value(dispatch(&success, "observe")?)?;
    probe("committed")?;
    assert!(done.result.is_some());
    let human = HumanManagementPrincipal::authenticated();
    let replay = handle_with(&human, &success, |_, _, _| {
        panic!("completed action must not reconnect")
    })?;
    assert_eq!(replay, serde_json::to_value(&done)?);
    if let RecoveryRequest::Confirm { retry_id, .. } = &mut success {
        *retry_id = "other".into();
    }
    assert!(handle_with(&human, &success, |_, _, _| panic!(
        "conflict must not reconnect"
    ))
    .unwrap_err()
    .to_string()
    .contains("semantic conflict"));
    let mut revoked = confirm()?;
    if let RecoveryRequest::Confirm { action_id, .. } = &mut revoked {
        *action_id = "retired".into();
    }
    assert!(dispatch(&revoked, "retire")
        .unwrap_err()
        .to_string()
        .contains("recovery authority changed"));
    assert!(bus.recovery_action("retired")?.unwrap().result.is_none());
    assert!(handle_with(&human, &revoked, |_, _, _| panic!(
        "retired owner must not reconnect"
    ))
    .unwrap_err()
    .to_string()
    .contains("permanently retired"));
    Ok(())
}

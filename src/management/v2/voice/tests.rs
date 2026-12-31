use super::*;

#[test]
fn only_live_caption_voice_v2_is_advertised() {
    let resource = super::super::capabilities::capabilities_resource();
    let list = resource["featureList"].as_array().unwrap();
    assert!(list.iter().any(|f| f == "codex-voice-webrtc-v2"));
    assert_eq!(resource["features"]["codexVoiceWebrtcV2"], true);
    assert!(!list.iter().any(|f| f == "codex-voice-webrtc-v1"));
    assert!(resource["features"].get("codexVoiceWebrtcV1").is_none());
    let params = protocol::start_params("thread", "logical", "device", SDP.into());
    assert_eq!(params["disableTranscriptHistory"], true);
    assert_eq!(params["disableTurnHandoffs"], true);
    assert_eq!(params["realtimeStartInstructions"], params["prompt"]);
    assert!(params["prompt"]
        .as_str()
        .unwrap()
        .contains("conversation-only"));
}

#[test]
fn voice_lease_tracks_durable_pause_migration_and_archive() -> anyhow::Result<()> {
    use crate::session::store::{
        cutex_sessions_path, update_session_row, with_locked_session_rows,
    };
    let home = crate::config::env::var("CUTEX_TEST_PRIVATE_HOME")?;
    let id = format!("cutex.voice-{}", Uuid::new_v4());
    let path = cutex_sessions_path()?;
    let row = crate::session::model::CutexSessionRecord::new(
        id.clone(),
        Some("voice-test-thread".into()),
        crate::platform::host::current_host_name(),
        home,
        None,
    )?;
    with_locked_session_rows(&path, |rows| {
        rows.insert_session(&id, row);
        rows.commit()
    })?;
    let asks = crate::asks::store::AskStore::open_default()?;
    let check = || {
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            match ongoing_hold(&id) {
                Err(e)
                    if crate::asks::pause_admission::is_deferred(&e)
                        && Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(20));
                }
                status => break status,
            }
        }
    };
    assert_eq!(check()?, None);
    crate::asks::agent_pause::pause_in_store(&asks, &id, "owner", None, chrono::Utc::now())
        .unwrap();
    assert_eq!(check()?, Some("paused"));
    crate::asks::agent_pause::resume_in_store(&asks, &id).unwrap();
    assert_eq!(check()?, None);
    update_session_row(&path, &id, |row| {
        row.workspace_migration_id = Some(Uuid::new_v4());
        Ok(())
    })?;
    assert_eq!(check()?, Some("migrating"));
    update_session_row(&path, &id, |row| {
        row.workspace_migration_id = None;
        row.archive_state = CutexSessionArchiveState::Retired;
        Ok(())
    })?;
    assert_eq!(check()?, Some("archived"));
    with_locked_session_rows(&path, |rows| {
        rows.remove_session(&id);
        rows.commit()
    })?;
    Ok(())
}

#[test]
fn supported_pin() {
    let generic = include_str!("../schema/client-request-0.144.1-experimental.json");
    assert!(!protocol::compatible(
        &serde_json::from_str(generic).unwrap()
    ));
    if let Ok(path) = crate::config::env::var("CUTEX_TEST_VOICE_SCHEMA") {
        let path = std::path::Path::new(&path);
        let digest = crate::agent_management::file_sha256(path).unwrap();
        assert!(protocol::supports_voice(path, digest.as_str()));
        assert!(!protocol::supports_voice(path, &"a".repeat(64)));
        let mut schema: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert!(protocol::compatible(&schema));
        schema["definitions"]["v2"]["RealtimeConversationVersion"]["enum"] = json!(["v1", "v2"]);
        assert!(!protocol::compatible(&schema));
    }
    if let Ok(path) = crate::config::env::var("CUTEX_TEST_VOICE_LEGACY_SCHEMA") {
        let path = std::path::Path::new(&path);
        let digest = crate::agent_management::file_sha256(path).unwrap();
        assert!(!protocol::supports_voice(path, digest.as_str()));
    }
}

#[test]
fn voice_requires_inbound_delegation_control_and_rechecks_replaced_schema() {
    let methods = |names: &[&str]| {
        names.iter().map(|name|
        json!({"properties":{"method":{"enum":[format!("thread/realtime/{name}")]}}})).collect::<Vec<_>>()
    };
    let mut schema = json!({"definitions":{
        "ClientRequest":{"oneOf":methods(&["start","stop","list","listVoices"])},
        "ServerNotification":{"oneOf":methods(&["started","sdp","error","closed","transcript/delta","transcript/done"])},
        "v2":{
            "RealtimeConversationVersion":{"enum":["v3"]},
            "ThreadRealtimeStartTransport":{"oneOf":[{"properties":{"type":{"enum":["webrtc"]},"sdp":{"type":"string"}}}]},
            "ThreadRealtimeStartParams":{"properties":{"voiceSessionId":{},"realtimeSessionId":{},"outputModality":{},
                "includeStartupContext":{},"clientManagedHandoffs":{},"version":{},"transport":{},
                "prompt":{"type":["string","null"]},"realtimeStartInstructions":{"type":"string"},
                "delegationAckFiller":{"type":"boolean"}}}
        }
    }});
    // An otherwise V3-capable legacy server can silently ignore the new option.
    assert!(!protocol::compatible(&schema));
    let legacy = serde_json::to_vec(&schema).unwrap();
    schema["definitions"]["v2"]["ThreadRealtimeStartParams"]["properties"]["disableTurnHandoffs"] =
        json!({"type":"string"});
    assert!(!protocol::compatible(&schema));
    schema["definitions"]["v2"]["ThreadRealtimeStartParams"]["properties"]["disableTurnHandoffs"] =
        json!({"type":["boolean","null"]});
    assert!(!protocol::compatible(&schema)); // r85
    schema["definitions"]["v2"]["ThreadRealtimeStartParams"]["properties"]
        ["disableTranscriptHistory"] = json!({"type":"string"});
    assert!(!protocol::compatible(&schema));
    schema["definitions"]["v2"]["ThreadRealtimeStartParams"]["properties"]
        ["disableTranscriptHistory"] = json!({"type":["boolean","null"]});
    assert!(!protocol::compatible(&schema));
    schema["definitions"]["v2"]["ToolGateSetParams"] =
        json!({"properties":{"automaticTurnsHeld":{"type":["boolean","null"]},
            "inspectOnly":{"type":"boolean"},"expectedGateRevision":{"type":"string"}}});
    schema["definitions"]["v2"]["ToolGateSetResponse"] =
        json!({"properties":{"automaticTurnsHeld":{"type":"boolean"},"gateRevision":{"type":"string"}}});
    assert!(!protocol::compatible(&schema));
    schema["definitions"]["ClientRequest"]["oneOf"]
        .as_array_mut()
        .unwrap()
        .push(json!({"properties":{"method":{"enum":["thread/toolGate/set"]}}}));
    assert!(protocol::compatible(&schema));
    for (object,key) in [
        ("ToolGateSetParams","expectedGateRevision"),
        ("ToolGateSetParams","inspectOnly"),
        ("ToolGateSetResponse","automaticTurnsHeld"),
        ("ToolGateSetResponse","gateRevision"),
    ] {
        let mut missing = schema.clone();
        missing["definitions"]["v2"][object]["properties"][key] = Value::Null;
        assert!(!protocol::compatible(&missing));
    }
    for key in [
        "disableTurnHandoffs",
        "prompt",
        "realtimeStartInstructions",
        "delegationAckFiller",
    ] {
        let mut missing = schema.clone();
        missing["definitions"]["v2"]["ThreadRealtimeStartParams"]["properties"][key] = Value::Null;
        assert!(!protocol::compatible(&missing));
    }
    let path = std::env::temp_dir().join(format!("voice-schema-{}.json", Uuid::new_v4()));
    std::fs::write(&path, serde_json::to_vec(&schema).unwrap()).unwrap();
    let digest = crate::agent_management::file_sha256(&path).unwrap();
    assert!(protocol::supports_voice(&path, digest.as_str()));
    assert!(protocol::supports_voice(&path, digest.as_str()));
    assert!(!protocol::supports_voice(&path, &"b".repeat(64)));
    std::fs::write(&path, legacy).unwrap();
    assert!(!protocol::supports_voice(&path, digest.as_str()));
    std::fs::remove_file(path).unwrap();
}

use crate::app_server::{
    client::AppServerEvent, manager::AppServerRuntimeEventContext, protocol::RpcNotification,
};
use crate::management::server::ManagementNativeForwardError;
use std::time::{Duration, Instant};

const SDP:&str="v=0\r\no=- 1 2 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=ice-ufrag:fake\r\na=ice-pwd:fake\r\na=fingerprint:sha-256 AA:BB\r\nm=application 9 UDP/DTLS/SCTP webrtc-datachannel\r\n";

#[test]
fn narrow_input_and_no_generic_bypass() {
    let uid = Uuid::new_v4().to_string();
    let start = json!({"action":"start","runtimeGeneration":4,"sdp":SDP,"voiceSessionId":uid});
    assert!(serde_json::from_value::<Request>(start.clone()).is_ok());
    assert!(controller(uid).is_ok());
    assert_eq!(controller(Uuid::nil().to_string()), Err(INVALID));
    for key in [
        "transport",
        "threadId",
        "model",
        "version",
        "prompt",
        "voice",
        "outputModality",
        "disableTurnHandoffs",
        "disableTranscriptHistory",
        "realtimeStartInstructions",
        "delegationAckFiller",
        "clientManagedHandoffs",
        "_cutexVoiceGeneration",
    ] {
        let mut bad = start.clone();
        bad[key] = json!("injected");
        assert!(serde_json::from_value::<Request>(bad).is_err());
    }
    assert!(protocol::valid_sdp(SDP));
    for bad in [
        String::new(),
        SDP.replace("ice-pwd", "bad"),
        SDP.replace("application", "video"),
        format!("{SDP}m=video 9\r\n"),
        format!("{SDP}a=\0\r\n"),
        format!("{SDP}a={}\r\n", "a".repeat(65536)),
    ] {
        assert!(!protocol::valid_sdp(&bad));
    }
    for method in [
        "start",
        "stop",
        "list",
        "listVoices",
        "appendText",
        "appendSpeech",
        "appendAudio",
    ] {
        let envelope = json!({"requestId":"r","native":{"message":{"id":"n","method":format!("thread/realtime/{method}"),"params":{"threadId":"thread"}}}});
        assert!(super::super::native_requests::validate_native_request(
            &serde_json::to_vec(&envelope).unwrap(),
            "thread"
        )
        .is_err())
    }
    assert_eq!(session("/v2/sessions/a%2Fb/voice"), None);
    assert_eq!(session("/v2/sessions/a/voice"), Some("a".to_owned()));
}

#[test]
fn catalog_and_history_only_expose_expected_fields() {
    let voices = json!({"voices":{"v1":["cedar"],"v2":["alloy"],"v3":["echo"],"defaultV1":"cedar","defaultV2":"alloy","sdp":SDP}});
    let projected = protocol::voices(&voices).unwrap();
    assert_eq!(projected["voices"]["v3"][0], "echo");
    assert!(projected["voices"].get("sdp").is_none());
    let history = json!({"data":[
        {"position":1,"item":{"type":"frame","text":SDP}},
        {"position":2,"item":{"type":"transcriptSegment","role":"user","text":"七","key":SDP}},
        {"position":3,"item":{"type":"transcriptSegment","role":"assistant","text":SDP}}
    ],"nextCursor":"private"});
    assert_eq!(
        protocol::transcripts(&history, 3).unwrap(),
        json!({"lastPosition":3,"hasMore":true,"data":[{"position":2,"role":"user","text":"七"}]})
    );
    assert_eq!(protocol::transcripts(&history, 1), Err(FAILED));
}

fn emit(id: &str, g: u64, kind: &str, mut p: Value) {
    let ctx = AppServerRuntimeEventContext {
        cutex_session_id: id.to_string(),
        runtime_generation: g,
        thread_id: "thread".into(),
        runtime_backend: "host".into(),
        claude_account_id: None,
        full_text_item_terminal: true,
        launched_profile: None,
        launched_profile_id: None,
        usage: Default::default(),
        schema: Default::default(),
    };
    if p.get("threadId").is_none() {
        p["threadId"] = json!("thread")
    }
    let method = format!("thread/realtime/{kind}");
    let raw = json!({"method":method,"params":p});
    assert!(consume(
        &ctx,
        &AppServerEvent::Notification(RpcNotification {
            method,
            params: Some(p),
            raw
        })
    ));
}

fn fake(id: &str, msg: Value) -> std::result::Result<Value, ManagementNativeForwardError> {
    assert_eq!(msg["_cutexVoiceGeneration"], 4);
    let p = &msg["params"];
    assert_eq!(p["threadId"], "thread");
    match msg["method"].as_str().unwrap() {
        "thread/realtime/start" => {
            assert_eq!(p["version"], "v3");
            assert_eq!(p["transport"], json!({"type":"webrtc","sdp":SDP}));
            assert_eq!(p["outputModality"], "audio");
            assert_eq!(p["includeStartupContext"], false);
            assert_eq!(p["clientManagedHandoffs"], true);
            assert_eq!(p["disableTurnHandoffs"], true);
            assert_eq!(p["disableTranscriptHistory"], true);
            assert_eq!(p["delegationAckFiller"], false);
            assert_eq!(p["prompt"], p["realtimeStartInstructions"]);
            let prompt = p["prompt"].as_str().unwrap();
            assert!(prompt.contains("cannot take actions"));
            assert!(prompt.contains("send the request as a message in the chat"));
            // Unexpected delegation notifications are consumed privately.
            // The Native integration test drives the real delegation parser.
            emit(
                id,
                4,
                "itemAdded",
                json!({"item":{"type":"delegation","target":"client","content":"voice-canary"}}),
            );
            emit(
                id,
                4,
                "started",
                json!({"version":"v3","realtimeSessionId":"wrong"}),
            );
            emit(id, 4, "sdp", json!({"sdp":SDP}));
            emit(
                id,
                4,
                "started",
                json!({"version":"v3","realtimeSessionId":p["realtimeSessionId"]}),
            );
            emit(id, 3, "sdp", json!({"sdp":SDP}));
            emit(id, 4, "sdp", json!({"sdp":SDP,"threadId":"other"}));
            emit(id, 4, "sdp", json!({"sdp":SDP,"extra":"secret"}));
            emit(id, 4, "outputAudio/delta", json!({"data":"secret"}));
            emit(
                id,
                4,
                "transcript/delta",
                json!({"role":"assistant","delta":"七","extra":"secret"}),
            );
            emit(
                id,
                4,
                "transcript/done",
                json!({"role":"assistant","text":"七。"}),
            );
        }
        "thread/realtime/stop" => emit(id, 4, "closed", json!({"reason":"secret"})),
        _ => panic!("unknown method"),
    }
    Ok(json!({"result":{}}))
}

#[test]
fn session_is_fenced_and_captions_are_transient() {
    let id = Uuid::new_v4().to_string();
    let key = Uuid::new_v4().to_string();
    let start = || calls::start(fake, &id, 4, key.clone(), "thread".into(), SDP.into());
    emit(&id, 4, "sdp", json!({"sdp":SDP}));
    start().unwrap();
    assert_eq!(start(), Err(BUSY));
    assert_eq!(calls::poll(&id, 3, &key, 0, true), Err(STALE));
    assert_eq!(calls::poll(&id, 4, "other", 0, true), Err(MISMATCH));
    assert_eq!(calls::stop(&id, 4, "other"), Err(MISMATCH));
    let poll = |after| calls::poll(&id, 4, &key, after, true);
    assert_eq!(
        poll(0).unwrap(),
        json!({"events":[
            {"seq":1,"type":"started"},{"seq":2,"type":"sdp","sdp":SDP},
            {"seq":3,"type":"transcript/delta","role":"assistant","delta":"七"},
            {"seq":4,"type":"transcript/done","role":"assistant","text":"七。"}
        ]})
    );
    assert_eq!(poll(4).unwrap(), json!({"events":[]}));
    assert_eq!(poll(0), Err(Error(409, "voice_events_expired")));
    emit(&id, 4, "error", json!({"message":SDP}));
    let now = Instant::now();
    while calls::active(&id, 4) && now.elapsed() < Duration::from_secs(4) {
        std::thread::sleep(Duration::from_millis(20))
    }
    assert_eq!(
        poll(4).unwrap(),
        json!({"events":[
            {"seq":5,"type":"error","code":"voice_native_failed"},{"seq":6,"type":"closed","reason":"stopped"}
        ]})
    );
    assert_eq!(calls::stop(&id, 4, &key), Ok(json!({"accepted":true})));
}

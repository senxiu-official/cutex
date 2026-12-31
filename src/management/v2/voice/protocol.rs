//! Deliberately separate from the pinned generic 0.144.1 RPC validator.
use super::{Result, FAILED};
use crate::agent_management::{launch_file_stamp, LaunchFileStamp};
use serde_json::{json, Value};
use sha2::Digest;
use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

struct CachedPin {
    stamp: LaunchFileStamp,
    checked: Instant,
    digest: String,
    compatible: bool,
}
static PINS: LazyLock<Mutex<HashMap<std::path::PathBuf, CachedPin>>> =
    LazyLock::new(Default::default);

// The desired launch contract may already point to the *next* version.
// Only accept the protocol hash recorded at this running occurrence's launch.
pub(super) fn running_pin(
    record: &crate::session::model::CutexSessionRecord,
) -> Option<(bool, Option<String>)> {
    let binding = record.app_server_runtime.as_ref()?;
    let executable = crate::platform::process::process_executable(binding.pid).ok()?;
    let started = crate::platform::process::process_started_at(binding.pid).ok()?;
    let expected = chrono::DateTime::parse_from_rfc3339(&binding.started_at).ok()?;
    if started.timestamp() != expected.timestamp() || (cfg!(windows) && started != expected) {
        return None;
    }
    let version = crate::launch::version_registry::load_relaxed()
        .and_then(|registry| registry.runtime_version_for_pid(binding.pid));
    let path = executable
        .parent()?
        .join("codex_app_server_protocol.schemas.json");
    let supported = if path.is_file() {
        supports_voice(&path, &binding.schema_sha256)
    } else {
        // Custom deployments may keep the schema outside the binary directory.
        record
            .explicit_launch
            .as_ref()
            .and_then(|pin| crate::launch::stock::StockBundle::load_running(pin).ok())
            .is_some_and(|bundle| supports_voice(&bundle.schema.path, &binding.schema_sha256))
    };
    Some((supported, version))
}

pub(super) fn supports_voice(path: &std::path::Path, expected: &str) -> bool {
    let Some(stamp) = launch_file_stamp(path) else {
        return false;
    };
    // Same file identity and expiry policy as the launch digest memo.
    // No filesystem work or JSON decoding under the lock.
    if let Ok(pins) = PINS.lock() {
        if let Some(hit) = pins.get(path) {
            if hit.stamp == stamp && hit.checked.elapsed() < Duration::from_secs(600) {
                return hit.digest == expected && hit.compatible;
            }
        }
    }
    if !path
        .metadata()
        .is_ok_and(|m| m.is_file() && m.len() <= 8 * 1024 * 1024)
    {
        return false;
    }
    let Ok(bytes) = std::fs::read(path) else {
        return false;
    };
    if bytes.len() > 8 * 1024 * 1024 || launch_file_stamp(path).as_ref() != Some(&stamp) {
        return false;
    }
    let digest = format!("{:x}", sha2::Sha256::digest(&bytes));
    if digest != expected {
        return false;
    }
    let supported = serde_json::from_slice(&bytes).is_ok_and(|doc| compatible(&doc));
    if let Ok(mut pins) = PINS.lock() {
        if pins.len() >= 32 {
            pins.clear()
        }
        pins.insert(
            path.to_owned(),
            CachedPin {
                stamp,
                checked: Instant::now(),
                digest,
                compatible: supported,
            },
        );
    }
    supported
}

pub(super) fn compatible(schema: &Value) -> bool {
    let defs = &schema["definitions"];
    let v2 = &defs["v2"];
    let all = |key: &str, methods: &[&str]| {
        defs[key]["oneOf"].as_array().is_some_and(|cases| {
            methods.iter().all(|method| {
                cases
                    .iter()
                    .any(|case| case["properties"]["method"]["enum"][0] == *method)
            })
        })
    };
    // clientManagedHandoffs only suppresses automatic replies. Older servers
    // may still turn an inbound delegation into StartOrSteer. Fail closed.
    let accepts = |key: &str, kind: &str| {
        let ty = &v2["ThreadRealtimeStartParams"]["properties"][key]["type"];
        ty == kind
            || ty
                .as_array()
                .is_some_and(|types| types.iter().any(|t| t == kind))
    };
    let gate = |object: &str, key: &str, kind: &str| {
        let ty = &v2[object]["properties"][key]["type"];
        ty == kind || ty.as_array().is_some_and(|a| a.iter().any(|ty| ty == kind))
    };
    gate("ToolGateSetParams", "automaticTurnsHeld", "boolean")
        && gate("ToolGateSetParams", "inspectOnly", "boolean")
        && gate("ToolGateSetParams", "expectedGateRevision", "string")
        && gate("ToolGateSetResponse", "automaticTurnsHeld", "boolean")
        && gate("ToolGateSetResponse", "gateRevision", "string")
        && all("ClientRequest", &["thread/toolGate/set"])
        && accepts("disableTurnHandoffs", "boolean")
        && accepts("disableTranscriptHistory", "boolean")
        && accepts("delegationAckFiller", "boolean")
        && accepts("prompt", "string")
        && accepts("realtimeStartInstructions", "string")
        && v2["RealtimeConversationVersion"]["enum"]
            .as_array()
            .is_some_and(|a| a.iter().any(|v| v == "v3"))
        && v2["ThreadRealtimeStartTransport"]["oneOf"]
            .as_array()
            .is_some_and(|cases| {
                cases.iter().any(|c| {
                    c["properties"]["type"]["enum"][0] == "webrtc"
                        && c["properties"]["sdp"]["type"] == "string"
                })
            })
        && [
            "voiceSessionId",
            "realtimeSessionId",
            "outputModality",
            "includeStartupContext",
            "clientManagedHandoffs",
            "version",
            "transport",
        ]
        .iter()
        .all(|k| {
            v2["ThreadRealtimeStartParams"]["properties"]
                .get(*k)
                .is_some()
        })
        && all(
            "ClientRequest",
            &[
                "thread/realtime/start",
                "thread/realtime/stop",
                "thread/realtime/listVoices",
                "thread/realtime/list",
            ],
        )
        && all(
            "ServerNotification",
            &[
                "thread/realtime/started",
                "thread/realtime/sdp",
                "thread/realtime/error",
                "thread/realtime/closed",
                "thread/realtime/transcript/delta",
                "thread/realtime/transcript/done",
            ],
        )
}

pub(super) fn valid_sdp(sdp: &str) -> bool {
    if sdp.len() > 65536 || sdp.lines().next() != Some("v=0") {
        return false;
    }
    let mut audio = 0;
    let mut data = 0;
    for line in sdp.lines() {
        if line.len() > 4096
            || line.as_bytes().get(1) != Some(&b'=')
            || line.bytes().any(|b| !(32..=126).contains(&b))
        {
            return false;
        }
        if line.starts_with("m=audio ") {
            audio += 1
        } else if line.starts_with("m=application ") {
            data += 1
        } else if line.starts_with("m=") {
            return false;
        }
    }
    audio == 1
        && data == 1
        && [
            "o=",
            "s=",
            "t=",
            "a=ice-ufrag:",
            "a=ice-pwd:",
            "a=fingerprint:",
        ]
        .iter()
        .all(|key| {
            sdp.lines()
                .any(|line| line.strip_prefix(key).is_some_and(|v| !v.trim().is_empty()))
        })
}

pub(super) fn start_params(thread: &str, logical: &str, controller: &str, offer: String) -> Value {
    const PROMPT: &str = "You are a conversation-only voice assistant. Reply in the owner's language. You can only talk. You cannot take actions, use tools, change files, send messages, or delegate work. Never claim an action is underway or completed. If asked to do anything beyond conversation, say clearly that you cannot do it in this call and ask the owner to send the request as a message in the chat.";
    json!({"threadId":thread,"realtimeSessionId":logical,"voiceSessionId":controller,
        "version":"v3","outputModality":"audio","clientManagedHandoffs":true,"disableTurnHandoffs":true,
        "disableTranscriptHistory":true,"delegationAckFiller":false,
        "prompt":PROMPT,"realtimeStartInstructions":PROMPT,
        "includeStartupContext":false,"transport":{"type":"webrtc","sdp":offer}})
}

pub(super) fn voices(result: &Value) -> Result<Value> {
    let catalog = &result["voices"];
    let valid = |name: &Value| {
        name.as_str().is_some_and(|s| {
            !s.is_empty() && s.len() <= 32 && s.bytes().all(|b| b.is_ascii_lowercase())
        })
    };
    let mut safe = json!({});
    for key in ["v1", "v2", "v3"] {
        if key == "v3" && catalog.get(key).is_none() {
            continue;
        }
        let list = catalog[key].as_array().ok_or(FAILED)?;
        if list.len() > 128 || !list.iter().all(valid) {
            return Err(FAILED);
        }
        safe[key] = catalog[key].clone();
    }
    for key in ["defaultV1", "defaultV2"] {
        if !valid(&catalog[key]) {
            return Err(FAILED);
        }
        safe[key] = catalog[key].clone();
    }
    Ok(json!({"voices":safe}))
}

pub(super) fn caption<'a>(source: &'a Value, field: &str) -> Option<(&'a str, &'a str)> {
    let role = source["role"].as_str()?;
    let text = source[field].as_str()?;
    if !matches!(role, "assistant" | "user") || text.len() > 16384 {
        return None;
    }
    let lower = text.to_ascii_lowercase();
    if [
        "a=ice-",
        "a=candidate:",
        "a=fingerprint:",
        "m=audio ",
        "v=0\r",
        "v=0\n",
        "turn:",
        "stun:",
    ]
    .iter()
    .any(|marker| lower.contains(marker))
    {
        return None;
    }
    Some((role, text))
}

// Native list also contains frames, prompts, tool and handoff metadata.
// Expose only transcript segments and the numeric position for the next read.
pub(super) fn transcripts(result: &Value, limit: u32) -> Result<Value> {
    let rows = result["data"]
        .as_array()
        .filter(|rows| rows.len() <= limit as usize)
        .ok_or(FAILED)?;
    let mut data = vec![];
    let mut last = None;
    for entry in rows {
        let position = entry["position"].as_u64().ok_or(FAILED)?;
        last = Some(position);
        let item = &entry["item"];
        if item["type"] == "transcriptSegment" {
            if let Some((role, text)) = caption(item, "text") {
                data.push(json!({"position":position,"role":role,"text":text}));
            }
        }
    }
    Ok(json!({"data":data,"lastPosition":last,"hasMore":result["nextCursor"].is_string()}))
}

//! Claude r8 native external-input routing. The native envelope is frozen before
//! sending; pending acceptance and context persistence remain separate facts.
//! Legacy ids are reconciled before migration and never resubmitted under a new
//! identity. Asks retain their legacy metadata-bearing submit/status surface.
use anyhow::{ensure, Context};
use serde_json::{json, Value};

use cutex::app_server::client::{AppServerClientError, AppServerHandle};
use cutex::app_server::external_input::{
    Delivery, DeliveryState, Envelope, ImageCapability, Message, Response, Source, Status,
};
use cutex::launch::stock::ExternalInputBinding;

pub(crate) fn offers_native(capabilities: &Value) -> bool {
    capabilities["externalInputVersion"] == 1
        && capabilities["externalInputVersions"]
            .as_array()
            .is_some_and(|versions| versions.contains(&json!(2)))
        && capabilities["externalInputDeliveries"]
            .as_array()
            .is_some_and(|deliveries| {
                ["after_turn", "passive"]
                    .iter()
                    .all(|mode| deliveries.iter().any(|value| value.as_str() == Some(*mode)))
            })
}

pub(crate) fn offers_controls(capabilities: &Value) -> bool {
    offers_native(capabilities)
        && capabilities["externalInputControlVersion"]
            .as_u64()
            .is_some_and(|version| version >= 1)
}

pub(crate) fn offers_soon(capabilities: &Value) -> bool {
    cutex::agent_bus::busy_delivery::claude_soon(capabilities)
}

pub(crate) fn binding_params(owner: &str, thread: &str, generation: u64) -> Value {
    json!({"version": 1, "ownerId": owner, "threadId": thread, "runtimeGeneration": generation})
}

pub(crate) fn envelope(
    owner: &str,
    thread: &str,
    generation: u64,
    legacy: &Value,
) -> anyhow::Result<Envelope> {
    envelope_for_runtime(owner, thread, generation, legacy, None)
}

pub(crate) fn envelope_for_runtime(owner:&str,thread:&str,generation:u64,legacy:&Value,initialize:Option<&Value>)->anyhow::Result<Envelope>{
    // An Agent Management start / notice: the Codex native envelope's v1
    // shape (service source, no view).
    let management = matches!(legacy["eventType"].as_str(), Some("management_start" | "management_notice"))
        && legacy["source"]["kind"] == "service"
        && legacy["source"]["id"] == cutex::agent_management::AGENT_MANAGEMENT_SYSTEM_SENDER
        && legacy.get("view").is_none();
    let rename_notice=legacy["eventType"]==cutex::agent_bus::rename_notice::EVENT_TYPE
        &&legacy["source"]["kind"]=="service"
        &&legacy["source"]["id"]==cutex::agent_bus::rename_notice::SOURCE_ID
        &&legacy["metadata"]["deliveryMode"]=="passive"&&legacy.get("view").is_none();
    let service_change = legacy["eventType"] == cutex::services::change_notice::EVENT
        && legacy["source"]["kind"] == "service" && legacy["source"]["id"] == cutex::services::change_notice::SOURCE
        && matches!(legacy["metadata"]["deliveryMode"].as_str(), Some("passive" | "after-turn" | "soon"))
        && legacy.get("view").is_none();
    let operation_notice = legacy["eventType"] == cutex::agent_bus::operation_notices::EVENT_TYPE
        && legacy["source"]["kind"] == "service"
        && legacy["source"]["id"] == cutex::agent_bus::operation_notices::SOURCE
        && legacy["metadata"]["deliveryMode"] == "passive";
    let quota_notice = legacy["eventType"] == cutex::agent_bus::quota_notice::EVENT
        && legacy["source"]["kind"] == "service"
        && legacy["source"]["id"] == cutex::agent_bus::quota_notice::SOURCE
        && legacy["metadata"]["deliveryMode"] == "passive";
    let artifact_notice = legacy["eventType"] == cutex::artifacts::version_notices::EVENT
        && legacy["source"]["kind"] == "service"
        && legacy["source"]["id"] == cutex::artifacts::version_notices::SOURCE
        && legacy["metadata"]["deliveryMode"] == "passive" && legacy.get("view").is_none();
    use cutex::personal_assistants::crosshost_notice;
    let crosshost_notice = legacy["eventType"] == crosshost_notice::EVENT_TYPE
        && legacy["source"]["kind"] == "service"
        && legacy["source"]["id"] == crosshost_notice::SOURCE
        && legacy["metadata"]["deliveryMode"] == "after-turn";
    use cutex::management::v2::incoming_review::{REPLAY_EVENT, REPLAY_SOURCE, REPLAY_VIEW};
    let incoming_replay = legacy["eventType"] == REPLAY_EVENT
        && legacy["source"]["kind"] == "service"
        && legacy["source"]["id"] == REPLAY_SOURCE
        && legacy["metadata"]["deliveryMode"] == "soon"
        && legacy["view"]["schema"] == REPLAY_VIEW;
    let service_without_view = management || rename_notice || service_change
        || (operation_notice && legacy.get("view").is_none())
        || (quota_notice && legacy.get("view").is_none()) || artifact_notice
        || (crosshost_notice && legacy.get("view").is_none());
    ensure!(
        legacy["threadId"] == thread
            && (legacy["eventType"] == "agent_message"
                || (legacy["eventType"] == cutex::agent_bus::peer_tell::EVENT_TYPE
                    && legacy["source"]["kind"] == "service"
                    && legacy["source"]["id"] == cutex::agent_bus::peer_tell::SOURCE_ID
                    // A note is passive; a cross-host wake (control type
                    // cutex.peer.tell.v2, checked by peer_tell::model_text)
                    // is after-turn, or soon when read at a busy step.
                    && matches!(
                        legacy["metadata"]["deliveryMode"].as_str(),
                        Some("passive" | "after-turn" | "soon")
                    ))
                || (legacy["eventType"] == cutex::agent_bus::claude_task::EVENT_TYPE
                    && legacy["source"]["kind"] == "service"
                    && legacy["source"]["id"] == cutex::agent_bus::claude_task::SOURCE_ID
                    // A typed after-continue companion is a private note
                    // carried by another turn. Ordinary task notices wake.
                    && (matches!(
                        legacy["metadata"]["deliveryMode"].as_str(),
                        Some("after-turn" | "soon")
                    ) || (legacy["metadata"]["deliveryMode"] == "passive"
                        && legacy["metadata"]["continuationCompanion"] == true
                        && legacy["view"]["schema"] == cutex::agent_bus::claude_task::VIEW_SCHEMA)))
                || (legacy["eventType"] == "alarm"
                    && legacy["source"]["kind"] == "service"
                    && legacy["source"]["id"] == cutex::agent_bus::alarms::ALARM_SYSTEM_SENDER
                    // After-turn; `soon` only for an approval decision notice
                    // read at a busy step (023; claude_runtime checks the kind).
                    && matches!(
                        legacy["metadata"]["deliveryMode"].as_str(),
                        Some("after-turn" | "soon")
                    ))
                || (operation_notice && legacy["view"]["schema"] == cutex::agent_bus::operation_notices::CONTROL
                    && legacy["view"]["data"]["code"] == cutex::agent_bus::operation_notices::EVENT_TYPE)
                || (quota_notice && legacy["view"]["schema"] == cutex::agent_bus::quota_notice::VIEW_SCHEMA
                    && legacy["view"]["data"]["code"] == cutex::agent_bus::quota_notice::EVENT)
                || (crosshost_notice && legacy["view"]["schema"] == crosshost_notice::VIEW_SCHEMA
                    && legacy["view"]["data"]["code"] == crosshost_notice::EVENT_TYPE)
                || incoming_replay || service_without_view),
        "unsupported Claude external input projection"
    );
    let mut value = Envelope {
        version: if service_without_view { 1 } else { 2 },
        owner_id: owner.into(),
        thread_id: thread.into(),
        runtime_generation: generation,
        message: Message { images:vec![],
            id: legacy["messageId"]
                .as_str()
                .context("message id missing")?
                .into(),
            source: serde_json::from_value::<Source>(legacy["source"].clone())?,
            event_type: legacy["eventType"]
                .as_str()
                .context("message type missing")?
                .into(),
            delivery: match legacy
                .pointer("/metadata/deliveryMode")
                .and_then(Value::as_str)
            {
                Some("passive") => Delivery::Passive,
                Some("after-turn") => Delivery::AfterTurn,
                Some("soon") => Delivery::Soon,
                _ => anyhow::bail!("unsupported Claude agent-message delivery"),
            },
            text: legacy["text"]
                .as_str()
                .context("message text missing")?
                .into(),
        },
        view: if service_without_view {
            None
        } else {
            Some(serde_json::from_value(
                legacy
                    .get("view")
                    .context("agent message view missing")?
                    .clone(),
            )?)
        },
        semantic_sha256: String::new(),
    };
    if let Some(raw)=legacy.pointer("/view/data/ownerImageRefs"){
        let refs:Vec<String>=serde_json::from_value(raw.clone())?;
        cutex::management::v2::owner_images::project_to_envelope(
            &mut value, &refs, ImageCapability::from_adapter_initialize(initialize),
        )?;
    }
    value.semantic_sha256 = value.digest();
    value.validate()?;
    Ok(value)
}

fn validate_status(raw: Value, envelope: &Envelope, generation: u64) -> anyhow::Result<Status> {
    envelope.validate()?;
    let response: Response = serde_json::from_value(raw)?;
    response.validate(
        &ExternalInputBinding {
            version: 1,
            owner_id: envelope.owner_id.clone(),
            thread_id: envelope.thread_id.clone(),
            runtime_generation: generation,
            canonical_byte_limit: Default::default(),
        },
        &[envelope.key()],
    )?;
    response
        .statuses
        .into_iter()
        .next()
        .context("external input status absent")
}

pub(crate) fn status(
    handle: &AppServerHandle,
    envelope: &Envelope,
    generation: u64,
) -> anyhow::Result<Status> {
    let mut params = binding_params(&envelope.owner_id, &envelope.thread_id, generation);
    params["messages"] = json!([envelope.key()]);
    let result = (|| validate_status(handle.request("thread/externalInput/status", params)?, envelope, generation))();
    if let Err(error) = &result {
        // Read failures are diagnostics, never evidence that a frozen input
        // was absent. Retain the exact source/native attempt association.
        let diagnostic = (|| -> anyhow::Result<()> {
            let repository = cutex::management::v2::agent_bus_state::agent_bus_message_repository()?;
            if let Some(source) = repository.source_id_for_native(&envelope.owner_id, &envelope.message.id)? {
                repository.record_note_attempt_kind(&envelope.owner_id, &source, "nativeStatus", Some(&format!("{error:#}")), "nativeReconciliation")?;
            }
            Ok(())
        })();
        if let Err(diagnostic) = diagnostic { eprintln!("Claude note status diagnostic: {diagnostic:#}"); }
    }
    result
}

/// `thread/externalInput/returnCarries`. Only a status that could still mean
/// "never read" is worth asking about (a carrier the runtime reports dropped,
/// or a lost answer to an earlier call). `true`: the runtime proved its carrier
/// steer never read and no longer has it.
pub(crate) fn may_be_returned(status: &Status) -> bool {
    use cutex::app_server::external_input::{HoldReason, ProcessingState};
    status.receipt.is_none() && match status.processing.state {
        ProcessingState::Held => status.processing.reason == Some(HoldReason::Interrupted),
        ProcessingState::None => status.delivery_state == DeliveryState::Unknown,
        _ => false,
    }
}

pub(crate) fn return_carry(handle: &AppServerHandle, envelope: &Envelope, generation: u64) -> anyhow::Result<bool> {
    let mut params = binding_params(&envelope.owner_id, &envelope.thread_id, generation);
    params["messages"] = json!([envelope.key()]);
    let response = handle.request("thread/externalInput/returnCarries", params)?;
    anyhow::ensure!(response["ownerId"] == envelope.owner_id.as_str() && response["threadId"] == envelope.thread_id.as_str()
        && response["runtimeGeneration"] == generation, "returnCarries answered another binding");
    Ok(response["returned"].as_array().is_some_and(|returned| returned.iter().any(|id| id == envelope.message.id.as_str())))
}

pub(crate) fn persisted_turn(status: &Status) -> Option<&str> {
    (status.delivery_state == DeliveryState::ContextPersisted)
        .then(|| {
            status
                .receipt
                .as_ref()
                .map(|receipt| receipt.turn_id.as_str())
        })
        .flatten()
}

/// Only the adapter's explicit not-found response permits choosing a new route.
/// Timeout, disconnect, and all other failures are never interpreted as absence.
pub(crate) fn legacy_receipt(
    result: Result<Value, AppServerClientError>,
) -> anyhow::Result<Option<Value>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(AppServerClientError::Rpc(error)) if error.code == -32004 => Ok(None),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn submit(
    handle: &AppServerHandle,
    envelope: &Envelope,
    generation: u64,
) -> anyhow::Result<Value> {
    submit_with(
        |method, params| handle.request(method, params),
        envelope,
        generation,
    )
}

fn submit_with(
    mut request: impl FnMut(&str, Value) -> Result<Value, AppServerClientError>,
    envelope: &Envelope,
    generation: u64,
) -> anyhow::Result<Value> {
    envelope.validate()?;
    let mut params = serde_json::to_value(envelope)?;
    params["runtimeGeneration"] = json!(generation);
    let status = validate_status(
        request("thread/externalInput/submit", params)?,
        envelope,
        generation,
    )?;
    ensure!(
        matches!(
            status.delivery_state,
            DeliveryState::Pending | DeliveryState::ContextPersisted
        ),
        "native input was not accepted: {:?}; preserve its frozen identity for reconciliation",
        status.delivery_state
    );
    // Native pending is not a context receipt. Read the actual adapter durable
    // inbox receipt, keeping the repository's established acceptance semantics.
    let mut local = request(
        "claude/input/status",
        json!({"threadId": envelope.thread_id, "messageId": envelope.message.id}),
    )?;
    ensure!(
        local["threadId"] == envelope.thread_id
            && local["messageId"] == envelope.message.id
            && local["durable"] == true
            && local["receiptScope"] == "local-inbox",
        "invalid Claude local inbox receipt"
    );
    local["nativeExternalInput"] = serde_json::to_value(envelope)?;
    Ok(local)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cutex::app_server::external_input::Receipt;
    use cutex::app_server::protocol::RpcError;

    fn sample() -> Envelope {
        envelope("owner", "thread", 7, &json!({
            "threadId": "thread", "messageId": "message", "source": {"kind": "service", "id": "service-id"},
            "eventType": "agent_message", "text": "hello\n世界", "metadata": {"deliveryMode": "after-turn"},
            "view": {"schema": "test.v1", "data": {"a": "🦀\n", "z": [true, null, 7]}}
        })).unwrap()
    }

    fn response(envelope: &Envelope) -> Value {
        json!({"version": 1, "ownerId": envelope.owner_id, "threadId": envelope.thread_id, "runtimeGeneration": 7,
            "statuses": [{"messageId": envelope.message.id, "semanticSha256": envelope.semantic_sha256,
                "deliveryState": "pending", "receipt": null,
                "processing": {"state": "pending", "attemptId": null, "reason": null}}]})
    }

    #[test]
    fn operation_notice_preserves_legacy_v1_and_only_admits_matching_passive_views() {
        use cutex::agent_bus::operation_notices::{CONTROL, EVENT_TYPE, SOURCE};
        let mut legacy = json!({"threadId":"thread","messageId":"operation-1",
            "source":{"kind":"service","id":SOURCE},"eventType":EVENT_TYPE,
            "text":"旧记录", "metadata":{"deliveryMode":"passive"}});
        let old = envelope("owner", "thread", 7, &legacy).unwrap();
        assert_eq!(old.version, 1);
        assert!(old.view.is_none());
        assert_eq!(old.message.text, "旧记录");
        legacy["text"] = json!("The owner restarted member Example.");
        legacy["view"] = json!({"schema": CONTROL, "data": {"code": EVENT_TYPE}});
        let current = envelope("owner", "thread", 7, &legacy).unwrap();
        assert_eq!(current.version, 2);
        assert_eq!(current.message.delivery, Delivery::Passive);
        assert_eq!(current.view.unwrap().schema, CONTROL);
        for (pointer, wrong) in [("/metadata/deliveryMode", "soon"), ("/source/id", "fake"),
                ("/view/schema", "bad.v1"), ("/view/data/code", "wrong")] {
            let mut changed = legacy.clone();
            *changed.pointer_mut(pointer).unwrap() = json!(wrong);
            assert!(envelope("owner", "thread", 7, &changed).is_err(), "{pointer}");
        }
    }

    #[test]
    fn crosshost_notice_native_uses_a_service_event_with_or_without_a_view() {
        use cutex::personal_assistants::crosshost_notice::{EVENT_TYPE, SOURCE, VIEW_SCHEMA};
        let mut payload = json!({"threadId":"thread","messageId":"alarm-crosshost-fixture",
            "source":{"kind":"service","id":SOURCE},"eventType":EVENT_TYPE,
            "text":"Message Type: PERSONAL_ASSISTANT_CROSS_HOST_NOTICE\nPayload:\n{}",
            "metadata":{"deliveryMode":"after-turn"},
            "view":{"schema":VIEW_SCHEMA,"data":{"code":EVENT_TYPE,"kind":"remoteDirectorResponse",
                "requestId":"dr-demo","body":"已提交","state":"completed","response":"report",
                "source":{"role":"director","instanceId":"ci-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","hostLabel":"host-b",
                    "sessionId":"cutex.00000000-0000-0000-0000-00000000000b","displayName":"Lead"}}}});
        let current = envelope("owner", "thread", 7, &payload).unwrap();
        assert_eq!(current.version, 2);
        assert_eq!(current.message.event_type, EVENT_TYPE);
        assert_eq!(current.message.source.id, SOURCE);
        assert_eq!(current.message.delivery, Delivery::AfterTurn);
        assert_eq!(serde_json::to_value(current.view.unwrap()).unwrap(), payload["view"]);
        let mut spoof = payload.clone();
        spoof["source"]["id"] = json!("Cutex Alarm");
        assert!(envelope("owner", "thread", 7, &spoof).is_err());
        payload.as_object_mut().unwrap().remove("view");
        let legacy = envelope("owner", "thread", 7, &payload).unwrap();
        assert_eq!(legacy.version, 1);
        assert_eq!(legacy.message.event_type, EVENT_TYPE);
        assert!(legacy.view.is_none());
    }

    #[test]
    fn alarm_native_submit_keeps_system_source_and_pending_is_only_local_acceptance() {
        let payload = json!({"threadId":"thread","messageId":"alarm-test",
            "source":{"kind":"service","id":"Cutex Alarm"},"eventType":"alarm",
            "text":"Message Type: ALARM\nPayload:\nreminder", "metadata":{"deliveryMode":"after-turn"},
            "view":{"schema":cutex::agent_bus::alarms::ALARM_VIEW_SCHEMA,"data":{"sourceName":"Cutex Alarm"}}});
        let envelope = envelope("owner", "thread", 7, &payload).unwrap();
        let receipt = submit_with(|method, params| {
            Ok(if method == "thread/externalInput/submit" {
                assert_eq!(params["message"]["source"], json!({"kind":"service","id":"Cutex Alarm"}));
                assert_eq!(params["message"]["type"], "alarm");
                assert_eq!(params["message"]["delivery"], "after_turn");
                response(&envelope)
            } else {
                assert_eq!(method, "claude/input/status");
                assert_eq!(params["messageId"], "alarm-test");
                json!({"threadId":"thread","messageId":"alarm-test","durable":true,"receiptScope":"local-inbox","state":"queued"})
            })
        }, &envelope, 7).unwrap();
        assert_eq!(receipt["state"], "queued");
        assert!(receipt.get("receipt").is_none());
        let mut forged = payload.clone();
        forged["source"]["kind"] = json!("agent");
        assert!(super::envelope("owner", "thread", 7, &forged).is_err());
        // 023: an approval notice read at a busy step is frozen `soon`; no other mode.
        let mut soon = payload.clone();
        soon["metadata"]["deliveryMode"] = json!("soon");
        assert_eq!(super::envelope("owner", "thread", 7, &soon).unwrap().message.delivery,
            cutex::app_server::external_input::Delivery::Soon);
        let mut passive = payload;
        passive["metadata"]["deliveryMode"] = json!("passive");
        assert!(super::envelope("owner", "thread", 7, &passive).is_err());
    }

    #[test]
    fn incoming_review_replay_is_a_typed_soon_service_input() {
        use cutex::management::v2::incoming_review::{REPLAY_EVENT, REPLAY_SOURCE, REPLAY_VIEW};
        let payload = json!({
            "threadId": "thread", "messageId": "replayed-input", "eventType": REPLAY_EVENT,
            "source": {"kind": "service", "id": REPLAY_SOURCE}, "metadata": {"deliveryMode": "soon"},
            "text": "Message Type: INCOMING_REVIEW_REPLAY\nOriginal and owner note",
            "view": {"schema": REPLAY_VIEW, "data": {"originalInputId": "original-id",
                "note": {"label": "Owner note", "author": "Owner", "text": "Review note"}}}
        });
        let replay = envelope("owner", "thread", 7, &payload).unwrap();
        assert_eq!(replay.version, 2);
        assert_eq!(replay.message.delivery, Delivery::Soon);
        assert_eq!(replay.message.event_type, REPLAY_EVENT);
        assert_eq!(replay.message.source.id, REPLAY_SOURCE);
        assert_eq!(serde_json::to_value(replay.view).unwrap(), payload["view"]);
        for (path, wrong) in [
            ("/source/id", json!("other-service")), ("/source/kind", json!("agent")),
            ("/metadata/deliveryMode", json!("passive")), ("/view/schema", json!("other.v1")),
        ] {
            let mut mismatched = payload.clone();
            *mismatched.pointer_mut(path).unwrap() = wrong;
            assert!(envelope("owner", "thread", 7, &mismatched).is_err(), "{path}");
        }
    }

    /// A cross-host note is passive; a cross-host wake (cutex.peer.tell.v2)
    /// is after-turn, or soon when read at a busy recipient's next step.
    #[test]
    fn peer_message_accepts_note_and_wake_deliveries() {
        let payload = |mode: &str| json!({"threadId":"thread","messageId":"ptell-1",
            "source":{"kind":"service","id":cutex::agent_bus::peer_tell::SOURCE_ID},
            "eventType":cutex::agent_bus::peer_tell::EVENT_TYPE,"text":"Message Type: MESSAGE",
            "metadata":{"sourceName":"worker@alpha","deliveryMode":mode},
            "view":{"schema":cutex::agent_bus::peer_tell::VIEW_SCHEMA,"data":{"senderName":"worker@alpha"}}});
        for (mode, delivery) in [("passive", Delivery::Passive), ("after-turn", Delivery::AfterTurn), ("soon", Delivery::Soon)] {
            assert_eq!(envelope("owner", "thread", 7, &payload(mode)).unwrap().message.delivery, delivery);
        }
        let mut forged = payload("after-turn");
        forged["source"]["kind"] = json!("agent");
        assert!(envelope("owner", "thread", 7, &forged).is_err());
    }

    #[test]
    fn agent_management_input_is_a_v1_service_envelope_without_a_view() {
        let sender = cutex::agent_management::AGENT_MANAGEMENT_SYSTEM_SENDER;
        let payload = |event: &str, mode: &str| json!({"threadId":"thread","messageId":"bus-start-1",
            "source":{"kind":"service","id":sender},"eventType":event,
            "text":"Requested by Director: cutex.d\nAction: follow the explicit start instructions.\nInstructions:\nGo",
            "metadata":{"sourceName":"Cutex Agent Management","deliveryMode":mode}});
        for (event, mode, delivery) in [("management_start", "after-turn", Delivery::AfterTurn),
            ("management_notice", "passive", Delivery::Passive)] {
            let value = envelope("owner", "thread", 7, &payload(event, mode)).unwrap();
            assert_eq!((value.version, value.view.is_none()), (1, true));
            assert_eq!(value.message.delivery, delivery);
            assert_eq!(value.message.source.id, sender);
            assert_eq!(value.message.event_type, event);
        }
        // Another source, an agent source, or another event type is refused.
        let mut forged = payload("management_start", "after-turn");
        forged["source"]["id"] = json!("someone");
        assert!(envelope("owner", "thread", 7, &forged).is_err());
        let mut agent = payload("management_start", "after-turn");
        agent["source"]["kind"] = json!("agent");
        assert!(envelope("owner", "thread", 7, &agent).is_err());
        assert!(envelope("owner", "thread", 7, &payload("management_other", "after-turn")).is_err());
    }

    #[test]
    fn service_change_ingress_preserves_passive_and_unregister_delivery() {
        for (label, expected) in [("passive", Delivery::Passive), ("after-turn", Delivery::AfterTurn)] {
            let params = json!({"threadId":"thread","messageId":"service-change-fixture",
                "source":{"kind":"service","id":cutex::services::change_notice::SOURCE},
                "eventType":cutex::services::change_notice::EVENT,"text":"fixture",
                "metadata":{"deliveryMode":label}});
            let envelope = envelope("owner", "thread", 1, &params).unwrap();
            assert_eq!(envelope.message.delivery, expected);
            assert_eq!(envelope.message.source.id, cutex::services::change_notice::SOURCE);
            assert!(envelope.view.is_none());
        }
    }

    #[test]
    fn formal_name_notice_is_passive_service_v1_and_never_a_wake() {
        let payload=json!({"threadId":"thread","messageId":"rename-event",
            "source":{"kind":"service","id":cutex::agent_bus::rename_notice::SOURCE_ID},
            "eventType":cutex::agent_bus::rename_notice::EVENT_TYPE,"text":"The owner renamed A to B.",
            "metadata":{"cutexSessionId":"owner","deliveryMode":"passive"}});
        let value=envelope("owner","thread",7,&payload).unwrap();
        assert_eq!(value.version,1);assert!(value.view.is_none());
        assert_eq!(value.message.delivery,Delivery::Passive);
        assert_eq!(value.message.source.kind,cutex::app_server::external_input::SourceKind::Service);
        for mode in ["after-turn","soon"] {
            let mut forged=payload.clone();forged["metadata"]["deliveryMode"]=json!(mode);
            assert!(envelope("owner","thread",7,&forged).is_err());
        }
        let mut forged=payload.clone();forged["source"]["kind"]=json!("agent");
        assert!(envelope("owner","thread",7,&forged).is_err());
        let mut forged=payload;forged["source"]["id"]=json!("someone else");
        assert!(envelope("owner","thread",7,&forged).is_err());
    }

    #[test]
    fn native_capability_is_explicit_and_reference_digest_matches_python() {
        assert!(!offers_native(
            &json!({"input": {"version": 1, "views": true}})
        ));
        let cap = json!({"externalInputVersion": 1, "externalInputVersions": [1,2],
            "externalInputDeliveries": ["after_turn", "passive"], "externalInputControlVersion": 1});
        assert!(offers_native(&cap) && offers_controls(&cap));
        let mut envelope = sample();
        envelope.message.event_type = "opaque.v1".into();
        envelope.semantic_sha256 = envelope.digest();
        assert_eq!(
            envelope.semantic_sha256,
            "871d2fc606fe6d2230e1c3cfc63c2f568f2105a214e6bf2668bf6ecfa2e0f05c"
        );
        envelope.runtime_generation += 1;
        assert_eq!(envelope.digest(), envelope.semantic_sha256);
    }

    #[test]
    fn pending_is_not_delivered_and_receipt_binding_is_verified() {
        let envelope = sample();
        let pending = response(&envelope);
        assert!(persisted_turn(&validate_status(pending.clone(), &envelope, 7).unwrap()).is_none());
        assert!(validate_status(pending.clone(), &envelope, 8).is_err());
        let mut wrong = pending.clone();
        wrong["statuses"][0]["semanticSha256"] = json!("0".repeat(64));
        assert!(validate_status(wrong, &envelope, 7).is_err());
        let mut receipt = Receipt {
            schema: "codex.external-input-receipt.v1".into(),
            receipt_id: String::new(),
            owner_id: "owner".into(),
            thread_id: "thread".into(),
            message_id: "message".into(),
            semantic_sha256: envelope.semantic_sha256.clone(),
            response_item_id: "message".into(),
            turn_id: "turn".into(),
            ordinal: 1,
        };
        receipt.receipt_id = receipt.digest_id();
        let mut persisted = pending;
        persisted["statuses"][0]["deliveryState"] = json!("context_persisted");
        persisted["statuses"][0]["receipt"] = json!(receipt);
        assert_eq!(
            persisted_turn(&validate_status(persisted.clone(), &envelope, 7).unwrap()),
            Some("turn")
        );
        persisted["statuses"][0]["receipt"]["ownerId"] = json!("wrong");
        assert!(validate_status(persisted, &envelope, 7).is_err());
    }

    #[test]
    fn old_accepted_ids_and_transport_uncertainty_never_become_absence() {
        let old = json!({"threadId": "thread", "messageId": "message", "durable": true, "receiptScope": "local-inbox"});
        assert_eq!(legacy_receipt(Ok(old.clone())).unwrap(), Some(old));
        assert!(legacy_receipt(Err(AppServerClientError::Rpc(RpcError {
            code: -32004,
            message: "input not found".into(),
            data: None
        })))
        .unwrap()
        .is_none());
        assert!(legacy_receipt(Err(AppServerClientError::Timeout {
            method: "claude/input/status".into()
        }))
        .is_err());
    }

    #[test]
    fn accepted_pending_uses_real_local_receipt_without_context_claim() {
        let envelope = sample();
        let mut called = Vec::new();
        let local = submit_with(
            |method, _| {
                called.push(method.to_string());
                Ok(if method == "thread/externalInput/submit" {
                    response(&envelope)
                } else {
                    json!({"threadId": "thread", "messageId": "message", "durable": true,
                    "receiptScope": "local-inbox", "state": "queued", "turnId": "local-turn"})
                })
            },
            &envelope,
            7,
        )
        .unwrap();
        assert_eq!(
            called,
            ["thread/externalInput/submit", "claude/input/status"]
        );
        assert_eq!(local["state"], "queued");
        assert_eq!(
            local["nativeExternalInput"]["semanticSha256"],
            envelope.semantic_sha256
        );
        assert!(local.get("receipt").is_none());
    }
}

//! Presentation of a PA request handoff. The durable alarm is a transport
//! for the wake; the structured notice carries the verified remote identity.
use crate::{
    agent_bus::{alarms::Alarm, routing::is_full_durable_cutex_session_id},
    app_server::external_input::view::StructuredView,
    peers::{self, store::Peer},
};
use anyhow::{ensure, Result};
use serde::Serialize;
use serde_json::{json, Value};

pub const SOURCE: &str = "cutex-personal-assistants";
pub const EVENT_TYPE: &str = "personal_assistant_cross_host_notice";
pub const VIEW_SCHEMA: &str = "cutex.personal-assistant-cross-host-notice.v1";

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) enum Role {
    PersonalAssistant,
    Director,
    Service,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Source<'a> {
    role: Role,
    #[serde(skip_serializing_if = "Option::is_none")]
    instance_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    host_label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    display_name: Option<String>,
}

pub(super) fn display_name(name: &str) -> Option<String> {
    let sanitized = peers::wire::sanitize_name(name);
    (!sanitized.is_empty()).then_some(sanitized)
}

fn remote_instance(id: &str) -> bool {
    peers::valid_id(id) && !id.eq_ignore_ascii_case(&peers::instance_id())
}

impl<'a> Source<'a> {
    pub(super) fn remote(peer: &'a Peer, actor: Option<(Role, &'a str, Option<&str>)>) -> Self {
        let instance_id = Some(peer.peer_id.as_str()).filter(|id| remote_instance(id));
        let actor = actor.filter(|(_, session, _)| {
            instance_id.is_some() && is_full_durable_cutex_session_id(session)
        });
        Self {
            role: actor.map_or(Role::Service, |(role, _, _)| role),
            instance_id,
            host_label: instance_id.and_then(|_| display_name(&peer.label)),
            session_id: actor.map(|(_, session, _)| session),
            display_name: actor.and_then(|(_, _, name)| name.and_then(display_name)),
        }
    }
}

fn valid_source(data: &Value) -> bool {
    let remote = data["instanceId"].as_str().is_some_and(remote_instance);
    if data.get("instanceId").is_some() && !remote {
        return false;
    }
    if let Some(label) = data.get("hostLabel") {
        if !remote
            || !label
                .as_str()
                .is_some_and(|s| display_name(s).as_deref() == Some(s))
        {
            return false;
        }
    }
    match (
        data["role"].as_str(),
        data.get("sessionId"),
        data.get("displayName"),
    ) {
        (Some("service"), None, None) => true,
        (Some("personalAssistant" | "director"), Some(session), name) => {
            remote
                && session
                    .as_str()
                    .is_some_and(is_full_durable_cutex_session_id)
                && name.is_none_or(|value| {
                    value
                        .as_str()
                        .is_some_and(|s| display_name(s).as_deref() == Some(s))
                })
        }
        _ => false,
    }
}

fn kind_of(id: &str) -> Option<&'static str> {
    if id.starts_with("crosshost-dr-") && id.contains("-queued-") {
        Some("crossHostDirectorRequest")
    } else if id.starts_with("pa-remote-") {
        Some("remoteDirectorResponse")
    } else if id.starts_with("pa-revision-") {
        Some("remoteRevisionResult")
    } else {
        None
    }
}

/// Only the PA service can create these reserved outbox keys. Legacy rows
/// have the same keys but lack trusted structured identity.
pub(crate) fn is_carrier(alarm: &Alarm) -> bool {
    alarm.owner == super::host::NOTICE_OWNER && kind_of(&alarm.alarm_id).is_some()
}

pub(super) fn notice_body(
    id: &str,
    recipient: &str,
    message: &Value,
    source: Source<'_>,
    text: Option<&str>,
) -> Result<String> {
    let kind = kind_of(id)
        .filter(|kind| message["kind"].as_str() == Some(*kind))
        .ok_or_else(|| anyhow::anyhow!("invalid cross-host PA notice key"))?;
    let mut data = json!({"code":EVENT_TYPE,"kind":kind,"source":source});
    for key in ["requestId", "state", "response", "reason"] {
        if let Some(value) = message[key].as_str().filter(|s| {
            !s.is_empty()
                && s.len() <= 160
                && s.bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        }) {
            data[key] = json!(value);
        }
    }
    if let Some(text) = text {
        let (body, truncated) = crate::agent_bus::projection::fit_json_string(text, 6_000);
        data["body"] = json!(body);
        if truncated {
            data["bodyTruncated"] = json!(true);
        }
    }
    let view = StructuredView {
        schema: VIEW_SCHEMA.into(),
        data,
    };
    view.canonical_json()?;
    Ok(json!({"schema":VIEW_SCHEMA,"noticeId":id,"recipient":recipient,"data":view.data}).to_string())
}

/// Only use after the bridge has matched the durable wake's sender, recipient,
/// id and message. Do not promote display or authority claims from its body.
pub fn alarm_view(alarm: &Alarm, recipient: &str) -> Option<StructuredView> {
    let row = alarm.system_notice_data.as_ref()?;
    if !is_carrier(alarm)
        || alarm.to != recipient
        || row["schema"] != VIEW_SCHEMA
        || row["noticeId"].as_str() != Some(alarm.alarm_id.as_str())
        || row["recipient"] != recipient
        || row["data"]["code"] != EVENT_TYPE
        || row["data"]["kind"].as_str() != kind_of(&alarm.alarm_id)
        || !valid_source(&row["data"]["source"])
    {
        return None;
    }
    let view = StructuredView {
        schema: VIEW_SCHEMA.into(),
        data: row["data"].clone(),
    };
    view.canonical_json().ok()?;
    Some(view)
}

pub fn model_text(alarm: &Alarm) -> String {
    format!(
        "Message Type: PERSONAL_ASSISTANT_CROSS_HOST_NOTICE\nPayload:\n{}",
        alarm.message
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const PA: &str = "cutex.00000000-0000-0000-0000-00000000000a";
    const DIRECTOR: &str = "cutex.00000000-0000-0000-0000-00000000000b";

    #[test]
    fn crosshost_notice_preserves_machine_payload_and_first_authenticated_source() {
        let mut peer = crate::peers::tests::peer();
        for (id, kind, role, actor, to, label, name) in [
            (
                "crosshost-dr-demo-queued-1",
                "crossHostDirectorRequest",
                Role::PersonalAssistant,
                PA,
                DIRECTOR,
                "EVA",
                "Daili",
            ),
            (
                "pa-remote-demo",
                "remoteDirectorResponse",
                Role::Director,
                DIRECTOR,
                PA,
                "host-b",
                "Lead",
            ),
        ] {
            peer.label = label.into();
            let body = "确认\n\"".repeat(1_000);
            let raw = json!({"kind":kind,"requestId":"dr-demo","other":body,
                "source":{"sessionId":to,"displayName":"Spoofed name"}});
            let (message, data) = super::super::store::test_notice_rows(
                id,
                to,
                (&raw, Source::remote(&peer, Some((role, actor, Some(name)))), Some(&body)),
                (&json!({"kind":kind,"requestId":"dr-other"}), Source::remote(&peer, None), None),
            );
            assert_eq!(serde_json::from_str::<Value>(&message).unwrap(), raw);
            let mut alarm: Alarm = serde_json::from_value(json!({"alarm_id":id,"owner":super::super::host::NOTICE_OWNER,
                "to":to,"message":message,"at":"2026-01-01T00:00:00Z","message_id":"alarm-test","state":"queued",
                "attempts":0,"next_attempt":0,"system_notice_data":serde_json::from_str::<Value>(&data).unwrap()
            })).unwrap();
            let view = alarm_view(&alarm, to).unwrap();
            assert_eq!(view.schema, VIEW_SCHEMA);
            assert_eq!(view.data["code"], EVENT_TYPE);
            assert_eq!(view.data["kind"], kind);
            assert_eq!(view.data["requestId"], "dr-demo");
            assert_eq!(
                view.data["source"],
                json!({
                    "role":role,"instanceId":peer.peer_id,"hostLabel":label,"sessionId":actor,"displayName":name,
                })
            );
            assert_eq!(view.data["bodyTruncated"], true);
            let trimmed = view.data["body"].as_str().unwrap();
            assert!(body.starts_with(trimmed));
            assert!(view.data["body"].to_string().len() <= 6_002);
            assert!(model_text(&alarm).ends_with(&alarm.message));
            assert!(alarm_view(&alarm, actor).is_none());
            let mut fake = alarm.clone();
            fake.owner = actor.into();
            assert!(!is_carrier(&fake));
            assert!(alarm_view(&fake, to).is_none());
            let mut fake = alarm.clone();
            fake.system_notice_data.as_mut().unwrap()["data"]["source"]["instanceId"] =
                json!(peers::instance_id());
            assert!(alarm_view(&fake, to).is_none());
            alarm.system_notice_data = None;
            assert!(is_carrier(&alarm));
            assert!(alarm_view(&alarm, to).is_none());
        }
    }

    #[test]
    fn crosshost_notice_never_guesses_a_member_for_a_service_or_local_instance() {
        let mut peer = crate::peers::tests::peer();
        let source =
            |peer: &Peer, actor| serde_json::to_value(Source::remote(peer, actor)).unwrap();
        let expected = json!({"role":"service","instanceId":peer.peer_id,"hostLabel":peer.label});
        assert_eq!(source(&peer, None), expected);
        assert_eq!(
            source(&peer, Some((Role::Director, "cutex.short", Some("Lead")))),
            expected
        );
        assert_eq!(
            source(&peer, Some((Role::Director, DIRECTOR, None)))["sessionId"],
            DIRECTOR
        );
        peer.peer_id = peers::instance_id();
        assert_eq!(
            source(&peer, Some((Role::Director, DIRECTOR, Some("Lead")))),
            json!({"role":"service"})
        );
    }
}

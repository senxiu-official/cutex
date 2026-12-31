//! Inert system-notice fields. Never infer provenance from preview text, or
//! use a view as evidence of a decision, successful submission or receipt.
use super::{alarms, claude_task, quota_notice, runtime_gate_notice};
use crate::app_server::external_input::{view::StructuredView, Envelope};
use crate::management::v2::agent_bus_state::AgentBusQueuedMessage;
use serde_json::{json, Value};

/// Called only for a durable alarm. Delivery still requires the bridge's
/// separate queued-state, message, recipient and sender checks.
pub fn alarm_view(alarm: &alarms::Alarm, visible: &str) -> Option<StructuredView> {
    let data = alarm.system_notice_data.as_ref()?;
    let key = &alarm.alarm_id;
    let valid = match (
        alarm.owner.as_str(),
        data["kind"].as_str()?,
        data["code"].as_str()?,
    ) {
        (alarms::APPROVAL_NOTICE_OWNER, "routingApprovalRequest", "routing_approval_request") => {
            alarm
                .message_id
                .starts_with(alarms::APPROVAL_NOTICE_MESSAGE_PREFIX)
                && *key
                    == format!(
                        "routing-review:{}:{}:{}",
                        data["approvalId"].as_str()?,
                        data["revision"].as_u64()?,
                        crate::asks::sha256_hex(alarm.to.as_bytes())
                    )
        }
        (alarms::APPROVAL_NOTICE_OWNER, "approvalDecision", "approval_decision") => {
            let state = data["state"].as_str()?;
            alarm
                .message_id
                .starts_with(alarms::APPROVAL_NOTICE_MESSAGE_PREFIX)
                && matches!(state, "approved" | "denied")
                && *key == format!("{}:{state}", data["approvalId"].as_str()?)
        }
        (crate::personal_assistants::phase1::BRIEF_OWNER, "paBrief", "pa_brief") => {
            key.starts_with("pa-brief-")
                && key == data["runId"].as_str()?
                && !data["scheduledAt"].as_str()?.is_empty()
        }
        (runtime_gate_notice::OWNER, "runtimeGate", "runtime_gate") => {
            let (source, target, _): (String, String, String) = serde_json::from_str(key).ok()?;
            alarm
                .message_id
                .starts_with(runtime_gate_notice::MESSAGE_PREFIX)
                && source == alarm.to
                && data["sourceId"] == source
                && data["targetId"] == target
        }
        _ => false,
    };
    if !valid {
        return None;
    }
    let mut view = StructuredView {
        schema: alarms::ALARM_VIEW_SCHEMA.into(),
        data: data.clone(),
    };
    view.data["sourceName"] = json!(alarms::ALARM_SYSTEM_SENDER);
    if data["kind"] == "paBrief" {
        view.data["body"] = json!(visible);
    }
    view.canonical_json().ok()?;
    Some(view)
}

fn alarm_data(alarm: &alarms::Alarm) -> Option<Value> {
    if let Some(view) = crate::personal_assistants::crosshost_notice::alarm_view(alarm, &alarm.to) {
        return Some(view.data);
    }
    if let Some(notice) = crate::personal_assistants::request_notice::queue_notice(alarm).ok().flatten() {
        return Some(notice);
    }
    alarm_view(alarm, &alarm.message)
        .or_else(|| crate::management::v2::safety_checks::grant_view(alarm))
        .or_else(|| crate::schedules::alarm_view(alarm).ok().flatten())
        .map(|view| view.data)
}

/// The alarm writer is waiting for the bus ACK, so the on-disk state may
/// still be scheduled. Read its atomic snapshot without taking its writer
/// lock. This path is display-only, before taking the repository lock.
pub(crate) fn queued(message: &AgentBusQueuedMessage) -> Option<Value> {
    let canonical = &message.canonical_envelope;
    let recipient = &message.to_cutex_session_id;
    if message.from_cutex_session_id.is_some()
        || canonical.from_cutex_session_id.is_some()
        || canonical.to_cutex_session_id.as_ref() != Some(recipient)
        || canonical.id != message.message_id
        || canonical.content != message.content
        || canonical.external_message_id.as_ref() != Some(&message.message_id)
        || canonical.kind != super::model::AgentBusEnvelopeKind::Message
    {
        return None;
    }
    if canonical.sender_kind.is_alarm_system() && canonical.from == alarms::ALARM_SYSTEM_SENDER {
        let row = alarms::notice_at(
            &alarms::store_path().ok()?,
            &message.message_id,
            recipient,
            &message.content,
        )?;
        return alarm_data(&row);
    }
    if claude_task::is_claude_task(canonical) {
        let (task, _) = claude_task::model_text(canonical).ok()?;
        return Some(claude_task::view(canonical, &task).ok()?.data);
    }
    if quota_notice::is_notice(canonical) {
        let (_, view) = quota_notice::projection(canonical, recipient).ok()?;
        let mut data = view?.data;
        data["kind"] = json!("profileQuota");
        return Some(data);
    }
    None
}

pub(crate) const OVERLENGTH: &str = "cutex.overlength.v1";

pub(crate) fn overlength(record: &crate::documents::DocumentRecord, what: &str) -> Value {
    json!({"kind":"overlength", "code":"overlength", "documentId":record.document_id,
        "bytes":record.bytes, "what":what})
}

/// Only the document spill path may set this marker. Preserve any existing
/// presentation, especially the sender, and never change the model text.
pub(crate) fn mark_overlength(envelope: &mut Envelope, data: Value) {
    if let Some(view) = &mut envelope.view {
        let mut marked = view.clone();
        marked.data["overlength"] = data.clone();
        // Large display bodies are redundant once the document exists.
        if marked.canonical_json().is_err() {
            marked.data.as_object_mut().unwrap().remove("body");
        }
        if marked.canonical_json().is_ok() {
            *view = marked;
            return;
        }
    }
    // A saturated view cannot take additional fields. Keep the complete
    // source in the envelope and the full text in the referenced document.
    envelope.version = envelope.version.max(2);
    envelope.view = Some(StructuredView {
        schema: OVERLENGTH.into(),
        data,
    });
}

pub(crate) fn spilled(envelope: &Envelope) -> Option<&Value> {
    let view = envelope.view.as_ref()?;
    let data = if view.schema == OVERLENGTH {
        &view.data
    } else {
        view.data.get("overlength")?
    };
    (data["code"] == "overlength"
        && data["kind"] == "overlength"
        && data["documentId"].as_str()?.starts_with("doc-"))
    .then_some(data)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decision() -> alarms::Alarm {
        serde_json::from_value(json!({
            "alarm_id":"apr-1:approved","owner":alarms::APPROVAL_NOTICE_OWNER,
            "to":"recipient","message":"same visible text","at":"2026-12-14T00:00:00Z",
            "message_id":"alarm-approval-test","state":"scheduled","attempts":0,"next_attempt":0,
            "system_notice_data":{"kind":"approvalDecision","code":"approval_decision",
                "state":"approved","approvalId":"apr-1","summary":"ok","note":null,"sameActionId":false}
        })).unwrap()
    }

    #[test]
    fn scheduled_snapshot_requires_unique_id_owner_key_recipient_and_content() {
        let row = decision();
        let path = std::env::temp_dir().join(format!("alarm-notice-{}.json", uuid::Uuid::new_v4()));
        let capture = |rows: &[alarms::Alarm]| {
            let store: std::collections::BTreeMap<_, _> = rows.iter().enumerate().collect();
            std::fs::write(&path, serde_json::to_vec(&store).unwrap()).unwrap();
            let alarm = alarms::notice_at(&path, &row.message_id, &row.to, &row.message)?;
            alarm_data(&alarm)
        };
        assert_eq!(capture(&[row.clone()]).unwrap()["approvalId"], "apr-1");
        assert!(capture(&[row.clone(), row.clone()]).is_none());
        for field in ["owner", "alarm_id", "message_id", "state", "to", "message"] {
            let mut fake = serde_json::to_value(&row).unwrap();
            fake[field] = json!("other");
            assert!(
                capture(&[serde_json::from_value(fake).unwrap()]).is_none(),
                "{field}"
            );
        }
        let mut legacy = row.clone();
        legacy.system_notice_data = None;
        assert!(capture(&[legacy]).is_none());
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn gate_and_personal_brief_require_their_own_reserved_keys() {
        let mut a = decision();
        a.owner = runtime_gate_notice::OWNER.into();
        a.alarm_id = json!(["recipient", "target", "epoch"]).to_string();
        a.message_id = format!("{}test", runtime_gate_notice::MESSAGE_PREFIX);
        a.system_notice_data = Some(json!({"kind":"runtimeGate","code":"runtime_gate",
            "sourceId":"recipient","targetId":"target"}));
        assert_eq!(alarm_data(&a).unwrap()["targetId"], "target");
        a.to = "other".into();
        assert!(alarm_data(&a).is_none());
        a.owner = crate::personal_assistants::phase1::BRIEF_OWNER.into();
        a.message_id = "alarm-test".into();
        a.alarm_id = "pa-brief-id".into();
        a.system_notice_data = Some(json!({"kind":"paBrief","code":"pa_brief",
            "runId":a.alarm_id,"scheduledAt":a.at}));
        assert_eq!(alarm_view(&a, "visible").unwrap().data["body"], "visible");
        a.owner = "agent".into();
        assert!(alarm_data(&a).is_none());
    }

    #[test]
    fn pa_queue_notices_only_project_authenticated_alarm_fields() {
        let mut alarm = decision();
        alarm.owner = crate::personal_assistants::host::NOTICE_OWNER.into();
        alarm.message_id = "alarm-pa-fixture".into();
        alarm.alarm_id = "dr-test-1".into();
        alarm.system_notice_data = None;
        let header = json!({
            "requestId": "dr-test", "requestRevision": 1, "assistantId": "pa-test",
            "assistantName": "Assistant", "senderSessionId": "cutex.assistant",
            "onBehalfOf": "owner", "projectId": "work", "sourceRef": "input-1", "confirmation": null
        });
        alarm.message = format!("Personal Assistant request v1\n{header}\nReview the build\n\nConstraints:\nPrivate details");
        assert_eq!(alarm_data(&alarm), Some(json!({
            "kind": "paRequest", "code": "personal_assistant_request",
            "title": "Review the build", "stopRequested": false,
        })));

        alarm.alarm_id = "dr-test-2-pa".into();
        let header = json!({
            "requestId": "dr-test", "requestRevision": 2, "recipientSessionId": alarm.to,
            "title": "Review the build", "projectId": "work", "projectName": "Work",
            "senderId": "cutex-pa-requests", "senderName": "cutex-pa-requests",
            "state": "cancelled", "reportOutcome": null, "update": {"kind": "withdrawal", "stopOutcome": null},
            "currentDirector": "cutex.director", "detail": "Private details", "detailTruncated": false,
        });
        alarm.message = format!("Personal Assistant request update v1\n{header}");
        assert_eq!(alarm_data(&alarm), Some(json!({
            "kind": "paRequestUpdate", "code": "personal_assistant_request_update",
            "title": "Review the build", "projectName": "Work",
            "update": {"kind": "withdrawal", "stopOutcome": null},
        })));

        let mut fake = alarm.clone();
        fake.owner = "cutex.some-agent".into();
        assert!(alarm_data(&fake).is_none());
        fake = alarm.clone();
        fake.to = "cutex.elsewhere".into();
        assert!(alarm_data(&fake).is_none());
        fake = alarm.clone();
        fake.alarm_id = "dr-other-2-pa".into();
        assert!(alarm_data(&fake).is_none());
        alarm.message.truncate(80);
        assert!(alarm_data(&alarm).is_none());
    }
}

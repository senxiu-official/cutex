//! Passive profile quota notices emitted by the in-process quota monitor.
//!
//! Unsubmitted notices are subject to the ordinary startup redelivery
//! window (one hour by default). Redelivery silently discards stale quota
//! notices. This window does not expire notes waiting in a running inbox.
use super::{
    delivery::AgentDeliveryMode,
    model::{AgentBusEnvelopeKind, AgentBusMessage},
};
use anyhow::ensure;

pub const SOURCE: &str = "cutex-profile-quota";
pub const LEGACY_SOURCE: &str = "cutex.profile-quota";
pub const CONTROL: &str = "cutex.profileQuota.notice.v1";
pub const EVENT: &str = "profile_quota_notice";

pub fn reserved_sender(sender: &str) -> bool {
    matches!(sender, SOURCE | LEGACY_SOURCE)
}

pub fn is_notice(message: &AgentBusMessage) -> bool {
    reserved_sender(&message.from) || message.control_type.as_deref() == Some(CONTROL)
}

pub fn model_text<'a>(message: &'a AgentBusMessage, recipient: &str) -> anyhow::Result<&'a str> {
    // Recognize the exact durable r325 envelope without rewriting its id or
    // stored semantic digest. Only the in-process producer can create one.
    ensure!(
        matches!(
            (message.from.as_str(), message.control_type.as_deref()),
            (SOURCE, Some(CONTROL)) | (LEGACY_SOURCE, None)
        ) && message.sender_kind.is_agent()
            && message.kind == AgentBusEnvelopeKind::Message
            && message.from_cutex_session_id.is_none()
            && message.to_cutex_session_id.as_deref() == Some(recipient)
            && message.control_payload.is_none()
            && message.submit_mode.is_none()
            && message.external_action_id.is_none()
            && message.delivery_mode == AgentDeliveryMode::Passive
            && !message.trigger_turn
            && message.external_message_id.as_deref() == Some(message.id.as_str())
            && message.id.strip_prefix("quota-note-").is_some_and(
                |digest| digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit())
            )
            && message.content.starts_with("[额度提醒] "),
        "invalid profile quota notice envelope"
    );
    Ok(&message.content)
}

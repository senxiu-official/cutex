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
use chrono::{DateTime, FixedOffset};
use serde::{Deserialize, Serialize};
use crate::app_server::external_input::view::StructuredView;

pub const SOURCE: &str = "cutex-profile-quota";
pub const LEGACY_SOURCE: &str = "cutex.profile-quota";
pub const CONTROL: &str = "cutex.profileQuota.notice.v2";
pub const LEGACY_CONTROL: &str = "cutex.profileQuota.notice.v1";
pub const VIEW_SCHEMA: &str = LEGACY_CONTROL;
pub const EVENT: &str = "profile_quota_notice";

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Facts {
    pub code: String,
    pub profile: String,
    pub time_zone: Option<String>,
    pub windows: Vec<WindowFacts>,
    pub members: Vec<MemberFacts>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shadow_snapshot: Option<ShadowSnapshot>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ShadowSnapshot {
    pub scope: String,
    pub objects: std::collections::BTreeMap<String, u64>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WindowFacts {
    pub id: String,
    pub label: Option<String>,
    pub state: WindowState,
    pub remaining_percent_tenths: Option<i64>,
    pub runs_out_at: Option<DateTime<FixedOffset>>,
    pub reset_at: Option<DateTime<FixedOffset>>,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum WindowState {
    Exhausted,
    RunsOut,
    Remaining,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MemberFacts {
    pub id: String,
    pub name: Option<String>,
}

pub fn reserved_sender(sender: &str) -> bool {
    matches!(sender, SOURCE | LEGACY_SOURCE)
}

pub fn is_notice(message: &AgentBusMessage) -> bool {
    reserved_sender(&message.from) || reserved_control(message.control_type.as_deref())
}

pub fn reserved_control(control: Option<&str>) -> bool {
    matches!(control, Some(CONTROL | LEGACY_CONTROL))
}

pub fn model_text<'a>(message: &'a AgentBusMessage, recipient: &str) -> anyhow::Result<&'a str> {
    Ok(projection(message, recipient)?.0)
}

pub fn projection<'a>(message: &'a AgentBusMessage, recipient: &str) -> anyhow::Result<(&'a str, Option<StructuredView>)> {
    ensure!(
        message.sender_kind.is_agent()
            && message.kind == AgentBusEnvelopeKind::Message
            && message.from_cutex_session_id.is_none()
            && message.to_cutex_session_id.as_deref() == Some(recipient)
            && message.submit_mode.is_none()
            && message.external_action_id.is_none()
            && message.delivery_mode == AgentDeliveryMode::Passive
            && !message.trigger_turn
            && message.external_message_id.as_deref() == Some(message.id.as_str())
            && message.id.strip_prefix("quota-note-").is_some_and(
                |digest| digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit())
            ),
        "invalid profile quota notice envelope"
    );
    let view = match (message.from.as_str(), message.control_type.as_deref(), &message.control_payload) {
        (SOURCE, Some(CONTROL), Some(data)) => {
            let facts: Facts = serde_json::from_value(data.clone())?;
            ensure!(facts.code == EVENT && !facts.windows.is_empty() && !facts.members.is_empty()
                && facts.windows.iter().all(|window| match window.state {
                    WindowState::Exhausted => window.runs_out_at.is_none(),
                    WindowState::RunsOut => window.runs_out_at.is_some_and(|at| window.reset_at.is_none_or(|reset| at < reset)),
                    WindowState::Remaining => window.runs_out_at.is_none() && window.remaining_percent_tenths.is_some(),
                }), "invalid profile quota facts");
            let view = StructuredView { schema: VIEW_SCHEMA.into(), data: data.clone() };
            view.canonical_json()?;
            Some(view)
        }
        // Keep both old forms and their original semantic digest.
        (SOURCE, Some(LEGACY_CONTROL), None) | (LEGACY_SOURCE, None, None)
            if message.content.starts_with("[额度提醒] ") => None,
        _ => anyhow::bail!("invalid profile quota notice envelope"),
    };
    Ok((&message.content, view))
}

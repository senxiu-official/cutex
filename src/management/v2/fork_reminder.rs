//! Owner preference for displaying the provenance of a fork in model context.
use std::net::TcpStream;

use serde::Deserialize;
use serde_json::{Value, json};

use crate::http::server::{SimpleHttpRequest, write_json_response};
use crate::session::fork::{self, reminder};
use crate::session::store::shared_session_row;

use super::server::write_v2_error;

pub(super) fn parse_path(path: &str) -> Option<String> {
    let session = path.strip_prefix("/v2/sessions/")?.strip_suffix("/fork-reminder")?;
    if session.is_empty() || session.contains('/') {
        return None;
    }
    let id = super::server::decode_path_segment(session)?;
    crate::agent_bus::routing::is_full_durable_cutex_session_id(&id).then_some(id)
}

pub(super) fn is_path(path: &str) -> bool {
    parse_path(path).is_some()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Update {
    #[serde(alias = "action_id")]
    action_id: String,
    reminder_dismissed: Option<bool>,
    reminder_policy: Option<reminder::Policy>,
}

fn response(state: &reminder::State, limited: bool) -> Value {
    json!({
        "reminderDismissed": !state.active(), "updatedAt": state.updated_at, "updatedBy": state.updated_by,
        "reminderPolicy": state.policy(), "deliveredCount": state.delivered_count,
        "remainingCount": state.remaining(), "limitedReminderSupported": limited,
    })
}

pub(super) fn handle(stream: &mut TcpStream, request: &SimpleHttpRequest, id: &str) -> anyhow::Result<()> {
    if !matches!(request.method.as_str(), "GET" | "PUT") {
        return write_v2_error(stream, 405, "Method Not Allowed", "invalid_method", "GET or PUT required", false, json!({}));
    }
    let Some(record) = shared_session_row(id)? else {
        return write_v2_error(stream, 404, "Not Found", "session_not_found", "Session not found", false, json!({}));
    };
    let origin = fork::load(id);
    let limited = origin.is_some() && fork::limited_reminder_supported(&record);
    if request.method == "GET" {
        let source_id = origin.as_ref().map(|origin| origin.source_session_id.as_str());
        let source_row = source_id.map(shared_session_row).transpose()?.flatten();
        let source_name = source_row.as_deref().map(crate::session::metadata::cutex_session_presented_name);
        let state = if origin.is_some() { reminder::read(id)? } else { reminder::State::default() };
        let mut body = response(&state, limited);
        body["isFork"] = json!(origin.is_some());
        body["sourceSessionId"] = json!(source_id);
        body["sourceName"] = json!(source_name);
        return write_json_response(stream, 200, "OK", &body);
    }
    if origin.is_none() {
        return write_v2_error(stream, 409, "Conflict", "session_not_fork", "Session has no fork origin", false, json!({}));
    }
    let update = serde_json::from_slice::<Update>(&request.body).ok().and_then(|update| {
        if update.action_id.trim().is_empty() || update.action_id.len() > 128
            || update.action_id.chars().any(char::is_control)
        {
            return None;
        }
        let policy = match (update.reminder_policy, update.reminder_dismissed) {
            (Some(policy), None) => policy,
            (None, Some(dismissed)) => reminder::Policy::from_dismissed(dismissed),
            _ => return None,
        };
        Some((update.action_id, policy))
    });
    let Some((action_id, policy)) = update else {
        return write_v2_error(stream, 400, "Bad Request", "invalid_arguments", "A valid actionId and exactly one reminder setting are required", false, json!({}));
    };
    match reminder::set(id, &action_id, policy, crate::management::users::OWNER, limited)? {
        reminder::Outcome::Saved(state) => write_json_response(stream, 200, "OK", &response(&state, limited)),
        reminder::Outcome::ActionConflict => write_v2_error(stream, 409, "Conflict", "idempotency_conflict",
            "Action ID was already used for a different fork reminder setting", false, json!({})),
        reminder::Outcome::Unsupported => write_v2_error(stream, 409, "Conflict", "fork_reminder_policy_unsupported",
            "This runtime cannot confirm fork reminder delivery", false, json!({})),
    }
}

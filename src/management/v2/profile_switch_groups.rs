use std::net::TcpStream;

use serde_json::json;

use crate::http::server::{SimpleHttpRequest, write_json_response};
use crate::profiles::switch_groups;

pub(super) const PATH: &str = "/v2/profile-switch-groups";

pub(super) fn is_path(path: &str) -> bool {
    path == PATH
}

pub(super) fn handle(stream: &mut TcpStream, request: &SimpleHttpRequest) -> anyhow::Result<()> {
    let outcome = match request.method.as_str() {
        "GET" => switch_groups::Outcome::Saved(switch_groups::read_visible()?),
        "POST" => match serde_json::from_slice(&request.body) {
            Ok(update) => switch_groups::update(update)?,
            Err(_) => switch_groups::Outcome::Refused("invalid_arguments"),
        },
        _ => {
            return super::server::write_v2_error(
                stream, 405, "Method Not Allowed", "method_not_allowed",
                "Use GET or POST", false, json!({}),
            );
        }
    };
    match outcome {
        switch_groups::Outcome::Saved(snapshot) => {
            write_json_response(stream, 200, "OK", &serde_json::to_value(snapshot)?)
        }
        switch_groups::Outcome::Refused(code) => {
            let (status, reason, message) = match code {
                "invalid_arguments" => (400, "Bad Request", "Invalid profile switch group update"),
                "profile_not_found" => (404, "Not Found", "Account not found on this host"),
                "profile_switch_group_not_found" => (404, "Not Found", "Profile switch group not found"),
                "profile_switch_cli_mismatch" => (409, "Conflict", "This group accepts Codex accounts"),
                "profile_switch_group_member_conflict" => (409, "Conflict", "An account already belongs to another group"),
                "idempotency_conflict" => (409, "Conflict", "Action ID already used with different arguments"),
                "revision_conflict" => (409, "Conflict", "Refresh the current groups and try again"),
                _ => anyhow::bail!("unexpected profile switch group refusal: {code}"),
            };
            super::server::write_v2_error(stream, status, reason, code, message, false, json!({}))
        }
    }
}

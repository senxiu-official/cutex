use crate::asks::store::AskError;
use crate::http::server::{SimpleHttpRequest, write_json_response};
use crate::member_requests;
use serde::Deserialize;
use serde_json::{Value, json};
use std::net::TcpStream;

pub(super) fn parse(path: &str) -> Option<(String, bool)> {
    let (project, resource) = path.strip_prefix("/v2/projects/")?.split_once('/')?;
    let project = super::attachments::percent_decode(project)?;
    match resource {
        "member-requests" => Some((project, false)),
        "member-requests/settings" => Some((project, true)),
        _ => None,
    }
}

pub(super) fn handle(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    project: &str,
    settings: bool,
) -> anyhow::Result<()> {
    let result: Result<Value, AskError> = match (request.method.as_str(), settings) {
        ("GET", false) => {
            let params = super::workspace::query_params(request);
            match params.get("state").map(String::as_str) {
                None | Some("pending") => member_requests::read(
                    project,
                    None,
                    false,
                    params.get("cursor").map(String::as_str),
                ),
                Some("all") => member_requests::read(
                    project,
                    None,
                    true,
                    params.get("cursor").map(String::as_str),
                ),
                _ => Err(AskError::new(
                    "invalid_arguments",
                    "state must be pending or all",
                )),
            }
        }
        ("PATCH", true) => {
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase", deny_unknown_fields)]
            struct Patch {
                enabled: bool,
                expected_revision: i64,
            }
            match serde_json::from_slice::<Patch>(&request.body) {
                Ok(patch) if request.body.len() <= 4096 => {
                    member_requests::set_enabled(project, patch.enabled, patch.expected_revision)
                        .map(|settings| {
                            member_requests::publish(project);
                            json!({"settings":settings})
                        })
                }
                _ => Err(AskError::new(
                    "invalid_arguments",
                    "Provide enabled and expectedRevision.",
                )),
            }
        }
        _ => {
            return super::server::write_v2_error(
                stream,
                405,
                "Method Not Allowed",
                "method_not_allowed",
                "Use GET to read requests or PATCH to update settings.",
                false,
                json!({}),
            );
        }
    };
    match result {
        Ok(body) => write_json_response(stream, 200, "OK", &body),
        Err(error) => {
            let (status, reason) = match error.code {
                "invalid_arguments" => (400, "Bad Request"),
                "project_unavailable" => (404, "Not Found"),
                "revision_conflict" => (409, "Conflict"),
                _ => (503, "Service Unavailable"),
            };
            super::server::write_v2_error(
                stream,
                status,
                reason,
                &error.code,
                &error.detail,
                status == 503,
                error.extra,
            )
        }
    }
}

pub(crate) fn publish(project: &str) -> anyhow::Result<()> {
    super::server::append_cutex_event(
        super::repository::management_v2_repository()?,
        super::services::HOST_EVENT_SESSION_ID,
        Default::default(),
        member_requests::CHANGED,
        json!({"projectId":project}),
    )
}

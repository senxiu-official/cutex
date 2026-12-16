use std::net::TcpStream;

use serde::Deserialize;
use serde_json::{json, Value};

use crate::{
    config::project_workspace_root,
    http::server::{write_json_response, SimpleHttpRequest},
};

pub(super) const PATH: &str = "/v2/settings/project-workspace-root";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SetRoot {
    root: Value,
}

pub(super) fn handle(stream: &mut TcpStream, request: &SimpleHttpRequest) -> anyhow::Result<()> {
    let setting = match request.method.as_str() {
        "GET" => return get(stream),
        "PUT" if crate::management::users::caller_is_owner() => {
            let input = serde_json::from_slice::<SetRoot>(&request.body)
                .ok()
                .and_then(|input| match input.root {
                    Value::String(root) => Some(Some(root)),
                    Value::Null => Some(None),
                    _ => None,
                });
            let Some(root) = input.filter(|_| request.body.len() <= 64 * 1024) else {
                return super::server::write_v2_error(
                    stream,
                    400,
                    "Bad Request",
                    "invalid_arguments",
                    "root must be an absolute folder path or null",
                    false,
                    json!({}),
                );
            };
            project_workspace_root::set(root)
        }
        "PUT" => {
            return super::server::write_v2_error(
                stream,
                403,
                "Forbidden",
                "owner_required",
                "Only the owner can set the host's default project workspace root",
                false,
                json!({}),
            )
        }
        _ => {
            return super::server::write_v2_error(
                stream,
                405,
                "Method Not Allowed",
                "method_not_allowed",
                "Use GET or PUT",
                false,
                json!({}),
            )
        }
    };
    write_setting(stream, setting)
}

pub(super) fn get(stream: &mut TcpStream) -> anyhow::Result<()> {
    write_setting(stream, project_workspace_root::get())
}

fn write_setting(
    stream: &mut TcpStream,
    setting: anyhow::Result<project_workspace_root::Setting>,
) -> anyhow::Result<()> {
    match setting {
        Ok(setting) => write_json_response(stream, 200, "OK", &json!(setting)),
        Err(error) => {
            let detail = error.to_string();
            let code = match detail.as_str() {
                "project_workspace_root_inside_cutex_home" => {
                    "project_workspace_root_inside_cutex_home"
                }
                project_workspace_root::NETWORK_ROOT => project_workspace_root::NETWORK_ROOT,
                "invalid_workspace_root" => "invalid_workspace_root",
                _ if error
                    .downcast_ref::<crate::agent_management::AgentManagementError>()
                    .is_some() =>
                {
                    "invalid_workspace_root"
                }
                _ => "project_workspace_root_unavailable",
            };
            let status = if code == "project_workspace_root_unavailable" {
                (503, "Service Unavailable")
            } else {
                (400, "Bad Request")
            };
            super::server::write_v2_error(
                stream,
                status.0,
                status.1,
                code,
                if code == project_workspace_root::NETWORK_ROOT {
                    "The project workspace root must be on a local filesystem"
                } else {
                    &detail
                },
                status.0 == 503,
                json!({}),
            )
        }
    }
}

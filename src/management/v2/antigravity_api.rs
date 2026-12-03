use std::net::TcpStream;

use serde_json::{json, Value};

use crate::http::server::{write_json_response, SimpleHttpRequest};
use crate::runtime::antigravity;

pub(super) fn handle(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    path: &str,
    admin_token: Option<&str>,
) -> anyhow::Result<()> {
    if !super::server::authenticated_root_request(request, admin_token)
        || crate::management::users::current_principal().is_some_and(|p| !p.is_owner())
    {
        return super::server::write_v2_error(
            stream,
            401,
            "Unauthorized",
            "unauthorized",
            "Management owner authentication is required for Antigravity status",
            false,
            json!({}),
        );
    }
    let result = match (request.method.as_str(), path) {
        ("GET", "/v2/antigravity/status") => antigravity::cached_status(),
        ("POST", "/v2/antigravity/status/refresh") => {
            if !request.body.is_empty()
                && serde_json::from_slice::<Value>(&request.body).ok() != Some(json!({}))
            {
                return super::server::write_v2_error(
                    stream,
                    400,
                    "Bad Request",
                    "invalid_request",
                    "refresh accepts an empty object",
                    false,
                    json!({}),
                );
            }
            match antigravity::refresh_status() {
                Ok(result) => result,
                Err(_) => {
                    let mut result = antigravity::cached_status();
                    result["status"] = "unavailable".into();
                    result
                }
            }
        }
        _ => {
            return super::server::write_v2_error(
                stream,
                405,
                "Method Not Allowed",
                "method_not_allowed",
                "use GET for status or POST for refresh",
                false,
                json!({}),
            )
        }
    };
    write_json_response(stream, 200, "OK", &result)
}

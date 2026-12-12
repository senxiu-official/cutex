//! Owner-only compare-and-set settings for one notification sender.
use std::net::TcpStream;

use serde_json::{json, Value};

use crate::agent_bus::tool_policy::{owner_notify_admits, roles_for_session};
use crate::config::{owner_notify::{OwnerNotifySettings, OVERRIDES, valid_allowed_agent}, store};
use crate::http::server::{SimpleHttpRequest, write_json_response};

pub(super) const PREFIX: &str = "/v2/settings/owner-notify/agents/";

pub(super) fn agent_id(path: &str) -> Option<String> {
    let segment = path.strip_prefix(PREFIX)?;
    if segment.contains('/') { return None; }
    let id = super::attachments::percent_decode(segment)?;
    valid_allowed_agent(&id).then_some(id)
}

struct Patch<'a> {
    revision: u64,
    allowed: Option<bool>,
    delivery_override: Option<Option<&'a str>>,
}

impl<'a> Patch<'a> {
    fn parse(body: &'a Value) -> Result<Self, &'static str> {
        let object = body.as_object().ok_or("expected a settings object")?;
        if object.keys().any(|key| !matches!(key.as_str(), "expectedRevision" | "allowed" | "deliveryOverride")) {
            return Err("unsupported owner notification agent setting");
        }
        let revision = body["expectedRevision"].as_u64()
            .filter(|number| *number <= crate::role_revision::MAX_JSON_SAFE_INTEGER)
            .ok_or("expectedRevision must be a nonnegative safe integer")?;
        let allowed = object.get("allowed").map(|value| value.as_bool().ok_or("allowed must be a boolean")).transpose()?;
        let delivery_override = object.get("deliveryOverride").map(|value| {
            if value.is_null() { return Ok(None); }
            value.as_str().filter(|mode| OVERRIDES.contains(mode)).map(Some).ok_or("deliveryOverride must be mute, force or null")
        }).transpose()?;
        if allowed.is_none() && delivery_override.is_none() {
            return Err("supply allowed or deliveryOverride");
        }
        Ok(Self { revision, allowed, delivery_override })
    }

    fn apply(&self, settings: &mut OwnerNotifySettings, id: &str) -> anyhow::Result<()> {
        let mut next = settings.clone();
        match self.allowed {
            Some(true) => { next.allowed_agents.insert(id.to_owned()); }
            Some(false) => { next.allowed_agents.remove(id); }
            None => (),
        }
        match self.delivery_override {
            Some(Some(mode)) => { next.agent_overrides.insert(id.to_owned(), mode.to_owned()); }
            Some(None) => { next.agent_overrides.remove(id); }
            None => (),
        }
        next.validate().map_err(anyhow::Error::msg)?;
        next.advance_agent_settings_revision(settings)?;
        *settings = next;
        Ok(())
    }
}

fn view(settings: &OwnerNotifySettings, id: &str, active: bool) -> Value {
    let settings = settings.effective();
    let allowed = settings.allowed_agents.contains(id);
    let roles = active.then(|| roles_for_session(id).ok()).flatten();
    let included_by_audience = roles.is_some_and(|roles| owner_notify_admits(roles, &settings.tool_audience));
    json!({
        "cutexSessionId": id,
        "revision": settings.agent_settings_revision,
        "active": active,
        "allowed": allowed,
        "deliveryOverride": settings.agent_overrides.get(id),
        "toolAudience": settings.tool_audience,
        "includedByAudience": included_by_audience,
        "toolAllowed": crate::agent_bus::tool_policy::owner_notify_allowed(id, &settings),
        "toolListRequiresRestart": true,
    })
}

fn error(stream: &mut TcpStream, status: u16, code: &str, message: &str, details: Value) -> anyhow::Result<()> {
    super::server::write_v2_error(stream, status, crate::management::users::reason_phrase(status), code, message, status == 503, details)
}

pub(super) fn handle(stream: &mut TcpStream, request: &SimpleHttpRequest, id: &str, root: bool) -> anyhow::Result<()> {
    if !root || !crate::management::users::caller_is_owner() {
        return error(stream, 403, "owner_required", "owner authority required", json!({}));
    }
    // Hold the same lane as permanent deletion when writing a new grant. A
    // stale preflight must not recreate settings after the delete cleans up.
    let lane = (request.method == "PATCH").then(|| super::user_input::session_input_lock(id)).transpose()?;
    let _reservation = match lane.as_ref().map(|lock| lock.try_lock()).transpose() {
        Ok(reservation) => reservation,
        Err(super::session_coordination::ReservationError::WouldBlock) => {
            return super::server::write_v2_error(stream, 409, "Conflict", "agent_busy",
                "the agent is busy with another operation, such as going online or offline; retry shortly",
                true, json!({}));
        }
        Err(failure) => return Err(failure.into()),
    };
    let record = crate::session::store::shared_session_row(id)?;
    let active = record.as_ref().is_some_and(|record| crate::agent_bus::tool_policy::owner_notify_agent_active(record));
    match request.method.as_str() {
        "GET" => {
            let settings = store::load_codez_config_checked()?.owner_notify;
            if record.is_none() && !settings.allowed_agents.contains(id) && !settings.agent_overrides.contains_key(id) {
                return error(stream, 404, "session_not_found", "the cutex session has no notification settings on this host", json!({}));
            }
            write_json_response(stream, 200, "OK", &view(&settings, id, active))
        }
        "PATCH" => {
            let body = match (request.body.len() <= 4096).then(|| serde_json::from_slice(&request.body).ok()).flatten() {
                Some(body) => body,
                None => return error(stream, 400, "invalid_request", "invalid owner notification agent settings", json!({})),
            };
            let patch = match Patch::parse(&body) {
                Ok(patch) => patch,
                Err(message) => return error(stream, 400, "invalid_request", message, json!({})),
            };
            if !active && (patch.allowed == Some(true) || matches!(patch.delivery_override, Some(Some(_)))) {
                return error(stream, 409, "agent_inactive", "the agent must be active to grant permission or a delivery override", json!({}));
            }
            let result = store::update_codez_config(|config| {
                if patch.revision != config.owner_notify.agent_settings_revision {
                    return Ok(None);
                }
                Ok(Some(patch.apply(&mut config.owner_notify, id)))
            });
            match result {
                Ok((config, Some(Ok(())))) => write_json_response(stream, 200, "OK", &view(&config.owner_notify, id, active)),
                Ok((config, None)) => error(stream, 409, "stale_revision", "owner notification settings changed", json!({"currentRevision": config.owner_notify.agent_settings_revision})),
                Ok((_, Some(Err(failure)))) => error(stream, 400, "invalid_request", &failure.to_string(), json!({})),
                Err(failure) => error(stream, 503, "settings_unavailable", "owner notification settings could not be saved", json!({"diagnostic": failure.to_string()})),
            }
        }
        _ => error(stream, 405, "method_not_allowed", "expected GET or PATCH", json!({})),
    }
}

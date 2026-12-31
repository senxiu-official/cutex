//! Explicit pre-save check. This owner route has no access to stored API keys,
//! profile writes, request idempotency, provider diagnostics or model caches.
//! A verified read never promises that inference, a particular model, or tools work.
use std::{
    io,
    net::TcpStream,
    time::{Duration, Instant},
};

use serde::Deserialize;
use serde_json::{json, Value};
use url::Url;

use crate::config::proxy_outbound::OutboundProxy;
use crate::http::server::{write_json_response, SimpleHttpRequest};
use crate::management::v2::{
    feature_profiles::{endpoint, Protocol},
    profile_link,
    server::write_v2_error,
};
use crate::platform::lock_accounting::checked_operation;
use crate::profiles::{model_discovery, providers, settings_api::MAX_API_KEY_BYTES};

#[path = "profile_key_check/gateway.rs"]
mod gateway;

pub(in crate::management::v2) const PATH: &str = "/v2/profile-presets/check-key";
const TIMEOUT: Duration = Duration::from_secs(8);

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Check {
    preset: String,
    api_key: String,
    base_url: Option<String>,
    confirm_send: bool,
    // Older v2 servers reject this field before sending a custom request.
    // Enforce public destinations even for clients that omit it.
    public_gateway_only: Option<bool>,
}

pub(super) fn handle(stream: &mut TcpStream, request: &SimpleHttpRequest) -> anyhow::Result<()> {
    if !profile_link::owner_full() {
        return write_v2_error(
            stream,
            403,
            "Forbidden",
            "owner_required",
            "Full owner access required",
            false,
            json!({}),
        );
    }
    if request.method != "POST" {
        return super::method_not_allowed(stream, "use POST for the API key check");
    }
    // Never format a parser, transport or provider error. All can contain secrets.
    // serde also accepts positional arrays for structs. Require the named
    // confirmation explicitly and never accept a credential in the URL.
    if request.path != PATH
        || !request.body.trim_ascii_start().starts_with(b"{")
        || request.body.len() > 32 * 1024
    {
        return super::bad_request(
            stream,
            "expected a key check object without query parameters",
        );
    }
    let Ok(check) = serde_json::from_slice::<Check>(&request.body) else {
        return super::bad_request(stream, "invalid key check request or missing confirmation");
    };
    let Some(plan) = plan(&check) else {
        return super::bad_request(
            stream,
            "confirm the destination and supply a valid preset, API key and allowed API base URL",
        );
    };
    let Ok(config) = crate::config::store::load_codez_config_checked() else {
        return super::bad_request(stream, "unable to load network settings");
    };
    let proxy = OutboundProxy::from_config(config.proxy.as_ref());
    let deadline = Instant::now() + TIMEOUT;
    let result = if plan.read == Read::Gateway {
        match gateway::Pinned::new(&plan.url, &proxy, TIMEOUT) {
            Ok(pin) => run_with(&plan, &check.api_key, deadline, |remaining| {
                Ok(pin.agent(remaining))
            }),
            Err(gateway::Refusal::Restricted) => {
                return write_v2_error(
                    stream,
                    400,
                    "Bad Request",
                    "gateway_destination_restricted",
                    "Cannot verify a direct public gateway. Configure it in Settings.",
                    false,
                    json!({}),
                );
            }
            Err(gateway::Refusal::Network(reason)) => {
                run_with(&plan, &check.api_key, deadline, |_| Err(reason))
            }
        }
    } else {
        run_with(&plan, &check.api_key, deadline, |remaining| {
            model_discovery::provider_agent(remaining, &proxy).map_err(|_| "network_unreachable")
        })
    };
    write_json_response(stream, 200, "OK", &result)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Read {
    Models,
    Anthropic,
    DeepSeek,
    Moonshot(&'static str),
    OpenRouter,
    Gateway,
    ChatOnly,
}

struct Plan {
    read: Read,
    url: Url,
    responses: Url,
}

fn plan(check: &Check) -> Option<Plan> {
    if !check.confirm_send
        || check.api_key.is_empty()
        || check.api_key.len() > MAX_API_KEY_BYTES
        || !check.api_key.bytes().all(|b| b.is_ascii_graphic())
    {
        return None;
    }
    let (id, default, models) = if check.preset == "anthropic" {
        ("anthropic", Some("https://api.anthropic.com/v1"), None)
    } else {
        let preset = providers::find_preset(&check.preset)?;
        (preset.id, preset.base_url, preset.models_url)
    };
    // A named preset can only send to its built-in endpoint. A different
    // destination requires an explicitly confirmed custom check.
    if let Some(required) = check.public_gateway_only {
        if !required || id != providers::CUSTOM_PRESET_ID {
            return None;
        }
    }
    let base = match (id, check.base_url.as_deref()) {
        (providers::CUSTOM_PRESET_ID, Some(base)) => base,
        (_, None) => default?,
        _ => return None,
    }
    .trim_end_matches('/');
    if !base.starts_with("https://")
        || crate::profiles::interface_urls::has_hidden_path(base)
        || base.split_once("://")?.1.starts_with('/')
        || base.contains(['@', '\\'])
        || base.chars().any(|c| c.is_whitespace() || c.is_control())
        || base.contains(&check.api_key)
    {
        return None;
    }
    let official = id != providers::CUSTOM_PRESET_ID;
    if !official && !gateway::allowed(&Url::parse(base).ok()?) {
        return None;
    }
    let responses = endpoint(Protocol::Responses, base).ok()?;
    let mut url = model_discovery::models_url(base).ok()?;
    let read = match (official, id) {
        (false, _)
            if base.ends_with("/chat/completions")
                || providers::glm_responses_base_url_for(base).is_some() =>
        {
            Read::ChatOnly
        }
        (false, _) => Read::Gateway,
        (true, "anthropic") => Read::Anthropic,
        (true, "deepseek") => {
            url.set_path("/user/balance");
            Read::DeepSeek
        }
        (true, "moonshot" | "moonshot-cn") => {
            url.set_path("/v1/users/me/balance");
            Read::Moonshot(if id == "moonshot-cn" { "CNY" } else { "USD" })
        }
        (true, "openrouter") => {
            // /models is public. /key reports a key cap, not an account balance.
            url.set_path("/api/v1/key");
            Read::OpenRouter
        }
        (true, _) => {
            if let Some(declared) = models {
                url = Url::parse(declared).ok()?;
            }
            Read::Models
        }
    };
    if url.origin() != responses.origin() {
        return None;
    }
    Some(Plan {
        read,
        url,
        responses,
    })
}

type Failure = &'static str;

fn transport(error: ureq::Error) -> Failure {
    match error {
        ureq::Error::Timeout(_) => "timeout",
        ureq::Error::Io(e)
            if matches!(
                e.kind(),
                io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
            ) =>
        {
            "timeout"
        }
        ureq::Error::BodyExceedsLimit(_) => "unknown",
        _ => "network_unreachable",
    }
}

struct Reply {
    status: u16,
    body: Value,
}

fn send(request: ureq::RequestBuilder<ureq::typestate::WithoutBody>) -> Result<Reply, Failure> {
    let mut response =
        checked_operation!(Http, request.header("Accept", "application/json").call())
            .map_err(transport)?;
    let status = response.status().as_u16();
    if (300..400).contains(&status) {
        return Err("unknown");
    }
    let bytes = response
        .body_mut()
        .with_config()
        .limit(1024 * 1024)
        .read_to_vec()
        .map_err(transport)?;
    let body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    Ok(Reply { status, body })
}

fn error_code(body: &Value) -> &str {
    body["error"]["code"]
        .as_str()
        .or_else(|| body["code"].as_str())
        .or_else(|| body["error"]["type"].as_str())
        .unwrap_or("")
}

fn failure(reply: &Reply) -> Option<Failure> {
    let body = &reply.body;
    let status = reply.status;
    if (200..300).contains(&status) && body["error"].is_null() && body["success"] != false {
        return None;
    }
    Some(match (status, error_code(body)) {
        (401, _) | (_, "invalid_api_key" | "authentication_error") => "key_invalid",
        (402, _)
        | (
            _,
            "insufficient_balance"
            | "credit_balance_exhausted"
            | "credit_balance_too_low"
            | "exceeded_current_quota_error",
        ) => "insufficient_balance",
        (
            _,
            "insufficient_quota"
            | "billing_not_active"
            | "billing_hard_limit_reached"
            | "api_key_spend_limit_exceeded"
            | "project_spend_limit_exceeded"
            | "organization_spend_limit_exceeded"
            | "organization_usage_limit_exceeded",
        ) => "quota_exceeded",
        (_, "unsupported_country_region_territory" | "region_blocked") => "region_blocked",
        (403, _) | (_, "permission_denied" | "permission_error") => "permission_denied",
        (408 | 504, _) => "timeout",
        (429, _) | (_, "rate_limit_exceeded") => "rate_limited",
        (500..=599, _) => "provider_busy",
        _ => "unknown",
    })
}

// Only fixed enums and bounded decimal amounts may leave this module. In
// particular never forward text, IDs, headers, request URLs or currency labels.
fn balance(value: &Value, currency: &'static str, key: &str) -> Option<Value> {
    let amount = match value {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        _ => return None,
    };
    let decimal = amount.strip_prefix('-').unwrap_or(&amount);
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    if amount.len() > 32
        || amount.contains(key)
        || !decimal
            .split_once('.')
            .map_or_else(|| digits(decimal), |(a, b)| digits(a) && digits(b))
    {
        return None;
    }
    Some(json!({"status":"available","amount":amount,"currency":currency}))
}

fn models(body: &Value) -> Option<&[Value]> {
    let rows = body["data"].as_array()?;
    rows.iter()
        .any(|row| row["id"].as_str().is_some_and(|s| !s.trim().is_empty()))
        .then_some(rows)
}

// Some compatible gateways publish a capability list on /models. Only a
// complete, explicit Chat-only declaration is negative evidence. Bare HTTP
// 404/405, global CORS Allow headers and missing fields are inconclusive.
fn advertised(value: &Value) -> Option<bool> {
    let paths = value["supported_endpoints"].as_array()?;
    if paths.iter().any(|v| {
        matches!(
            v.as_str(),
            Some("responses" | "/responses" | "/v1/responses")
        )
    }) {
        return Some(true);
    }
    (!paths.is_empty()
        && paths.iter().all(|v| {
            matches!(
                v.as_str(),
                Some("chat/completions" | "/chat/completions" | "/v1/chat/completions")
            )
        }))
    .then_some(false)
}

fn capability(body: &Value) -> Option<bool> {
    if let Some(support) = advertised(body) {
        return Some(support);
    }
    let rows = models(body)?;
    if rows.iter().any(|row| advertised(row) == Some(true)) {
        return Some(true);
    }
    rows.iter()
        .all(|row| advertised(row) == Some(false))
        .then_some(false)
}

struct Outcome {
    verified: bool,
    responses: &'static str,
    balance: Value,
}

fn run_with(
    plan: &Plan,
    key: &str,
    deadline: Instant,
    agent: impl Fn(Duration) -> Result<ureq::Agent, Failure>,
) -> Value {
    let mut out = Outcome {
        verified: false,
        responses: if plan.read == Read::Anthropic {
            "not_applicable"
        } else {
            "unknown"
        },
        balance: match plan.read {
            Read::DeepSeek | Read::Moonshot(_) => json!({"status":"unknown"}),
            _ => json!({"status":"unavailable"}),
        },
    };
    let error = probe(plan, key, agent, deadline, &mut out).err();
    let status = match error {
        None => "ok",
        Some("unknown") => "unknown",
        _ => "failed",
    };
    let connection = if out.verified {
        "verified"
    } else if matches!(
        error,
        Some("key_invalid" | "permission_denied" | "region_blocked")
    ) {
        "rejected"
    } else {
        "unknown"
    };
    let retryable = matches!(
        error,
        Some("network_unreachable" | "timeout" | "provider_busy" | "rate_limited")
    );
    json!({
        "contractVersion": 2, "status": status, "connection": connection,
        "failureKind": error, "responses": out.responses,
        "balance": out.balance, "retryable": retryable,
    })
}

fn probe(
    plan: &Plan,
    key: &str,
    make_agent: impl Fn(Duration) -> Result<ureq::Agent, Failure>,
    deadline: Instant,
    out: &mut Outcome,
) -> Result<(), Failure> {
    if plan.read == Read::ChatOnly {
        out.responses = "unsupported";
        return Err("gateway_not_responses_compatible");
    }
    let agent = || {
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .ok_or("timeout")?;
        make_agent(remaining)
    };
    let get = agent()?.get(plan.url.as_str());
    let get = if plan.read == Read::Anthropic {
        get.header("x-api-key", key)
            .header("anthropic-version", "2023-06-01")
    } else {
        get.header("Authorization", format!("Bearer {key}"))
    };
    let reply = send(get)?;
    let body = &reply.body;
    if let Some(error) = failure(&reply) {
        if plan.read != Read::Gateway || !matches!(reply.status, 404 | 405) {
            return Err(error);
        }
    }
    match plan.read {
        Read::DeepSeek => {
            let available = body["is_available"].as_bool().ok_or("unknown")?;
            let info = &body["balance_infos"][0];
            let currency = match info["currency"].as_str() {
                Some("USD") => "USD",
                Some("CNY") => "CNY",
                _ => return Err("unknown"),
            };
            out.balance = balance(&info["total_balance"], currency, key).ok_or("unknown")?;
            out.verified = true;
            if !available {
                return Err("insufficient_balance");
            }
        }
        Read::Moonshot(currency) => {
            let amount = &body["data"]["available_balance"];
            out.balance = balance(amount, currency, key).ok_or("unknown")?;
            out.verified = true;
            if amount.as_f64().ok_or("unknown")? <= 0.0 {
                return Err("insufficient_balance");
            }
        }
        Read::OpenRouter => {
            let cap = &body["data"]["limit_remaining"];
            if !body["data"]["usage"].is_number() {
                return Err("unknown");
            }
            out.verified = true;
            if cap.as_f64().is_some_and(|amount| amount <= 0.0) {
                return Err("quota_exceeded");
            }
        }
        Read::Models | Read::Anthropic => {
            models(body).ok_or("unknown")?;
            out.verified = true;
        }
        Read::ChatOnly => unreachable!(),
        Read::Gateway => {
            let listed = (200..300).contains(&reply.status) && models(body).is_some();
            let mut support = capability(body);
            if support.is_none() {
                // Never POST (even a malformed generation could incur charges).
                // The secondary read uses neither a credential nor a request body.
                let options = send(agent()?.options(plan.responses.as_str()))?;
                support = match (options.status, error_code(&options.body)) {
                    (
                        400 | 404 | 405 | 501,
                        "unsupported_endpoint"
                        | "responses_not_supported"
                        | "chat_completions_only",
                    ) => Some(false),
                    (200..=299, _) => advertised(&options.body),
                    _ => None,
                };
            }
            match support {
                Some(false) => {
                    out.responses = "unsupported";
                    return Err("gateway_not_responses_compatible");
                }
                Some(true) => out.responses = "supported",
                None => return Err("unknown"),
            }
            // Public model catalogs also accept arbitrary keys. Require the
            // same URL to challenge an anonymous read before claiming success.
            if !listed || send(agent()?.get(plan.url.as_str()))?.status != 401 {
                return Err("unknown");
            }
            out.verified = true;
        }
    }
    if !matches!(plan.read, Read::Gateway | Read::Anthropic) {
        // The selected official preset declares this protocol. We did not
        // create a response and cannot establish the key's inference grants.
        out.responses = "supported";
    }
    Ok(())
}

#[cfg(test)]
#[path = "profile_key_check_tests.rs"]
mod tests;

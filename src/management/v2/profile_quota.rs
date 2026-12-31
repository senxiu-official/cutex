//! Root-only per-profile quota routes:
//! `GET /v2/profiles/{profile}/quota[?refresh=true|?cacheOnly=true]`,
//! `GET|PUT /v2/profiles/{profile}/quota-config`.
//! `{profile}` is a profile ID or exact name (percent-encoded).
//!
//! The gauges come from the profile's quota-config (HTTP reader) when one is
//! enabled, else, for ChatGPT-login profiles, from the native rate limits
//! (`profile_quota_native`), for Claude profiles from the subscription usage
//! (`profile_quota_claude`); `source` says which (`quotaConfig` | `native` |
//! `claude` | null) and `nativeQuota` carries the native snapshot metadata.

use std::net::TcpStream;

use serde::Deserialize;
use serde::Serialize;
use serde_json::json;

use crate::config::usage_pricing::{Currency, ExchangeRates};
use crate::http::server::write_json_response;
use crate::http::server::SimpleHttpRequest;
use crate::profiles::quota;

use super::usage::catalog::{self, FxCache};
use super::usage::estimate::FxQuote;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct GaugeView<'a> {
    #[serde(flatten)]
    gauge: &'a quota::Gauge,
    #[serde(skip_serializing_if = "Option::is_none")]
    balance_currency: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    balance_usd: Option<BalanceUsd>,
}

#[derive(Serialize)]
struct BalanceUsd {
    amount: f64,
    #[serde(flatten)]
    quote: FxQuote,
}

fn original_balance(gauge: &quota::Gauge) -> Option<(Currency, f64)> {
    if gauge.kind != "balance" {
        return None;
    }
    // HTTP quota readers already format only CNY with ¥, and other known
    // currencies with their ISO code. Keep that string as the primary display.
    let balance = gauge.balance.as_deref()?;
    let (currency, amount) = match balance.strip_prefix('¥') {
        Some(amount) => (Currency::Cny, amount),
        None => {
            let (code, amount) = balance.split_once(' ')?;
            (Currency::parse(code)?, amount)
        }
    };
    let amount: f64 = amount.parse().ok()?;
    (amount.is_finite() && amount >= 0.0).then_some((currency, amount))
}

fn balance_view<'a>(gauge: &'a quota::Gauge, rates: &ExchangeRates, fx: Option<&FxCache>) -> GaugeView<'a> {
    let balance = original_balance(gauge);
    GaugeView {
        gauge,
        balance_currency: balance.map(|(currency, _)| currency.code()),
        balance_usd: balance.filter(|(currency, _)| *currency != Currency::Usd).and_then(|(currency, amount)| {
            let amount = (rates.convert(amount, currency, Currency::Usd) * 100.0).round() / 100.0;
            amount.is_finite().then(|| BalanceUsd { amount, quote: FxQuote::new(currency, rates, fx) })
        }),
    }
}

fn gauge_views(gauges: &[quota::Gauge]) -> Vec<GaugeView<'_>> {
    if !gauges.iter().any(|gauge| original_balance(gauge)
        .is_some_and(|(currency, _)| currency != Currency::Usd))
    {
        return gauges.iter().map(|gauge| balance_view(gauge, &ExchangeRates::default(), None)).collect();
    }
    let settings = crate::config::usage_pricing::current();
    let (rates, source, fx) = catalog::cache_dir().ok()
        .map(|dir| catalog::effective_rates(&dir, &settings))
        .unwrap_or((settings.exchange_rates, "config", None));
    let automatic_fx = fx.as_ref().filter(|_| source == "auto");
    gauges.iter().map(|gauge| balance_view(gauge, &rates, automatic_fx)).collect()
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProfileQuotaRoute {
    Gauges,
    Config,
    Alerts,
}

/// `(profile, route)` for `/v2/profiles/{profile}/quota[-config]`.
pub fn parse_path(path: &str) -> Option<(String, ProfileQuotaRoute)> {
    let rest = path.strip_prefix("/v2/profiles/")?;
    let (encoded, route) = if let Some(encoded) = rest.strip_suffix("/quota-config") {
        (encoded, ProfileQuotaRoute::Config)
    } else if let Some(encoded) = rest.strip_suffix("/quota-alerts") {
        (encoded, ProfileQuotaRoute::Alerts)
    } else {
        (rest.strip_suffix("/quota")?, ProfileQuotaRoute::Gauges)
    };
    if encoded.is_empty() || encoded.contains('/') {
        return None;
    }
    let decoded = percent_decode(encoded)?;
    (!decoded.is_empty() && !decoded.contains('/') && !decoded.chars().any(char::is_control))
        .then_some((decoded, route))
}

pub(super) fn percent_decode(encoded: &str) -> Option<String> {
    let bytes = encoded.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let hex = encoded.get(index + 1..index + 3)?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            index += 3;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(out).ok()
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct QuotaConfigUpdate {
    /// `custom` or a reader name (`quota::Reader`); `auto` is refused.
    #[serde(default)]
    preset: Option<String>,
    #[serde(default)]
    primary: Option<quota::Config>,
    #[serde(default)]
    extras: Option<Vec<quota::Config>>,
}

impl QuotaConfigUpdate {
    fn unknown_field(&self) -> Option<String> {
        self.primary
            .iter()
            .chain(self.extras.iter().flatten())
            .find_map(|config| config.extra.keys().next().cloned())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QuotaRead {
    Normal,
    Refresh,
    CacheOnly,
}

fn quota_read(path: &str) -> Result<QuotaRead, String> {
    let Some((_, query)) = path.split_once('?') else {
        return Ok(QuotaRead::Normal);
    };
    let mut refresh = false;
    let mut cache_only = false;
    for (name, value) in url::form_urlencoded::parse(query.as_bytes()) {
        match (name.as_ref(), value.as_ref()) {
            ("refresh", "true") => refresh = true,
            ("refresh", "false") => refresh = false,
            ("cacheOnly", "true") => cache_only = true,
            ("cacheOnly", "false") => cache_only = false,
            ("refresh", other) => return Err(format!("refresh must be true or false, got {other}")),
            ("cacheOnly", _) => return Err("cacheOnly must be true or false".into()),
            (other, _) => return Err(format!("unsupported query parameter: {other}")),
        }
    }
    match (refresh, cache_only) {
        (true, true) => Err("refresh and cacheOnly cannot both be true".into()),
        (true, false) => Ok(QuotaRead::Refresh),
        (false, true) => Ok(QuotaRead::CacheOnly),
        (false, false) => Ok(QuotaRead::Normal),
    }
}

/// The gauges of one profile, as `GET /v2/profiles/{p}/quota` reports them.
pub struct ProfileGauges {
    pub gauges: Vec<quota::Gauge>,
    pub native_quota: Option<serde_json::Value>,
    /// `quotaConfig` | `native` | `claude` | `claudeApi` | None.
    pub source: Option<&'static str>,
}

/// r290 P12: local snapshot only; management's refreshers own upstream polling.
pub fn cached_gauges(account:&crate::profiles::model::StoredAccount)->anyhow::Result<ProfileGauges> {
    if account.cli_kind == crate::profiles::model::CliKind::Antigravity {
        return Ok(ProfileGauges { gauges: crate::runtime::antigravity::quota_gauges(account, false)?, native_quota: None, source: Some("antigravity") });
    }
    let now=chrono::Utc::now().timestamp();
    let (gauges,source)=if super::profile_quota_native::native_quota_applies(account) {
        (super::profile_quota_native::load_at(&super::profile_quota_native::store_dir()?,&account.id).unwrap_or_default().gauges(now,super::profile_quota_native::display_interval_secs()),Some("native"))
    } else if super::profile_quota_claude::claude_quota_applies(account) {
        let key=super::profile_quota_claude::profile_account(account);
        let registry=crate::runtime::claude_accounts::load_cached();
        if registry.find(&key).is_some_and(|a|a.kind==crate::runtime::claude_accounts::ClaudeAccountKind::Api) {(Vec::new(),Some("claudeApi"))}else{
            (super::profile_quota_claude::load_at(&super::profile_quota_native::store_dir()?,&key).unwrap_or_default().gauges(now,super::profile_quota_claude::interval_secs()),Some("claude"))
        }
    } else {(quota::cached_gauges(account)?,Some("quotaConfig"))};
    Ok(ProfileGauges{gauges,native_quota:None,source})
}

/// Read a profile's gauges (`refresh` = force an upstream read now).
pub fn read_gauges(account: &crate::profiles::model::StoredAccount, refresh: bool) -> anyhow::Result<ProfileGauges> {
    if account.cli_kind == crate::profiles::model::CliKind::Antigravity {
        return Ok(ProfileGauges { gauges: crate::runtime::antigravity::quota_gauges(account, refresh)?, native_quota: None, source: Some("antigravity") });
    }
    // Precedence: an enabled quota-config (HTTP reader) wins; native
    // rate limits serve ChatGPT-login profiles without one.
    let native = super::profile_quota_native::native_quota_applies(account);
    let claude = super::profile_quota_claude::claude_quota_applies(account);
    // Claude: the profile's Claude account decides (subscription
    // windows = "claude", API usage totals = "claudeApi").
    let mut claude_source = "claude";
    let (gauges, native_quota) = if native {
        super::profile_quota_native::quota_view(account, refresh).map(|(gauges, meta)| (gauges, Some(meta)))?
    } else if claude {
        super::profile_quota_claude::quota_view(account, refresh).map(|(gauges, meta, source)| {
            claude_source = source;
            (gauges, Some(meta))
        })?
    } else {
        (quota::gauges(account, refresh)?, None)
    };
    let source = if native {
        Some("native")
    } else if claude {
        Some(claude_source)
    } else if super::profile_quota_native::has_explicit_quota_config(account) {
        Some("quotaConfig")
    } else {
        None
    };
    if !native && !claude && !refresh && gauges.iter().any(|g| g.past_unobserved_reset(chrono::Utc::now().timestamp())) {
        spawn_http_reset_read(account.clone());
    }
    Ok(ProfileGauges { gauges, native_quota, source })
}

/// Deduplicate reset-triggered HTTP reads and bound retries after failures.
fn spawn_http_reset_read(account: crate::profiles::model::StoredAccount) {
    static READS: std::sync::Mutex<std::collections::BTreeMap<String, i64>> =
        std::sync::Mutex::new(std::collections::BTreeMap::new());
    let now = chrono::Utc::now().timestamp();
    let mut reads = READS.lock().unwrap_or_else(|e| e.into_inner());
    if reads.get(&account.id).is_some_and(|at| now.saturating_sub(*at) < 30) { return; }
    reads.retain(|_, at| now.saturating_sub(*at) < 30);
    reads.insert(account.id.clone(), now);
    drop(reads);
    let _ = std::thread::Builder::new().name("cutex-http-quota-reset".into()).spawn(move || {
        match quota::gauges(&account, true) {
            Ok(gauges) => {
                if let Ok(repository) = super::repository::management_v2_repository() {
                    let _ = super::server::append_cutex_event(repository,
                        super::services::HOST_EVENT_SESSION_ID, super::model::EventCorrelation::default(),
                        super::profile_quota_native::PROFILE_QUOTA_UPDATED_EVENT,
                        json!({"profile":{"id":account.id,"name":account.name},"source":"quotaConfig",
                            "gauges":gauge_views(&gauges),"nativeQuota":null,"hostId":crate::platform::host::current_host_name()}));
                }
            }
            Err(error) => eprintln!("profile quota: reset read failed: {error:#}"),
        }
    });
}

pub(super) fn handle(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    profile: &str,
    route: ProfileQuotaRoute,
) -> anyhow::Result<()> {
    let bad_request = |stream: &mut TcpStream, message: &str| {
        super::server::write_v2_error(
            stream,
            400,
            "Bad Request",
            "invalid_request",
            message,
            false,
            json!({}),
        )
    };
    let account = match quota::find_profile(profile) {
        Ok(Some(account)) => account,
        Ok(None) => return super::profiles_api::not_found(stream, profile),
        Err(error) => {
            return super::server::write_v2_error(
                stream,
                503,
                "Service Unavailable",
                "profile_store_unavailable",
                "the profile store could not be read",
                true,
                json!({ "diagnostic": format!("{error:#}") }),
            )
        }
    };
    if account.cli_kind == crate::profiles::model::CliKind::Antigravity {
        if crate::management::users::current_principal().is_some_and(|principal| !principal.is_owner()) {
            return super::server::write_v2_error(stream, 403, "Forbidden", "owner_required",
                "Antigravity subscription belongs to the host owner", false, json!({}));
        }
        if route == ProfileQuotaRoute::Config && request.method == "PUT" {
            return bad_request(stream, "Antigravity quota comes from the official CLI");
        }
    }
    match (request.method.as_str(), route) {
        ("GET", ProfileQuotaRoute::Gauges) => {
            let mode = match quota_read(&request.path) {
                Ok(mode) => mode,
                Err(message) => return bad_request(stream, &message),
            };
            let result = match mode {
                QuotaRead::CacheOnly => match super::profile_quota_claude::cached_subscription_view(&account) {
                    Ok(Some((gauges, native_quota))) => Ok(ProfileGauges { gauges, native_quota: Some(native_quota), source: Some("claude") }),
                    Ok(None) => return super::server::write_v2_error(
                        stream, 422, "Unprocessable Content", "quota_cache_unsupported",
                        "cacheOnly is available for Claude subscription quota", false, json!({}),
                    ),
                    Err(error) => Err(error),
                },
                mode => read_gauges(&account, mode == QuotaRead::Refresh),
            };
            match result {
                Ok(ProfileGauges { gauges, native_quota, source }) => write_json_response(
                    stream,
                    200,
                    "OK",
                    &json!({
                        "contractVersion": 2,
                        "profile": { "id": account.id, "name": account.name },
                        "gauges": gauge_views(&gauges),
                        "source": source,
                        "nativeQuota": native_quota,
                    }),
                ),
                Err(error) => super::server::write_v2_error(
                    stream,
                    500,
                    "Internal Server Error",
                    "quota_read_failed",
                    &format!("{error:#}"),
                    true,
                    json!({}),
                ),
            }
        }
        ("GET", ProfileQuotaRoute::Config) => {
            write_json_response(stream, 200, "OK", &quota::config_view(&account))
        }
        ("PUT", ProfileQuotaRoute::Config) => {
            let update: QuotaConfigUpdate = match serde_json::from_slice(&request.body) {
                Ok(update) => update,
                Err(error) => {
                    return bad_request(stream, &format!("strict quota-config body required: {error}"))
                }
            };
            // The stored config tolerates unknown fields (persistence audit);
            // this API input stays strict.
            if let Some(field) = update.unknown_field() {
                return bad_request(stream, &format!("strict quota-config body required: unknown field `{field}`"));
            }
            let preset = match update.preset.as_deref().map(quota::Choice::parse_settable).transpose() {
                Ok(preset) => preset.unwrap_or_else(|| quota::Choice::of(&account)),
                Err(message) => return bad_request(stream, &message),
            };
            match quota::update_config(
                &account.id,
                preset,
                update.primary.unwrap_or_else(|| account.options.quota.clone()),
                update.extras.unwrap_or_else(|| account.options.quotas.clone()),
            ) {
                Ok(updated) => write_json_response(stream, 200, "OK", &quota::config_view(&updated)),
                Err(error) => bad_request(stream, &format!("{error:#}")),
            }
        }
        _ => super::server::write_v2_error(
            stream,
            405,
            "Method Not Allowed",
            "method_not_allowed",
            "use GET for quota, GET or PUT for quota-config",
            false,
            json!({}),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn balance_view_keeps_the_original_string_and_only_converts_known_currencies() {
        let mut gauge = quota::Gauge {
            id: "primary".into(), label: "DS".into(), display_label: None, kind: "balance",
            remaining_percent: None, balance: Some("¥45.22".into()), reset_at: None, window_label: None,
            observed_at: Some(123), stale: true, error: None, used_percent: None, source: None,
        };
        let rates = ExchangeRates { aud: 1.5, cny: 7.2 };
        let mut fx = FxCache {
            date: Some("2026-12-10".into()),
            rates: [("CNY".into(), 7.2)].into(),
            ..Default::default()
        };
        let result = json!(balance_view(&gauge, &rates, Some(&fx)));
        assert_eq!(result["balance"], "¥45.22");
        assert_eq!(result["balanceCurrency"], "CNY");
        assert_eq!(result["balanceUsd"], json!({"amount":6.28,"rate":7.2,"rateDate":"2026-12-10","rateSource":"auto"}));
        assert_eq!(result["stale"], true);
        fx.rates.clear();
        assert_eq!(json!(balance_view(&gauge, &rates, Some(&fx)))["balanceUsd"],
            json!({"amount":6.28,"rate":7.2,"rateSource":"config"}));
        gauge.balance = Some("USD 4.20".into());
        let usd = json!(balance_view(&gauge, &rates, None));
        assert_eq!(usd["balanceCurrency"], "USD");
        assert!(usd.get("balanceUsd").is_none());
        for balance in ["45.22", "no limit", "JPY 45.22", "¥NaN"] {
            gauge.balance = Some(balance.into());
            let value = json!(balance_view(&gauge, &rates, None));
            assert!(value.get("balanceCurrency").is_none());
            assert!(value.get("balanceUsd").is_none());
        }
    }

    #[test]
    fn quota_paths_decode_profile_and_reject_traversal() {
        assert_eq!(
            parse_path("/v2/profiles/GLM/quota"),
            Some(("GLM".to_string(), ProfileQuotaRoute::Gauges))
        );
        assert_eq!(
            parse_path("/v2/profiles/my%20glm/quota-config"),
            Some(("my glm".to_string(), ProfileQuotaRoute::Config))
        );
        assert_eq!(
            parse_path("/v2/profiles/my%20glm/quota-alerts"),
            Some(("my glm".to_string(), ProfileQuotaRoute::Alerts))
        );
        assert_eq!(parse_path("/v2/profiles//quota"), None);
        assert_eq!(parse_path("/v2/profiles/a/b/quota"), None);
        assert_eq!(parse_path("/v2/profiles/a%2Fb/quota"), None);
        assert_eq!(parse_path("/v2/profiles/a/other"), None);
        assert_eq!(parse_path("/v2/profiles/%zz/quota"), None);
        assert_eq!(quota_read("/x?refresh=true"), Ok(QuotaRead::Refresh));
        assert_eq!(quota_read("/x"), Ok(QuotaRead::Normal));
        assert_eq!(quota_read("/x?cacheOnly=true&refresh=false"), Ok(QuotaRead::CacheOnly));
        assert!(quota_read("/x?refresh=true&cacheOnly=true").is_err());
        assert!(quota_read("/x?refresh=1").is_err());
        assert!(quota_read("/x?other=1").is_err());
    }

    #[test]
    fn quota_config_update_is_strict() {
        let update: QuotaConfigUpdate = serde_json::from_value(json!({
            "preset": "usage_endpoint",
            "extras": [{ "enabled": true, "label": "GLMw", "window_label": "week",
                         "value_pointer": "/rate_limits/1/remaining",
                         "limit_pointer": "/rate_limits/1/limit",
                         "reset_pointer": "/rate_limits/1/reset_at" }]
        }))
        .unwrap();
        assert_eq!(update.preset.as_deref(), Some("usage_endpoint"));
        assert_eq!(
            quota::Choice::parse_settable(update.preset.as_deref().unwrap()),
            Ok(quota::Choice::Reader(quota::Reader::UsageEndpoint))
        );
        assert!(quota::Choice::parse_settable("auto").is_err());
        assert_eq!(update.extras.unwrap()[0].window_label.as_deref(), Some("week"));
        assert!(serde_json::from_value::<QuotaConfigUpdate>(json!({ "secret": 1 })).is_err());
        let nested: QuotaConfigUpdate = serde_json::from_value(json!({ "primary": { "secret": 1 } })).unwrap();
        assert_eq!(nested.unknown_field().as_deref(), Some("secret"));
        let extras: QuotaConfigUpdate = serde_json::from_value(json!({ "extras": [{}, { "x": 1 }] })).unwrap();
        assert_eq!(extras.unknown_field().as_deref(), Some("x"));
        // display_label is a known field (r250 refuses it as unknown).
        let display: QuotaConfigUpdate = serde_json::from_value(json!({ "primary": { "label": "DS", "display_label": "余额" } })).unwrap();
        assert_eq!(display.unknown_field(), None);
        assert_eq!(display.primary.unwrap().display_label.as_deref(), Some("余额"));
    }
}

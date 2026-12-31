//! Startup tier selection for the exact project account and Native model.
use serde_json::{json, Value};
use std::time::{Duration, Instant};

use super::client::AppServerHandle;
use crate::management::v2::member_settings::annotate_available_tiers;
use crate::agent_management::profile_scope::UltrafastFailure;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Availability {
    Supported,
    Unsupported,
    Unknown,
}

impl Availability {
    pub fn from_catalog(row: &Value) -> Self {
        match row["ultrafastAvailability"].as_str() {
            Some("supported") => Self::Supported,
            Some("unsupported") => Self::Unsupported,
            _ if row["availableServiceTiers"].as_array()
                .is_some_and(|tiers| tiers.iter().any(|tier| tier["id"] == "ultrafast")) => Self::Supported,
            _ => Self::Unknown,
        }
    }
}

fn bounded_read(handle: &AppServerHandle) -> impl FnMut(&str, Value) -> Option<Value> + '_ {
    let deadline = Instant::now() + Duration::from_secs(2);
    move |method, params| {
        let remaining = super::startup::remaining(deadline, method).ok()?;
        // request_with_timeout also clamps to the startup-scoped handle.
        handle.request_with_timeout(method, params, remaining).ok()
    }
}

fn read_features(thread: Option<&str>, read: &mut impl FnMut(&str, Value) -> Option<Value>) -> Option<Value> {
    let mut cursor = Value::Null;
    let mut seen = std::collections::BTreeSet::new();
    let mut features = Vec::new();
    for _ in 0..32 {
        let page = read("experimentalFeature/list", json!({"threadId":thread,"limit":200,"cursor":cursor}))?;
        let rows = page["data"].as_array()?;
        features.extend(rows.iter().cloned());
        if page["nextCursor"].is_null() {
            return Some(json!({"data":features}));
        }
        let next = page["nextCursor"].as_str()?;
        if rows.is_empty() || next.is_empty() || !seen.insert(next.to_owned()) {
            return None;
        }
        cursor = json!(next);
    }
    None
}

pub fn annotate_catalog(handle: &AppServerHandle, response: &mut Value, thread: Option<&str>, claude: bool) {
    annotate_catalog_with(response, thread, claude, &mut bounded_read(handle));
}

fn annotate_catalog_with(
    response: &mut Value,
    thread: Option<&str>,
    claude: bool,
    read: &mut impl FnMut(&str, Value) -> Option<Value>,
) {
    let advertises_speed = response.pointer("/result/data").and_then(Value::as_array)
        .is_some_and(|rows| rows.iter().any(|row| {
            ["serviceTiers", "additionalSpeedTiers"].iter().any(|field| row[*field].as_array().is_some_and(|tiers| !tiers.is_empty()))
        }));
    let (requirements, features) = if advertises_speed {
        (read("configRequirements/read", json!({})), read_features(thread, read))
    } else {
        (None, None)
    };
    annotate_available_tiers(response, requirements.as_ref(), features.as_ref(), claude);
}

pub(super) fn supports(handle: &AppServerHandle, model: &str, thread: Option<&str>) -> Availability {
    supports_model(model, thread, bounded_read(handle))
}

fn supports_model(model: &str, thread: Option<&str>, mut read: impl FnMut(&str, Value) -> Option<Value>) -> Availability {
    let mut cursor = Value::Null;
    let mut seen = std::collections::BTreeSet::new();
    for _ in 0..32 {
        let Some(models) = read("model/list", json!({"limit":100,"includeHidden":true,"cursor":cursor})) else {
            return Availability::Unknown;
        };
        let Some(rows) = models["data"].as_array() else { return Availability::Unknown };
        if let Some(row) = rows.iter().find(|row| row["id"] == model || row["model"] == model) {
            let mut response = json!({"result":{"data":[row]}});
            annotate_catalog_with(&mut response, thread, false, &mut read);
            return Availability::from_catalog(&response["result"]["data"][0]);
        }
        if models["nextCursor"].is_null() {
            return Availability::Unsupported;
        }
        let Some(next) = models["nextCursor"].as_str() else { return Availability::Unknown };
        if rows.is_empty() || next.is_empty() || !seen.insert(next.to_owned()) {
            return Availability::Unknown;
        }
        cursor = json!(next);
    }
    Availability::Unknown
}

pub(super) fn apply_tier(tier: &mut Option<Option<String>>, availability: Availability) {
    if availability == Availability::Supported {
        *tier = Some(Some("ultrafast".into()));
    } else if availability == Availability::Unsupported
        && tier.as_ref().and_then(|value| value.as_deref()).is_none_or(|value| value == "ultrafast")
    {
        *tier = Some(Some("default".into()));
    }
}

pub(super) fn reconcile(
    handle: &AppServerHandle,
    response: &mut Value,
    thread: &str,
    availability: Availability,
    preferred_tier: Option<&str>,
) -> Option<UltrafastFailure> {
    reconcile_with(response, thread, availability, preferred_tier, bounded_read(handle))
}

fn reconcile_with(
    response: &mut Value,
    thread: &str,
    availability: Availability,
    preferred_tier: Option<&str>,
    mut request: impl FnMut(&str, Value) -> Option<Value>,
) -> Option<UltrafastFailure> {
    let current = response["serviceTier"].as_str();
    let (target, outcome) = match (availability, current) {
        (Availability::Supported, Some("ultrafast")) => return None,
        (Availability::Supported, _) => ("ultrafast", None),
        (Availability::Unsupported, Some("ultrafast")) => (
            preferred_tier.filter(|tier| *tier != "ultrafast").unwrap_or("default"),
            Some(UltrafastFailure::Unavailable),
        ),
        (Availability::Unsupported, _) => return Some(UltrafastFailure::Unavailable),
        (Availability::Unknown, _) => return Some(UltrafastFailure::Unverified),
    };
    // The manager already verified the thread id and its durable occurrence.
    // A resident thread ignores resume overrides, so change only this setting.
    let patched = request("thread/settings/update", json!({"threadId":thread,"serviceTier":target}));
    if patched.is_none() {
        return Some(UltrafastFailure::UpdateUnconfirmed);
    }
    let confirmed = request("thread/resume", json!({"threadId":thread,"excludeTurns":true}));
    if !confirmed.as_ref().is_some_and(|readback| {
        readback["thread"]["id"] == thread && readback["model"] == response["model"]
            && readback["serviceTier"] == target
    }) {
        return Some(UltrafastFailure::UpdateUnconfirmed);
    }
    response["serviceTier"] = json!(target);
    outcome
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn project_ultrafast_uses_the_exact_native_model_and_requirements() {
        let verify = |model: &str, permitted: bool| supports_model(model, Some("thread"), |method, params| match method {
            "model/list" => Some(json!({"data":[
                {"id":"native","model":"native","serviceTiers":[{"id":"ultrafast","name":"Ultrafast"}]},
                {"id":"ordinary","model":"ordinary"}]})),
            "configRequirements/read" => Some(json!({"supportsIndependentSpeedModes":true,
                "requirements":{"featureRequirements":{"ultrafast_mode":permitted}}})),
            "experimentalFeature/list" => {
                assert_eq!(params["threadId"], "thread");
                if params["cursor"].is_null() {
                    Some(json!({"data":[{"name":"another_feature","enabled":false}],"nextCursor":"200"}))
                } else {
                    assert_eq!(params["cursor"], "200");
                    Some(json!({"data":[{"name":"ultrafast_mode","enabled":true}]}))
                }
            }
            _ => None,
        });
        assert_eq!(verify("native", true), Availability::Supported);
        assert_eq!(verify("native", false), Availability::Unsupported);
        assert_eq!(verify("ordinary", true), Availability::Unsupported);
        assert_eq!(verify("unlisted", true), Availability::Unsupported);
        let mut tier = None;
        apply_tier(&mut tier, Availability::Supported);
        assert_eq!(tier, Some(Some("ultrafast".into())));
        apply_tier(&mut tier, Availability::Unsupported);
        assert_eq!(tier, Some(Some("default".into())));
        let mut priority = Some(Some("priority".to_owned()));
        apply_tier(&mut priority, Availability::Unsupported);
        assert_eq!(priority.as_ref().and_then(|tier| tier.as_deref()), Some("priority"));
    }

    #[test]
    fn project_ultrafast_resident_thread_requires_verified_settings_readback() {
        let original = json!({"thread":{"id":"same"},"model":"actual","serviceTier":"priority"});
        let mut response = original.clone();
        let mut requests = Vec::new();
        assert_eq!(reconcile_with(&mut response, "same", Availability::Supported, None, |method, params| {
            requests.push((method.to_owned(), params));
            Some(if method == "thread/settings/update" { json!({}) } else {
                json!({"thread":{"id":"same"},"model":"actual","serviceTier":"ultrafast"})
            })
        }), None);
        assert_eq!(response["serviceTier"], "ultrafast");
        assert_eq!(requests, [
            ("thread/settings/update".into(), json!({"threadId":"same","serviceTier":"ultrafast"})),
            ("thread/resume".into(), json!({"threadId":"same","excludeTurns":true})),
        ]);
        assert_eq!(reconcile_with(&mut response, "same", Availability::Supported, None, |_, _| panic!("already correct")), None);
        let mut response = original.clone();
        assert_eq!(reconcile_with(&mut response, "same", Availability::Unsupported, None, |_, _| panic!("keep Fast")),
            Some(UltrafastFailure::Unavailable));
        assert_eq!(reconcile_with(&mut response, "same", Availability::Supported, None, |method, _| {
            (method == "thread/settings/update").then(|| json!({}))
        }), Some(UltrafastFailure::UpdateUnconfirmed));
        assert_eq!(response, original);
    }

    #[test]
    fn project_ultrafast_repeated_and_empty_feature_pages_are_unverified() {
        for data in [json!([]), json!([{"name":"other","enabled":false}])] {
            assert!(read_features(None, &mut |_, _| Some(json!({"data":data,"nextCursor":"repeat"}))).is_none());
        }
    }
}

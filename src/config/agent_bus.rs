//! Agent Bus delivery settings (`config.json` `agent_bus`, `/v2/settings`
//! `agentBus`; capability `wake-busy-wait`).
//!
//! `wake_busy_wait_secs` (r217h1 / r217h2, typed in r220): how long a wake or
//! a delegation result for a busy Codex recipient waits for its running turn
//! to end before it is read at the recipient's next step instead (native
//! `soon`). Absent or not a number = 120 s; `0` = next step at once; negative
//! or `null` = never early (wait for the turn to end, the r217 behaviour; the
//! owner decides after a few days of `cutex-wake-read` logs whether to keep
//! it). Read per delivery: a change applies without a restart.
//!
//! The block stays lenient like the r217h1 raw object: a hand-edited value of
//! the wrong type never breaks the rest of `config.json` (it reads as the
//! default). A negative value is saved back as `null` (same meaning).
//!
//! `operation_notices` (`/v2/settings` `agentBus.operationNotices`; capability
//! `operation-notice-switches-v1`, owner 2026-12-28 "to interrupt less"):
//! host switches, all on by default, for routine notices sent into agent
//! conversations. `memberLifecycle` off: a batch of only ordinary
//! starts / stops / restarts is not delivered; `runtimeSettings` off: a batch
//! of only model / reasoning effort / fast mode / service tier changes is not
//! delivered. Decided once, when a new batch forms
//! (`agent_bus::operation_notices`); anything else in the batch (failures,
//! permissions, Agent Operator access, accounts, archive, old formats) keeps
//! it. The facts are still recorded. `serviceChanges` off (added before
//! r357 shipped, same capability): a service-management notice
//! (`SERVICE_CHANGED`, `services::change_notice`) that becomes ready is
//! dropped instead of queued; the service registry keeps the change.

use std::time::Duration;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{json, Value};

/// Default of `agent_bus.wake_busy_wait_secs`.
pub const DEFAULT_WAKE_BUSY_WAIT_SECS: u64 = 120;
/// Largest value `/v2/settings` accepts (a hand-edited larger one still
/// works, capped at 1e9 s).
pub const MAX_WAKE_BUSY_WAIT_SECS: u64 = 86_400;

/// The stored `wake_busy_wait_secs`.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum WakeBusyWait {
    /// Absent (or not a number): [`DEFAULT_WAKE_BUSY_WAIT_SECS`].
    #[default]
    Default,
    /// `null` or negative: never early (wait for the turn to end).
    AfterTurn,
    /// Seconds, `>= 0` (`0` = next step at once).
    Secs(f64),
}

pub const DEFAULT_WAKE_CHAIN_LIMIT: u32 = 5;
pub const MAX_WAKE_CHAIN_LIMIT: u32 = 20;
pub const DEFAULT_PA_WAKE_CHAIN_LIMIT: u32 = 50;
pub const MAX_PA_WAKE_CHAIN_LIMIT: u32 = 1000;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct AgentBusSettings {
    pub wake_busy_wait: WakeBusyWait,
    pub result_coalescing: super::result_coalescing::ResultCoalescing,
    pub wake_chain_limit: Option<u32>,
    pub pa_wake_chain_limit: u32,
    pub operation_notices: OperationNoticeSwitches,
}

impl Default for AgentBusSettings {
    fn default() -> Self {
        Self {
            wake_busy_wait: WakeBusyWait::default(),
            result_coalescing: Default::default(),
            wake_chain_limit: Some(DEFAULT_WAKE_CHAIN_LIMIT),
            pa_wake_chain_limit: DEFAULT_PA_WAKE_CHAIN_LIMIT,
            operation_notices: OperationNoticeSwitches::default(),
        }
    }
}

/// Capability of `agentBus.operationNotices`.
pub const OPERATION_NOTICE_SWITCHES_FEATURE: &str = "operation-notice-switches-v1";

/// Which routine operation notices this host sends into agent conversations
/// (both on by default: the behaviour before the switches existed).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OperationNoticeSwitches {
    /// Ordinary starts, stops and restarts of a member.
    pub member_lifecycle: bool,
    /// Model, reasoning effort, fast mode and service tier changes.
    pub runtime_settings: bool,
    /// Service management notices (`SERVICE_CHANGED`: a service's settings
    /// changed, or it was started, stopped, restarted, woken or removed).
    pub service_changes: bool,
}

impl Default for OperationNoticeSwitches {
    fn default() -> Self {
        Self { member_lifecycle: true, runtime_settings: true, service_changes: true }
    }
}

const OPERATION_NOTICES_KEY: &str = "operation_notices";
const MEMBER_LIFECYCLE_KEY: &str = "member_lifecycle";
const RUNTIME_SETTINGS_KEY: &str = "runtime_settings";
const SERVICE_CHANGES_KEY: &str = "service_changes";

impl OperationNoticeSwitches {
    /// `config.json`: anything but a boolean reads as on.
    fn from_raw(value: &Value) -> Self {
        let on = |key: &str| value.get(key).and_then(Value::as_bool).unwrap_or(true);
        Self {
            member_lifecycle: on(MEMBER_LIFECYCLE_KEY),
            runtime_settings: on(RUNTIME_SETTINGS_KEY),
            service_changes: on(SERVICE_CHANGES_KEY),
        }
    }

    /// A partial `{"memberLifecycle": bool, "runtimeSettings": bool,
    /// "serviceChanges": bool}`; the other switches keep their values.
    fn patched(self, patch: &Value) -> Result<Self, String> {
        let object = patch.as_object().ok_or("agentBus.operationNotices: must be an object")?;
        let mut next = self;
        for (key, value) in object {
            let on = value.as_bool().ok_or_else(|| format!("agentBus.operationNotices.{key}: must be true or false"))?;
            match key.as_str() {
                "memberLifecycle" => next.member_lifecycle = on,
                "runtimeSettings" => next.runtime_settings = on,
                "serviceChanges" => next.service_changes = on,
                other => return Err(format!("agentBus.operationNotices: unsupported field {other}")),
            }
        }
        Ok(next)
    }

    fn view(self) -> Value {
        json!({
            "memberLifecycle": self.member_lifecycle,
            "runtimeSettings": self.runtime_settings,
            "serviceChanges": self.service_changes,
        })
    }

    /// Only the switches that are off (absent = on).
    fn stored(self) -> Option<Value> {
        let mut object = serde_json::Map::new();
        if !self.member_lifecycle {
            object.insert(MEMBER_LIFECYCLE_KEY.into(), json!(false));
        }
        if !self.runtime_settings {
            object.insert(RUNTIME_SETTINGS_KEY.into(), json!(false));
        }
        if !self.service_changes {
            object.insert(SERVICE_CHANGES_KEY.into(), json!(false));
        }
        (!object.is_empty()).then_some(Value::Object(object))
    }
}

const WAKE_BUSY_WAIT_KEY: &str = "wake_busy_wait_secs";
const WAKE_CHAIN_LIMIT_KEY: &str = "wake_chain_limit";
const PA_WAKE_CHAIN_LIMIT_KEY: &str = "pa_wake_chain_limit";

fn pa_wake_chain_limit(value: &Value) -> Option<u32> {
    value.as_u64().and_then(|limit| u32::try_from(limit).ok())
        .filter(|limit| (1..=MAX_PA_WAKE_CHAIN_LIMIT).contains(limit))
}

fn wake_chain_limit(value: &Value) -> Result<Option<u32>, String> {
    if value.is_null() {
        return Ok(None);
    }
    value.as_u64().and_then(|limit| u32::try_from(limit).ok())
        .filter(|limit| (1..=MAX_WAKE_CHAIN_LIMIT).contains(limit))
        .map(Some)
        .ok_or_else(|| format!("agentBus.wakeChainLimit: must be 1-{MAX_WAKE_CHAIN_LIMIT} or null"))
}

/// A whole number of seconds as a JSON integer, else as a float.
fn secs_json(secs: f64) -> Value {
    if secs.fract() == 0.0 && secs >= 0.0 && secs <= u64::MAX as f64 {
        json!(secs as u64)
    } else {
        json!(secs)
    }
}

impl WakeBusyWait {
    /// The r217h1 reading of a raw `wake_busy_wait_secs` value.
    fn from_raw(value: Option<&Value>) -> Self {
        match value {
            None => Self::Default,
            Some(Value::Null) => Self::AfterTurn,
            Some(Value::Number(number)) => match number.as_f64() {
                Some(secs) if secs < 0.0 => Self::AfterTurn,
                Some(secs) if secs.is_finite() => Self::Secs(secs),
                _ => Self::Default,
            },
            Some(_) => Self::Default,
        }
    }

    /// The effective wait; `None` = never early.
    pub fn duration(&self) -> Option<Duration> {
        match self {
            Self::Default => Some(Duration::from_secs(DEFAULT_WAKE_BUSY_WAIT_SECS)),
            Self::AfterTurn => None,
            Self::Secs(secs) => Some(Duration::from_secs_f64(secs.clamp(0.0, 1e9))),
        }
    }

    /// `/v2/settings` value: seconds, or `null` = never early.
    pub fn view(&self) -> Value {
        match self {
            Self::Default => json!(DEFAULT_WAKE_BUSY_WAIT_SECS),
            Self::AfterTurn => Value::Null,
            Self::Secs(secs) => secs_json(*secs),
        }
    }
}

impl AgentBusSettings {
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }

    /// How long a wake / delegation result for a busy recipient waits for
    /// its turn to end; `None` = never early.
    pub fn wake_busy_wait(&self) -> Option<Duration> {
        self.wake_busy_wait.duration()
    }

    /// Apply a partial `/v2/settings` `agentBus` object:
    /// `{"wakeBusyWaitSecs": <0..=86400> | <negative> | null}` (negative and
    /// `null` = never early, stored as `null`).
    pub fn patched(&self, patch: &Value) -> Result<Self, String> {
        let object = patch.as_object().ok_or("agentBus: must be an object")?;
        let mut next = *self;
        for (key, value) in object {
            match key.as_str() {
                "wakeChainLimit" => next.wake_chain_limit = wake_chain_limit(value)?,
                "paWakeChainLimit" => next.pa_wake_chain_limit = pa_wake_chain_limit(value)
                    .ok_or_else(|| format!("agentBus.paWakeChainLimit: must be 1-{MAX_PA_WAKE_CHAIN_LIMIT}"))?,
                "resultCoalescing" => next.result_coalescing = next.result_coalescing.patched(value)?,
                "operationNotices" => next.operation_notices = next.operation_notices.patched(value)?,
                "wakeBusyWaitSecs" => {
                    next.wake_busy_wait = match value {
                        Value::Null => WakeBusyWait::AfterTurn,
                        Value::Number(number) => match number.as_f64() {
                            Some(secs) if secs < 0.0 => WakeBusyWait::AfterTurn,
                            Some(secs) if secs <= MAX_WAKE_BUSY_WAIT_SECS as f64 => WakeBusyWait::Secs(secs),
                            _ => {
                                return Err(format!(
                                    "agentBus.wakeBusyWaitSecs: must be 0-{MAX_WAKE_BUSY_WAIT_SECS} seconds, or negative / null (wait for the turn to end)"
                                ))
                            }
                        },
                        _ => {
                            return Err(
                                "agentBus.wakeBusyWaitSecs: must be a number of seconds or null".to_string()
                            )
                        }
                    };
                }
                other => return Err(format!("agentBus: unsupported field {other}")),
            }
        }
        Ok(next)
    }

    /// `/v2/settings` fields: `agentBus`, `agentBusDefault`, `agentBusRange`.
    pub fn view(&self) -> Value {
        json!({
            "agentBus": { "wakeBusyWaitSecs": self.wake_busy_wait.view(), "wakeChainLimit": self.wake_chain_limit, "paWakeChainLimit": self.pa_wake_chain_limit, "resultCoalescing": self.result_coalescing, "operationNotices": self.operation_notices.view() },
            "agentBusDefault": { "wakeBusyWaitSecs": DEFAULT_WAKE_BUSY_WAIT_SECS, "wakeChainLimit": DEFAULT_WAKE_CHAIN_LIMIT, "paWakeChainLimit": DEFAULT_PA_WAKE_CHAIN_LIMIT, "resultCoalescing": super::result_coalescing::ResultCoalescing::default(), "operationNotices": OperationNoticeSwitches::default().view() },
            "agentBusRange": { "wakeBusyWaitSecs": [0, MAX_WAKE_BUSY_WAIT_SECS], "wakeChainLimit": [1, MAX_WAKE_CHAIN_LIMIT], "paWakeChainLimit": [1, MAX_PA_WAKE_CHAIN_LIMIT], "resultCoalescing": {"quietSecs":[0,3600],"maxWaitSecs":[0,3600],"coldQuietSecs":[0,3600],"coldMaxWaitSecs":[0,3600]} },
        })
    }
}

impl Serialize for AgentBusSettings {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut object = serde_json::Map::new();
        if self.wake_chain_limit != Some(DEFAULT_WAKE_CHAIN_LIMIT) {
            object.insert(WAKE_CHAIN_LIMIT_KEY.into(), json!(self.wake_chain_limit));
        }
        if self.pa_wake_chain_limit != DEFAULT_PA_WAKE_CHAIN_LIMIT {
            object.insert(PA_WAKE_CHAIN_LIMIT_KEY.into(), json!(self.pa_wake_chain_limit));
        }
        if self.result_coalescing != super::result_coalescing::ResultCoalescing::default() {
            object.insert("result_coalescing".into(), serde_json::to_value(self.result_coalescing).map_err(serde::ser::Error::custom)?);
        }
        if let Some(switches) = self.operation_notices.stored() {
            object.insert(OPERATION_NOTICES_KEY.into(), switches);
        }
        match self.wake_busy_wait {
            WakeBusyWait::Default => {}
            WakeBusyWait::AfterTurn => {
                object.insert(WAKE_BUSY_WAIT_KEY.into(), Value::Null);
            }
            WakeBusyWait::Secs(secs) => {
                object.insert(WAKE_BUSY_WAIT_KEY.into(), secs_json(secs));
            }
        }
        object.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for AgentBusSettings {
    /// Never fails: anything but an object reads as the default.
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        Ok(Self {
            wake_busy_wait: WakeBusyWait::from_raw(value.get(WAKE_BUSY_WAIT_KEY)),
            wake_chain_limit: value.get(WAKE_CHAIN_LIMIT_KEY).and_then(|limit| wake_chain_limit(limit).ok())
                .unwrap_or(Some(DEFAULT_WAKE_CHAIN_LIMIT)),
            pa_wake_chain_limit: value.get(PA_WAKE_CHAIN_LIMIT_KEY).and_then(pa_wake_chain_limit)
                .unwrap_or(DEFAULT_PA_WAKE_CHAIN_LIMIT),
            result_coalescing: value.get("result_coalescing").map(super::result_coalescing::ResultCoalescing::from_raw).unwrap_or_default(),
            operation_notices: value.get(OPERATION_NOTICES_KEY).map(OperationNoticeSwitches::from_raw).unwrap_or_default(),
        })
    }
}

/// The current settings from `config.json` (default when unreadable).
pub fn current() -> AgentBusSettings {
    crate::config::store::load_codez_config().agent_bus
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(json: &str) -> AgentBusSettings {
        let config: crate::profiles::model::CodezConfig = serde_json::from_str(json).unwrap();
        config.agent_bus
    }

    #[test]
    fn config_reading_matches_r217h1() {
        let default = Some(Duration::from_secs(DEFAULT_WAKE_BUSY_WAIT_SECS));
        for (json, expected) in [
            ("{}", default),
            (r#"{"agent_bus":{}}"#, default),
            (r#"{"agent_bus":"x"}"#, default),
            (r#"{"agent_bus":null}"#, default),
            (r#"{"agent_bus":{"wake_busy_wait_secs":"x"}}"#, default),
            (r#"{"agent_bus":{"wake_busy_wait_secs":0}}"#, Some(Duration::ZERO)),
            (r#"{"agent_bus":{"wake_busy_wait_secs":30}}"#, Some(Duration::from_secs(30))),
            (r#"{"agent_bus":{"wake_busy_wait_secs":2.5}}"#, Some(Duration::from_millis(2500))),
            (r#"{"agent_bus":{"wake_busy_wait_secs":-1}}"#, None),
            (r#"{"agent_bus":{"wake_busy_wait_secs":null}}"#, None),
        ] {
            assert_eq!(parsed(json).wake_busy_wait(), expected, "{json}");
        }
        // A wrong-typed value never breaks the rest of the config.
        let config: crate::profiles::model::CodezConfig =
            serde_json::from_str(r#"{"agent_bus":{"wake_busy_wait_secs":[1]},"default_profile":"p"}"#).unwrap();
        assert_eq!(config.default_profile.as_deref(), Some("p"));
        assert!(config.agent_bus.is_default());
    }

    #[test]
    fn config_round_trip() {
        let saved = |settings: AgentBusSettings| {
            let mut config = crate::profiles::model::CodezConfig::default();
            config.agent_bus = settings;
            serde_json::to_value(&config).unwrap()
        };
        // Default: no block at all.
        assert!(saved(AgentBusSettings::default()).get("agent_bus").is_none());
        // Never early is an explicit null (absent would be the default).
        let never = parsed(r#"{"agent_bus":{"wake_busy_wait_secs":-1}}"#);
        assert_eq!(saved(never)["agent_bus"], json!({"wake_busy_wait_secs": null}));
        let reparsed: crate::profiles::model::CodezConfig = serde_json::from_value(saved(never)).unwrap();
        assert_eq!(reparsed.agent_bus.wake_busy_wait(), None);
        let thirty = parsed(r#"{"agent_bus":{"wake_busy_wait_secs":30}}"#);
        assert_eq!(saved(thirty)["agent_bus"], json!({"wake_busy_wait_secs": 30}));
        let zero = parsed(r#"{"agent_bus":{"wake_busy_wait_secs":0}}"#);
        assert_eq!(saved(zero)["agent_bus"], json!({"wake_busy_wait_secs": 0}));
    }

    #[test]
    fn wake_chain_limit_uses_default_and_round_trips_unlimited() {
        let settings = AgentBusSettings::default();
        assert_eq!(settings.view()["agentBus"]["wakeChainLimit"], 5);
        assert_eq!(settings.view()["agentBusDefault"]["wakeChainLimit"], 5);
        assert_eq!(settings.view()["agentBusRange"]["wakeChainLimit"], json!([1, 20]));
        for limit in [json!(1), json!(5), json!(20), Value::Null] {
            let patched = settings.patched(&json!({"wakeChainLimit": limit})).unwrap();
            assert_eq!(patched.view()["agentBus"]["wakeChainLimit"], limit);
            let saved = serde_json::to_value(patched).unwrap();
            if limit.is_null() {
                assert_eq!(saved.get("wake_chain_limit"), Some(&Value::Null));
            }
            assert_eq!(serde_json::from_value::<AgentBusSettings>(saved).unwrap(), patched);
        }
        for bad in [json!(0), json!(21), json!(2.5), json!("5"), json!(true)] {
            assert!(settings.patched(&json!({"wakeChainLimit": bad})).is_err());
        }
    }

    #[test]
    fn personal_maid_limit_round_trips_independently() {
        let settings = AgentBusSettings::default();
        assert_eq!(settings.view()["agentBus"]["paWakeChainLimit"], 50);
        let updated = settings.patched(&json!({"paWakeChainLimit":75,"wakeChainLimit":null})).unwrap();
        assert_eq!(updated.pa_wake_chain_limit, 75);
        assert_eq!(updated.wake_chain_limit, None);
        let serialized = serde_json::to_value(updated).unwrap();
        assert_eq!(serialized["pa_wake_chain_limit"], 75);
        assert_eq!(serde_json::from_value::<AgentBusSettings>(serialized).unwrap(), updated);
        assert!(settings.patched(&json!({"paWakeChainLimit":0})).is_err());
        assert!(settings.patched(&json!({"paWakeChainLimit":1001})).is_err());
    }

    #[test]
    fn operation_notice_switches_default_on_patch_partially_and_store_only_off() {
        let settings = AgentBusSettings::default();
        assert_eq!(settings.view()["agentBus"]["operationNotices"], json!({"memberLifecycle": true, "runtimeSettings": true, "serviceChanges": true}));
        assert_eq!(settings.view()["agentBusDefault"]["operationNotices"], json!({"memberLifecycle": true, "runtimeSettings": true, "serviceChanges": true}));
        // Default: nothing written.
        assert!(serde_json::to_value(settings).unwrap().get(OPERATION_NOTICES_KEY).is_none());
        // A partial patch keeps the other switch.
        let lifecycle_off = settings.patched(&json!({"operationNotices": {"memberLifecycle": false}})).unwrap();
        assert_eq!(lifecycle_off.operation_notices, OperationNoticeSwitches { member_lifecycle: false, runtime_settings: true, service_changes: true });
        let both_off = lifecycle_off.patched(&json!({"operationNotices": {"runtimeSettings": false}})).unwrap();
        assert_eq!(both_off.operation_notices, OperationNoticeSwitches { member_lifecycle: false, runtime_settings: false, service_changes: true });
        let saved = serde_json::to_value(both_off).unwrap();
        assert_eq!(saved[OPERATION_NOTICES_KEY], json!({"member_lifecycle": false, "runtime_settings": false}));
        assert_eq!(serde_json::from_value::<AgentBusSettings>(saved).unwrap(), both_off);
        let services_off = both_off.patched(&json!({"operationNotices": {"serviceChanges": false}})).unwrap();
        assert_eq!(services_off.operation_notices, OperationNoticeSwitches { member_lifecycle: false, runtime_settings: false, service_changes: false });
        let saved_all = serde_json::to_value(services_off).unwrap();
        assert_eq!(saved_all[OPERATION_NOTICES_KEY], json!({"member_lifecycle": false, "runtime_settings": false, "service_changes": false}));
        assert_eq!(serde_json::from_value::<AgentBusSettings>(saved_all).unwrap(), services_off);
        let back_on = services_off.patched(&json!({"operationNotices": {"memberLifecycle": true, "runtimeSettings": true, "serviceChanges": true}})).unwrap();
        assert_eq!(back_on, settings);
        assert!(serde_json::to_value(back_on).unwrap().get(OPERATION_NOTICES_KEY).is_none());
        for bad in [
            json!({"operationNotices": {"memberLifecycle": "off"}}),
            json!({"operationNotices": {"memberLifecycle": 0}}),
            json!({"operationNotices": {"bogus": false}}),
            json!({"operationNotices": false}),
        ] {
            assert!(settings.patched(&bad).is_err(), "{bad}");
        }
        // Hand-edited config: a wrong type reads as on and never breaks the rest.
        for (json, expected) in [
            (r#"{"agent_bus":{"operation_notices":{"member_lifecycle":false}}}"#, OperationNoticeSwitches { member_lifecycle: false, runtime_settings: true, service_changes: true }),
            (r#"{"agent_bus":{"operation_notices":{"member_lifecycle":"no","runtime_settings":false}}}"#, OperationNoticeSwitches { member_lifecycle: true, runtime_settings: false, service_changes: true }),
            (r#"{"agent_bus":{"operation_notices":{"service_changes":false}}}"#, OperationNoticeSwitches { member_lifecycle: true, runtime_settings: true, service_changes: false }),
            (r#"{"agent_bus":{"operation_notices":[false]}}"#, OperationNoticeSwitches::default()),
            (r#"{"agent_bus":{"wake_busy_wait_secs":30}}"#, OperationNoticeSwitches::default()),
        ] {
            assert_eq!(parsed(json).operation_notices, expected, "{json}");
        }
    }

    #[test]
    fn settings_patch_and_view() {
        let settings = AgentBusSettings::default();
        let view = settings.view();
        assert_eq!(view["agentBus"]["wakeBusyWaitSecs"], 120);
        assert_eq!(view["agentBusDefault"]["wakeBusyWaitSecs"], 120);
        assert_eq!(view["agentBus"]["resultCoalescing"]["claudeSubscription"]["quietSecs"], 120);
        let patched = settings.patched(&json!({"resultCoalescing":{"codex":{"enabled":false}}})).unwrap();
        assert!(!patched.result_coalescing.codex.enabled);
        let roundtrip: AgentBusSettings = serde_json::from_value(serde_json::to_value(patched).unwrap()).unwrap();
        assert_eq!(roundtrip, patched);
        assert_eq!(view["agentBusRange"]["wakeBusyWaitSecs"], json!([0, 86400]));
        let zero = settings.patched(&json!({"wakeBusyWaitSecs": 0})).unwrap();
        assert_eq!(zero.wake_busy_wait(), Some(Duration::ZERO));
        assert_eq!(zero.view()["agentBus"]["wakeBusyWaitSecs"], 0);
        let never = settings.patched(&json!({"wakeBusyWaitSecs": null})).unwrap();
        assert_eq!(never.wake_busy_wait(), None);
        assert_eq!(never.view()["agentBus"]["wakeBusyWaitSecs"], Value::Null);
        assert_eq!(settings.patched(&json!({"wakeBusyWaitSecs": -5})).unwrap(), never);
        let max = settings.patched(&json!({"wakeBusyWaitSecs": 86400})).unwrap();
        assert_eq!(max.wake_busy_wait(), Some(Duration::from_secs(86_400)));
        assert_eq!(settings.patched(&json!({})).unwrap(), settings);
        for bad in [
            json!({"wakeBusyWaitSecs": 86401}),
            json!({"wakeBusyWaitSecs": "60"}),
            json!({"wakeBusyWaitSecs": true}),
            json!({"bogus": 1}),
            json!(60),
        ] {
            assert!(settings.patched(&bad).is_err(), "{bad}");
        }
    }
}

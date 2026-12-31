//! Host limits for command-based continuation waits. These bound resource use
//! independently of the handler's execution permissions and approval policy.
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", try_from = "Value")]
pub struct ExternalCommandLimits {
    pub per_agent: u32,
    pub per_host: u32,
    pub timeout_seconds: u32,
}

impl Default for ExternalCommandLimits {
    fn default() -> Self {
        Self {
            per_agent: 2,
            per_host: 8,
            timeout_seconds: 3600,
        }
    }
}

impl ExternalCommandLimits {
    pub(crate) fn is_default(&self) -> bool {
        self == &Self::default()
    }

    /// The agent and host ceilings are independent. Both must have room.
    pub(crate) fn patched(self, patch: &Value) -> Result<Self, String> {
        self.merge(patch, false)
    }

    fn merge(mut self, patch: &Value, stored: bool) -> Result<Self, String> {
        let fields = patch
            .as_object()
            .filter(|fields| !fields.is_empty())
            .ok_or("externalCommandLimits: expected a nonempty object")?;
        for (field, value) in fields {
            let (slot, max) = match field.as_str() {
                "perAgent" => (&mut self.per_agent, 64),
                "perHost" => (&mut self.per_host, 256),
                "timeoutSeconds" => (&mut self.timeout_seconds, 86_400),
                // A newer writer may have persisted additional limits. Keep
                // the owner PATCH contract strict to catch misspelled edits.
                _ if stored => continue,
                _ => return Err("externalCommandLimits: unknown field".into()),
            };
            if stored {
                if let Some(number) = value
                    .as_i64()
                    .map(i128::from)
                    .or_else(|| value.as_u64().map(i128::from))
                {
                    let bounded = number.clamp(1, i128::from(max));
                    if number != bounded {
                        eprintln!("warning: external_command_limits.{field}={number} outside 1..={max}, using {bounded}");
                    }
                    *slot = bounded as u32;
                    continue;
                }
            }
            *slot = value
                .as_u64()
                .and_then(|n| u32::try_from(n).ok())
                .filter(|n| (1..=max).contains(n))
                .ok_or_else(|| {
                    format!("externalCommandLimits.{field}: expected an integer from 1 to {max}")
                })?;
        }
        Ok(self)
    }
}

impl TryFrom<Value> for ExternalCommandLimits {
    type Error = String;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        Self::default().merge(&value, true)
    }
}

/// Read outside management, AskStore and command-slot locks. Callers reject
/// new work on read failure. The timeout ceiling applies at declaration.
/// Recheck the concurrency ceilings before launch without extending the
/// persisted deadline or interrupting commands that already started.
pub fn external_command_limits() -> anyhow::Result<ExternalCommandLimits> {
    Ok(super::store::load_codez_config_checked()?.external_command_limits)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::profiles::model::CodezConfig;
    use serde_json::json;

    #[test]
    fn external_command_limits_preserve_old_configs_and_round_trip_at_the_bounds() {
        let mut config: CodezConfig = serde_json::from_value(json!({})).unwrap();
        let defaults = config.external_command_limits;
        assert_eq!(
            json!(defaults),
            json!({"perAgent":2,"perHost":8,"timeoutSeconds":3600})
        );
        assert!(json!(&config).get("external_command_limits").is_none());
        for value in [
            json!({"perAgent":1,"perHost":1,"timeoutSeconds":1}),
            json!({"perAgent":64,"perHost":256,"timeoutSeconds":86400}),
            json!({"perAgent":8,"perHost":1,"timeoutSeconds":120}),
        ] {
            config.external_command_limits = defaults.patched(&value).unwrap();
            let saved = json!(&config);
            assert_eq!(saved["external_command_limits"], value);
            let reloaded: CodezConfig = serde_json::from_value(saved).unwrap();
            assert_eq!(
                reloaded.external_command_limits,
                config.external_command_limits
            );
        }
        let partial: CodezConfig =
            serde_json::from_value(json!({"external_command_limits":{"perHost":1}})).unwrap();
        assert_eq!(
            partial.external_command_limits,
            ExternalCommandLimits {
                per_host: 1,
                ..defaults
            }
        );
    }

    #[test]
    fn external_command_limits_ignore_future_fields_on_disk_only() {
        for (value, host) in [
            (json!({"future": {"nested": true}}), 8),
            (json!({"perHost": 3, "enabled": true}), 3),
        ] {
            let config: CodezConfig =
                serde_json::from_value(json!({"external_command_limits":value})).unwrap();
            assert_eq!(
                config.external_command_limits,
                ExternalCommandLimits {
                    per_host: host,
                    ..Default::default()
                }
            );
            assert!(ExternalCommandLimits::default().patched(&value).is_err());
        }
    }

    #[test]
    fn external_command_limits_clamp_only_disk_integers() {
        for (value, expected) in [
            (
                json!({"perAgent":0,"perHost":-1,"timeoutSeconds":0,"future":true}),
                [1, 1, 1],
            ),
            (
                json!({"perAgent":65,"perHost":257,"timeoutSeconds":86401}),
                [64, 256, 86400],
            ),
            (
                json!({"perAgent":i64::MIN,"perHost":u64::MAX}),
                [1, 256, 3600],
            ),
        ] {
            let config: CodezConfig =
                serde_json::from_value(json!({"external_command_limits":value})).unwrap();
            let limits = config.external_command_limits;
            assert_eq!(
                [limits.per_agent, limits.per_host, limits.timeout_seconds],
                expected
            );
            assert!(ExternalCommandLimits::default().patched(&value).is_err());
        }
    }

    #[test]
    fn external_command_limits_reject_invalid_durable_values_and_patches() {
        let schema = crate::management::v2::schema_export::validator(
            "external-command-limits",
            "partialLimits",
        )
        .unwrap();
        for invalid in [
            json!(null),
            json!(false),
            json!({}),
            json!([]),
            json!({"perHost":1.5}),
            json!({"perAgent":true}),
            json!({"perAgent":"2"}),
            json!({"timeoutSeconds":null}),
        ] {
            assert!(!schema.is_valid(&invalid), "{invalid}");
            assert!(
                ExternalCommandLimits::default().patched(&invalid).is_err(),
                "{invalid}"
            );
            assert!(
                serde_json::from_value::<CodezConfig>(json!({"external_command_limits":invalid}))
                    .is_err(),
                "{invalid}"
            );
        }
    }
}

//! Checked action observations. A receipt never infers one observation from
//! another, and status and step summaries never contain control values.
use super::model::{RelayError, Result};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json};

/// Optional fields use omission; an explicit null is not an observation.
pub(super) fn present<'de, D, T>(deserializer: D) -> std::result::Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

#[derive(Deserialize, Serialize)]
#[serde(untagged)]
pub(super) enum Checked {
    Boolean(bool),
    Mixed(Mixed),
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Mixed {
    Mixed,
}

#[derive(Deserialize, Serialize)]
#[serde(untagged)]
enum Readback {
    Text(String),
    Boolean(bool),
    Selection(Vec<String>),
}

impl Readback {
    fn bounded(&self) -> bool {
        match self {
            Self::Text(text) => text.chars().count() <= 512,
            Self::Boolean(_) => true,
            Self::Selection(items) => {
                items.len() <= 100
                    && items.iter().all(|item| item.chars().count() <= 512)
                    && items.iter().map(String::len).sum::<usize>() <= 2048
            }
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Navigation {
    Started,
    SameDocument,
    Committed,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Evidence {
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    down_ack: Option<bool>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    up_ack: Option<bool>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    trusted_event: Option<bool>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    observed: Option<bool>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    before: Option<Readback>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    after: Option<Readback>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    changed: Option<bool>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    verified: Option<bool>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    redacted: Option<bool>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    navigation: Option<Navigation>,
}

impl Evidence {
    pub(super) fn validate(&self, negotiated: bool) -> Result<()> {
        if !negotiated
            || [
                self.down_ack,
                self.up_ack,
                self.trusted_event,
                self.observed,
                self.redacted,
            ]
            .contains(&Some(false))
            || self.redacted()
                && (self.before.is_some() || self.after.is_some() || self.changed.is_some())
            || [&self.before, &self.after]
                .into_iter()
                .flatten()
                .any(|value| !value.bounded())
        {
            return Err(RelayError::new("invalid_result"));
        }
        Ok(())
    }

    pub(super) fn redacted(&self) -> bool {
        self.redacted == Some(true)
    }

    pub(super) fn navigated(&self) -> bool {
        self.navigation.is_some()
    }
}

/// Also used at the façade boundary before passing an error into the kernel.
pub(crate) fn checked(value: &Value, negotiated: bool) -> Result<Value> {
    let evidence = Evidence::deserialize(value).map_err(|_| RelayError::new("invalid_result"))?;
    evidence.validate(negotiated)?;
    Ok(json!(evidence))
}

pub(crate) fn flags(value: &Value) -> Option<Value> {
    let mut value = checked(value, true).ok()?;
    omit_values(&mut value);
    value
        .as_object()
        .is_some_and(|fields| !fields.is_empty())
        .then_some(value)
}

pub(super) fn omit_values(value: &mut Value) {
    if let Some(fields) = value.as_object_mut() {
        fields.remove("before");
        fields.remove("after");
    }
}

/// Preserve the positions and outcomes of partial batches, including not_run.
pub(crate) fn step_flags(value: &Value) -> Option<Value> {
    let steps = value.as_array()?;
    if !(1..=crate::agent_bus::mcp_browser::MAX_ACTION_BATCH).contains(&steps.len()) {
        return None;
    }
    let mut observed = false;
    let mut out = Vec::with_capacity(steps.len());
    for step in steps {
        let status = step["status"].as_str()?;
        let mut item = json!({"status":status});
        match status {
            "done" | "failed" => {
                if let Some(flags) = step.get("evidence").and_then(flags) {
                    observed = true;
                    item["evidence"] = flags;
                }
            }
            "not_run" => {}
            _ => return None,
        }
        out.push(item);
    }
    observed.then(|| json!(out))
}

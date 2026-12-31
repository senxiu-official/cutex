use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Agent {
    pub host_id: String,
    pub session_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub(crate) enum Resource {
    Agent {
        agent: Agent,
    },
    Artifact {
        host_id: String,
        artifact_id: String,
        version: i64,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct BatchItem {
    pub recipient: Agent,
    pub resource: Resource,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Right {
    See,
    Message,
    Delegate,
    Read,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub(crate) enum Duration {
    #[serde(rename = "untilRevoked")]
    UntilRevoked,
    #[serde(rename = "24h")]
    Day,
    #[serde(rename = "7d")]
    Week,
    #[serde(rename = "30d")]
    Month,
}

impl Duration {
    pub fn expiry_ms(self, start_ms: i64) -> Result<Option<i64>> {
        let days = match self {
            Self::UntilRevoked => return Ok(None),
            Self::Day => 1,
            Self::Week => 7,
            Self::Month => 30,
        };
        Ok(Some(
            start_ms
                .checked_add(days * 86_400_000)
                .ok_or_else(|| anyhow::anyhow!("invalid expiry"))?,
        ))
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Intent {
    pub chip_id: String,
    pub recipient: Agent,
    pub resource: Resource,
    pub rights: BTreeSet<Right>,
    pub duration: Duration,
}

pub(crate) fn right_mask(rights: &BTreeSet<Right>) -> i64 {
    rights.iter().fold(0, |mask, right| {
        mask | match right {
            Right::See => 1,
            Right::Message => 2,
            Right::Delegate => 4,
            Right::Read => 8,
        }
    })
}

impl Intent {
    pub fn right_mask(&self) -> i64 {
        right_mask(&self.rights)
    }

    pub fn validate_for(&self, recipient: &Agent) -> Result<()> {
        ensure!(self.recipient == *recipient, "recipient mismatch");
        ensure!(
            !self.chip_id.is_empty()
                && self.chip_id.len() <= 128
                && !self.chip_id.chars().any(char::is_control),
            "invalid chip ID"
        );
        match &self.resource {
            Resource::Agent { agent } => {
                ensure!(agent != recipient, "self grant");
                ensure!(
                    !agent.host_id.is_empty() && !agent.session_id.is_empty(),
                    "empty agent identity"
                );
                ensure!(
                    matches!(self.right_mask(), 1 | 3 | 5 | 7),
                    "invalid agent rights"
                );
            }
            Resource::Artifact {
                host_id,
                artifact_id,
                version,
            } => {
                ensure!(
                    !host_id.is_empty()
                        && crate::artifacts::is_artifact_id(artifact_id)
                        && *version > 0,
                    "invalid artifact version"
                );
                ensure!(self.right_mask() == 8, "invalid artifact rights");
            }
        }
        Ok(())
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Item {
    pub intent: Intent,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preparation_id: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Envelope {
    pub version: u32,
    pub items: Vec<Item>,
}

impl Envelope {
    pub fn validate_for(&self, recipient: &Agent) -> Result<()> {
        ensure!(
            self.version == 1 && (1..=32).contains(&self.items.len()),
            "invalid grant envelope"
        );
        let mut chips = BTreeSet::new();
        for item in &self.items {
            item.intent.validate_for(recipient)?;
            ensure!(chips.insert(&item.intent.chip_id), "duplicate chip ID");
            let resource_host = match &item.intent.resource {
                Resource::Agent { agent } => &agent.host_id,
                Resource::Artifact { host_id, .. } => host_id,
            };
            ensure!(
                if resource_host == &recipient.host_id {
                    item.preparation_id.is_none()
                } else {
                    item.preparation_id
                        .as_ref()
                        .is_some_and(|id| !id.is_empty() && id.len() <= 128)
                },
                "invalid peer preparation"
            );
        }
        Ok(())
    }
}

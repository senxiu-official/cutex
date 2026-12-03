//! Optional report and follow-up data. A report is not a verified success.
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::self_actions::RecordedSource;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ReportOutcome {
    Succeeded,
    Failed,
    Partial,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum VerificationMethod {
    ReturnedEvidence,
    FilesArtifacts,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum VerificationOutcome {
    Passed,
    Failed,
    Partial,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct VerificationInput {
    pub method: VerificationMethod,
    pub outcome: VerificationOutcome,
    pub detail: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sources: Vec<String>,
}

impl VerificationInput {
    pub(super) fn validate(&self) -> anyhow::Result<()> {
        super::bounded(&self.detail, 8192)?;
        super::require(self.sources.len() <= 32, "invalid_text")?;
        for source in &self.sources {
            super::bounded(source, 1024)?;
        }
        Ok(())
    }
}

/// The authenticated PA records its check, not a server filesystem attestation.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Verification {
    pub check: VerificationInput,
    pub checked_at: DateTime<Utc>,
    pub checked_by: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum StopOrigin {
    Owner,
    Assistant,
    OwnerInstruction,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StopSource {
    pub(super) origin: StopOrigin,
    pub(super) actor: String,
    pub(super) action_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) owner_message: Option<RecordedSource>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StopRequest {
    pub requested_at: DateTime<Utc>,
    pub source: StopSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recipient: Option<super::Seat>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum StopOutcome {
    Stopped,
    PartiallyOccurred,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StopReceipt {
    pub outcome: StopOutcome,
    pub detail: String,
    pub acknowledged_at: DateTime<Utc>,
    pub acknowledged_by: String,
}

impl StopSource {
    pub(super) fn owner(action: &str) -> Self {
        Self {
            origin: StopOrigin::Owner,
            actor: "owner".into(),
            action_id: action.into(),
            owner_message: None,
        }
    }

    pub(super) fn assistant(actor: &str, action: &str) -> Self {
        Self {
            origin: StopOrigin::Assistant,
            actor: actor.into(),
            action_id: action.into(),
            owner_message: None,
        }
    }

    pub(super) fn instruction(actor: &str, action: &str, source: &RecordedSource) -> Self {
        Self {
            origin: StopOrigin::OwnerInstruction,
            actor: actor.into(),
            action_id: action.into(),
            owner_message: Some(source.clone()),
        }
    }
}

/// Replaces both follow-up fields. Null clears a field; it creates no reminder.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Followup {
    pub waiting_on: Option<String>,
    pub next_check_at: Option<DateTime<Utc>>,
}

pub(super) fn validate_text(value: Option<&str>) -> super::Result<()> {
    if let Some(value) = value {
        super::require(value.len() <= 2048, "invalid_text")?;
    }
    Ok(())
}

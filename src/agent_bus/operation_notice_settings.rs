use serde::{Deserialize, Serialize};

const MAX_FIELDS: usize = 12;
const MAX_VALUE: usize = 64;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Setting {
    Model,
    Effort,
    Fast,
    ServiceTier,
    Profile,
    Permissions,
    ApprovalPolicy,
    ApprovalsReviewer,
    Sandbox,
    ClaudeWrite,
    ClaudeExec,
    #[serde(other)]
    Unknown,
}

impl Setting {
    fn title(self) -> Option<&'static str> {
        Some(match self {
            Self::Model => "Model",
            Self::Effort => "Reasoning effort",
            Self::Fast => "Fast mode",
            Self::ServiceTier => "Service tier",
            Self::Profile => "Profile",
            Self::Permissions => "Permission category",
            Self::ApprovalPolicy => "Approval policy",
            Self::ApprovalsReviewer => "Approvals reviewer",
            Self::Sandbox => "Sandbox",
            Self::ClaudeWrite => "Claude write access",
            Self::ClaudeExec => "Claude command execution",
            Self::Unknown => return None,
        })
    }

    fn display(self, value: &str) -> Option<&str> {
        if value == "default" && self != Self::Unknown {
            return Some("default");
        }
        match self {
            Self::Fast | Self::ClaudeWrite | Self::ClaudeExec => match value {
                "on" => Some("on"),
                "off" => Some("off"),
                _ => None,
            },
            Self::Effort => matches!(value, "none" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max" | "dynamic" | "auto" | "ultra")
                .then_some(value),
            Self::ServiceTier => matches!(value, "priority" | "ultrafast").then_some(value),
            Self::ApprovalPolicy => matches!(value, "untrusted" | "on-failure" | "on-request" | "never" | "granular")
                .then_some(value),
            Self::ApprovalsReviewer => matches!(value, "user" | "auto_review" | "autoReview").then_some(value),
            Self::Sandbox => matches!(value, "read-only" | "workspace-write" | "danger-full-access" |
                "readOnly" | "workspaceWrite" | "dangerFullAccess" | "externalSandbox" | "external-sandbox")
                .then_some(value),
            Self::Model | Self::Profile | Self::Permissions => identifier(value.strip_prefix(':').unwrap_or(value))
                .then_some(value),
            Self::Unknown => None,
        }
    }
}

fn identifier(value: &str) -> bool {
    value.len() <= MAX_VALUE
        && value.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
        && value.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-[]".contains(&b))
        && !["sk-", "sk_", "ghp_", "gho_", "github_pat_", "oat", "eyJ", "xox"]
            .iter().any(|prefix| value.starts_with(prefix))
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct Difference {
    field: Setting,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    before: Option<String>,
    after: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub(crate) struct SettingsSummary(Vec<Difference>);

impl SettingsSummary {
    pub(crate) fn change(&mut self, field: Setting, before: Option<&str>, after: Option<&str>) {
        let Some(after) = after.filter(|value| field.display(value).is_some()) else {
            return;
        };
        let before = before.filter(|value| field.display(value).is_some());
        if self.0.len() < MAX_FIELDS && before != Some(after) {
            self.0.push(Difference {
                field,
                before: before.map(str::to_owned),
                after: after.into(),
            });
        }
    }

    pub(crate) fn tier(&mut self, before: Option<&str>, after: Option<&str>) {
        let normalize = |tier| match tier {
            "standard" | "default" => Some("default"),
            "priority" | "fast" => Some("priority"),
            "ultrafast" => Some("ultrafast"),
            _ => None,
        };
        let before = before.or(Some("default")).and_then(normalize);
        let after = after.and_then(normalize);
        if before == Some("ultrafast") || after == Some("ultrafast") {
            self.change(Setting::ServiceTier, before, after);
        } else {
            let enabled = |value| if value == "priority" { "on" } else { "off" };
            self.change(Setting::Fast, before.map(enabled), after.map(enabled));
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Something changed and every change is one of `allowed` (a field this
    /// version does not know is never allowed).
    pub(super) fn only(&self, allowed: &[Setting]) -> bool {
        !self.0.is_empty() && self.0.iter().all(|diff| allowed.contains(&diff.field))
    }

    // Persisted facts may contain fields unknown to this version. Only expose
    // the same allowlisted values in a view as in the model text.
    pub(super) fn visible(&self) -> Self {
        let mut visible = Self::default();
        for diff in self.0.iter().take(MAX_FIELDS) {
            visible.change(diff.field, diff.before.as_deref(), Some(&diff.after));
        }
        visible
    }

    pub(super) fn render(&self) -> Option<String> {
        let fields: Vec<_> = self.0.iter().take(MAX_FIELDS).filter_map(|diff| {
            let after = diff.field.display(&diff.after)?;
            let before = diff.before.as_deref().and_then(|value| diff.field.display(value));
            let title = diff.field.title()?;
            Some(match before {
                Some(before) => format!("{title} {before} → {after}"),
                None => format!("{title} {after}"),
            })
        }).collect();
        (!fields.is_empty()).then(|| fields.join(", "))
    }
}

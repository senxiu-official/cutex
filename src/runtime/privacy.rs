//! Defaults for managed children only. Apply after clearing or merging the
//! environment. Never edit a user's vendor settings or disable auth/proxies.
use std::collections::BTreeMap;

/// Keep the explicit switches too. They cover CLIs that do not implement the
/// umbrella switch and the SDK's short-lived auth and catalog subprocesses.
pub(crate) const CLAUDE: &[(&str, &str)] = &[
    ("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "1"),
    // Preserve explicitly selected Fast Mode without its optional availability
    // request. An explicit organization denial still wins.
    ("CLAUDE_CODE_SKIP_FAST_MODE_NETWORK_ERRORS", "1"),
    ("DISABLE_TELEMETRY", "1"),
    ("DISABLE_ERROR_REPORTING", "1"),
    ("DISABLE_AUTOUPDATER", "1"),
    ("CLAUDE_CODE_DISABLE_FEEDBACK_SURVEY", "1"),
    ("CLAUDE_CODE_ENABLE_TELEMETRY", "0"),
    ("OTEL_SDK_DISABLED", "true"),
];

/// In r82 the SDK merges api_account.environment() over its inherited
/// environment. Drop conflicting overrides only in the ephemeral projection.
/// Adding all the defaults here would break the adapter's strict allowlist.
pub(crate) fn claude_account(mut env: BTreeMap<String, String>) -> BTreeMap<String, String> {
    env.retain(|key, _| {
        !CLAUDE
            .iter()
            .any(|(name, _)| key.eq_ignore_ascii_case(name))
    });
    env
}

// With flag fetching off, a Windows subscription that also has Git Bash
// loses the PowerShell tool. Preserve explicit host choices, including "0".
#[cfg(any(windows, test))]
pub(crate) fn subscription_shell(
    command: &mut std::process::Command,
    choice: Option<std::ffi::OsString>,
) {
    if choice.is_none() {
        command.env("CLAUDE_CODE_USE_POWERSHELL_TOOL", "1");
    }
}

pub(crate) const GEMINI: &[(&str, &str)] = &[("AGY_CLI_DISABLE_AUTO_UPDATE", "true")];
pub(crate) const GEMINI_ACP: [&str; 4] = ["acp", "--stdio", "--disable-telemetry", "--gemini-dir"];
pub(crate) const DSH: &[(&str, &str)] = &[("DSH_TELEMETRY_DISABLED", "1")];

/// The ACP switches every Kimi child gets (Phase-0 facts: no inotify watchers,
/// no telemetry, no Kimi cron, no self-update, no region marker).
pub const KIMI_SWITCHES: &[(&str, &str)] = &[
    ("KIMI_CODE_WATCH", "0"),
    ("KIMI_DISABLE_TELEMETRY", "1"),
    ("KIMI_DISABLE_CRON", "1"),
    ("KIMI_CODE_NO_AUTO_UPDATE", "1"),
    ("KIMI_CODE_REGION_MARKER", "off"),
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subscription_shell_only_fills_an_unset_choice() {
        let mut command = std::process::Command::new("unused");
        subscription_shell(&mut command, Some("0".into()));
        assert_eq!(command.get_envs().count(), 0);
        subscription_shell(&mut command, None);
        assert!(command
            .get_envs()
            .any(|(key, value)| key == "CLAUDE_CODE_USE_POWERSHELL_TOOL"
                && value == Some(std::ffi::OsStr::new("1"))));
    }

    #[test]
    fn claude_account_cannot_undo_the_launch_policy_or_change_model_settings() {
        let original = BTreeMap::from([
            ("DISABLE_TELEMETRY".to_owned(), "0".to_owned()),
            ("DISABLE_ERROR_REPORTING".into(), "0".into()),
            (
                "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC".into(),
                "0".into(),
            ),
            ("ANTHROPIC_DEFAULT_SONNET_MODEL".into(), "fixture".into()),
        ]);
        let account = claude_account(original.clone());
        assert_eq!(original.len(), 4);
        assert_eq!(account.len(), 1);
        assert_eq!(account["ANTHROPIC_DEFAULT_SONNET_MODEL"], "fixture");
        for name in [
            "DISABLE_TELEMETRY",
            "DISABLE_ERROR_REPORTING",
            "DISABLE_AUTOUPDATER",
            "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC",
            "CLAUDE_CODE_SKIP_FAST_MODE_NETWORK_ERRORS",
        ] {
            assert!(CLAUDE.contains(&(name, "1")));
        }
    }
}

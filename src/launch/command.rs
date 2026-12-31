//! Launch command data structure and small builder helpers.

use std::process::Command;

use crate::config::env::{is_product_key, names};
use crate::platform::command::shell_quote;

/// Strip inherited product settings even for detached spawn, where env_clear
/// alone is insufficient. Callers can then explicitly stage scoped values.
pub(crate) fn external_command(program: impl AsRef<std::ffi::OsStr>) -> Command {
    let mut command = Command::new(program);
    clear_product_env(&mut command, std::env::vars_os().map(|(key, _)| key));
    command
}

fn clear_product_env(command: &mut Command, keys: impl Iterator<Item = std::ffi::OsString>) {
    for key in keys.filter(|key| is_product_key(key)) {
        command.env_remove(key);
    }
}

/// Legacy adapters can launch our MCP helper. Keep its instance boundary,
/// without projecting unrelated daemon credentials or copying both aliases.
pub(crate) fn adapter_command(program: impl AsRef<std::ffi::OsStr>) -> Command {
    let mut command = external_command(program);
    forward_legacy_settings(&mut command, adapter_boundary_keys());
    command
}

/// Only the cute_claude backend reads these switches. The foreground TUI
/// connects to an existing backend and needs just the adapter boundary.
pub(crate) fn claude_backend_command(program: impl AsRef<std::ffi::OsStr>) -> Command {
    let mut command = adapter_command(program);
    forward_legacy_settings(
        &mut command,
        ["CUTEX_CLAUDE_SUBAGENT_RESUME", "CUTEX_REQUEST_FINGERPRINTS"],
    );
    command
}

/// Only vendor_python.py accepts a standalone Python cache override.
pub(crate) fn claude_vendor_python_command(program: impl AsRef<std::ffi::OsStr>) -> Command {
    let mut command = external_command(program);
    forward_legacy_settings(&mut command, ["CUTEX_PBS_CACHE"]);
    command
}

// Start from a stripped command. Select the value before decoding (including
// an explicit empty override), then use only the spelling the child reads.
fn forward_legacy_settings(command: &mut Command, keys: impl IntoIterator<Item = &'static str>) {
    for key in keys {
        if let Some(value) = crate::config::env::var_os(key) {
            command.env(key, value);
        }
    }
}

fn adapter_boundary_keys() -> impl Iterator<Item = &'static str> {
    ["CUTEX_HOME", "CUTEX_INSTALL_BASE"].into_iter().chain(
        ["CUTEX_TEST_PRIVATE_HOME", "CUTEX_TEST_FORBID_REAL_HOME"]
            .into_iter()
            .filter(|_| cfg!(debug_assertions)),
    )
}

fn same_key(a: &str, b: &str) -> bool {
    a == b || (cfg!(windows) && a.eq_ignore_ascii_case(b))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LaunchCommand {
    pub program: String,
    pub args: Vec<String>,
    pub envs: Vec<(String, String)>,
    pub env_removes: Vec<String>,
}

impl LaunchCommand {
    pub fn new(program: impl Into<String>) -> Self {
        Self {
            program: program.into(),
            args: Vec::new(),
            envs: Vec::new(),
            env_removes: Vec::new(),
        }
    }

    pub fn arg(mut self, value: impl Into<String>) -> Self {
        self.args.push(value.into());
        self
    }

    pub fn args<I, S>(mut self, values: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.args.extend(values.into_iter().map(Into::into));
        self
    }

    pub fn env(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        let key = key.into();
        if is_product_key(&key) {
            self = self.env_unset(&key);
        }
        self.envs.push((key, value.into()));
        self
    }

    pub fn env_remove(mut self, key: impl Into<String>) -> Self {
        let key = key.into();
        for name in names(&key) {
            if !self.env_removes.iter().any(|k| same_key(k, &name)) {
                self.env_removes.push(name);
            }
        }
        self
    }

    /// Removes both an inherited value and any value added earlier to this launch plan.
    pub fn env_unset(mut self, key: impl Into<String>) -> Self {
        let key = key.into();
        let aliases = names(&key);
        self.envs
            .retain(|(candidate, _)| !aliases.iter().any(|k| same_key(k, candidate)));
        self.env_remove(key)
    }

    pub(crate) fn isolate_adapter(mut self) -> Self {
        for (key, _) in std::env::vars_os().filter(|(key, _)| is_product_key(key)) {
            if let Ok(key) = key.into_string() {
                self = self.env_remove(key);
            }
        }
        for key in adapter_boundary_keys() {
            if let Ok(value) = crate::config::env::var(key) {
                self = self.env(key, value);
            }
        }
        self
    }

    pub fn to_command(&self) -> Command {
        let mut cmd = Command::new(&self.program);
        cmd.args(&self.args);
        for key in &self.env_removes {
            cmd.env_remove(key);
        }
        for (key, value) in &self.envs {
            cmd.env(key, value);
        }
        cmd
    }

    pub fn to_shell_command(&self) -> String {
        let mut parts = Vec::new();
        if !self.env_removes.is_empty() {
            parts.push("env".to_string());
            for key in &self.env_removes {
                parts.push("-u".to_string());
                parts.push(shell_quote(key));
            }
        }
        for (key, value) in &self.envs {
            parts.push(format!("{key}={}", shell_quote(value)));
        }
        parts.push(shell_quote(&self.program));
        parts.extend(self.args.iter().map(|arg| shell_quote(arg)));
        parts.join(" ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn claude_settings_are_scoped_to_the_consuming_child() {
        use std::ffi::OsStr;

        const CASE: &str = "CUTEX_TEST_CLAUDE_FORWARD_CASE";
        const KEYS: [&str; 3] = [
            "CUTEX_CLAUDE_SUBAGENT_RESUME",
            "CUTEX_REQUEST_FINGERPRINTS",
            "CUTEX_PBS_CACHE",
        ];
        let old = ["enabled", "0", "old cache"];
        let new = ["disabled", "1", "new cache"];
        let cases = [
            (None, None),
            (None, Some(old)),
            (Some(new), None),
            (Some(new), Some(old)),
            (Some([""; 3]), Some(old)),
            (None, Some([""; 3])),
        ];
        if let Some(index) = std::env::var_os(CASE) {
            let (current, legacy) = cases[index.to_str().unwrap().parse::<usize>().unwrap()];
            let selected = current.or(legacy);
            for (cmd, allowed) in [
                (claude_backend_command("fixture"), [true, true, false]),
                (
                    claude_vendor_python_command("fixture"),
                    [false, false, true],
                ),
                (adapter_command("fixture"), [false; 3]),
                (external_command("fixture"), [false; 3]),
            ] {
                let env: std::collections::BTreeMap<_, _> = cmd.get_envs().collect();
                for (i, key) in KEYS.iter().enumerate() {
                    let [alias, wire] = names(key);
                    let expected = selected.filter(|_| allowed[i]).map(|v| OsStr::new(v[i]));
                    let planned = env.get(OsStr::new(&wire));
                    assert_eq!(planned.copied().flatten(), expected);
                    if legacy.is_some() {
                        assert!(planned.is_some(), "must remove or replace inherited {wire}");
                    }
                    let alternate = env.get(OsStr::new(&alias));
                    assert_eq!(alternate.copied().flatten(), None);
                    assert!(
                        current.is_none() || alternate.is_some(),
                        "must remove {alias}"
                    );
                }
                for key in ["CUTEX_AGENT_ID", "TETHYS_UNE_AGENT_BUS_TOKEN"] {
                    assert_eq!(env[OsStr::new(key)], None);
                }
            }
            return;
        }

        // Exercise actual alias lookup without mutating the test runner's environment.
        for (index, (current, legacy)) in cases.into_iter().enumerate() {
            let mut child = Command::new(std::env::current_exe().unwrap());
            child
                .args([
                    "--exact",
                    "launch::command::tests::claude_settings_are_scoped_to_the_consuming_child",
                ])
                .env(CASE, index.to_string())
                .env("CUTEX_AGENT_ID", "unrelated")
                .env("TETHYS_UNE_AGENT_BUS_TOKEN", "unrelated");
            for (i, key) in KEYS.iter().enumerate() {
                let [alias, wire] = names(key);
                child.env_remove(&alias).env_remove(&wire);
                if let Some(values) = current {
                    child.env(alias, values[i]);
                }
                if let Some(values) = legacy {
                    child.env(wire, values[i]);
                }
            }
            let output = child.output().unwrap();
            assert!(
                output.status.success()
                    && String::from_utf8_lossy(&output.stdout).contains("1 passed;"),
                "case {index}"
            );
        }
    }

    #[test]
    fn env_unset_removes_planned_values_and_deduplicates_inherited_removal() {
        let launch = LaunchCommand::new("program")
            .env("CUTEX_OBSERVER_URL", "http://127.0.0.1")
            .env_remove("CUTEX_OBSERVER_URL")
            .env_unset("CUTEX_OBSERVER_URL");

        assert!(launch
            .envs
            .iter()
            .all(|(key, _)| key != "CUTEX_OBSERVER_URL"));
        assert_eq!(
            launch
                .env_removes
                .iter()
                .filter(|key| key.as_str() == "CUTEX_OBSERVER_URL")
                .count(),
            1
        );
    }

    #[test]
    fn launch_clears_both_aliases_before_issuing_one_scoped_wire_value() {
        let old = "CUTEX_AGENT_BUS_TOKEN";
        let new = "TETHYS_UNE_AGENT_BUS_TOKEN";
        let plan = LaunchCommand::new("adapter")
            .env(new, "stale")
            .env(old, "scoped")
            .env("DSH_CUTEX_TOKEN", "private");
        let command = plan.to_command();
        let values: std::collections::BTreeMap<_, _> = command.get_envs().collect();
        assert_eq!(values[std::ffi::OsStr::new(new)], None);
        assert_eq!(
            values[std::ffi::OsStr::new(old)],
            Some(std::ffi::OsStr::new("scoped"))
        );
        assert!(!plan.to_shell_command().contains("stale"));
        assert_eq!(plan.envs.len(), 2);
        let cleared = plan.env_unset(new);
        assert!(cleared.envs.iter().all(|(key, _)| key == "DSH_CUTEX_TOKEN"));
        for name in [new, old] {
            assert_eq!(cleared.env_removes.iter().filter(|s| *s == name).count(), 1);
        }
        assert!(!cleared.env_removes.iter().any(|s| s == "DSH_CUTEX_TOKEN"));
    }

    #[test]
    fn external_children_do_not_inherit_dynamic_product_secrets() {
        let mut command = Command::new("fixture");
        let keys = [
            "TETHYS_UNE_MCP_HDR_1",
            "cutex_misc_SECRET",
            "CUTEX_AGENT_ID",
            "HOME",
            "DSH_CUTEX_CONFIG",
        ];
        clear_product_env(&mut command, keys.into_iter().map(Into::into));
        let removed: Vec<_> = command
            .get_envs()
            .map(|(key, value)| {
                assert!(value.is_none());
                key.to_str().unwrap()
            })
            .collect();
        assert_eq!(removed.len(), 3);
        assert!(keys[..3].iter().all(|key| removed.contains(key)));
    }
}

//! Environment defaults for every agent runtime process (Native, Claude, and the DSH / Kimi / Antigravity
//! ACP runtimes) and so for the tool shells it starts.
//!
//! Agents run with a private home (`USERPROFILE`, `HOME`, `DOTNET_CLI_HOME` under the agent's state). The .NET
//! SDK treats each such home as a first run: it appends `<home>\.dotnet\tools` to the owner's real user PATH
//! (`HKCU\Environment`, which no private home redirects; 2026-12-29 the owner's PATH had grown to 10,768
//! characters with 140+ dead entries), may create an ASP.NET development certificate in the user's certificate
//! store, prints a banner and sends telemetry. These defaults turn that off. `DOTNET_SKIP_FIRST_TIME_EXPERIENCE`
//! is not among them: current SDKs (10.0.400 checked) no longer read it.
//!
//! A value the daemon's own environment has is kept: the owner set it explicitly.

/// `(name, value)`: the documented spellings (`false` for the two switches that default to on).
pub const AGENT_CHILD_ENV_DEFAULTS: &[(&str, &str)] = &[
    ("DOTNET_ADD_GLOBAL_TOOLS_TO_PATH", "false"),
    ("DOTNET_GENERATE_ASPNET_CERTIFICATE", "false"),
    ("DOTNET_NOLOGO", "1"),
    // Matches the managed runtimes' telemetry default (off).
    ("DOTNET_CLI_TELEMETRY_OPTOUT", "1"),
];

/// The defaults, each replaced by the daemon's own non-empty value where it has one.
pub fn agent_child_env_defaults() -> Vec<(String, String)> {
    agent_child_env_defaults_from(|key| std::env::var(key).ok())
}

pub fn agent_child_env_defaults_from(lookup: impl Fn(&str) -> Option<String>) -> Vec<(String, String)> {
    AGENT_CHILD_ENV_DEFAULTS
        .iter()
        .map(|(key, default)| {
            let value = lookup(key).filter(|value| !value.is_empty()).unwrap_or_else(|| (*default).to_owned());
            ((*key).to_owned(), value)
        })
        .collect()
}

/// Adds each default whose name `planned` does not already set (a launch's own value wins).
pub fn extend_missing(planned: &mut Vec<(String, String)>) {
    for (key, value) in agent_child_env_defaults() {
        if !planned.iter().any(|(existing, _)| existing.eq_ignore_ascii_case(&key)) {
            planned.push((key, value));
        }
    }
}

/// The same for an environment built as a map (a value already in it wins).
pub fn fill_missing(env: &mut std::collections::BTreeMap<String, String>) {
    for (key, value) in agent_child_env_defaults() {
        if !env.keys().any(|existing| existing.eq_ignore_ascii_case(&key)) {
            env.insert(key, value);
        }
    }
}

/// The same for a command that inherits the daemon's environment: a value the command already sets wins; an
/// inherited one is the daemon's value, which [`agent_child_env_defaults`] already keeps.
pub fn apply_missing(command: &mut std::process::Command) {
    for (key, value) in agent_child_env_defaults() {
        if !command.get_envs().any(|(planned, _)| planned.eq_ignore_ascii_case(&key)) {
            command.env(key, value);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_turn_off_the_dotnet_first_run_side_effects() {
        let defaults = agent_child_env_defaults_from(|_| None);
        assert_eq!(
            defaults,
            [
                ("DOTNET_ADD_GLOBAL_TOOLS_TO_PATH", "false"),
                ("DOTNET_GENERATE_ASPNET_CERTIFICATE", "false"),
                ("DOTNET_NOLOGO", "1"),
                ("DOTNET_CLI_TELEMETRY_OPTOUT", "1"),
            ]
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
        );
    }

    #[test]
    fn an_explicit_daemon_value_is_kept_and_an_empty_one_is_not() {
        let defaults = agent_child_env_defaults_from(|key| match key {
            "DOTNET_ADD_GLOBAL_TOOLS_TO_PATH" => Some("true".into()),
            "DOTNET_NOLOGO" => Some(String::new()),
            _ => None,
        });
        assert!(defaults.contains(&("DOTNET_ADD_GLOBAL_TOOLS_TO_PATH".into(), "true".into())));
        assert!(defaults.contains(&("DOTNET_NOLOGO".into(), "1".into())));
    }

    #[test]
    fn a_launch_value_wins_over_a_default() {
        let mut planned = vec![("dotnet_nologo".to_owned(), "0".to_owned())];
        extend_missing(&mut planned);
        assert_eq!(planned.iter().filter(|(k, _)| k.eq_ignore_ascii_case("DOTNET_NOLOGO")).count(), 1);
        assert_eq!(planned[0].1, "0");
        assert_eq!(planned.len(), AGENT_CHILD_ENV_DEFAULTS.len());

        let mut env = std::collections::BTreeMap::from([("DOTNET_NOLOGO".to_owned(), "0".to_owned())]);
        fill_missing(&mut env);
        assert_eq!(env["DOTNET_NOLOGO"], "0");
        assert!(env.contains_key("DOTNET_ADD_GLOBAL_TOOLS_TO_PATH"));

        let mut command = std::process::Command::new("unused");
        command.env("DOTNET_NOLOGO", "0");
        apply_missing(&mut command);
        let planned: Vec<_> = command.get_envs().map(|(k, v)| (k.to_owned(), v.map(ToOwned::to_owned))).collect();
        assert!(planned.contains(&("DOTNET_NOLOGO".into(), Some("0".into()))));
        assert!(planned.iter().any(|(k, v)| k == "DOTNET_ADD_GLOBAL_TOOLS_TO_PATH" && v.is_some()));
        assert_eq!(planned.len(), AGENT_CHILD_ENV_DEFAULTS.len());
    }

    /// The real SDK: a first run in a fresh private home (as every agent's) with these defaults leaves the user PATH
    /// (HKCU\Environment) as it was.
    ///
    /// Ignored, and runs only with `CUTEX_TEST_REAL_DOTNET=1`: enable it only in a throwaway Windows user or a VM, never
    /// in a real user's account. A private home does not redirect HKCU, so if the SDK does not honour a default (a
    /// `global.json` pinning an older SDK, a renamed variable), it writes that user's PATH (or certificate store)
    /// before this test can fail, and nothing undoes it. The check before running only catches the PATH switch
    /// missing from the defaults table. Ordinary runs rely on the tests of the defaults and of each launch point.
    #[cfg(windows)]
    #[test]
    #[ignore = "runs the real .NET SDK first run: only in a throwaway Windows user or VM, with CUTEX_TEST_REAL_DOTNET=1"]
    fn dotnet_first_run_in_a_private_home_leaves_the_user_path_alone() {
        use std::process::Command;
        if std::env::var("CUTEX_TEST_REAL_DOTNET").as_deref() != Ok("1") {
            eprintln!("CUTEX_TEST_REAL_DOTNET is not 1: skipped (never enable it in a real user's account)");
            return;
        }
        let Some(dotnet) = std::env::var_os("PATH").and_then(|path| {
            std::env::split_paths(&path).map(|dir| dir.join("dotnet.exe")).find(|exe| exe.is_file())
        }) else {
            eprintln!("dotnet not installed: skipped");
            return;
        };
        let defaults = agent_child_env_defaults_from(|_| None);
        assert!(defaults.contains(&("DOTNET_ADD_GLOBAL_TOOLS_TO_PATH".into(), "false".into())));
        let user_path = || {
            let out = Command::new("reg").args(["query", r"HKCU\Environment", "/v", "Path"]).output().expect("reg query");
            String::from_utf8_lossy(&out.stdout).into_owned()
        };
        let root = std::env::temp_dir().join(format!("cutex-dotnet-{}", uuid::Uuid::new_v4().simple()));
        let home = root.join("agent-home");
        for dir in ["", "AppData/Roaming", "AppData/Local"] {
            std::fs::create_dir_all(home.join(dir)).unwrap();
        }
        let before = user_path();
        let status = Command::new(&dotnet)
            .args(["new", "list"])
            .env("DOTNET_CLI_HOME", &home)
            .env("USERPROFILE", &home)
            .env("HOME", &home)
            .env("APPDATA", home.join("AppData/Roaming"))
            .env("LOCALAPPDATA", home.join("AppData/Local"))
            .envs(defaults)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .expect("dotnet runs");
        let after = user_path();
        assert!(status.success(), "dotnet new list: {status}");
        let sentinels = std::fs::read_dir(home.join(".dotnet")).map(|dir| dir.flatten()
            .filter(|entry| entry.file_name().to_string_lossy().ends_with(".dotnetFirstUseSentinel")).count()).unwrap_or(0);
        assert_eq!(sentinels, 1, "the SDK's first run took place in the private home");
        let leaked = after.to_ascii_lowercase().contains(&home.to_string_lossy().to_ascii_lowercase());
        let _ = std::fs::remove_dir_all(&root);
        assert!(before == after, "the user PATH changed");
        assert!(!leaked);
    }
}

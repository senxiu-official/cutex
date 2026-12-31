//! Native feature pins cutex applies to every cute-codex launch it builds.
//!
//! `instant_interrupt` (owner decision D2, native r53 / upstream 0.162): with
//! the feature on, new user input preempts a streaming model response. That
//! interacts with cutex steer, the queue and ExternalInput `soon` delivery, so
//! cutex pins it off until it is evaluated separately. Natives before r53 know
//! the key with default off (r47 - r52 list it as under development), and an
//! unknown `features.*` key is only a warning in every native, so the pin is
//! safe for agents that stay pinned to an older runtime.

use super::{stock::StockBundle, version_registry};
use serde_json::{json, Value};
use std::{fs, io::Read};

/// `-c` value that keeps native instant interrupts off.
pub const INSTANT_INTERRUPT_OFF_OVERRIDE: &str = "features.instant_interrupt=false";

/// Opt in only on a Native process owning a selected --auth-file. Native takes
/// the directory from its verified auth store. Earlier pins ignore this flag.
pub const PROFILE_INSTALLATION_ID_ENV: &str = "CODEX_PROFILE_INSTALLATION_ID";

pub fn profile_owner(launch: super::command::LaunchCommand) -> super::command::LaunchCommand {
    launch
        .env_unset(PROFILE_INSTALLATION_ID_ENV)
        .env(PROFILE_INSTALLATION_ID_ENV, "1")
}

/// Defence in depth for older pins and app-server helpers without --auth-file.
/// Current profile owners also enforce this inside Native after every reload.
pub fn privacy_args() -> impl Iterator<Item = &'static str> {
    [
        "analytics.enabled=false",
        "feedback.enabled=false",
        "check_for_update_on_startup=false",
        r#"otel.exporter="none""#,
        r#"otel.metrics_exporter="none""#,
        r#"otel.trace_exporter="none""#,
    ]
    .into_iter()
    .flat_map(|value| ["-c", value])
}

/// The `-c` pair for [`INSTANT_INTERRUPT_OFF_OVERRIDE`].
pub fn instant_interrupt_off_args() -> [String; 2] {
    ["-c".into(), INSTANT_INTERRUPT_OFF_OVERRIDE.into()]
}

/// Pre-declaration builds. The r81 change was retained through r86 on the
/// 0.177.3 line. New lines and later pins need evidence from their own bundle,
/// never a guessed lower bound, directory label or registry latest.
pub(crate) fn shared_installation(bundle: &StockBundle, version: &str) -> Option<bool> {
    let (base, revision) = version.split_once("-r")?;
    let release = revision.parse::<u32>().ok()?;
    if revision != release.to_string()
        || semver::Version::parse(base).ok()?.to_string() != base
        || !base.bytes().all(|c| c.is_ascii_digit() || c == b'.')
    {
        return None;
    }
    match (base, release) {
        ("0.172.0", 74) | ("0.177.3", 77..=80) => Some(true),
        ("0.177.3", 81..=86) => Some(false),
        _ if release > 86 && declares_privacy(bundle) => Some(false),
        _ => None,
    }
}

/// The protocol schema ships in the bundle. Its optional declaration binds
/// the reviewed profile-ID and telemetry behaviour to these exact server bytes.
/// Never execute a selected binary to discover capabilities.
fn declares_privacy(bundle: &StockBundle) -> bool {
    use crate::agent_management::LaunchFileStamp;
    use std::sync::Mutex;
    // One selected bundle. Do no filesystem work while holding the cache lock.
    // A replacement or a change to either digest invalidates the observation.
    static VERIFIED: Mutex<Option<(LaunchFileStamp, String, String)>> = Mutex::new(None);
    if !fs::symlink_metadata(&bundle.schema.path).is_ok_and(|m| m.is_file()) {
        return false;
    }
    let Ok(stamp) = bundle.schema.launch_stamp() else {
        return false;
    };
    let schema_sha = bundle.schema.sha256.as_str();
    let server_sha = bundle.executable.sha256.as_str();
    if VERIFIED.lock().is_ok_and(|cache| {
        cache.as_ref().is_some_and(|(seen, schema, server)| {
            seen == &stamp && schema == schema_sha && server == server_sha
        })
    }) {
        return true;
    }
    use sha2::{Digest, Sha256};
    const LIMIT: u64 = 8 * 1024 * 1024;
    let mut bytes = Vec::new();
    let Ok(file) = fs::File::open(&bundle.schema.path) else {
        return false;
    };
    if !file
        .metadata()
        .is_ok_and(|m| m.is_file() && m.len() <= LIMIT)
        || file.take(LIMIT + 1).read_to_end(&mut bytes).is_err()
        || bytes.len() > LIMIT as usize
        || format!("{:x}", Sha256::digest(&bytes)) != bundle.schema.sha256.as_str()
    {
        return false;
    }
    let valid = serde_json::from_slice::<Value>(&bytes).is_ok_and(|schema| {
        schema["x-cutex-managed-privacy-v1"]
            == json!({
                "appServerSha256": bundle.executable.sha256.as_str(),
                "profileInstallationId": true,
                "telemetry": "off"
            })
    });
    if !valid || bundle.schema.require_launch_stamp(&stamp).is_err() {
        return false;
    }
    if let Ok(mut cache) = VERIFIED.lock() {
        *cache = Some((stamp, schema_sha.to_owned(), server_sha.to_owned()));
    }
    true
}

/// Inventory uses its own background digest of the selected *path*. A known
/// digest elsewhere (including a different copy) cannot clear this check.
pub(crate) fn managed_telemetry_off(
    bundle: &StockBundle,
    registry: &version_registry::NativeVersionRegistry,
    observed: &str,
) -> bool {
    bundle.version == 4
        && observed == bundle.executable.sha256.as_str()
        && registry
            .runtime_version(observed)
            .is_some_and(|v| shared_installation(bundle, v) == Some(false))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn profile_owner_sets_a_flag_without_exposing_an_id_or_changing_old_pin_arguments() {
        let launch = crate::launch::command::LaunchCommand::new("native")
            .args(["--auth-file", "profile/auth.json"])
            .env(PROFILE_INSTALLATION_ID_ENV, "0");
        let managed = profile_owner(launch.clone());
        assert_eq!(launch.args, managed.args);
        assert_eq!(
            managed.envs,
            vec![(PROFILE_INSTALLATION_ID_ENV.into(), "1".into())]
        );
        assert!(managed
            .to_command()
            .get_envs()
            .any(|(name, value)| name == PROFILE_INSTALLATION_ID_ENV
                && value == Some(std::ffi::OsStr::new("1"))));
    }

    #[test]
    fn privacy_overrides_are_root_toml_pairs_without_account_or_network_settings() {
        let args = privacy_args().collect::<Vec<_>>();
        assert_eq!(args.len(), 12);
        let mut raw = String::new();
        for pair in args.chunks_exact(2) {
            assert_eq!(pair[0], "-c");
            raw.push_str(pair[1]);
            raw.push('\n');
        }
        let config: toml::Value = toml::from_str(&raw).unwrap();
        assert_eq!(config["analytics"]["enabled"].as_bool(), Some(false));
        assert_eq!(config["feedback"]["enabled"].as_bool(), Some(false));
        assert_eq!(config["check_for_update_on_startup"].as_bool(), Some(false));
        for key in ["exporter", "metrics_exporter", "trace_exporter"] {
            assert_eq!(config["otel"][key].as_str(), Some("none"));
        }
    }

    #[test]
    fn instant_interrupt_override_parses_as_native_toml_false() {
        let value: toml::Value = toml::from_str(&instant_interrupt_off_args()[1]).unwrap();
        assert_eq!(
            value["features"]["instant_interrupt"].as_bool(),
            Some(false)
        );
        assert_eq!(instant_interrupt_off_args()[0], "-c");
    }
}

//! Product environment aliases and the wire names used by launched CLIs.
//!
//! Keep the old constants for consumers which only understand that spelling.
//! Select before parsing: even an empty or non-Unicode value masks the other
//! spelling. Never export a second copy of a credential to a child.
use std::borrow::Cow;
use std::env::VarError;
use std::ffi::{OsStr, OsString};
use std::process::Command;

const CURRENT: &str = "TETHYS_UNE_";
const LEGACY: &str = "CUTEX_";

fn suffix(key: &str) -> Option<&str> {
    [CURRENT, LEGACY].iter().find_map(|prefix| {
        let head = key.get(..prefix.len())?;
        (head == *prefix || (cfg!(windows) && head.eq_ignore_ascii_case(prefix)))
            .then(|| &key[prefix.len()..])
    })
}

/// Product keys in lookup order. Only use for product settings, never for
/// protocol names such as DSH_CUTEX_* or the OS HOME.
pub fn names(key: &str) -> [String; 2] {
    match suffix(key) {
        Some(rest) => [format!("{CURRENT}{rest}"), format!("{LEGACY}{rest}")],
        None => [key.to_owned(), key.to_owned()],
    }
}

/// Companion to a legacy child key for chained Command::env_remove calls.
/// Use before setting an internal marker, so a stale inherited alias cannot
/// select a different fixture or shadow the child's private directory.
pub fn current_name(legacy: &str) -> Cow<'_, str> {
    match legacy.strip_prefix(LEGACY) {
        Some(rest) => Cow::Owned(format!("{CURRENT}{rest}")),
        None => Cow::Borrowed(legacy),
    }
}

/// Map an alias to the existing wire spelling for exact-key checks.
pub fn legacy_name(key: &str) -> Cow<'_, str> {
    match suffix(key) {
        Some(rest) if !key.starts_with(LEGACY) => Cow::Owned(format!("{LEGACY}{rest}")),
        _ => Cow::Borrowed(key),
    }
}

/// Inheritance and log filters must also catch mixed case and opaque OS keys.
pub fn is_product_key(key: impl AsRef<OsStr>) -> bool {
    let bytes = key.as_ref().as_encoded_bytes();
    [CURRENT, LEGACY].iter().any(|prefix| {
        bytes.get(..prefix.len()).is_some_and(|s| s.eq_ignore_ascii_case(prefix.as_bytes()))
    })
}

/// Preserve both original values for physical-root conflict checks.
pub fn pair_os(key: impl AsRef<OsStr>) -> [Option<OsString>; 2] {
    let key = key.as_ref();
    match key.to_str().and_then(suffix) {
        Some(rest) => [CURRENT, LEGACY].map(|prefix| std::env::var_os(format!("{prefix}{rest}"))),
        None => [std::env::var_os(key), None],
    }
}

/// Only for a denylist: a hidden old path can still hold sensitive files.
/// Never use this to choose a root or to forward values to a child.
pub(crate) fn protected_values(key: &str) -> impl Iterator<Item = OsString> {
    let [current, old] = pair_os(key);
    let old = old.filter(|v| Some(v) != current.as_ref());
    current.into_iter().chain(old)
}

/// Like std::env::var_os, consulting the old spelling only if the new one is absent.
pub fn var_os(key: impl AsRef<OsStr>) -> Option<OsString> {
    let key = key.as_ref();
    match key.to_str().and_then(suffix) {
        Some(rest) => std::env::var_os(format!("{CURRENT}{rest}"))
            .or_else(|| std::env::var_os(format!("{LEGACY}{rest}"))),
        None => std::env::var_os(key),
    }
}

/// Like std::env::var. Never include original product bytes in a VarError
/// that could reach diagnostics. Use var_os for byte-preserving consumers.
pub fn var(key: impl AsRef<OsStr>) -> Result<String, VarError> {
    let key = key.as_ref();
    var_os(key).ok_or(VarError::NotPresent)?.into_string().map_err(|raw| {
        VarError::NotUnicode(if is_product_key(key) { "<redacted>".into() } else { raw })
    })
}

/// Remove inherited and explicitly staged spellings before spawning.
pub fn remove_child_env<'a>(cmd: &'a mut Command, key: &str) -> &'a mut Command {
    for name in names(key) {
        cmd.env_remove(name);
    }
    cmd
}

/// Supply exactly the spelling understood by the child. For an old component
/// pass its original CUTEX_* key. No process-wide environment changes.
pub fn set_child_env<'a>(cmd: &'a mut Command, key: &str, value: impl AsRef<OsStr>) -> &'a mut Command {
    remove_child_env(cmd, key).env(key, value)
}

/// Build-time aliases. Pass only the suffix, for example `"RELEASE"`.
#[macro_export]
macro_rules! option_env_compat {
    ($suffix:literal) => {
        match option_env!(concat!("TETHYS_UNE_", $suffix)) {
            Some(value) => Some(value),
            None => option_env!(concat!("CUTEX_", $suffix)),
        }
    };
}

#[cfg(test)]
mod tests;

pub const CODEX_CONFIG_FILE_ENV_VAR: &str = "CODEX_CONFIG_FILE";
pub const CODEX_AUTH_FILE_ENV_VAR: &str = "CODEX_AUTH_FILE";
pub const CUTEX_CODEX_BIN_ENV_VAR: &str = "CUTEX_CODEX_BIN";
pub const CUTEX_CLAUDE_BIN_ENV_VAR: &str = "CUTEX_CLAUDE_BIN";
pub const CLAUDE_CONFIG_DIR_ENV_VAR: &str = "CLAUDE_CONFIG_DIR";
pub const CUTEX_ALDEN_BIN_ENV_VAR: &str = "CUTEX_ALDEN_BIN";
pub const CUTEX_DOCKER_USE_SUDO_ENV_VAR: &str = "CUTEX_DOCKER_USE_SUDO";
pub const CODEZ_DOCKER_USE_SUDO_ENV_VAR: &str = "CODEZ_DOCKER_USE_SUDO";
pub const CUTEX_CLAUDE_USAGE_REFRESH_SECONDS_ENV_VAR: &str =
    "CUTEX_CLAUDE_USAGE_REFRESH_SECONDS";
pub const CODEX_CUSTOM_STATUS_ITEMS_FILE_ENV_VAR: &str = "CODEX_CUSTOM_STATUS_ITEMS_FILE";
pub const CODEX_INSTALL_DIR_ENV_VAR: &str = "CODEX_INSTALL_DIR";
pub const CODEX_NOTIFY_IDLE_TIMEOUT_ENV_VAR: &str = "CODEX_NOTIFY_IDLE_TIMEOUT";
pub const CODEX_NOTIFY_COMPOSER_IDLE_TIMEOUT_ENV_VAR: &str = "CODEX_NOTIFY_COMPOSER_IDLE_TIMEOUT";
pub const CODEX_NOTIFY_APPROVAL_TIMEOUT_ENV_VAR: &str = "CODEX_NOTIFY_APPROVAL_TIMEOUT";
pub const CODEX_NOTIFY_STARTUP_IDLE_TIMEOUT_ENV_VAR: &str = "CODEX_NOTIFY_STARTUP_IDLE_TIMEOUT";
pub const CODEX_NOTIFY_EVENTS_ENV_VAR: &str = "CODEX_NOTIFY_EVENTS";
pub const CODEX_NOTIFY_USER_MESSAGE_CONTENT_ENV_VAR: &str = "CODEX_NOTIFY_USER_MESSAGE_CONTENT";
pub const CODEX_NOTIFY_USER_MESSAGE_PREVIEW_CHARS_ENV_VAR: &str =
    "CODEX_NOTIFY_USER_MESSAGE_PREVIEW_CHARS";
pub const CODEX_RATE_LIMIT_THRESHOLD_WARNING_MODE_ENV_VAR: &str =
    "CODEX_RATE_LIMIT_THRESHOLD_WARNING_MODE";
pub const CODEX_RATE_LIMIT_MODEL_NUDGE_MODE_ENV_VAR: &str = "CODEX_RATE_LIMIT_MODEL_NUDGE_MODE";
pub const CUTEX_AGENT_BUS_URL_ENV_VAR: &str = "CUTEX_AGENT_BUS_URL";
pub const CUTEX_AGENT_BUS_TOKEN_ENV_VAR: &str = "CUTEX_AGENT_BUS_TOKEN";
pub const CUTEX_AGENT_ID_ENV_VAR: &str = "CUTEX_AGENT_ID";
pub const CUTEX_AGENT_NAME_ENV_VAR: &str = "CUTEX_AGENT_NAME";
pub const CUTEX_AGENT_GROUPS_ENV_VAR: &str = "CUTEX_AGENT_GROUPS";
pub const CUTEX_AGENT_HOST_ID_ENV_VAR: &str = "CUTEX_AGENT_HOST_ID";
pub const CUTEX_AGENT_HINT_ENV_VAR: &str = "CUTEX_AGENT_HINT";
pub const CUTEX_HEADLESS_AGENT_RUNTIME_ENV_VAR: &str = "CUTEX_HEADLESS_AGENT_RUNTIME";
pub const CUTEX_WINDOWS_DESKTOP_LAUNCHER_ENV_VAR: &str = "CUTEX_WINDOWS_DESKTOP_LAUNCHER";
pub const CUTEX_RUNTIME_HEARTBEAT_URL_ENV_VAR: &str = "CUTEX_RUNTIME_HEARTBEAT_URL";
pub const CUTEX_RUNTIME_HEARTBEAT_TOKEN_ENV_VAR: &str = "CUTEX_RUNTIME_HEARTBEAT_TOKEN";
pub const CUTEX_RUNTIME_LAUNCH_ID_ENV_VAR: &str = "CUTEX_RUNTIME_LAUNCH_ID";

pub const CODEX_LAUNCH_PROFILE_ENV_VAR: &str = "CODEX_LAUNCH_PROFILE";
pub const CODEX_LAUNCH_RUNTIME_ENV_VAR: &str = "CODEX_LAUNCH_RUNTIME";
pub const CODEX_LAUNCH_PROFILE_SOURCE_ENV_VAR: &str = "CODEX_LAUNCH_PROFILE_SOURCE";
pub const CODEX_LAUNCH_PROFILE_TYPE_ENV_VAR: &str = "CODEX_LAUNCH_PROFILE_TYPE";
pub const CODEX_LAUNCH_PROFILE_EMAIL_ENV_VAR: &str = "CODEX_LAUNCH_PROFILE_EMAIL";

pub fn env_var_first(names: &[&str]) -> Option<String> {
    names.iter().find_map(|name| var(name).ok())
}

pub fn env_bool_override(name: &str) -> Option<bool> {
    parse_bool_env(var(name).ok().as_deref())
}

pub fn env_bool_override_any(names: &[&str]) -> Option<bool> {
    names.iter().find_map(|name| env_bool_override(name))
}

pub fn parse_bool_env(value: Option<&str>) -> Option<bool> {
    match value {
        Some("1") | Some("true") | Some("TRUE") | Some("yes") | Some("YES") | Some("on")
        | Some("ON") => Some(true),
        Some("0") | Some("false") | Some("FALSE") | Some("no") | Some("NO") | Some("off")
        | Some("OFF") => Some(false),
        _ => None,
    }
}

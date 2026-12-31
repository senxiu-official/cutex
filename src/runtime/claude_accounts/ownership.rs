//! Frozen homes can predate the spelling of the current data root. Recover
//! only a single account under this instance, never one inferred from an ID
//! in an unrelated path.
use super::*;

fn path_matches(a: &Path, b: &Path) -> anyhow::Result<bool> {
    if a == b {
        return Ok(true);
    }
    #[cfg(windows)]
    return crate::config::paths::windows::same_directory(a, b);
    #[cfg(not(windows))]
    Ok(a.try_exists()? && b.try_exists()? && same_file::is_same_file(a, b)?)
}

pub(crate) fn same_path(a: &Path, b: &Path) -> bool {
    path_matches(a, b).unwrap_or(false)
}

fn direct(path: &Path, directory: bool) -> anyhow::Result<bool> {
    let meta = match std::fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e.into()),
    };
    #[cfg(windows)]
    crate::config::paths::windows::direct_entry(path)?;
    ensure!(
        if directory {
            meta.is_dir()
        } else {
            meta.is_file()
        },
        "redirected or invalid Claude account entry"
    );
    Ok(true)
}

pub(super) fn check_files(id: &str, api: bool) -> anyhow::Result<()> {
    direct(&homes_root()?, true)?;
    direct(&account_home(id)?, true)?;
    if api {
        direct(&keys_root()?, true)?;
        direct(&key_path(id)?, false)?;
    }
    Ok(())
}

fn account_component(path: &Path) -> bool {
    path.components().any(|component| {
        let name = component.as_os_str();
        if cfg!(windows) {
            name.to_str()
                .is_some_and(|s| s.eq_ignore_ascii_case(HOMES_DIR))
        } else {
            name == HOMES_DIR
        }
    })
}

fn direct_id(root: &Path, home: &Path) -> anyhow::Result<Option<String>> {
    let Some(parent) = home.parent() else {
        return Ok(None);
    };
    if !path_matches(parent, root)? {
        return Ok(None);
    }
    let name = home
        .file_name()
        .and_then(|s| s.to_str())
        .context("missing Claude account id")?;
    let id = if cfg!(windows) {
        name.to_ascii_lowercase()
    } else {
        name.to_owned()
    };
    validate_id(&id)?;
    direct(root, true)?;
    let account = root.join(&id);
    direct(&account, true)?;
    ensure!(
        path_matches(home, &account)?,
        "Claude account home mismatch"
    );
    Ok(Some(id))
}

pub(super) fn added_id(home: &Path) -> anyhow::Result<Option<String>> {
    let root = homes_root()?;
    #[cfg(windows)]
    if !home.is_absolute() {
        // Older shared deployment records may use rooted, non-drive paths.
        ensure!(!account_component(home), "invalid added account path");
        return Ok(None);
    }
    #[cfg(windows)]
    crate::config::paths::windows::spelling(home)?;
    if let Some(id) = direct_id(&root, home)? {
        return Ok(Some(id));
    }
    ensure!(
        !account_component(home),
        "Claude home belongs to another instance"
    );
    // A recorded alias may name the account directory itself.
    match home.canonicalize() {
        Ok(actual) if actual != home => {
            if let Some(id) = direct_id(&root, &actual)? {
                return Ok(Some(id));
            }
            ensure!(
                !account_component(&actual),
                "unrecognized Claude account home"
            );
        }
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
        _ => {}
    }
    Ok(None)
}

pub(super) fn checked_id(registry: &ClaudeAccountsFile, home: &Path) -> anyhow::Result<String> {
    let Some(id) = added_id(home)? else {
        return Ok(DEFAULT_ACCOUNT_ID.to_owned());
    };
    match registry.accounts.iter().filter(|a| a.id == id).count() {
        0 => Ok(format!("removed:{id}")),
        1 => Ok(id),
        _ => bail!("duplicate Claude account registration"),
    }
}

/// A frozen API home must never be downgraded to a subscription or silently
/// have another account's key written over its bound copy. Key rotation on
/// the same account is allowed. Never read the key to identify the account.
pub(crate) fn session_launch_config(home: &Path, state: &Path) -> anyhow::Result<Option<Value>> {
    let launch = api_launch_config(home)?;
    direct(state, true)?;
    let path = state.join(API_ACCOUNT_CONFIG_FILE);
    let config = direct(&path, false)?;
    let bound = direct(&state.join(BOUND_API_KEY_FILE), false)?;
    if config || bound {
        let next = launch
            .as_ref()
            .context("previous Claude API binding requires its original account")?;
        ensure!(config, "cannot confirm the previous Claude API binding");
        let saved: Value = serde_json::from_slice(&std::fs::read(path)?)?;
        ensure!(
            saved["accountId"].as_str().is_some() && saved["accountId"] == next["accountId"],
            "Claude API account changed; preserving the existing binding"
        );
    }
    Ok(launch)
}

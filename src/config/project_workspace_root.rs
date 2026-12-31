//! Host preference for the parent of new projects using the host default.
use std::{
    fs, io,
    path::{Path, PathBuf},
};

use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};

mod network;
pub(crate) use network::require_local;

pub(crate) const SETTING: &str = "project-workspace-root.json";
pub(crate) const NETWORK_ROOT: &str = "project_workspace_root_network";
const DEFAULT_DIRECTORY: &str = ".cutex-project-workspaces";

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Setting {
    pub root: String,
    pub configured_root: Option<String>,
}

pub(crate) fn get() -> Result<Setting> {
    let home = super::paths::config_dir()?;
    let profile = super::paths::home_dir().context("Could not determine home directory")?;
    let configured: Option<String> = match fs::read(home.join(SETTING)) {
        Ok(bytes) => serde_json::from_slice(&bytes)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.into()),
    };
    // PUT saves the canonical preference. A read never stats the target:
    // the volume that held it may be absent or now unreachable.
    display_setting(&profile, configured)
}

fn display_setting(profile: &Path, configured: Option<String>) -> Result<Setting> {
    let root = match &configured {
        Some(root) => root.clone(),
        None => profile
            .join(DEFAULT_DIRECTORY)
            .into_os_string()
            .into_string()
            .map_err(|_| anyhow::anyhow!("invalid_workspace_root"))?,
    };
    Ok(Setting {
        root,
        configured_root: configured,
    })
}

pub(crate) fn creation_root() -> Result<String> {
    let setting = get()?;
    let home = super::paths::config_dir()?;
    let profile = super::paths::home_dir().context("Could not determine home directory")?;
    let physical = validate_outside_home(&setting.root, &home, &profile)?;
    if setting.configured_root.is_some() {
        ensure!(
            physical == Path::new(&setting.root),
            "project_workspace_changed"
        );
    }
    physical
        .into_os_string()
        .into_string()
        .map_err(|_| anyhow::anyhow!("invalid_workspace_root"))
}

pub(crate) fn set(root: Option<String>) -> Result<Setting> {
    let home = super::paths::config_dir()?;
    let profile = super::paths::home_dir().context("Could not determine home directory")?;
    let setting = resolve(&home, &profile, root)?;
    super::atomic::write_private_pretty_json_atomic(
        &home.join(SETTING),
        &setting.configured_root,
        "project workspace root",
    )?;
    display_setting(&profile, setting.configured_root)
}

fn resolve(home: &Path, profile: &Path, root: Option<String>) -> Result<Setting> {
    let default = profile.join(DEFAULT_DIRECTORY);
    let input = root
        .as_deref()
        .unwrap_or(default.to_str().context("invalid_workspace_root")?);
    let root_path = validate_outside_home(input, home, profile)?;
    let root_path = root_path
        .into_os_string()
        .into_string()
        .map_err(|_| anyhow::anyhow!("invalid_workspace_root"))?;
    Ok(Setting {
        configured_root: root.map(|_| root_path.clone()),
        root: root_path,
    })
}

fn validate_outside_home(input: &str, home: &Path, profile: &Path) -> Result<PathBuf> {
    use crate::agent_management::workspace_root_creatable;
    let path = Path::new(input);
    network::require_local(path)?;
    workspace_root_creatable(input)?;
    let default_home = profile.join(super::identity::LEGACY_DATA_NAME);
    let new_home = profile.join(super::identity::DATA_NAME);
    let registry = profile.join(super::identity::REGISTRY_NAME);
    let physical = resolve_missing(path)?;
    network::require_local(&physical)?;
    for protected in [home, &default_home, &new_home, &registry] {
        let canonical = resolve_missing(protected)?;
        ensure!(
            !within(path, protected) && !within(&physical, &canonical),
            "project_workspace_root_inside_cutex_home"
        );
    }
    Ok(physical)
}

/// Resolve links in the existing part without creating the proposed directory.
fn resolve_missing(path: &Path) -> Result<PathBuf> {
    let mut missing = Vec::new();
    let mut ancestor = path;
    loop {
        match fs::symlink_metadata(ancestor) {
            Ok(_) => break,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                missing.push(ancestor.file_name().context("invalid_workspace_root")?);
                ancestor = ancestor.parent().context("invalid_workspace_root")?;
            }
            Err(error) => return Err(error.into()),
        }
    }
    let canonical = crate::agent_management::canonical_workspace_root(
        ancestor.to_str().context("invalid_workspace_root")?,
    )?;
    let mut path = PathBuf::from(canonical);
    path.extend(missing.into_iter().rev());
    Ok(path)
}

fn within(path: &Path, base: &Path) -> bool {
    #[cfg(windows)]
    {
        let mut parts = path.components();
        base.components().all(|expected| {
            parts.next().is_some_and(|actual| {
                actual.as_os_str().to_string_lossy().to_lowercase()
                    == expected.as_os_str().to_string_lossy().to_lowercase()
            })
        })
    }
    #[cfg(not(windows))]
    path.starts_with(base)
}

/// Prepare the approved root and confirm it still resolves to the same path.
pub(crate) fn materialize(root: &str) -> Result<()> {
    let home = super::paths::config_dir()?;
    let profile = super::paths::home_dir().context("Could not determine home directory")?;
    let approved = Path::new(root);
    ensure!(
        validate_outside_home(root, &home, &profile)? == approved,
        "project_workspace_changed"
    );
    crate::agent_management::create_private_workspace_root(approved)?;
    ensure!(
        validate_outside_home(root, &home, &profile)? == approved,
        "project_workspace_changed"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outside_default_and_configured_roots_do_not_touch_protected_home() {
        let profile = std::env::temp_dir().join(format!("project-root-{}", uuid::Uuid::new_v4()));
        let home = profile.join(".cutex");
        fs::create_dir_all(&home).unwrap();
        let fallback = resolve(&home, &profile, None).unwrap();
        assert_eq!(
            Path::new(&fallback.root),
            resolve_missing(&profile).unwrap().join(DEFAULT_DIRECTORY)
        );
        assert!(fallback.configured_root.is_none());
        assert!(!Path::new(&fallback.root).exists());
        for forbidden in [&home, &home.join("future/workspaces"), &profile.join(".tethys-une/workspaces"), &profile.join(".tethys-une-registry/v1")] {
            let error = resolve(&home, &profile, Some(forbidden.to_str().unwrap().into()))
                .err()
                .unwrap();
            assert_eq!(
                error.to_string(),
                "project_workspace_root_inside_cutex_home"
            );
        }
        #[cfg(unix)]
        {
            let alias = profile.join("alias");
            std::os::unix::fs::symlink(&home, &alias).unwrap();
            let error = resolve(
                &home,
                &profile,
                Some(alias.join("future").to_str().unwrap().into()),
            )
            .err()
            .unwrap();
            assert_eq!(
                error.to_string(),
                "project_workspace_root_inside_cutex_home"
            );
        }
        let configured = resolve(
            &home,
            &profile,
            Some(profile.join("shared/projects").to_str().unwrap().into()),
        )
        .unwrap();
        assert_eq!(
            configured.configured_root.as_deref(),
            Some(configured.root.as_str())
        );
        assert!(!Path::new(&configured.root).exists());
        fs::remove_dir_all(profile).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn private_creation_applies_only_to_new_components() {
        use std::os::unix::fs::PermissionsExt;

        let profile = std::env::temp_dir().join(format!("project-root-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&profile).unwrap();
        fs::set_permissions(&profile, fs::Permissions::from_mode(0o750)).unwrap();
        let root = profile.join(DEFAULT_DIRECTORY);
        crate::agent_management::create_private_workspace_root(&root.join("child-root")).unwrap();
        crate::agent_management::create_private_workspace_root(&profile).unwrap();
        let mode = |path: &Path| fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&profile), 0o750);
        assert_eq!(mode(&root), 0o700);
        assert_eq!(mode(&root.join("child-root")), 0o700);
        fs::remove_dir_all(profile).unwrap();
    }
}

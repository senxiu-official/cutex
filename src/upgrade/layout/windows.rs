//! Resolve only OS-selected parent directories. Installation candidates and
//! uninstall receipts are appended afterwards and retain strict no-follow walks.
use super::{checked_directory, linked};
use crate::config::paths::windows::{spelling, ManagedRoot};
use crate::platform::private_fs::{
    hold_direct_directory, hold_owned_directory, hold_owned_junction, identity,
};
use anyhow::{ensure, Result};
use std::path::{Path, PathBuf};

/// Resolve the configured name once under pinned directory handles. Never
/// repair ACLs, accept an arbitrary reparse tag or create a missing target.
pub(in crate::upgrade) fn default_parent(path: &Path) -> Result<PathBuf> {
    let configured = spelling(path)?;
    // Preserve the permission requirements of the ordinary no-follow walk.
    // Missing ordinary suffixes remain subject to the caller's creation policy.
    if checked_directory(&configured).is_ok() {
        return Ok(path.to_owned());
    }
    crate::config::paths::ensure_not_real_state(&configured)?;
    let mut pins = Vec::new();
    let mut redirected = false;
    for part in configured.ancestors().collect::<Vec<_>>().into_iter().rev() {
        if part.file_name().is_none() {
            continue;
        }
        let meta = std::fs::symlink_metadata(part)?;
        pins.push(if linked(&meta) {
            redirected = true;
            hold_owned_junction(part)?
        } else {
            hold_direct_directory(part)?
        });
    }
    ensure!(redirected, "invalid or changed default directory");
    let root = ManagedRoot::open(&configured)?;
    let target = hold_owned_directory(root.path())?;
    ensure!(
        checked_directory(root.path())? && identity(&target)? == identity(&root.duplicate()?)?,
        "default application directory identity changed"
    );
    Ok(root.path().to_owned())
}

pub(super) fn application_data(
    user: &Path,
    parent: &Path,
    custom: Option<&Path>,
) -> Result<PathBuf> {
    use crate::config::instance::comparable;
    let resolved = default_parent(parent)?;
    let home = default_parent(user)?;
    if resolved != parent || home != user {
        // Retain the caller's configured-name exclusions too. A path that
        // appears unrelated can overlap private state through a moved profile.
        let home = comparable(&home);
        let protected = |path: &Path| {
            let parts = comparable(path);
            parts
                .strip_prefix(home.as_slice())
                .and_then(|rest| rest.first())
                .is_some_and(|name| {
                    matches!(
                        name.as_str(),
                        ".cutex" | ".tethys-une" | ".tethys-une-registry" | ".cutex-uninstall"
                    )
                })
        };
        ensure!(
            !protected(&resolved),
            "protected application data directory"
        );
        if let Some(path) = custom {
            checked_directory(path)?;
            ensure!(
                !home.starts_with(&comparable(path)) && !protected(path),
                "protected installation path"
            );
        }
    }
    Ok(resolved)
}

pub(in crate::upgrade) fn uninstall_receipts(user: &Path) -> Result<PathBuf> {
    let root = default_parent(user)?.join(".cutex-uninstall");
    checked_directory(&root)?;
    Ok(root)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::identity::{Intent, Request, Root};
    use crate::platform::shared_assets::link_directory;
    use crate::upgrade::layout::candidate_base;
    use std::fs;

    fn request(home: &Path) -> Request {
        Request {
            user_home: home.into(),
            intent: Intent::Install,
            home: [None, None],
            base: [None, None],
            explicit_home: None,
            explicit_base: None,
            expected_instance: None,
            run_id: None,
        }
    }

    #[test]
    fn windows_default_install_anchors_the_profile_but_not_explicit_paths() -> Result<()> {
        let root = crate::upgrade::stage::fixtures::temp("profile-junction");
        let physical = spelling(&root.canonicalize()?)?;
        let user = physical.join("profiles").join("user");
        let local = user.join("AppData/Local");
        fs::create_dir_all(&local)?;
        let link = physical.join("moved");
        link_directory(user.parent().unwrap(), &link)?;
        let mut req = request(&link.join("user"));
        let base = local.join("tethys-une-core");
        assert_eq!(candidate_base(&req, None)?, base);
        assert!(!base.exists());
        assert_eq!(
            uninstall_receipts(&req.user_home)?,
            user.join(".cutex-uninstall")
        );
        let receipts = user.join(".cutex-uninstall");
        link_directory(&local, &receipts)?;
        assert!(uninstall_receipts(&req.user_home).is_err());
        fs::remove_dir(&receipts)?;
        req.explicit_base = Some(user.join(".cutex-uninstall/hidden"));
        assert!(candidate_base(&req, None).is_err());
        req.explicit_base = None;
        let legacy = local.join("cutex");
        fs::create_dir(&legacy)?;
        let registered = Root::open(&legacy)?;
        assert_eq!(candidate_base(&req, None)?, legacy);
        assert_eq!(candidate_base(&req, Some(&registered))?, registered.path);
        req.explicit_base = Some(req.user_home.join("AppData/Local/cutex"));
        assert!(candidate_base(&req, Some(&registered)).is_err());
        req.base[0] = req.explicit_base.take().map(PathBuf::into_os_string);
        assert!(candidate_base(&req, None).is_err());
        req.base[0] = None;
        fs::create_dir(&base)?;
        assert!(candidate_base(&req, Some(&registered)).is_err());
        fs::remove_dir(link)?;
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn windows_default_install_never_follows_a_base_or_descendant_junction() -> Result<()> {
        let root = crate::upgrade::stage::fixtures::temp("appdata-junction");
        let physical = spelling(&root.canonicalize()?)?;
        let user = physical.join("user");
        fs::create_dir_all(user.join("AppData"))?;
        let local = physical.join("local");
        let other = physical.join("other");
        fs::create_dir(&local)?;
        fs::create_dir(&other)?;
        let marker = other.join("marker");
        fs::write(&marker, "untouched")?;
        let app = user.join("AppData/Local");
        link_directory(&local, &app)?;
        let req = request(&user);
        let base = local.join("tethys-une-core");
        assert_eq!(candidate_base(&req, None)?, base);
        for leaf in ["cutex", "tethys-une-core"] {
            let link = local.join(leaf);
            link_directory(&other, &link)?;
            assert!(candidate_base(&req, None).is_err());
            fs::remove_dir(link)?;
        }
        fs::create_dir(&base)?;
        let bin = base.join("bin");
        link_directory(&other, &bin)?;
        assert!(checked_directory(&bin).is_err());
        assert!(checked_directory(&bin.join("nested")).is_err());
        fs::remove_dir(&bin)?;
        fs::remove_dir(&app)?;
        let protected = user.join(".cutex-uninstall");
        fs::create_dir(&protected)?;
        link_directory(&protected, &app)?;
        assert!(candidate_base(&req, None).is_err());
        fs::remove_dir(&app)?;
        assert_eq!(fs::read_to_string(marker)?, "untouched");
        fs::remove_dir_all(root)?;
        Ok(())
    }
}

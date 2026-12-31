//! Persist and launch with ordinary DOS/UNC paths. Keep verbatim canonical
//! paths and volume/file IDs inside the identity journal.
use anyhow::{ensure, Context, Result};
use std::os::windows::fs::MetadataExt;
use std::path::{Component, Path, PathBuf, Prefix};

pub(crate) fn spelling(path: &Path) -> Result<PathBuf> {
    let raw = path.to_str().context("non-Unicode Windows path")?;
    ensure!(
        path.is_absolute() && !raw.contains('\0'),
        "invalid Windows path"
    );
    let Some(Component::Prefix(prefix)) = path.components().next() else {
        anyhow::bail!("missing Windows path prefix")
    };
    let plain = match prefix.kind() {
        Prefix::Disk(_) | Prefix::UNC(_, _) => PathBuf::from(raw.replace('/', "\\")),
        Prefix::VerbatimDisk(_) | Prefix::VerbatimUNC(_, _) => {
            ensure!(
                !raw.contains('/') && !raw.split('\\').any(|part| part == "."),
                "ambiguous verbatim separator"
            );
            crate::config::instance::strip_verbatim(path.to_owned())
        }
        _ => anyhow::bail!("unsupported Windows device path"),
    };
    // Removing the prefix must not change Win32 name interpretation.
    ensure!(
        matches!(
            plain.components().next(),
            Some(Component::Prefix(p)) if matches!(p.kind(), Prefix::Disk(_) | Prefix::UNC(_, _))
        ) && plain.is_absolute(),
        "invalid ordinary Windows path"
    );
    for component in plain.components() {
        match component {
            Component::ParentDir => anyhow::bail!("parent traversal in recorded path"),
            Component::Normal(name) => {
                let name = name.to_str().context("invalid Windows component")?;
                let stem = name
                    .split('.')
                    .next()
                    .unwrap()
                    .trim_end()
                    .to_ascii_uppercase();
                ensure!(
                    !name.ends_with([' ', '.'])
                        && !name.contains(':')
                        && !matches!(
                            stem.as_str(),
                            "NUL" | "CON" | "AUX" | "PRN" | "CONIN$" | "CONOUT$"
                        )
                        && !matches!(
                            stem.as_bytes(),
                            [b'C', b'O', b'M', b'1'..=b'9'] | [b'L', b'P', b'T', b'1'..=b'9']
                        ),
                    "ambiguous Windows path component"
                );
            }
            _ => {}
        }
    }
    Ok(plain)
}

pub(crate) fn external_directory(path: PathBuf) -> Result<PathBuf> {
    let ordinary = spelling(&path)?;
    if ordinary != path && path.try_exists()? {
        ensure!(
            crate::config::identity::same_root(&path, &ordinary)?,
            "ordinary path resolves to another instance"
        );
    }
    Ok(ordinary)
}

/// Use file identities when the directories exist, even on a case-sensitive
/// volume. For absent leaves, compare names under the same existing parent.
pub(crate) fn same_directory(a: &Path, b: &Path) -> Result<bool> {
    let (a, b) = (spelling(a)?, spelling(b)?);
    if a == b {
        return Ok(true);
    }
    let (mut a, mut b) = (a.as_path(), b.as_path());
    loop {
        match (a.try_exists()?, b.try_exists()?) {
            (true, true) if a.parent().is_none() || b.parent().is_none() => {
                return Ok(a.canonicalize()? == b.canonicalize()?);
            }
            (true, true) => return crate::config::identity::same_root(a, b),
            (true, false) | (false, true) => return Ok(false),
            (false, false) => {
                let (Some(x), Some(y)) = (a.file_name(), b.file_name()) else {
                    return Ok(false);
                };
                if !x
                    .as_encoded_bytes()
                    .eq_ignore_ascii_case(y.as_encoded_bytes())
                {
                    return Ok(false);
                }
                a = a.parent().context("missing recorded parent")?;
                b = b.parent().context("missing expected parent")?;
                if a == b {
                    return Ok(true);
                }
            }
        }
    }
}

pub(crate) fn direct_entry(path: &Path) -> Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(m) => ensure!(m.file_attributes() & 0x400 == 0, "redirected managed entry"),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
        Err(e) => return Err(e.into()),
    }
    Ok(())
}

/// Only a root chosen by the instance (never a path from a session record)
/// may traverse aliases. Keep the configured spelling and physical target
/// pinned together, and rebase descendants without resolving their links.
#[derive(Debug)]
pub(crate) struct ManagedRoot {
    configured: PathBuf,
    physical: PathBuf,
    directory: std::fs::File,
    _held: Vec<std::fs::File>,
}

impl ManagedRoot {
    pub(crate) fn open(root: &Path) -> Result<Self> {
        use crate::platform::private_fs::{hold_root_component, identity};
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_FLAG_BACKUP_SEMANTICS, FILE_LIST_DIRECTORY, FILE_READ_ATTRIBUTES,
            FILE_SHARE_READ, FILE_SHARE_WRITE,
        };
        let configured = spelling(root)?;
        let mut held = Vec::new();
        let pin = |path: &Path, held: &mut Vec<std::fs::File>| -> Result<()> {
            for entry in path.ancestors().collect::<Vec<_>>().into_iter().rev() {
                if entry.file_name().is_some() {
                    held.push(hold_root_component(entry)?);
                }
            }
            Ok(())
        };
        pin(&configured, &mut held)?;
        // This handle follows the configured root. Compare its file ID with
        // the physical spelling while both names are held against rename.
        let followed = std::fs::OpenOptions::new()
            .access_mode(FILE_LIST_DIRECTORY | FILE_READ_ATTRIBUTES)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(&configured)?;
        let physical = spelling(&configured.canonicalize()?)?;
        if physical != configured {
            pin(&physical, &mut held)?;
        }
        let target = held.last().context("managed root is a volume root")?;
        ensure!(identity(&followed)? == identity(target)?, "managed root changed");
        Ok(Self { configured, physical, directory: followed, _held: held })
    }

    pub(crate) fn duplicate(&self) -> Result<std::fs::File> {
        Ok(self.directory.try_clone()?)
    }

    pub(crate) fn path(&self) -> &Path {
        &self.physical
    }

    pub(crate) fn resolve(&self, path: &Path) -> Result<PathBuf> {
        self.resolve_member(path)?.context("path outside the configured managed root")
    }

    /// External account homes have their own no-follow checks. Only translate
    /// paths under the selected instance, never aliases supplied by a record.
    pub(crate) fn resolve_member(&self, path: &Path) -> Result<Option<PathBuf>> {
        let path = spelling(path)?;
        for base in [&self.configured, &self.physical] {
            if let Ok(relative) = path.strip_prefix(base) {
                return Ok(Some(self.physical.join(relative)));
            }
            // A different case is only equivalent on case-insensitive volumes.
            if let Some(prefix) = path.ancestors().find(|p| {
                p.as_os_str().as_encoded_bytes().eq_ignore_ascii_case(base.as_os_str().as_encoded_bytes())
            }) {
                ensure!(same_directory(prefix, base)?, "managed root identity mismatch");
                return Ok(Some(self.physical.join(path.strip_prefix(prefix)?)));
            }
        }
        Ok(None)
    }
}

/// Walk from the drive/share down, holding each existing component before
/// opening its child. A missing suffix is valid for idempotent cleanup, but
/// callers must not delete through it if it subsequently appears.
#[cfg(test)]
pub(crate) fn hold_directory_chain(path: &Path) -> Result<Option<Vec<std::fs::File>>> {
    hold_below(None, path)
}

pub(crate) fn hold_below(root: Option<&Path>, path: &Path) -> Result<Option<Vec<std::fs::File>>> {
    let ordinary = spelling(path)?;
    if let Some(root) = root {
        ensure!(ordinary.starts_with(root), "directory outside the managed root");
    }
    let mut held = Vec::new();
    let ancestors = ordinary.ancestors().take_while(|p| Some(*p) != root).collect::<Vec<_>>();
    for component in ancestors.into_iter().rev().filter(|p| p.file_name().is_some()) {
        match crate::platform::private_fs::hold_direct_directory(component) {
            Ok(file) => held.push(file),
            Err(e) if e.io_kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        }
    }
    Ok(Some(held))
}

/// Managed runtime files are direct children. Different spellings may
/// identify the same parent, but neither path may pass through a junction.
pub(crate) fn child_of(path: &Path, parent: &Path) -> Result<bool> {
    child_of_under(None, path, parent)
}

pub(crate) fn child_of_under(root: Option<&Path>, path: &Path, parent: &Path) -> Result<bool> {
    let ordinary = spelling(path)?;
    let actual = ordinary.parent().context("missing managed parent")?;
    let _expected = hold_below(root, parent)?;
    let _recorded = hold_below(root, actual)?;
    if !same_directory(actual, parent)? {
        return Ok(false);
    }
    direct_entry(path)?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fresh_data_path_is_stable_before_and_after_creation() -> Result<()> {
        use crate::config::identity::{default_data_root, DATA_NAME};
        let temp = std::env::temp_dir().join(format!("fresh-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&temp)?;
        let user = external_directory(temp.canonicalize()?)?;
        let before = external_directory(default_data_root(&user)?)?;
        assert_eq!(before, user.join(DATA_NAME));
        std::fs::create_dir(&before)?;
        let after = external_directory(default_data_root(&user)?)?;
        assert_eq!(before, after);
        assert_eq!(external_directory(after.canonicalize()?)?, after);
        std::fs::remove_dir_all(temp)?;
        Ok(())
    }

    #[test]
    fn ordinary_paths_keep_drive_and_unc_share_boundaries_without_network_io() {
        for (path, expected) in [
            (r"\\?\C:\人\data", r"C:\人\data"),
            (
                r"\\?\UNC\host\share\user\.cutex",
                r"\\host\share\user\.cutex",
            ),
            (r"\\host\share\目录", r"\\host\share\目录"),
        ] {
            assert_eq!(spelling(Path::new(path)).unwrap(), Path::new(expected));
            assert!(same_directory(Path::new(path), Path::new(expected)).unwrap());
        }
        assert_ne!(
            spelling(Path::new(r"\\?\UNC\host\share-a\data")).unwrap(),
            spelling(Path::new(r"\\host\share-b\data")).unwrap()
        );
        for path in [
            r"\\?\C:\data\.\child",
            r"\\?\GLOBALROOT\Device\foo",
            r"\\.\C:\data",
            r"\\?\C:\data\..\foreign",
            r"\\?\C:\data.\entry",
            r"\\?\C:\data\NUL.txt",
            r"C:\data\name:stream",
            r"C:relative",
        ] {
            assert!(spelling(Path::new(path)).is_err(), "{path}");
        }
    }
}

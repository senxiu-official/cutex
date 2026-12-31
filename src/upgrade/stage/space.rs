use std::path::Path;

use super::{upgrade_error, SPARE_BYTES};
use crate::upgrade::program_pair::require_directory;

pub(crate) fn staging_budget(sizes: &[u64]) -> anyhow::Result<u64> {
    sizes.iter().try_fold(SPARE_BYTES, |need, size| {
        size.checked_mul(4)
            .and_then(|bytes| need.checked_add(bytes))
            .ok_or_else(overflow)
    })
}

fn overflow() -> anyhow::Error {
    upgrade_error(
        409,
        "disk_space_unverified",
        "upgrade disk space budget overflowed",
    )
}

pub(crate) fn existing_directory(mut path: &Path) -> anyhow::Result<&Path> {
    loop {
        match std::fs::symlink_metadata(path) {
            Ok(_) => {
                require_directory(path).map_err(|error| unverified(path, error))?;
                return Ok(path);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                path = path.parent().ok_or_else(|| unverified(path, error))?;
            }
            Err(error) => return Err(unverified(path, error)),
        }
    }
}

fn unverified(path: &Path, error: impl std::fmt::Display) -> anyhow::Error {
    upgrade_error(
        409,
        "disk_space_unverified",
        format!(
            "cannot determine free disk space or volume at {} ({error})",
            path.display()
        ),
    )
}

fn check_with(
    path: &Path,
    minimum: u64,
    probe: impl FnOnce(&Path) -> std::io::Result<u64>,
) -> anyhow::Result<u64> {
    let free = probe(path).map_err(|error| unverified(path, error))?;
    if free < minimum {
        return Err(upgrade_error(
            409,
            "disk_space_insufficient",
            format!(
                "not enough disk space at {} ({} MiB free, {} MiB required)",
                path.display(),
                free >> 20,
                minimum.div_ceil(1 << 20),
            ),
        ));
    }
    Ok(free)
}

pub(crate) fn require_space(path: &Path, minimum: u64) -> anyhow::Result<u64> {
    check_with(existing_directory(path)?, minimum, |dir| {
        fs2::available_space(dir)
    })
}

pub(crate) fn unpack_budget(staging: &Path) -> anyhow::Result<u64> {
    Ok(require_space(staging, SPARE_BYTES)? - SPARE_BYTES)
}

pub(crate) fn require_atomic_placement(
    staging: &Path,
    destination_parent: &Path,
    required: u64,
) -> anyhow::Result<()> {
    let staging = existing_directory(staging)?;
    let destination = existing_directory(destination_parent)?;
    let source_volume = volume(staging).map_err(|error| unverified(staging, error))?;
    let destination_volume = volume(destination).map_err(|error| unverified(destination, error))?;
    if source_volume != destination_volume {
        return Err(upgrade_error(
            409,
            "cross_volume_stage",
            format!(
                "cannot atomically stage from {} to {} across volumes",
                staging.display(),
                destination.display(),
            ),
        ));
    }
    require_space(destination, required).map(drop)
}

#[cfg(unix)]
fn volume(path: &Path) -> anyhow::Result<u64> {
    use std::os::unix::fs::MetadataExt;
    Ok(std::fs::metadata(path)?.dev())
}

#[cfg(windows)]
fn volume(path: &Path) -> anyhow::Result<u64> {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
    };
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    Ok(crate::platform::private_fs::identity(&file)?.volume)
}

#[cfg(windows)]
pub(crate) fn require_bin_copy_space(
    bin: &Path,
    release_dir: &Path,
    pair: super::ProgramPair,
) -> anyhow::Result<u64> {
    let bytes = pair
        .names()
        .into_iter()
        .try_fold(SPARE_BYTES, |need, name| {
            let size = std::fs::metadata(release_dir.join(name))?.len();
            need.checked_add(size).ok_or_else(overflow)
        })?;
    require_space(bin, bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::upgrade::stage::{fixtures::temp, UpgradeError};

    #[test]
    fn unknown_space_low_space_and_overflow_never_allow_staging() {
        let path = Path::new("synthetic-volume");
        let code = |error: anyhow::Error| error.downcast_ref::<UpgradeError>().unwrap().code;
        let unavailable = check_with(path, SPARE_BYTES, |_| {
            Err(std::io::ErrorKind::PermissionDenied.into())
        });
        assert_eq!(code(unavailable.unwrap_err()), "disk_space_unverified");
        assert_eq!(
            code(check_with(path, SPARE_BYTES, |_| Ok(SPARE_BYTES - 1)).unwrap_err()),
            "disk_space_insufficient"
        );
        assert_eq!(
            check_with(path, SPARE_BYTES, |_| Ok(SPARE_BYTES)).unwrap(),
            SPARE_BYTES
        );
        assert!(staging_budget(&[u64::MAX]).is_err());
        assert!(staging_budget(&[u64::MAX / 4, u64::MAX / 4]).is_err());
        assert_eq!(staging_budget(&[10, 15]).unwrap(), SPARE_BYTES + 100);
    }

    #[test]
    fn absent_destinations_use_their_existing_directory_and_files_are_refused() {
        let root = temp("upgrade-volume");
        let file = root.join("file");
        std::fs::write(&file, b"file in place of a directory").unwrap();
        assert_eq!(existing_directory(&root.join("absent/leaf")).unwrap(), root);
        assert!(existing_directory(&file).is_err());
        assert!(existing_directory(&file.join("leaf")).is_err());
        std::fs::remove_dir_all(root).unwrap();
    }
}

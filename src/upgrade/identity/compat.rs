//! Old binaries use the literal .cutex slot. Never replace or empty it.
use super::*;
use crate::config::identity as roots;
use std::{fs, io};

fn existing(user: &Path, data: &Root, id: &str) -> Result<bool> {
    let old = user.join(roots::LEGACY_DATA_NAME);
    let new = user.join(roots::DATA_NAME);
    ensure!(
        Root::open(&new)? == *data
            && !super::super::layout::linked(&fs::symlink_metadata(&new)?)
            && read_instance_id(&new)?.as_deref() == Some(id),
        "new default root changed"
    );
    match fs::symlink_metadata(&old) {
        Ok(_) => {
            ensure!(roots::mapped_default(user, data)?, "legacy slot occupied");
            Ok(true)
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

/// Read-only discovery can plan a repair. Only symlink_metadata returning
/// NotFound for the legacy slot qualifies, never a dangling link or an empty dir.
pub(super) fn missing(user: &Path, data: &Root, id: &str) -> Result<bool> {
    Ok(data.path == Root::open(user)?.path.join(roots::DATA_NAME) && !existing(user, data, id)?)
}

pub(super) fn require_mapped(user: &Path, data: &Root, id: &str) -> Result<()> {
    ensure!(!missing(user, data, id)?, "missing legacy path; preview instance repair --data-dir <physical-root> --instance-id <original-id>");
    Ok(())
}

/// Call only after verifying the operation or daemon admission under R.
/// Never manufacture an ID or rebind a displaced directory here.
pub(super) fn restore_missing(guard: &store::Guard, user: &Path, binding: &Binding) -> Result<()> {
    let data = &binding.data;
    let id = &binding.instance_id;
    if !missing(user, data, id)? {
        return Ok(());
    }
    ensure!(
        binding.scope == Scope::Default
            && binding.origin != Origin::PrivateKit
            && guard.index.legacy_data_link.is_none()
            && guard
                .index
                .default_binding
                .as_ref()
                .is_none_or(|stable| stable.data == *data && stable.instance_id == *id),
        "unverified default instance"
    );
    guard.verify()?;
    check_binding(binding)?;
    guard.check_writer(binding)?;
    crate::config::instance::verify_private_home(&data.path)?;
    ensure!(
        fs::symlink_metadata(data.path.join(".cutex-bootstrap-failed"))
            .is_err_and(|e| e.kind() == io::ErrorKind::NotFound),
        "incomplete installation"
    );
    map_legacy(user, data, id)?;
    guard.verify()?;
    guard.check_writer(binding)?;
    require_mapped(user, data, id)
}

/// Called with the identity guard held for a verified default root or an
/// explicitly confirmed repair. Existing links are never replaced.
pub(in crate::upgrade) fn map_legacy(user: &Path, data: &Root, id: &str) -> Result<()> {
    let home = Root::open(user)?;
    if data.path != home.path.join(roots::DATA_NAME) {
        return Ok(());
    }
    #[cfg(unix)]
    ensure!(
        roots::private_write_path_ok(&home.path, &fs::metadata(&home.path)?),
        "unsafe legacy slot parent"
    );
    if !existing(&home.path, data, id)? {
        let old = home.path.join(roots::LEGACY_DATA_NAME);
        #[cfg(unix)]
        std::os::unix::fs::symlink(roots::DATA_NAME, &old)?;
        #[cfg(windows)]
        publish_junction(&data.path, &old)?;
        crate::config::atomic::sync_parent_dir_after_atomic_replace(&old)?;
    }
    ensure!(
        Root::open(user)? == home && existing(user, data, id)?,
        "legacy mapping changed"
    );
    Ok(())
}

#[cfg(windows)]
fn publish_junction(source: &Path, old: &Path) -> Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::MoveFileW;
    // Build outside the well-known name. An old binary must never see a
    // temporarily empty directory before the reparse point has been set.
    let stage = old.with_file_name(format!(".legacy-link-{}", uuid::Uuid::new_v4()));
    let warning = || {
        format!(
            "staged junction {} may point to live data; do not delete it recursively",
            stage.display()
        )
    };
    crate::platform::shared_assets::link_directory(source, &stage).with_context(warning)?;
    ensure!(
        roots::same_root(source, &stage).with_context(warning)?,
        "incorrect staged junction: {}",
        warning()
    );
    let wide = |path: &Path| {
        path.as_os_str()
            .encode_wide()
            .chain([0])
            .collect::<Vec<_>>()
    };
    let (from, to) = (wide(&stage), wide(old));
    // SAFETY: both strings remain live and NUL terminated. MoveFileW
    // refuses an occupied destination, unlike replace-existing renames.
    if unsafe { MoveFileW(from.as_ptr(), to.as_ptr()) } == 0 {
        // Never delete a path by name after publication lost a race.
        return Err(io::Error::last_os_error())
            .with_context(|| format!("legacy slot unavailable: {}", warning()));
    }
    Ok(())
}

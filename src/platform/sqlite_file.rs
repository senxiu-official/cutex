//! Secure a database without opening a second descriptor on a live inode.
//! POSIX close() drops process-wide record locks, including SQLite's WAL locks.
use std::fs;
use std::io::{self, ErrorKind};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::Path;

pub(crate) fn create_new(path: &Path) -> io::Result<()> {
    // Even create_new at the final path would expose the inode to a racing
    // SQLite opener before we close our descriptor. Close before publishing.
    let tmp = path.with_file_name(format!(".sqlite-init-{}", uuid::Uuid::new_v4()));
    drop(
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp)?,
    );
    publish_new(&tmp, path)
}

/// Publish a closed private file without replacing a concurrent winner.
/// Consumes the temporary pathname, including on a failed install.
pub(crate) fn publish_new(tmp: &Path, path: &Path) -> io::Result<()> {
    #[cfg(any(target_os = "linux", target_os = "android", target_vendor = "apple"))]
    let result: io::Result<()> = {
        use rustix::fs::{renameat_with, RenameFlags, CWD};
        match renameat_with(CWD, tmp, CWD, path, RenameFlags::NOREPLACE) {
            Ok(()) => return Ok(()),
            Err(err)
                if matches!(
                    err.raw_os_error(),
                    libc::EINVAL | libc::ENOSYS | libc::EOPNOTSUPP
                ) || err.raw_os_error() == libc::ENOTSUP =>
            {
                fs::hard_link(tmp, path)
            }
            Err(err) => Err(io::Error::from(err)),
        }
    };
    #[cfg(not(any(target_os = "linux", target_os = "android", target_vendor = "apple")))]
    let result = fs::hard_link(tmp, path);
    fs::remove_file(tmp)?;
    result
}

fn publish_empty(path: &Path) -> io::Result<()> {
    match create_new(path) {
        Err(e) if e.kind() == ErrorKind::AlreadyExists => Ok(()),
        other => other,
    }
}

pub(crate) fn require_private(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::MetadataExt;
    let meta = match fs::symlink_metadata(path) {
        Err(e) if e.kind() == ErrorKind::NotFound => {
            publish_empty(path)?;
            fs::symlink_metadata(path)?
        }
        result => result?,
    };
    // SAFETY: geteuid has no preconditions.
    let uid = unsafe { libc::geteuid() };
    if !meta.is_file() || meta.uid() != uid || meta.mode() & 0o7777 != 0o600 {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            "SQLite database is not a private owner file",
        ));
    }
    Ok(())
}

pub(crate) fn secure(path: &Path, create: bool) -> io::Result<()> {
    let meta = match fs::symlink_metadata(path) {
        Err(e) if e.kind() == ErrorKind::NotFound && create => {
            publish_empty(path)?;
            fs::symlink_metadata(path)?
        }
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        other => other?,
    };
    if !meta.is_file() {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "expected a regular SQLite file",
        ));
    }
    if meta.permissions().mode() & 0o7777 != 0o600 {
        let name = std::ffi::CString::new(path.as_os_str().as_bytes())?;
        // SAFETY: name is a live NUL-terminated path. Do not follow a symlink
        // substituted between metadata inspection and the permission change.
        if unsafe {
            libc::fchmodat(
                libc::AT_FDCWD,
                name.as_ptr(),
                0o600,
                libc::AT_SYMLINK_NOFOLLOW,
            )
        } != 0
        {
            let err = io::Error::last_os_error();
            if create || err.kind() != ErrorKind::NotFound {
                return Err(err);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[test]
    fn sqlite_file_private_creation_and_link_refusal() {
        let home = std::path::PathBuf::from(crate::config::env::var_os("CUTEX_TEST_PRIVATE_HOME").unwrap());
        assert!(home.join(".cutex-test-private-home").is_file());
        let dir = home.join(uuid::Uuid::new_v4().to_string());
        fs::create_dir(&dir).unwrap();
        let path = dir.join("db");
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| secure(&path, true).unwrap());
            }
        });
        assert_eq!(
            create_new(&path).unwrap_err().kind(),
            ErrorKind::AlreadyExists
        );
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(require_private(&path).is_err());
        assert!(require_private(&dir).is_err());
        let link = dir.join("db-wal");
        symlink(&path, &link).unwrap();
        assert!(require_private(&link).is_err());
        assert!(secure(&link, true).is_err());
        assert!(secure(&link, false).is_err());
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o644
        );
        secure(&path, true).unwrap();
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        fs::remove_dir_all(dir).unwrap();
    }
}

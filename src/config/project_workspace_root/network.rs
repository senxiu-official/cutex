use std::path::Path;

use anyhow::{ensure, Result};

pub(crate) fn require_local(path: &Path) -> Result<()> {
    ensure!(!is_network(path)?, "{}", super::NETWORK_ROOT);
    Ok(())
}

#[cfg(windows)]
fn is_network(path: &Path) -> Result<bool> {
    use std::path::{Component, Prefix};
    use windows_sys::Win32::Storage::FileSystem::GetDriveTypeW;

    let Some(Component::Prefix(component)) = path.components().next() else {
        return Ok(path.to_string_lossy().starts_with("//"));
    };
    match component.kind() {
        Prefix::UNC(..) | Prefix::VerbatimUNC(..) => Ok(true),
        Prefix::Disk(letter) | Prefix::VerbatimDisk(letter) => {
            // GetDriveTypeW returns DRIVE_REMOTE (4) for mapped network drives.
            let root = [u16::from(letter), b':' as u16, b'\\' as u16, 0];
            Ok(unsafe { GetDriveTypeW(root.as_ptr()) } == 4)
        }
        _ => Ok(false),
    }
}

#[cfg(not(windows))]
fn is_network(path: &Path) -> Result<bool> {
    let input = path.to_string_lossy();
    if input.starts_with("//") || input.starts_with(r"\\") {
        return Ok(true);
    }
    #[cfg(target_os = "linux")]
    {
        Ok(linux_network_mount(
            path,
            &std::fs::read_to_string("/proc/self/mountinfo")?,
        ))
    }
    #[cfg(not(target_os = "linux"))]
    Ok(false)
}

#[cfg(target_os = "linux")]
fn linux_network_mount(path: &Path, mounts: &str) -> bool {
    use std::{ffi::OsString, os::unix::ffi::OsStringExt, path::PathBuf};

    let mount_point = |field: &str| {
        // mountinfo uses octal escapes for whitespace and backslashes.
        let mut path = Vec::new();
        let mut bytes = field.as_bytes();
        while !bytes.is_empty() {
            match bytes {
                [b'\\', a @ b'0'..=b'3', b @ b'0'..=b'7', c @ b'0'..=b'7', rest @ ..] => {
                    path.push((a - b'0') * 64 + (b - b'0') * 8 + (c - b'0'));
                    bytes = rest;
                }
                [head, rest @ ..] => {
                    path.push(*head);
                    bytes = rest;
                }
                [] => break,
            }
        }
        PathBuf::from(OsString::from_vec(path))
    };
    mounts
        .lines()
        .filter_map(|line| {
            let (mount, filesystem) = line.split_once(" - ")?;
            let point = mount_point(mount.split_ascii_whitespace().nth(4)?);
            let fs_type = filesystem.split_ascii_whitespace().next()?;
            path.starts_with(&point)
                .then_some((point.as_os_str().len(), fs_type))
        })
        .max_by_key(|(depth, _)| *depth)
        .is_some_and(|(_, fs_type)| {
            matches!(
                fs_type,
                "nfs"
                    | "nfs4"
                    | "cifs"
                    | "smb3"
                    | "smbfs"
                    | "9p"
                    | "afs"
                    | "ceph"
                    | "autofs"
                    | "coda"
                    | "glusterfs"
                    | "fuse.glusterfs"
                    | "fuse.sshfs"
                    | "fuse.rclone"
                    | "fuse.smbnetfs"
                    | "davfs"
                    | "fuse.davfs"
            )
        })
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn mounted_network_filesystems_are_resolved_by_longest_mountpoint() {
    let mounts = concat!(
        "1 0 0:1 / / rw - ext4 /dev/root rw\n",
        "2 1 0:2 / /mnt/projects\\040shared rw - cifs //fixture/share rw\n",
        "3 2 0:3 / /mnt/projects\\040shared/local rw - ext4 /dev/local rw\n",
    );
    assert!(linux_network_mount(
        Path::new("/mnt/projects shared/next"),
        mounts
    ));
    assert!(!linux_network_mount(
        Path::new("/mnt/projects shared/local/next"),
        mounts
    ));
    assert!(!linux_network_mount(
        Path::new("/mnt/projects shared-local/next"),
        mounts
    ));
}

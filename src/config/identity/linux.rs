//! Compare durable Linux directory evidence at the journal boundary only.
//! A mount ID, a canonical name and a copied instance marker are all
//! insufficient to identify a volume or a particular incarnation of an inode.
use super::*;
use sha2::{Digest, Sha256};
use std::{
    ffi::CString,
    fs::File,
    mem::MaybeUninit,
    os::unix::{
        ffi::OsStrExt,
        fs::MetadataExt,
        io::{AsRawFd, FromRawFd},
    },
};

// An index may contain stale or untrusted absolute paths. Walk no symlinks,
// including in ancestors, and read only metadata through the pinned directory.
fn directory(path: &Path) -> Result<File> {
    let flags = libc::O_PATH | libc::O_CLOEXEC | libc::O_DIRECTORY | libc::O_NOFOLLOW;
    let name = CString::new(path.as_os_str().as_bytes())?;
    // SAFETY: the kernel reads the NUL-terminated name and the initialized
    // version-0 open_how structure for the duration of this syscall.
    const RESOLVE_NO_SYMLINKS: u64 = 0x04;
    let how = [flags as u64, 0, RESOLVE_NO_SYMLINKS];
    let fd = unsafe {
        libc::syscall(
            libc::SYS_openat2,
            libc::AT_FDCWD,
            name.as_ptr(),
            how.as_ptr(),
            std::mem::size_of_val(&how),
        )
    };
    if fd >= 0 {
        // SAFETY: openat2 returned a new owned descriptor.
        return Ok(unsafe { File::from_raw_fd(fd as i32) });
    }
    let err = io::Error::last_os_error();
    if !matches!(err.raw_os_error(), Some(libc::ENOSYS | libc::EPERM)) {
        return Err(err.into());
    }
    // Older kernels and sandbox profiles may not implement openat2.
    let mut dir = File::open("/")?;
    for part in path.components() {
        match part {
            Component::RootDir => continue,
            Component::Normal(name) => {
                let name = CString::new(name.as_bytes())?;
                // SAFETY: one component, no creation and no link following.
                let fd = unsafe { libc::openat(dir.as_raw_fd(), name.as_ptr(), flags) };
                if fd < 0 {
                    return Err(io::Error::last_os_error().into());
                }
                dir = unsafe { File::from_raw_fd(fd) };
            }
            _ => anyhow::bail!("invalid physical root"),
        }
    }
    Ok(dir)
}

#[repr(C)]
struct Handle {
    bytes: u32,
    kind: i32,
    payload: [u8; 128],
}

fn proof(file: &File, meta: &fs::Metadata) -> Option<String> {
    let mut info = MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: fstatfs initializes the structure on success.
    if unsafe { libc::fstatfs(file.as_raw_fd(), info.as_mut_ptr()) } != 0 {
        return None;
    }
    let info = unsafe { info.assume_init() };
    let kind = info.f_type as u32;
    // btrfs, ZFS, ext, XFS and NFS. Do not promote pseudo filesystems,
    // overlay mounts or unknown implementations based on an anonymous dev.
    if !matches!(kind, 0x9123683e | 0x2fc12fc1 | 0xef53 | 0x58465342 | 0x6969) {
        return None;
    }
    // Linux fsid_t is two 32-bit words, private in libc. Ignore the volatile
    // mount ID returned alongside the filesystem's opaque directory handle.
    // SAFETY: the initialized Linux fsid has exactly eight bytes and no padding.
    let volume: [u8; 8] = unsafe { std::mem::transmute(info.f_fsid) };
    if volume == [0; 8] {
        return None;
    }
    let mut hash = Sha256::new();
    let (name, flags) = if meta.is_symlink() {
        hash.update(b"tethys-une/linux-symlink/v1");
        (c"", libc::AT_EMPTY_PATH)
    } else {
        hash.update(b"tethys-une/linux-directory/v1");
        (c".", 0)
    };
    hash.update(kind.to_le_bytes());
    hash.update(volume);
    let mut handle = Handle {
        bytes: 128,
        kind: 0,
        payload: [0; 128],
    };
    let mut mount: i32 = 0;
    // SAFETY: the flexible file_handle array has the advertised capacity,
    // both outputs are writable and name is a static C string. The empty
    // path addresses the pinned symlink itself, even if it is dangling.
    let rc = unsafe {
        libc::syscall(
            libc::SYS_name_to_handle_at,
            file.as_raw_fd(),
            name.as_ptr(),
            &raw mut handle,
            &raw mut mount,
            flags,
        )
    };
    if rc == 0 && handle.bytes != 0 && handle.kind > 0 {
        hash.update(b"handle");
        hash.update(handle.kind.to_le_bytes());
        hash.update(handle.payload.get(..handle.bytes as usize)?);
    } else {
        // With no export handle require a local high-resolution birth time.
        // Never substitute mutable metadata, an NFS timestamp or st_ino alone.
        let birth = meta
            .created()
            .ok()?
            .duration_since(std::time::UNIX_EPOCH)
            .ok()?;
        if kind == 0x6969 || birth.subsec_nanos() == 0 {
            return None;
        }
        hash.update(b"birth");
        hash.update(birth.as_nanos().to_le_bytes());
    }
    Some(format!("{:x}", hash.finalize()))
}

/// Return metadata, the live device number and any persistent proof from one
/// pinned descriptor. Link callers must open O_PATH | O_NOFOLLOW and verify
/// the returned type, ownership and literal target independently.
pub(crate) fn linux_object(file: &File) -> Result<(fs::Metadata, u64, Option<String>)> {
    let meta = file.metadata()?;
    ensure!(
        meta.is_dir() || meta.is_symlink(),
        "expected a directory or symlink"
    );
    let linux_proof = proof(file, &meta);
    let dev = meta.dev();
    #[cfg(test)]
    let (dev, linux_proof) = TEST_DEVICE.with(|device| match device.get() {
        Some(epoch) => (
            dev ^ epoch,
            Some(format!("synthetic-volume:{}", meta.ino())),
        ),
        None => (dev, linux_proof),
    });
    Ok((meta, dev, linux_proof))
}

pub(super) fn open(path: &Path) -> Result<Root> {
    let (meta, dev, linux_proof) = super::linux_object(&directory(path)?)?;
    Ok(Root {
        path: path.into(),
        id: FileId::Unix {
            dev,
            ino: meta.ino(),
        },
        linux_proof,
    })
}

// Exercise the complete reader, lease and repair paths on any CI filesystem
// without mounting anything, injecting just the device and export evidence.
#[cfg(test)]
thread_local! {
    static TEST_DEVICE: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) fn with_device<T>(epoch: u64, run: impl FnOnce() -> T) -> T {
    struct Restore(Option<u64>);
    impl Drop for Restore {
        fn drop(&mut self) {
            TEST_DEVICE.with(|d| d.set(self.0));
        }
    }
    let _restore = Restore(TEST_DEVICE.with(|d| d.replace(Some(epoch))));
    run()
}

impl Root {
    // A legacy record may acquire supplemental evidence only while its
    // original dev and inode are both still verified. Never downgrade a proof.
    pub(super) fn project_from(&mut self, actual: &Root) {
        let (FileId::Unix { ino, .. }, FileId::Unix { ino: now, .. }) = (self.id, actual.id) else {
            return;
        };
        if self.path != actual.path || ino != now {
            return;
        }
        if self.linux_proof.is_some() && self.linux_proof == actual.linux_proof {
            self.id = actual.id;
        } else if self.id == actual.id && self.linux_proof.is_none() {
            self.linux_proof.clone_from(&actual.linux_proof);
        }
    }

    pub(crate) fn project_recorded(&mut self) {
        if absolute(&self.path).is_ok() {
            if let Ok(actual) = open(&self.path) {
                self.project_from(&actual);
            }
        }
    }
}

impl Binding {
    pub(crate) fn project_recorded(&mut self) {
        self.data.project_recorded();
        if let Some(root) = &mut self.install {
            root.project_recorded();
        }
    }
}

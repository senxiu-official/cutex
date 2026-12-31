//! Publish a registry entry with its final owner and protected DACL in one
//! system call. Never change security on an entry that won a creation race.
use super::*;
use windows_sys::Win32::Security::{
    InitializeSecurityDescriptor, SetSecurityDescriptorControl, SetSecurityDescriptorDacl,
    SetSecurityDescriptorOwner, SECURITY_ATTRIBUTES, SECURITY_DESCRIPTOR,
};
use windows_sys::Win32::Storage::FileSystem::CreateDirectoryW;

fn with_attributes<T>(
    directory: bool,
    create: impl FnOnce(&SECURITY_ATTRIBUTES) -> Result<T, PrivateFsError>,
) -> Result<T, PrivateFsError> {
    let user = current_user_sid()?;
    let owner = user.as_ptr() as PSID;
    let mut acl = private_acl(owner, directory)?;
    // SAFETY: InitializeSecurityDescriptor initializes this absolute descriptor.
    // Its owner and DACL are borrowed from buffers kept alive through create.
    let mut descriptor: SECURITY_DESCRIPTOR = unsafe { zeroed() };
    let raw = (&mut descriptor as *mut SECURITY_DESCRIPTOR).cast();
    const SECURITY_DESCRIPTOR_REVISION: u32 = 1;
    unsafe {
        if InitializeSecurityDescriptor(raw, SECURITY_DESCRIPTOR_REVISION) == 0
            || SetSecurityDescriptorOwner(raw, owner, 0) == 0
            || SetSecurityDescriptorDacl(raw, 1, acl.as_mut_ptr().cast(), 0) == 0
            || SetSecurityDescriptorControl(raw, SE_DACL_PROTECTED, SE_DACL_PROTECTED) == 0
        {
            return Err(io::Error::last_os_error().into());
        }
    }
    create(&SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: raw,
        bInheritHandle: 0,
    })
}

fn child_path(path: &Path) -> Result<Vec<u16>, PrivateFsError> {
    let name = path.file_name().ok_or(PrivateFsError::InvalidName)?;
    let parent = path.parent().ok_or(PrivateFsError::InvalidName)?;
    let path = wide(parent.canonicalize()?.join(name).as_os_str());
    if path[..path.len() - 1].contains(&0) {
        return Err(PrivateFsError::InvalidName);
    }
    Ok(path)
}

pub(crate) fn create_private_directory(path: &Path) -> Result<(), PrivateFsError> {
    let path = child_path(path)?;
    with_attributes(true, |attrs| {
        // SAFETY: the name is terminated and the descriptor remains live.
        if unsafe { CreateDirectoryW(path.as_ptr(), attrs) } == 0 {
            return Err(io::Error::last_os_error().into());
        }
        Ok(())
    })
}

/// OPEN_ALWAYS ignores the supplied descriptor for an existing file. Validate
/// both cases and keep the name pinned for the lifetime of the lock.
pub(crate) fn open_registry_lock(path: &Path) -> Result<File, PrivateFsError> {
    let path = child_path(path)?;
    let file = with_attributes(false, |attrs| {
        // SAFETY: buffers live through the call. A valid handle is owned once.
        let handle = unsafe {
            CreateFileW(
                path.as_ptr(),
                GENERIC_READ | GENERIC_WRITE | READ_CONTROL | FILE_READ_ATTRIBUTES,
                FILE_SHARE_READ | FILE_SHARE_WRITE,
                attrs,
                OPEN_ALWAYS,
                FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OPEN_REPARSE_POINT,
                null_mut(),
            )
        };
        if handle == INVALID_HANDLE_VALUE {
            return Err(io::Error::last_os_error().into());
        }
        Ok(unsafe { File::from_raw_handle(handle) })
    })?;
    validate_private_file(&file)?;
    Ok(file)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn racing_registry_creators_observe_only_the_final_acl() {
        let root = std::env::temp_dir().join(format!("registry-{}", uuid::Uuid::new_v4()));
        let start = std::sync::Barrier::new(8);
        std::thread::scope(|scope| {
            let jobs: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        start.wait();
                        let created = match create_private_directory(&root) {
                            Ok(()) => true,
                            Err(e) if e.io_kind() == io::ErrorKind::AlreadyExists => false,
                            Err(e) => panic!("{e}"),
                        };
                        let (_, dir) = open_validated_directory(&root).unwrap();
                        let lock = open_registry_lock(&root.join("identity.lock")).unwrap();
                        (created, dir, identity(&lock).unwrap())
                    })
                })
                .collect();
            let results: Vec<_> = jobs.into_iter().map(|job| job.join().unwrap()).collect();
            assert_eq!(results.iter().filter(|r| r.0).count(), 1);
            assert!(results
                .iter()
                .all(|r| r.1 == results[0].1 && r.2 == results[0].2));
        });
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn rejected_existing_entries_keep_their_inherited_permissions() {
        let root = std::env::temp_dir().join(format!("inherited-{}", uuid::Uuid::new_v4()));
        create_private_directory(&root).unwrap();
        let child = root.join("v1");
        std::fs::create_dir(&child).unwrap();
        assert!(open_validated_directory(&child).is_err());
        assert_eq!(
            create_private_directory(&child).unwrap_err().io_kind(),
            io::ErrorKind::AlreadyExists
        );
        assert!(open_validated_directory(&child).is_err());
        let lock = root.join("identity.lock");
        std::fs::write(&lock, b"preserved").unwrap();
        assert!(open_registry_lock(&lock).is_err());
        assert_eq!(std::fs::read(lock).unwrap(), b"preserved");
        std::fs::remove_dir_all(root).unwrap();
    }
}

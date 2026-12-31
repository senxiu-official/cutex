//! Unix write authority for existing installation paths. A group write bit
//! can also represent a named POSIX ACL entry, not just the owning group.
use std::{fs::Metadata, os::unix::fs::MetadataExt, path::Path};

/// The caller must supply symlink_metadata of the path being authorized.
/// On platforms without a complete private-group proof keep the strict mode.
pub fn private_write_path_ok(path: &Path, metadata: &Metadata) -> bool {
    let uid = unsafe { libc::geteuid() };
    if metadata.is_symlink() || uid != unsafe { libc::getuid() } {
        return false;
    }
    permits(metadata.uid(), uid, metadata.mode(), || {
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        {
            linux::private_group(path, metadata)
        }
        #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
        {
            let _ = path;
            false
        }
    })
}

fn permits(owner: u32, uid: u32, mode: u32, private: impl FnOnce() -> bool) -> bool {
    owner == uid && mode & 0o002 == 0 && (mode & 0o020 == 0 || private())
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
mod linux {
    use super::*;
    use std::{
        ffi::{CStr, CString},
        fs,
        io::{self, Read},
        os::unix::{ffi::OsStrExt, fs::OpenOptionsExt},
        ptr,
        sync::Mutex,
    };

    // LDAP/SSSD and other providers can explicitly suppress enumeration.
    // Never infer sole membership from an empty or partial directory listing.
    fn local_sources(config: &str) -> bool {
        let mut seen = [false; 3];
        for line in config.lines() {
            let line = line.split('#').next().unwrap().trim();
            if line.is_empty() {
                continue;
            }
            let Some((key, value)) = line.split_once(':') else {
                return false;
            };
            let index = match key.trim().to_ascii_lowercase().as_str() {
                "passwd" => 0,
                "group" => 1,
                "initgroups" => 2,
                _ => continue,
            };
            let sources = value.split_whitespace().collect::<Vec<_>>();
            if seen[index] || !matches!(sources.as_slice(), ["files"] | ["files", "systemd"]) {
                return false;
            }
            seen[index] = true;
        }
        seen[0] && seen[1]
    }

    fn trusted_config() -> Option<String> {
        let file = fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open("/etc/nsswitch.conf")
            .ok()?;
        let meta = file.metadata().ok()?;
        if !meta.is_file() || meta.uid() != 0 || meta.mode() & 0o022 != 0 {
            return None;
        }
        let mut value = String::new();
        file.take(65537).read_to_string(&mut value).ok()?;
        (value.len() <= 65536 && local_sources(&value)).then_some(value)
    }

    // These reentrant GNU interfaces still share a process-wide enumeration
    // cursor. Serialize our scans and close both cursors even on early refusal.
    unsafe extern "C" {
        fn getpwent_r(
            pwd: *mut libc::passwd,
            buf: *mut libc::c_char,
            len: usize,
            result: *mut *mut libc::passwd,
        ) -> libc::c_int;
        fn getgrent_r(
            grp: *mut libc::group,
            buf: *mut libc::c_char,
            len: usize,
            result: *mut *mut libc::group,
        ) -> libc::c_int;
    }

    struct Enumeration;
    impl Drop for Enumeration {
        fn drop(&mut self) {
            unsafe {
                libc::endpwent();
                libc::endgrent();
            }
        }
    }

    #[derive(Default)]
    struct Proof {
        owner: Option<Vec<u8>>,
        group: bool,
    }

    impl Proof {
        fn account(
            &mut self,
            name: &[u8],
            owner: bool,
            primary: bool,
            supplementary: bool,
        ) -> bool {
            if name.is_empty() {
                return false;
            }
            if !owner {
                return !primary && !supplementary;
            }
            if !primary || self.owner.is_some() {
                return false;
            }
            self.owner = Some(name.to_owned());
            true
        }

        fn group(&mut self, name: &[u8], members: &[&[u8]]) -> bool {
            if self.group
                || self.owner.as_deref() != Some(name)
                || members.iter().any(|member| *member != name)
            {
                return false;
            }
            self.group = true;
            true
        }
    }

    fn sole_member(uid: u32, gid: u32) -> bool {
        static SCAN: Mutex<()> = Mutex::new(());
        let Ok(_lock) = SCAN.lock() else { return false };
        let _close = Enumeration;
        let mut proof = Proof::default();
        let mut buffer = vec![0 as libc::c_char; 65536];
        let mut groups = vec![0 as libc::gid_t; 1024];
        // SAFETY: all NSS outputs point into a live, caller-owned record and
        // buffer and are consumed before the next call. A short buffer, lookup
        // failure, or anything except a clean end of enumeration denies access.
        unsafe {
            libc::setpwent();
            loop {
                let mut pwd: libc::passwd = std::mem::zeroed();
                let mut result = ptr::null_mut();
                let rc = getpwent_r(&mut pwd, buffer.as_mut_ptr(), buffer.len(), &mut result);
                if rc == libc::ENOENT && result.is_null() {
                    break;
                }
                if rc != 0 || result.is_null() || pwd.pw_name.is_null() {
                    return false;
                }
                // initgroups may supply additional members not listed in
                // gr_mem. Do not trust a truncated supplementary group list.
                let owner = pwd.pw_uid == uid;
                let mut supplementary = false;
                if !owner {
                    let mut count = groups.len() as libc::c_int;
                    let rc = libc::getgrouplist(
                        pwd.pw_name,
                        pwd.pw_gid,
                        groups.as_mut_ptr(),
                        &mut count,
                    );
                    if rc != count || count <= 0 || count as usize > groups.len() {
                        return false;
                    }
                    let ids = &groups[..count as usize];
                    if !ids.contains(&pwd.pw_gid) {
                        return false;
                    }
                    supplementary = ids.contains(&gid);
                }
                if !proof.account(
                    CStr::from_ptr(pwd.pw_name).to_bytes(),
                    owner,
                    pwd.pw_gid == gid,
                    supplementary,
                ) {
                    return false;
                }
            }
            libc::setgrent();
            loop {
                let mut grp: libc::group = std::mem::zeroed();
                let mut result = ptr::null_mut();
                let rc = getgrent_r(&mut grp, buffer.as_mut_ptr(), buffer.len(), &mut result);
                if rc == libc::ENOENT && result.is_null() {
                    return proof.group;
                }
                if rc != 0 || result.is_null() {
                    return false;
                }
                if grp.gr_gid != gid {
                    continue;
                }
                if grp.gr_name.is_null() || grp.gr_mem.is_null() {
                    return false;
                }
                let mut members = Vec::new();
                let mut member = grp.gr_mem;
                while !(*member).is_null() {
                    members.push(CStr::from_ptr(*member).to_bytes());
                    member = member.add(1);
                }
                if !proof.group(CStr::from_ptr(grp.gr_name).to_bytes(), &members) {
                    return false;
                }
            }
        }
    }

    fn no_access_acl(path: &Path) -> bool {
        let Ok(path) = CString::new(path.as_os_str().as_bytes()) else {
            return false;
        };
        // A zero-length query reports the attribute's presence without reading it.
        let result = unsafe {
            libc::lgetxattr(
                path.as_ptr(),
                c"system.posix_acl_access".as_ptr(),
                ptr::null_mut(),
                0,
            )
        };
        absent_acl(result, io::Error::last_os_error().raw_os_error())
    }

    fn absent_acl(size: isize, errno: Option<i32>) -> bool {
        size == -1 && errno == Some(libc::ENODATA)
    }

    pub(super) fn private_group(path: &Path, before: &Metadata) -> bool {
        let gid = before.gid();
        if !path.is_absolute()
            || gid != unsafe { libc::getgid() }
            || gid != unsafe { libc::getegid() }
        {
            return false;
        }
        let Some(config) = trusted_config() else {
            return false;
        };
        sole_member(before.uid(), gid)
            && trusted_config().as_ref() == Some(&config)
            && no_access_acl(path)
            && fs::symlink_metadata(path).is_ok_and(|now| {
                now.dev() == before.dev()
                    && now.ino() == before.ino()
                    && now.mode() == before.mode()
                    && now.uid() == before.uid()
                    && now.gid() == gid
                    && now.ctime() == before.ctime()
                    && now.ctime_nsec() == before.ctime_nsec()
            })
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn nss_requires_known_enumerable_sources_and_an_absent_acl() {
            for sources in ["files", "files systemd"] {
                assert!(local_sources(&format!(
                    "passwd: {sources} # users\ngroup: {sources}\n"
                )));
            }
            for invalid in [
                "passwd: files",
                "passwd: files sss\ngroup: files",
                "passwd: files\ngroup: ldap",
                "passwd: files\ngroup: files\ninitgroups: sss",
                "passwd: files\ngroup: files\ngroup: files",
                "passwd: files\ngroup: files [SUCCESS=merge] systemd",
            ] {
                assert!(!local_sources(invalid));
            }
            assert!(absent_acl(-1, Some(libc::ENODATA)));
            assert!(!absent_acl(0, Some(libc::ENODATA)));
            assert!(!absent_acl(32, None));
            assert!(!absent_acl(-1, Some(libc::EACCES)));
            assert!(!absent_acl(-1, Some(libc::ENOTSUP)));
        }

        #[test]
        fn a_matching_gid_does_not_prove_exclusive_write_access() {
            let mut proof = Proof::default();
            assert!(!proof.group(b"me", &[]));
            assert!(!proof.account(b"me", true, false, true));
            assert!(proof.account(b"me", true, true, false));
            assert!(!proof.account(b"alias", true, true, false));
            assert!(proof.account(b"other", false, false, false));
            assert!(!proof.account(b"other", false, true, false));
            assert!(!proof.account(b"other", false, false, true));
            assert!(!proof.group(b"staff", &[]));
            assert!(!proof.group(b"me", &[b"other"]));
            assert!(proof.group(b"me", &[b"me"]));
            assert!(!proof.group(b"me", &[]));
            let mut implicit = Proof::default();
            assert!(implicit.account(b"me", true, true, false));
            assert!(implicit.group(b"me", &[]));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn umask_002_requires_private_group_proof_for_the_owner_only() {
        for mode in [0o775, 0o664] {
            assert!(permits(42, 42, mode, || true));
            assert!(!permits(42, 42, mode, || false));
            assert!(!permits(41, 42, mode, || panic!()));
            assert!(!permits(42, 42, mode | 0o002, || panic!()));
        }
        for mode in [0o600, 0o700, 0o644, 0o755] {
            assert!(permits(42, 42, mode, || panic!()));
        }
    }
}

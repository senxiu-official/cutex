//! Positive local identity for automatic runtime restoration after a daemon restart.

#[cfg(target_os = "linux")]
pub fn current() -> Option<String> {
    static SOFT_REBOOTS: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
    let id = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
    let id = uuid::Uuid::parse_str(id.trim()).ok()?;
    if id.is_nil() {
        return None;
    }
    // A new daemon samples systemd's count once for its own startup epoch.
    let count = SOFT_REBOOTS.get_or_init(linux_soft_reboots);
    Some(match count {
        Some(count) => format!("linux-boot:{id}:soft-reboots:{count}"),
        None => format!("linux-boot:{id}"),
    })
}

#[cfg(target_os = "linux")]
fn linux_soft_reboots() -> Option<u64> {
    let output = std::process::Command::new("busctl")
        .args([
            "--system", "--timeout=1s", "--allow-interactive-authorization=no", "get-property",
            "org.freedesktop.systemd1", "/org/freedesktop/systemd1",
            "org.freedesktop.systemd1.Manager", "SoftRebootsCount",
        ])
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    std::str::from_utf8(&output.stdout).ok()?.trim().strip_prefix("u ")?.parse().ok()
}

#[cfg(target_os = "macos")]
pub fn current() -> Option<String> {
    let mut buffer = [0u8; 37]; // 36 UUID characters plus the NUL terminator.
    let mut size = buffer.len();
    // SAFETY: the name is NUL-terminated, and the buffer and size are writable.
    let result = unsafe {
        libc::sysctlbyname(
            c"kern.bootsessionuuid".as_ptr(),
            buffer.as_mut_ptr().cast(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    };
    if result != 0 || size != buffer.len() {
        return None;
    }
    let id = std::ffi::CStr::from_bytes_with_nul(&buffer)
        .ok()?
        .to_str()
        .ok()?;
    let id = uuid::Uuid::parse_str(id).ok()?;
    (!id.is_nil()).then(|| format!("macos-boot:{id}"))
}

#[cfg(windows)]
pub fn current() -> Option<String> {
    use std::mem::{MaybeUninit, size_of};
    use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
    use windows_sys::Win32::Security::Authentication::Identity::{
        LsaFreeReturnBuffer, LsaGetLogonSessionData, SECURITY_LOGON_SESSION_DATA,
        SECURITY_LOGON_TYPE,
    };
    use windows_sys::Win32::Security::{
        GetTokenInformation, TOKEN_QUERY, TOKEN_STATISTICS, TokenStatistics,
    };
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};

    let mut token = std::ptr::null_mut();
    // SAFETY: the pseudo-handle is valid, and token points to writable handle storage.
    if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
        return None;
    }
    // SAFETY: OpenProcessToken returned an owned handle on success.
    let token = unsafe { OwnedHandle::from_raw_handle(token) };
    let mut statistics = MaybeUninit::<TOKEN_STATISTICS>::uninit();
    let expected_size = size_of::<TOKEN_STATISTICS>() as u32;
    let mut returned_size = 0;
    // SAFETY: the aligned buffer and return length are writable for this query.
    if unsafe {
        GetTokenInformation(
            token.as_raw_handle(),
            TokenStatistics,
            statistics.as_mut_ptr().cast(),
            expected_size,
            &mut returned_size,
        )
    } == 0
        || returned_size != expected_size
    {
        return None;
    }
    // SAFETY: the successful query initialized TOKEN_STATISTICS.
    let id = unsafe { statistics.assume_init() }.AuthenticationId;
    let mut data = std::ptr::null_mut();
    // SAFETY: id and the writable output pointer remain valid for the call.
    if unsafe { LsaGetLogonSessionData(&id, &mut data) } != 0 || data.is_null() {
        return None;
    }
    // SAFETY: LSA returns at least the Size field. Read the structure only
    // when that field says the allocation contains it.
    let identity = if unsafe { (*data).Size } >= size_of::<SECURITY_LOGON_SESSION_DATA>() as u32 {
        let data = unsafe { &*data };
        let interactive = [
            SECURITY_LOGON_TYPE::Interactive,
            SECURITY_LOGON_TYPE::RemoteInteractive,
            SECURITY_LOGON_TYPE::CachedInteractive,
            SECURITY_LOGON_TYPE::CachedRemoteInteractive,
        ]
        .iter()
        .any(|kind| kind.0 as u32 == data.LogonType);
        // Fast Startup logs off interactive sessions but retains session 0.
        // Include the original logon time because LUIDs can recur on a full boot.
        (interactive
            && data.Session != 0
            && data.LogonTime > 0
            && data.LogonId.HighPart == id.HighPart
            && data.LogonId.LowPart == id.LowPart)
            .then(|| {
                format!(
                    "windows-logon:{}:{:08x}:{:08x}",
                    data.LogonTime, id.HighPart, id.LowPart
                )
            })
    } else {
        None
    };
    // SAFETY: data was allocated by LsaGetLogonSessionData and is no longer borrowed.
    unsafe {
        LsaFreeReturnBuffer(data.cast());
    }
    identity
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
pub fn current() -> Option<String> {
    None
}

#[cfg(all(test, windows))]
mod tests {
    use std::os::windows::process::CommandExt;
    use std::process::Command;
    use windows_sys::Win32::System::Threading::{CREATE_NEW_PROCESS_GROUP, CREATE_NO_WINDOW};

    #[test]
    fn detached_child_uses_the_same_interactive_logon_identity() {
        const EXPECTED: &str = "CUTEX_TEST_RESTORE_EPOCH_EXPECTED";
        let identity = super::current();
        if let Ok(expected) = crate::config::env::var(EXPECTED) {
            assert!(
                identity.unwrap_or_default() == expected,
                "detached identity differed"
            );
            return;
        }
        eprintln!(
            "interactive logon identity available: {}",
            identity.is_some()
        );
        let child = Command::new(std::env::current_exe().unwrap())
            .creation_flags(CREATE_NO_WINDOW | CREATE_NEW_PROCESS_GROUP)
            .env_remove(crate::config::env::current_name(EXPECTED).as_ref())
            .env(EXPECTED, identity.unwrap_or_default())
            .args([
                "--exact",
                "platform::restore_epoch::tests::detached_child_uses_the_same_interactive_logon_identity",
                "--nocapture",
            ])
            .output()
            .unwrap();
        assert!(
            child.status.success(),
            "{}",
            String::from_utf8_lossy(&child.stderr)
        );
        assert!(String::from_utf8_lossy(&child.stdout).contains("1 passed"));
    }
}

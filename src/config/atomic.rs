//! Atomic file writing helpers for cutex JSON and runtime state files.

use std::fs;
use std::fs::OpenOptions;
use std::io;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;

use anyhow::anyhow;
use anyhow::Context;
use serde::Serialize;
use uuid::Uuid;

#[cfg(windows)]
static WINDOWS_ATOMIC_WRITE_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

pub fn write_pretty_json_atomic<T: Serialize + ?Sized>(
    path: &Path,
    value: &T,
    label: &str,
) -> anyhow::Result<()> {
    let data = serde_json::to_vec_pretty(value)
        .with_context(|| format!("Failed to serialize {label}: {}", path.display()))?;
    write_bytes_atomic(path, &data)
        .with_context(|| format!("Failed to write {label}: {}", path.display()))
}

pub fn write_private_pretty_json_atomic<T: Serialize + ?Sized>(
    path: &Path,
    value: &T,
    label: &str,
) -> anyhow::Result<()> {
    let data = serde_json::to_vec_pretty(value)
        .with_context(|| format!("Failed to serialize {label}: {}", path.display()))?;
    write_bytes_atomic_with_privacy(path, &data, true)
        .with_context(|| format!("Failed to write {label}: {}", path.display()))
}

pub fn write_private_bytes_atomic(path: &Path, data: &[u8]) -> anyhow::Result<()> {
    write_bytes_atomic_with_privacy(path, data, true)
        .with_context(|| format!("Failed to write private file: {}", path.display()))
}

pub(crate) fn copy_private_file_atomic(path: &Path, source: &mut fs::File) -> anyhow::Result<()> {
    write_atomic(path, true, |file| io::copy(source, file).map(|_| ()), || Ok(true), false).map(drop)
}

pub fn write_bytes_atomic(path: &Path, data: &[u8]) -> anyhow::Result<()> {
    write_bytes_atomic_with_privacy(path, data, false)
}

fn write_bytes_atomic_with_privacy(
    path: &Path,
    data: &[u8],
    owner_only: bool,
) -> anyhow::Result<()> {
    write_atomic(path, owner_only, |file| file.write_all(data), || Ok(true), false).map(drop)
}

pub(crate) fn write_private_bytes_if_current(
    path: &Path,
    data: &[u8],
    still_current: impl FnOnce() -> anyhow::Result<bool>,
) -> anyhow::Result<bool> {
    write_atomic(path, true, |file| file.write_all(data), still_current, false)
}

/// The destination already names the new file. Report the durability or
/// permission error to the caller, but do not restore a stale cache entry.
#[derive(Debug)]
pub(crate) struct Replaced;

impl std::fmt::Display for Replaced {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("atomic replacement completed before finalization failed")
    }
}

/// A successful preparation may need to commit other durable stores. The
/// caller serializes this destination and keeps its claim through replacement.
/// Never invoke that callback under the process-wide Windows write mutex.
pub(crate) fn write_serialized_private_bytes_if_current(
    path: &Path, data: &[u8], prepare: impl FnOnce() -> anyhow::Result<bool>,
) -> anyhow::Result<bool> {
    write_atomic(path, true, |file| file.write_all(data), prepare, true)
}

fn write_atomic(
    path: &Path,
    owner_only: bool,
    write: impl FnOnce(&mut fs::File) -> io::Result<()>,
    still_current: impl FnOnce() -> anyhow::Result<bool>,
    _caller_serializes_destination: bool,
) -> anyhow::Result<bool> {
    #[cfg(not(any(unix, windows)))]
    let _ = owner_only;
    let parent = path
        .parent()
        .ok_or_else(|| anyhow!("path has no parent directory: {}", path.display()))?;
    fs::create_dir_all(parent)
        .with_context(|| format!("Failed to create parent dir: {}", parent.display()))?;

    // Windows can reject simultaneous replacements of the same destination
    // with ERROR_ACCESS_DENIED even though every writer uses a distinct temp
    // file. Keep in-process state writers ordered; the bounded retry in
    // `replace_file_atomic` also covers a short-lived cross-process share lock.
    #[cfg(windows)]
    let _windows_atomic_write_guard = if _caller_serializes_destination {
        None
    } else {
        Some(WINDOWS_ATOMIC_WRITE_LOCK.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner))
    };

    let tmp_path = atomic_write_temp_path(path);
    let result = (|| -> anyhow::Result<bool> {
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        if owner_only {
            use std::os::unix::fs::OpenOptionsExt;

            options.mode(0o600);
        }
        // Windows: a plain create inherits the parent's ACEs without a
        // protected DACL, which Cutex's own private-file check refuses (e.g.
        // a profile auth.json written by an API-key edit). Create the temp
        // file owner-private instead; the rename keeps its DACL.
        #[cfg(windows)]
        let created = if owner_only {
            // Normalize only the raw Win32 boundary. Keep the logical temp
            // identity for std::fs, diagnostics and interruption observers.
            let api_path = windows_api_path(&tmp_path)?;
            crate::platform::private_fs::create_new_private_file(&api_path)
                .map_err(|error| anyhow!("{error}"))
        } else {
            options.open(&tmp_path).map_err(anyhow::Error::from)
        };
        #[cfg(not(windows))]
        let created = options.open(&tmp_path).map_err(anyhow::Error::from);
        let mut file = created
            .with_context(|| format!("Failed to create temp file: {}", tmp_path.display()))?;
        #[cfg(test)]
        test_hook::stage(test_hook::Stage::Created, &tmp_path);
        write(&mut file)
            .with_context(|| format!("Failed to write temp file: {}", tmp_path.display()))?;
        file.sync_all()
            .with_context(|| format!("Failed to sync temp file: {}", tmp_path.display()))?;
        drop(file);
        #[cfg(test)]
        test_hook::stage(test_hook::Stage::Written, &tmp_path);
        if !still_current()? {
            return Ok(false);
        }
        replace_file_atomic(&tmp_path, path)
            .with_context(|| format!("Failed to replace {}", path.display()))?;
        #[cfg(unix)]
        if owner_only {
            use std::os::unix::fs::PermissionsExt;

            fs::set_permissions(path, fs::Permissions::from_mode(0o600))
                .with_context(|| format!("Failed to secure private file {}", path.display()))
                .context(Replaced)?;
        }
        sync_parent_dir_after_atomic_replace(path)
            .with_context(|| format!("Failed to sync parent dir for {}", path.display()))
            .context(Replaced)?;
        Ok(true)
    })();
    if !matches!(&result, Ok(true)) {
        let _ = fs::remove_file(&tmp_path);
    }
    result
}

fn atomic_write_temp_path(path: &Path) -> PathBuf {
    let file_name = path
        .file_name()
        .map(|value| value.to_string_lossy())
        .unwrap_or_else(|| "cutex".into());
    path.with_file_name(format!(
        ".{file_name}.tmp-{}-{}",
        std::process::id(),
        Uuid::new_v4()
    ))
}

#[cfg(windows)]
fn windows_api_path(path: &Path) -> io::Result<PathBuf> {
    // Resolve the existing parent, not the destination: an atomic write
    // replaces a symlink's directory entry rather than following its target.
    let parent = path.parent().filter(|parent| !parent.as_os_str().is_empty()).unwrap_or(Path::new("."));
    let name = path.file_name().ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "atomic replacement requires a file name"))?;
    // Some virtual filesystems and volumes have no DOS canonical name. The
    // ordinary spelling can still be accepted by Win32; do not turn optional
    // long-path normalization into a failure for every short-path write.
    Ok(match fs::canonicalize(parent) {
        Ok(parent) => parent.join(name),
        Err(_) => path.to_path_buf(),
    })
}

#[cfg(unix)]
pub(crate) fn replace_file_atomic(from: &Path, to: &Path) -> io::Result<()> {
    fs::rename(from, to)
}

#[cfg(windows)]
pub(crate) fn replace_file_atomic(from: &Path, to: &Path) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use std::time::Duration;

    const ERROR_ACCESS_DENIED: i32 = 5;
    const ERROR_SHARING_VIOLATION: i32 = 32;
    const ERROR_LOCK_VIOLATION: i32 = 33;
    const MOVEFILE_REPLACE_EXISTING: u32 = 0x0000_0001;
    const MOVEFILE_WRITE_THROUGH: u32 = 0x0000_0008;
    const MAX_ATTEMPTS: u32 = 8;

    #[link(name = "kernel32")]
    extern "system" {
        fn MoveFileExW(
            existing_file_name: *const u16,
            new_file_name: *const u16,
            flags: u32,
        ) -> i32;
    }

    fn wide_null(path: &Path) -> Vec<u16> {
        path.as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect()
    }

    // std::fs creates temp files with extended-length Windows paths, but
    // passing the original spelling directly to Win32 loses that support.
    let from = wide_null(&windows_api_path(from)?);
    let to = wide_null(&windows_api_path(to)?);
    let mut delay_ms = 1;
    for attempt in 0..MAX_ATTEMPTS {
        let ok = unsafe {
            MoveFileExW(
                from.as_ptr(),
                to.as_ptr(),
                MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
            )
        };
        if ok != 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        let retryable = matches!(
            error.raw_os_error(),
            Some(ERROR_ACCESS_DENIED | ERROR_SHARING_VIOLATION | ERROR_LOCK_VIOLATION)
        );
        if !retryable || attempt + 1 == MAX_ATTEMPTS {
            return Err(error);
        }
        std::thread::sleep(Duration::from_millis(delay_ms));
        delay_ms = (delay_ms * 2).min(32);
    }
    unreachable!("Windows atomic replace loop returns on success or final failure")
}

#[cfg(not(any(unix, windows)))]
pub(crate) fn replace_file_atomic(from: &Path, to: &Path) -> io::Result<()> {
    if to.exists() {
        fs::remove_file(to)?;
    }
    fs::rename(from, to)
}

#[cfg(unix)]
pub(crate) fn sync_parent_dir_after_atomic_replace(path: &Path) -> io::Result<()> {
    #[cfg(test)]
    if test_hook::fail_sync(path) {
        return Err(io::Error::other("injected parent sync failure"));
    }
    if let Some(parent) = path.parent() {
        fs::File::open(parent)?.sync_all()?;
    }
    Ok(())
}

#[cfg(not(unix))]
pub(crate) fn sync_parent_dir_after_atomic_replace(_path: &Path) -> io::Result<()> {
    Ok(())
}

/// Test-only observer of the temp file between its creation and the rename,
/// so tests can check that permissions are in place before any secret byte.
#[cfg(test)]
pub(crate) mod test_hook {
    use std::cell::RefCell;
    use std::path::Path;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Stage {
        /// Created, nothing written yet.
        Created,
        /// Written and synced, not yet renamed over the target.
        Written,
    }

    type Hook = Box<dyn FnMut(Stage, &Path)>;

    thread_local! {
        static HOOK: RefCell<Option<Hook>> = RefCell::new(None);
        #[cfg(unix)]
        static FAIL_SYNC: RefCell<Option<std::path::PathBuf>> = const { RefCell::new(None) };
    }

    #[cfg(unix)]
    pub(crate) fn fail_next_sync(path: &Path) {
        FAIL_SYNC.with(|slot| *slot.borrow_mut() = Some(path.to_owned()));
    }

    #[cfg(unix)]
    pub(super) fn fail_sync(path: &Path) -> bool {
        FAIL_SYNC.with(|slot| {
            let mut slot = slot.borrow_mut();
            if slot.as_deref() != Some(path) { return false; }
            slot.take();
            true
        })
    }

    /// Observe this thread's atomic writes until the guard drops.
    pub(crate) fn observe(hook: impl FnMut(Stage, &Path) + 'static) -> Guard {
        HOOK.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
        Guard
    }

    pub(crate) struct Guard;

    impl Drop for Guard {
        fn drop(&mut self) {
            HOOK.with(|slot| *slot.borrow_mut() = None);
        }
    }

    pub(super) fn stage(stage: Stage, tmp_path: &Path) {
        HOOK.with(|slot| {
            if let Some(hook) = slot.borrow_mut().as_mut() {
                hook(stage, tmp_path);
            }
        });
    }
}

#[cfg(all(test, windows))]
mod windows_tests {
    use super::*;

    #[test]
    fn missing_canonical_parent_keeps_the_original_windows_spelling() {
        let path = std::env::temp_dir().join(format!("no-canonical-name-{}", Uuid::new_v4())).join("config.json");
        assert!(!path.parent().unwrap().exists());
        assert_eq!(windows_api_path(&path).unwrap(), path);
    }

    #[test]
    fn atomic_replacement_accepts_long_unprefixed_windows_paths() {
        let root = std::env::temp_dir().join(format!("cutex-atomic-long-{}", Uuid::new_v4()));
        let parent = root.join("a".repeat(90)).join("b".repeat(90)).join("c".repeat(60));
        let path = parent.join("settings.json");
        assert!(path.as_os_str().len() > 260);
        write_bytes_atomic(&path, b"old settings").unwrap();
        write_bytes_atomic(&path, b"new settings").unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"new settings");
        assert_eq!(fs::read_dir(&parent).unwrap().count(), 1, "no leftover temp files");
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn denied_atomic_replacement_preserves_existing_bytes() {
        use std::os::windows::fs::OpenOptionsExt;
        let root = std::env::temp_dir().join(format!("cutex-atomic-locked-{}", Uuid::new_v4()));
        let path = root.join("settings.json");
        write_bytes_atomic(&path, b"old settings").unwrap();
        let held = OpenOptions::new().read(true).share_mode(0).open(&path).unwrap();
        assert!(write_bytes_atomic(&path, b"new settings").is_err());
        drop(held);
        assert_eq!(fs::read(&path).unwrap(), b"old settings");
        assert_eq!(fs::read_dir(&root).unwrap().count(), 1, "failed replacement cleans its temp");
        fs::remove_dir_all(root).unwrap();
    }
}

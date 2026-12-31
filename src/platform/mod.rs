//! OS-specific process, terminal, filesystem, and permission helpers.
//!
//! Target boundary: centralize `cfg(unix)` / `cfg(windows)` behavior here
//! instead of scattering platform checks through domain logic.

pub mod command;
pub mod file_lock;
pub mod lock_accounting;
pub mod file_stamp;
pub mod heap;
pub(crate) mod memory_pressure;
pub mod shared_assets;
pub mod host;
#[cfg(target_os = "macos")]
pub mod macos_proc;
pub mod owner_policy;
#[cfg(windows)]
pub mod private_fs;
pub mod process;
pub mod restore_epoch;
#[cfg(windows)]
pub mod windows_job;
#[cfg(windows)]
pub mod windows_parent_guard;
#[cfg(windows)]
pub(crate) mod windows_acp_pipe;
#[cfg(windows)]
pub mod windows_spawn;

use std::time::SystemTime;
use std::time::UNIX_EPOCH;

pub fn now_epoch_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(unix)]
pub(crate) mod sqlite_file;
#[cfg(all(unix, test))]
pub(crate) mod sqlite_lock_tests;

/// Match open_private's owner and mode checks without closing a raw Unix
/// descriptor on an inode already locked by another SQLite connection.
pub(crate) fn ensure_private_sqlite(path: &std::path::Path) -> anyhow::Result<()> {
    #[cfg(unix)]
    sqlite_file::require_private(path)?;
    #[cfg(windows)]
    drop(file_lock::open_private(path, true)?);
    Ok(())
}

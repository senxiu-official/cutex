//! The maintenance supervisor's on-disk admission fence also works across
//! backend versions. Boot launches only consume the ordinary dispatch permit.
use std::fs::{self, File};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use serde::Deserialize;

#[must_use]
pub struct BootAdmission {
    _dispatch: Option<File>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MaintenanceState {
    host_id: String,
    operation: Option<Operation>,
}

#[derive(Deserialize)]
struct Operation {
    phase: String,
}

pub fn reserve_boot_online_admission() -> anyhow::Result<Option<BootAdmission>> {
    let root = if let Some(root) = crate::config::env::var_os("CUTEX_MAINTENANCE_ROOT") {
        PathBuf::from(root)
    } else {
        let config = crate::config::paths::config_dir()?;
        let Some(name) = config.file_name() else {
            return Ok(Some(BootAdmission { _dispatch: None }));
        };
        let mut name = name.to_os_string();
        name.push(".maintenance-v1");
        let root = config.with_file_name(name);
        if !root.try_exists()? {
            return Ok(Some(BootAdmission { _dispatch: None }));
        }
        root
    };
    reserve_at(&root, &crate::platform::host::current_host_name())
}

fn reserve_at(root: &Path, host: &str) -> anyhow::Result<Option<BootAdmission>> {
    let file = open_lock(&root.join("dispatch.lock"))?;
    match fs2::FileExt::try_lock_shared(&file) {
        Ok(()) => (),
        Err(error) if error.raw_os_error() == fs2::lock_contended_error().raw_os_error() => return Ok(None),
        Err(error) => return Err(error.into()),
    }
    match fs::read(root.join("state.json")) {
        Ok(bytes) => {
            let state: MaintenanceState = serde_json::from_slice(&bytes)?;
            anyhow::ensure!(state.host_id == host, "maintenance state belongs to another host");
            if state.operation.is_some_and(|operation| {
                !matches!(operation.phase.as_str(), "completed" | "rolledBack" | "cancelled")
            }) {
                return Ok(None);
            }
        }
        Err(error) if error.kind() == ErrorKind::NotFound => (),
        Err(error) => return Err(error.into()),
    }
    Ok(Some(BootAdmission { _dispatch: Some(file) }))
}

#[cfg(windows)]
fn open_lock(path: &Path) -> anyhow::Result<File> {
    Ok(crate::platform::private_fs::open_private_file_path(path, true, false)?)
}

#[cfg(not(windows))]
fn open_lock(path: &Path) -> anyhow::Result<File> {
    let mut options = fs::OpenOptions::new();
    options.create(true).read(true).write(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    Ok(options.open(path)?)
}

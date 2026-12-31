use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use anyhow::{ensure, Result};
use fs2::FileExt;

use super::store::{valid_sha, BubbleError};

pub(super) const READ_WAIT: Duration = Duration::from_millis(75);
const READ_RETRY: Duration = Duration::from_millis(5);
const BUSY_RETRY_AFTER_MS: u64 = 250;

fn busy() -> anyhow::Error {
    BubbleError {
        status: 503,
        code: "bubble_library_busy",
        details: serde_json::json!({"retryAfterMs": BUSY_RETRY_AFTER_MS}),
    }
    .into()
}

pub(super) struct Repository {
    root: PathBuf,
    _lock: File,
}

impl Repository {
    /// Serialize the file/metadata handoff across processes. SQLite is never
    /// kept in a write transaction while this lock is acquired or a file fsyncs.
    pub(super) fn lock(root: PathBuf) -> Result<Self> {
        let lock = open_guard(&root)?;
        if let Err(fault) = FileExt::try_lock_exclusive(&lock) {
            if crate::platform::file_lock::lock_contended(&fault) {
                return Err(busy());
            }
            return Err(fault.into());
        }
        Ok(Self { root, _lock: lock })
    }

    pub(super) fn read_lock(root: PathBuf) -> Result<Reader> {
        let lock = open_guard(&root)?;
        let deadline = Instant::now() + READ_WAIT;
        loop {
            match FileExt::try_lock_shared(&lock) {
                Ok(()) => return Ok(Reader { root, _lock: lock }),
                Err(fault) if crate::platform::file_lock::lock_contended(&fault) => {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        return Err(busy());
                    }
                    std::thread::sleep(remaining.min(READ_RETRY));
                }
                Err(fault) => return Err(fault.into()),
            }
        }
    }

    pub(super) fn pending(&self) -> Result<Option<String>> {
        match fs::read_to_string(self.root.join("pending")) {
            Ok(sha) => {
                ensure!(valid_sha(&sha), "invalid pending bubble digest");
                Ok(Some(sha))
            }
            Err(fault) if fault.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(fault) => Err(fault.into()),
        }
    }

    pub(super) fn stage(&self, sha: &str, bytes: &[u8]) -> Result<()> {
        let path = self.path(sha)?;
        let packs = self.root.join("packs");
        fs::create_dir_all(&packs)?;
        crate::config::atomic::sync_parent_dir_after_atomic_replace(&self.root)?;
        crate::config::atomic::sync_parent_dir_after_atomic_replace(&packs)?;
        publish(
            &self.root.join("pending.tmp"),
            &self.root.join("pending"),
            sha.as_bytes(),
        )?;
        publish(&self.root.join("packs/staging.tmp"), &path, bytes)
    }

    pub(super) fn remove_staging(&self) -> Result<()> {
        remove(&self.root.join("pending.tmp"))?;
        remove(&self.root.join("packs/staging.tmp"))
    }

    pub(super) fn clear_pending(&self) -> Result<()> {
        remove(&self.root.join("pending"))
    }

    pub(super) fn remove(&self, sha: &str) -> Result<()> {
        remove(&self.path(sha)?)
    }

    fn path(&self, sha: &str) -> Result<PathBuf> {
        pack_path(&self.root, sha)
    }
}

pub(super) struct Reader {
    root: PathBuf,
    _lock: File,
}

impl Reader {
    pub(super) fn open(&self, sha: &str) -> Result<File> {
        Ok(File::open(pack_path(&self.root, sha)?)?)
    }
}

fn open_guard(root: &Path) -> Result<File> {
    crate::management::client_tokens::ensure_private_dir(root)?;
    crate::platform::file_lock::open_private(&root.join("packs.lock"), true)
}

fn pack_path(root: &Path, sha: &str) -> Result<PathBuf> {
    ensure!(valid_sha(sha), "invalid stored bubble digest");
    Ok(root.join("packs").join(sha))
}

fn publish(staging: &Path, destination: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(staging)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    crate::config::atomic::replace_file_atomic(staging, destination)?;
    Ok(crate::config::atomic::sync_parent_dir_after_atomic_replace(
        destination,
    )?)
}

fn remove(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(crate::config::atomic::sync_parent_dir_after_atomic_replace(
            path,
        )?),
        Err(fault) if fault.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(fault) => Err(fault.into()),
    }
}

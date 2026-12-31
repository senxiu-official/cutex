//! Advisory directory sizes for the cleanup plan. A version directory is sized by a bounded
//! walk (a small share of the plan deadline and a capped entry count) and cached by its
//! filesystem identity for ten minutes. What does not fit stays `bytesEstimated`.
use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, Instant};

const TTL: Duration = Duration::from_secs(600);
const BUDGET: Duration = Duration::from_secs(3);
const MAX_ENTRIES: usize = 200_000;
const MAX_CACHED: usize = 512;

static CACHE: Mutex<Option<HashMap<[u64; 3], (u64, Instant)>>> = Mutex::new(None);

/// One plan's sizing allowance.
pub struct Walk {
    deadline: Instant,
    entries: usize,
}

impl Default for Walk {
    fn default() -> Self {
        Self { deadline: Instant::now() + BUDGET, entries: 0 }
    }
}

impl Walk {
    /// Logical bytes of `path` (identity `identity`), or `None` when it does not fit.
    pub fn size(&mut self, path: &Path, identity: [u64; 3]) -> Option<u64> {
        if let Some(bytes) = cached(identity) {
            return Some(bytes);
        }
        let bytes = self.walk(path)?;
        if let Ok(mut cache) = CACHE.lock() {
            let cache = cache.get_or_insert_with(HashMap::new);
            let now = Instant::now();
            cache.retain(|_, (_, at)| now.duration_since(*at) < TTL);
            if cache.len() < MAX_CACHED {
                cache.insert(identity, (bytes, now));
            }
        }
        Some(bytes)
    }

    fn walk(&mut self, path: &Path) -> Option<u64> {
        self.entries += 1;
        if self.entries > MAX_ENTRIES
            || Instant::now() >= self.deadline
            || super::budget::check().is_err()
        {
            return None;
        }
        let metadata = std::fs::symlink_metadata(path).ok()?;
        // Same rules as the removal count: never follow a contained link or junction.
        if metadata.file_type().is_symlink() || reparse(&metadata) || metadata.is_file() {
            return Some(metadata.len());
        }
        if !metadata.is_dir() {
            return None;
        }
        let mut bytes = 0u64;
        for entry in std::fs::read_dir(path).ok()? {
            bytes = bytes.checked_add(self.walk(&entry.ok()?.path())?)?;
        }
        Some(bytes)
    }
}

fn cached(identity: [u64; 3]) -> Option<u64> {
    let cache = CACHE.lock().ok()?;
    let (bytes, at) = cache.as_ref()?.get(&identity)?;
    (at.elapsed() < TTL).then_some(*bytes)
}

#[cfg(windows)]
fn reparse(metadata: &std::fs::Metadata) -> bool {
    use std::os::windows::fs::MetadataExt;
    metadata.file_attributes() & 0x400 != 0
}

#[cfg(not(windows))]
fn reparse(_: &std::fs::Metadata) -> bool {
    false
}

#[cfg(test)]
pub(crate) fn forget() {
    if let Ok(mut cache) = CACHE.lock() {
        *cache = None;
    }
}

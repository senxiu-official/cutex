use crate::platform::lock_accounting::{checked_operation, FileGuard, Lock};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::fs::File;
use std::fs::OpenOptions;
use std::io::BufRead;
use std::io::BufReader;
use std::io::Write;
use std::io::Read;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Mutex;
use std::sync::OnceLock;

use anyhow::Context;
use chrono::Datelike;
use fs2::FileExt;

use crate::config::atomic::write_private_pretty_json_atomic;

use super::model::parse_timestamp;
use super::model::UsageLedger;
use super::model::UsageLedgerEntry;
use super::model::UsageStateFile;
use super::model::UsageStateSnapshot;
use super::index::{ledger_lengths, IndexReader};
use super::index::LedgerFileKey;
use super::index::ReadStats;
use super::index::SampleFilter;
use super::index::{SyncFiles, SyncStats};
use super::index::UsageIndex;

const USAGE_STATE_FILE: &str = "session-usage-state.json";
const LEDGER_VERSION_FILE: &str = "usage-ledger-version.json";
const USAGE_SOURCE_LOCK_DIR: &str = "usage-source-locks";
const USAGE_SOURCE_TRASH_DIR: &str = "usage-source-trash";
const SNAPSHOT_ATTEMPTS: usize = 4;
const USAGE_LOCK_FILE: &str = "session-usage-state.lock";
pub(super) const USAGE_LEDGER_DIR: &str = "usage-ledger";
/// Rows imported from extra usage sources (`external.rs`): one directory per
/// source id, same `YYYY-MM.jsonl` layout. Removing a source's directory
/// purges exactly its rows.
pub(super) const USAGE_EXTERNAL_DIR: &str = "usage-ledger-external";

static USAGE_STORE_LOCK: OnceLock<Mutex<()>> = OnceLock::new();
/// Roots whose index this process synced with start fingerprints compared.
static INDEX_VERIFIED: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();

#[derive(Debug, Default)]
pub(super) struct UsageMutation {
    pub changed: bool,
    pub entries: Vec<UsageLedgerEntry>,
}

pub(super) fn forget_deleted_session_at(root: &Path, id: &str) -> anyhow::Result<()> {
    let months = with_usage_store_lock(root, |state_path, ledger_dir| {
        let mut state = load_usage_state(state_path)?;
        let months = flush_pending_entries(state_path, ledger_dir, &mut state)?;
        let removed = state.sessions.remove(id).is_some();
        if state.deleted_sessions.insert(id.to_string()) || removed {
            state.mark_changed(&chrono::Utc::now().to_rfc3339())?;
            write_usage_state(state_path, &state)?;
        }
        Ok(months)
    })?;
    index_appended(root, "", months);
    Ok(())
}

pub(super) fn update_usage_state_at(
    root: &Path,
    received_at: &str,
    mutate: impl FnOnce(&mut UsageStateFile) -> anyhow::Result<UsageMutation>,
) -> anyhow::Result<()> {
    let months = with_usage_store_lock(root, |state_path, ledger_dir| {
        let mut state = load_usage_state(state_path)?;
        let mut months = flush_pending_entries(state_path, ledger_dir, &mut state)?;

        let mutation = mutate(&mut state)?;
        if mutation.changed {
            state.mark_changed(received_at)?;
            state.pending_entries = mutation.entries;
            state.validate()?;
            write_usage_state(state_path, &state)?;
            months.extend(flush_pending_entries(state_path, ledger_dir, &mut state)?);
        }
        Ok(months)
    })?;
    index_appended(root, "", months);
    Ok(())
}

pub(super) fn load_usage_state_snapshot_at(root: &Path) -> anyhow::Result<UsageStateSnapshot> {
    let (snapshot, months) = with_usage_store_lock(root, |state_path, ledger_dir| {
        let mut state = load_usage_state(state_path)?;
        let months = flush_pending_entries(state_path, ledger_dir, &mut state)?;
        Ok((state.snapshot(), months))
    })?;
    index_appended(root, "", months);
    Ok(snapshot)
}

/// Whole own ledger (both kinds), from the index. CLI report / TUI.
pub(super) fn load_usage_ledger_at(root: &Path) -> anyhow::Result<UsageLedger> {
    Ok(load_usage_data_at(root)?.1)
}

pub(super) fn load_usage_data_at(root: &Path) -> anyhow::Result<(UsageStateSnapshot, UsageLedger)> {
    let (state, (ledger, _)) = read_index(root, &|source| source.is_empty(), None, |reader| {
        let mut ledger = UsageLedger { warnings: reader.warnings(None)?, ..UsageLedger::default() };
        reader.for_each_entry(|entry| {
            ledger.entries.push(entry);
            Ok(())
        })?;
        Ok(ledger)
    })?;
    Ok((state, ledger))
}

/// Usage samples selected by `filter` from cutex's own ledger and every
/// extra source not in `hidden`, in ledger order, each decoded once and
/// handed to `visit`. Returns the warnings of invalid lines in the files of
/// months `[first_month, last_month]` (as the month reader reported them)
/// and the work counters.
pub(super) fn read_usage_samples_at(
    root: &Path,
    months: (&str, &str),
    hidden: &HashSet<String>,
    filter: &SampleFilter,
    visit: impl FnMut(super::model::UsageSample) -> anyhow::Result<()>,
) -> anyhow::Result<(Vec<String>, ReadStats)> {
    let visible = |source: &str| source.is_empty() || !hidden.contains(source);
    let (_, read) = read_index(root, &visible, Some(months), |reader| {
        let warnings = reader.warnings(Some(months))?;
        reader.for_each_sample(filter, visit)?;
        Ok(warnings)
    })?;
    Ok(read)
}

/// The ledger as the month reader returned it (entries of both kinds,
/// warnings), materialized from the index. Verification and tests only:
/// report paths stream through [`read_usage_samples_at`].
pub(super) fn load_usage_ledger_months_at(
    root: &Path,
    first_month: &str,
    last_month: &str,
    hidden: &HashSet<String>,
) -> anyhow::Result<UsageLedger> {
    let visible = |source: &str| source.is_empty() || !hidden.contains(source);
    let months = (first_month, last_month);
    let (_, (ledger, _)) = read_index(root, &visible, Some(months), |reader| {
        let mut ledger = UsageLedger { warnings: reader.warnings(Some(months))?, ..UsageLedger::default() };
        reader.for_each_entry(|entry| {
            ledger.entries.push(entry);
            Ok(())
        })?;
        Ok(ledger)
    })?;
    Ok(ledger)
}

/// Pin a committed index and its files together; report decoding runs
/// outside the writer lock.
fn read_index<T>(
    root: &Path,
    visible: &dyn Fn(&str) -> bool,
    months: Option<(&str, &str)>,
    read: impl FnOnce(&mut IndexReader<'_>) -> anyhow::Result<T>,
) -> anyhow::Result<(UsageStateSnapshot, (T, ReadStats))> {
    let (index, _, guard, state) = synced_index(root, &SyncFiles::All, false)?;
    let read = index.read(root, guard, visible, months, read)?;
    Ok((state.snapshot(), read))
}

#[derive(Default, serde::Deserialize, serde::Serialize)]
pub(super) struct LedgerVersion {
    revision: String,
    // New month files change discovery. Appends to existing files do not
    // invalidate their already captured prefixes.
    #[serde(default)]
    catalog: String,
    // A purge invalidates old offsets even if reimported files happen to
    // have the same length and prefix.
    pub(super) purges: BTreeMap<String, String>,
    // A source disappears from new snapshots as soon as this intent is
    // durable. It remains hidden until its directory has been detached.
    #[serde(default)]
    pub(super) removing: BTreeSet<String>,
}

fn read_ledger_version(root: &Path) -> anyhow::Result<LedgerVersion> {
    let path = root.join(LEDGER_VERSION_FILE);
    match fs::read(&path) {
        Ok(bytes) => serde_json::from_slice(&bytes).with_context(|| format!("Invalid ledger version: {}", path.display())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(LedgerVersion::default()),
        Err(error) => Err(error).with_context(|| format!("Read ledger version: {}", path.display())),
    }
}

/// Before creating a new monthly file, invalidate any concurrent directory
/// discovery. Ordinary appends leave both version markers alone.
fn mark_new_ledger_files(root: &Path, dir: &Path, batches: &MonthlyBatches) -> anyhow::Result<()> {
    for month in batches.0.keys() {
        if !dir.join(format!("{month}.jsonl")).try_exists()? {
            let mut version = read_ledger_version(root)?;
            version.catalog = uuid::Uuid::new_v4().to_string();
            return write_ledger_version(root, &version);
        }
    }
    Ok(())
}

fn write_ledger_version(root: &Path, version: &LedgerVersion) -> anyhow::Result<()> {
    write_private_pretty_json_atomic(&root.join(LEDGER_VERSION_FILE), version, "usage ledger version")
}

/// Called with the commit guard retained, after SQLite has committed. A
/// crash or a failed acknowledgement repeats the same source invalidation.
fn acknowledge_purges(root: &Path) -> anyhow::Result<()> {
    let mut version = read_ledger_version(root)?;
    if !version.purges.is_empty() {
        version.purges.clear();
        write_ledger_version(root, &version)?;
    }
    Ok(())
}

fn begin_ledger_snapshot(root: &Path) -> anyhow::Result<(LedgerVersion, Vec<String>)> {
    with_usage_store_lock(root, |state_path, ledger_dir| {
        let mut state = load_usage_state(state_path)?;
        let recovered = flush_pending_entries(state_path, ledger_dir, &mut state)?;
        Ok((read_ledger_version(root)?, recovered))
    })
}

#[derive(Debug)]
struct LedgerChanged;
impl std::fmt::Display for LedgerChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("usage ledger changed while preparing its index")
    }
}
impl std::error::Error for LedgerChanged {}

/// The caller already holds Usage. Settle pending writes, then make sure the
/// directory scan still describes the committed catalogue.
fn load_usage_for_capture(root: &Path, expected: &LedgerVersion) -> anyhow::Result<(UsageStateFile, Vec<String>)> {
    let state_path = root.join(USAGE_STATE_FILE);
    let mut state = load_usage_state(&state_path)?;
    let recovered = flush_pending_entries(&state_path, &root.join(USAGE_LEDGER_DIR), &mut state)?;
    let current = read_ledger_version(root)?;
    if current.revision != expected.revision || current.catalog != expected.catalog {
        return Err(LedgerChanged.into());
    }
    Ok((state, recovered))
}

fn capture_index_prefixes(
    root: &Path,
    version: &LedgerVersion,
    keys: &BTreeSet<LedgerFileKey>,
    include_recovery: bool,
) -> anyhow::Result<(BTreeMap<LedgerFileKey, u64>, UsageStateFile)> {
    let _guard = UsageStoreGuard::lock(root)?;
    let (state, recovered) = load_usage_for_capture(root, version)?;
    let recovered = recovered.into_iter().filter(|_| include_recovery)
        .map(|month| LedgerFileKey { source: String::new(), month });
    let lengths = ledger_lengths(root, keys.iter().cloned().chain(recovered))?;
    Ok((lengths, state))
}

fn confirm_index_commit(root: &Path, version: &LedgerVersion) -> anyhow::Result<UsageStoreGuard> {
    let guard = UsageStoreGuard::lock(root)?;
    // New month files and extra bytes belong to a later snapshot. The
    // captured files can only be substituted by a destructive mutation.
    if read_ledger_version(root)?.revision != version.revision {
        return Err(LedgerChanged.into());
    }
    Ok(guard)
}

/// Scan and stage a captured prefix without blocking usage writers. Usage is
/// held only to capture committed lengths and to confirm the index commit.
/// All index writers use this order; canonical appends never wait on SQLite
/// while holding Usage.
fn synced_index(
    root: &Path,
    files: &SyncFiles<'_>,
    always_verify: bool,
) -> anyhow::Result<(UsageIndex, SyncStats, UsageStoreGuard, UsageStateFile)> {
    let verified = INDEX_VERIFIED.get_or_init(Default::default);
    let verify = always_verify
        || !verified.lock().map_err(|_| anyhow::anyhow!("usage index lock poisoned"))?.contains(root);
    let index = UsageIndex::open(root)?;
    let mut appended = match files {
        SyncFiles::Appended(keys) => keys.to_vec(),
        _ => Vec::new(),
    };
    for _ in 0..SNAPSHOT_ATTEMPTS {
        let (version, recovered) = begin_ledger_snapshot(root)?;
        let scoped;
        let files = if matches!(files, SyncFiles::Appended(_)) {
            appended.extend(recovered.into_iter().map(|month| LedgerFileKey { source: String::new(), month }));
            scoped = SyncFiles::Appended(&appended);
            &scoped
        } else {
            files
        };
        match index.sync_checked(
            root,
            files,
            verify,
            &version,
            |keys| capture_index_prefixes(root, &version, keys, matches!(files, SyncFiles::Appended(_))),
            || confirm_index_commit(root, &version),
        ) {
            Ok((stats, guard, state)) => {
                if matches!(files, SyncFiles::All) {
                    if !version.purges.is_empty() {
                        if let Err(error) = acknowledge_purges(root) {
                            eprintln!("usage purge: acknowledgement deferred: {error:#}");
                        }
                    }
                    if verify {
                        verified.lock().map_err(|_| anyhow::anyhow!("usage index lock poisoned"))?.insert(root.to_path_buf());
                    }
                }
                return Ok((index, stats, guard, state));
            }
            Err(error) if error.is::<LedgerChanged>() => continue,
            Err(error) => return Err(error),
        }
    }
    Err(LedgerChanged.into())
}

/// Build or catch up the index of `root` now (kit migration / repair).
pub(super) fn sync_usage_index_at(root: &Path) -> anyhow::Result<SyncStats> {
    recover_source_purges(root)?;
    let (_, stats, _, _) = synced_index(root, &SyncFiles::All, true)?;
    Ok(stats)
}

/// Pre-index reader retained as the verification oracle. Directory discovery
/// and opening handles run outside Usage. The version binds their byte
/// boundaries to one committed view.
pub(super) fn legacy_ledger_at(
    root: &Path,
    months: Option<(&str, &str)>,
    hidden: Option<&HashSet<String>>,
) -> anyhow::Result<UsageLedger> {
    read_captured_ledger(snapshot_legacy_ledger_files(root, months, hidden)?)
}

fn snapshot_legacy_ledger_files(
    root: &Path,
    months: Option<(&str, &str)>,
    hidden: Option<&HashSet<String>>,
) -> anyhow::Result<Vec<LedgerFile>> {
    for _ in 0..SNAPSHOT_ATTEMPTS {
        let (version, _) = begin_ledger_snapshot(root)?;
        let mut dirs = vec![root.join(USAGE_LEDGER_DIR)];
        if let Some(hidden) = hidden {
            dirs.extend(external_source_dirs(root, hidden, &version.removing)?);
        }
        let mut paths = Vec::new();
        for dir in &dirs {
            paths.extend(ledger_month_files(dir, &|stem| {
                months.is_none_or(|(first, last)| stem.len() == 7 && stem >= first && stem <= last)
            })?);
        }
        let _guard = UsageStoreGuard::lock(root)?;
        match load_usage_for_capture(root, &version) {
            Ok(_) => return capture_ledger_files(paths),
            Err(error) if error.is::<LedgerChanged>() => continue,
            Err(error) => return Err(error),
        }
    }
    Err(LedgerChanged.into())
}

/// Result of [`verify_usage_index_at`].
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageIndexVerification {
    /// Entries / warnings compared, all sources visible.
    pub entries: u64,
    pub warnings: u64,
    /// Entries compared, cutex's own ledger only (CLI report view).
    pub own_entries: u64,
}

/// Compare what the index yields with the old reader, entry by entry and in
/// order, for the whole ledger with every source visible and for cutex's
/// own ledger alone. Holds one legacy copy at a time.
pub(super) fn verify_usage_index_at(root: &Path) -> anyhow::Result<UsageIndexVerification> {
    let mut result = UsageIndexVerification { entries: 0, warnings: 0, own_entries: 0 };
    for own_only in [false, true] {
        let none = HashSet::new();
        let legacy = legacy_ledger_at(root, None, (!own_only).then_some(&none))?;
        let visible = |source: &str| !own_only || source.is_empty();
        let (_, (warnings, _)) = read_index(root, &visible, None, |reader| {
            let warnings = reader.warnings(None)?;
            anyhow::ensure!(
                warnings == legacy.warnings,
                "usage index warnings differ from the ledger ({} vs {})",
                warnings.len(),
                legacy.warnings.len()
            );
            let mut expected = legacy.entries.iter();
            let mut compared = 0_u64;
            reader.for_each_entry(|entry| {
                let Some(old) = expected.next() else {
                    anyhow::bail!("usage index has more entries than the ledger (at {})", entry.entry_id());
                };
                anyhow::ensure!(
                    *old == entry,
                    "usage index entry {compared} differs from the ledger: {} vs {}",
                    entry.entry_id(),
                    old.entry_id()
                );
                compared += 1;
                Ok(())
            })?;
            anyhow::ensure!(
                expected.next().is_none(),
                "usage index has fewer entries than the ledger ({compared} of {})",
                legacy.entries.len()
            );
            Ok((warnings.len() as u64, compared))
        })?;
        let (warnings, compared) = warnings;
        if own_only {
            result.own_entries = compared;
        } else {
            result.entries = compared;
            result.warnings = warnings;
        }
    }
    Ok(result)
}

/// `usage-ledger-external/<id>` of every source id not in `hidden`, sorted.
fn external_source_dirs(root: &Path, hidden: &HashSet<String>, removing: &BTreeSet<String>) -> anyhow::Result<Vec<PathBuf>> {
    let base = root.join(USAGE_EXTERNAL_DIR);
    let entries = match checked_operation!(DirectoryScan, fs::read_dir(&base)) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(error)
                .with_context(|| format!("Failed to read usage ledger: {}", base.display()))
        }
    };
    let mut dirs = entries
        .filter_map(Result::ok)
        .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
        .filter(|entry| {
            entry
                .file_name()
                .to_str()
                .is_some_and(|name| !hidden.contains(name) && !removing.contains(name))
        })
        .map(|entry| entry.path())
        .collect::<Vec<_>>();
    dirs.sort();
    Ok(dirs)
}

#[cfg(test)]
std::thread_local! {
    pub(super) static BEFORE_EXTERNAL_APPEND: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        std::cell::RefCell::new(None);
}

#[derive(Debug)]
pub(super) struct SourcePurged;

impl std::fmt::Display for SourcePurged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("usage source was purged during the scan")
    }
}

impl std::error::Error for SourcePurged {}

/// The purge epoch lives alongside the source lock, outside the detached
/// ledger and disposable index. Every published batch must still own its epoch.
pub(super) struct SourceScan<'a> {
    root: &'a Path,
    source: &'a str,
    epoch: Option<String>,
}

impl<'a> SourceScan<'a> {
    pub(super) fn begin(root: &'a Path, source: &'a str) -> anyhow::Result<Self> {
        let guard = lock_usage_source(root, source)?;
        let epoch = read_scan_epoch(root, source)?;
        let (guard, staged) = detach_source_purge(root, source, guard)?;
        drop(guard);
        delete_staged_sources(staged);
        Ok(Self { root, source, epoch })
    }

    fn ensure_current(&self) -> anyhow::Result<()> {
        if read_scan_epoch(self.root, self.source)? != self.epoch
            || read_ledger_version(self.root)?.removing.contains(self.source)
        {
            return Err(SourcePurged.into());
        }
        Ok(())
    }

    pub(super) fn publish<T>(&self, write: impl FnOnce() -> anyhow::Result<T>) -> anyhow::Result<T> {
        let _guard = lock_usage_source(self.root, self.source)?;
        self.ensure_current()?;
        write()
    }

    pub(super) fn append(&self, entries: &[UsageLedgerEntry]) -> anyhow::Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        #[cfg(test)]
        BEFORE_EXTERNAL_APPEND.with(|hook| {
            if let Some(hook) = hook.take() {
                hook();
            }
        });
        let batches = MonthlyBatches::encode(entries)?;
        // Keep the ledger's torn-write framing. Index after releasing both locks.
        let months = self.publish(|| {
            with_usage_store_lock(self.root, |_, _| {
                let base = self.root.join(USAGE_EXTERNAL_DIR);
                fs::create_dir_all(&base)?;
                secure_directory(&base)?;
                let dir = base.join(self.source);
                mark_new_ledger_files(self.root, &dir, &batches)?;
                batches.append(&dir)
            })
        })?;
        index_appended(self.root, self.source, months);
        Ok(())
    }
}

#[cfg(test)]
pub(super) fn append_external_entries(
    root: &Path,
    source_id: &str,
    entries: &[UsageLedgerEntry],
) -> anyhow::Result<()> {
    SourceScan::begin(root, source_id)?.append(entries)
}

fn scan_epoch_path(root: &Path, source_id: &str) -> PathBuf {
    root.join(USAGE_SOURCE_LOCK_DIR).join(format!("{source_id}.scan-epoch"))
}

fn read_scan_epoch(root: &Path, source_id: &str) -> anyhow::Result<Option<String>> {
    match fs::read_to_string(scan_epoch_path(root, source_id)) {
        Ok(epoch) => Ok(Some(epoch)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).context("read usage scan epoch"),
    }
}

fn lock_usage_source(root: &Path, source: &str) -> anyhow::Result<FileGuard> {
    use std::path::Component;
    let mut parts = Path::new(source).components();
    anyhow::ensure!(
        matches!(parts.next(), Some(Component::Normal(name)) if name == source) && parts.next().is_none(),
        "invalid usage source ID"
    );
    let dir = root.join(USAGE_SOURCE_LOCK_DIR);
    fs::create_dir_all(&dir)?;
    secure_directory(&dir)?;
    let file = open_private_lock(&dir.join(format!("{source}.lock")))?;
    Ok(FileGuard::acquire(file, Lock::UsageSource)?)
}

/// Hide a source with one durable commit, detach the old directory under
/// the source lock, then reclaim it after releasing the lock.
pub(super) fn purge_external_source(root: &Path, source_id: &str) -> anyhow::Result<bool> {
    let source_guard = lock_usage_source(root, source_id)?;
    crate::config::atomic::write_private_bytes_atomic(
        &scan_epoch_path(root, source_id), uuid::Uuid::new_v4().to_string().as_bytes(),
    )?;
    let removed = with_usage_store_lock(root, |_, _| {
        let mut version = read_ledger_version(root)?;
        let dir = root.join(USAGE_EXTERNAL_DIR).join(source_id);
        if version.removing.contains(source_id) {
            return Ok(true);
        }
        if !dir.try_exists()? {
            return Ok(false);
        }
        version.revision = uuid::Uuid::new_v4().to_string();
        version.purges.insert(source_id.to_owned(), version.revision.clone());
        version.removing.insert(source_id.to_owned());
        write_ledger_version(root, &version)?;
        Ok(true)
    })?;
    let (source_guard, staged) = if removed {
        detach_source_purge(root, source_id, source_guard)?
    } else {
        // Collector offsets can exist before the first ledger append.
        super::external::forget_checkpoints_at(root, source_id)?;
        (source_guard, Vec::new())
    };
    drop(source_guard);
    delete_staged_sources(staged);
    Ok(removed)
}

/// Return with the source locked so an append cannot race another purge.
/// While an intent is present, appends must finish detaching the old files.
fn detach_source_purge(
    root: &Path,
    source_id: &str,
    source_guard: FileGuard,
) -> anyhow::Result<(FileGuard, Vec<PathBuf>)> {
    if !read_ledger_version(root)?.removing.contains(source_id) {
        return Ok((source_guard, Vec::new()));
    }
    super::external::forget_checkpoints_at(root, source_id)?;
    let trash = root.join(USAGE_SOURCE_TRASH_DIR);
    crate::management::client_tokens::ensure_private_dir(&trash)?;
    let source = root.join(USAGE_EXTERNAL_DIR).join(source_id);
    let (source_guard, staged) = match stage_source_path(&source, &trash) {
        Ok(path) => (source_guard, path.into_iter().collect()),
        #[cfg(windows)]
        Err(error) if matches!(error.raw_os_error(), Some(5 | 32)) => {
            drop(source_guard);
            stage_source_with_open_files(root, source_id, &source, &trash)?
        }
        Err(error) => return Err(error).with_context(|| format!("Detach usage source: {}", source.display())),
    };
    if !read_ledger_version(root)?.removing.contains(source_id) {
        return Ok((source_guard, staged));
    }
    with_usage_store_lock(root, |_, _| {
        let mut version = read_ledger_version(root)?;
        version.removing.remove(source_id);
        version.revision = uuid::Uuid::new_v4().to_string();
        write_ledger_version(root, &version)
    })?;
    Ok((source_guard, staged))
}

// Every successful move gets its own name, including consecutive purges of
// the same source while another process is still deleting detached files.
fn stage_source_path(source: &Path, trash: &Path) -> std::io::Result<Option<PathBuf>> {
    let staged = trash.join(uuid::Uuid::new_v4().to_string());
    match fs::rename(source, &staged) {
        Ok(()) => Ok(Some(staged)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

#[cfg(windows)]
fn stage_source_with_open_files(
    root: &Path,
    source_id: &str,
    source: &Path,
    trash: &Path,
) -> anyhow::Result<(FileGuard, Vec<PathBuf>)> {
    // A pinned reader can prevent rename of the parent. The individual
    // ledger handles share delete access, so we can move their files.
    let mut staged = Vec::new();
    match checked_operation!(DirectoryScan, fs::read_dir(source)) {
        Ok(entries) => {
            for entry in entries {
                let entry = entry?;
                if !entry.file_type()?.is_file() {
                    continue;
                }
                let _source_guard = lock_usage_source(root, source_id)?;
                if !read_ledger_version(root)?.removing.contains(source_id) {
                    break;
                }
                staged.extend(stage_source_path(&entry.path(), trash)?);
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error).with_context(|| format!("Read usage source to detach: {}", source.display())),
    }
    let source_guard = lock_usage_source(root, source_id)?;
    if read_ledger_version(root)?.removing.contains(source_id) {
        match stage_source_path(source, trash) {
            Ok(path) => staged.extend(path),
            Err(error) => {
                drop(source_guard);
                eprintln!(
                    "usage purge: Windows could not detach source {source_id:?} after moving its files. \
                     A directory or an entry within it may still have an open handle: {error}"
                );
                return Err(error).with_context(|| format!("Detach usage source {source_id:?}"));
            }
        }
    }
    Ok((source_guard, staged))
}

fn delete_staged_source(path: &Path) -> anyhow::Result<()> {
    let deleted = fs::symlink_metadata(path).and_then(|metadata| {
        if metadata.is_dir() {
            checked_operation!(BulkDelete, fs::remove_dir_all(path))
        } else {
            fs::remove_file(path)
        }
    });
    match deleted {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).with_context(|| format!("Delete detached usage source: {}", path.display())),
    }
}

fn delete_staged_sources(paths: Vec<PathBuf>) {
    for path in paths {
        reclaim_staged_source(&path);
    }
}

fn reclaim_staged_source(path: &Path) {
    if let Err(error) = delete_staged_source(path) {
        eprintln!("usage purge: cleanup deferred: {error:#}");
    }
}

fn recover_source_purges(root: &Path) -> anyhow::Result<()> {
    for source in read_ledger_version(root)?.removing {
        let source_guard = lock_usage_source(root, &source)?;
        drop(detach_source_purge(root, &source, source_guard)?);
    }
    sweep_source_trash(root)
}

/// Retry cleanup of detached generations, including those left by a crash.
pub(super) fn sweep_source_trash(root: &Path) -> anyhow::Result<()> {
    let trash = root.join(USAGE_SOURCE_TRASH_DIR);
    let entries = match checked_operation!(DirectoryScan, fs::read_dir(&trash)) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error).with_context(|| format!("Read usage source trash: {}", trash.display())),
    };
    for entry in entries {
        let entry = entry?;
        if entry.file_name().to_str().is_some_and(|name| uuid::Uuid::parse_str(name).is_ok()) {
            reclaim_staged_source(&entry.path());
        }
    }
    Ok(())
}

pub(super) fn native_thread_index(root: &Path) -> anyhow::Result<UsageIndex> {
    let (index, _, _, _) = synced_index(root, &SyncFiles::Native, true)?;
    Ok(index)
}

fn flush_pending_entries(
    state_path: &Path,
    ledger_dir: &Path,
    state: &mut UsageStateFile,
) -> anyhow::Result<Vec<String>> {
    if state.pending_entries.is_empty() {
        return Ok(Vec::new());
    }
    let root = ledger_dir.parent().context("usage ledger has no root")?;
    let batches = MonthlyBatches::encode(&state.pending_entries)?;
    mark_new_ledger_files(root, ledger_dir, &batches)?;
    let months = batches.append(ledger_dir)?;
    state.pending_entries.clear();
    state.validate()?;
    write_usage_state(state_path, state)?;
    Ok(months)
}

/// Advance the derived index over durable appends. A failure is recoverable
/// from the ledger checkpoint at the next indexed read.
fn index_appended(root: &Path, source: &str, months: Vec<String>) {
    if months.is_empty() {
        return;
    }
    let keys = months.into_iter()
        .map(|month| LedgerFileKey { source: source.to_string(), month })
        .collect::<Vec<_>>();
    if let Err(error) = synced_index(root, &SyncFiles::Appended(&keys), false) {
        eprintln!("usage index: catch-up deferred to the next read: {error:#}");
    }
}

fn ledger_month(entry: &UsageLedgerEntry) -> anyhow::Result<String> {
    let observed_at = parse_timestamp(entry.observed_at())?;
    Ok(format!("{:04}-{:02}", observed_at.year(), observed_at.month()))
}

/// Encode and validate before the external writer takes either lock. Preserve
/// prefix-newline framing so any torn final entry stays isolated on retry.
struct MonthlyBatches(BTreeMap<String, Vec<u8>>);

impl MonthlyBatches {
    fn encode(entries: &[UsageLedgerEntry]) -> anyhow::Result<Self> {
        let mut months = BTreeMap::<String, Vec<u8>>::new();
        for entry in entries {
            entry.validate()?;
            let bytes = months.entry(ledger_month(entry)?).or_default();
            bytes.push(b'\n');
            serde_json::to_writer(bytes, entry).context("Failed to serialize usage ledger entry")?;
        }
        Ok(Self(months))
    }

    fn append(self, ledger_dir: &Path) -> anyhow::Result<Vec<String>> {
        fs::create_dir_all(ledger_dir).with_context(|| {
            format!("Failed to create management v2 usage ledger: {}", ledger_dir.display())
        })?;
        secure_directory(ledger_dir)?;
        self.0.into_iter().map(|(month, bytes)| {
            append_month(ledger_dir, &month, &bytes)?;
            Ok(month)
        }).collect()
    }
}

fn append_month(ledger_dir: &Path, month: &str, bytes: &[u8]) -> anyhow::Result<()> {
    let path = ledger_dir.join(format!("{month}.jsonl"));
    let mut options = OpenOptions::new();
    options.write(true).append(true).create(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;

        options.mode(0o600);
    }
    let mut file = options
        .open(&path)
        .with_context(|| format!("Failed to open usage ledger: {}", path.display()))?;
    secure_file(&path)?;
    file.write_all(bytes)?;
    file.sync_data()
        .with_context(|| format!("Failed to sync usage ledger: {}", path.display()))
}

#[cfg(test)]
fn append_ledger_entry(ledger_dir: &Path, entry: &UsageLedgerEntry) -> anyhow::Result<String> {
    MonthlyBatches::encode(std::slice::from_ref(entry))?.append(ledger_dir)?
        .pop().context("single usage entry has no month")
}

struct LedgerFile {
    path: PathBuf,
    file: File,
    length: u64,
}

/// Pin the discovered files and their committed lengths under Usage. The
/// caller has already checked the catalogue and finished pending writes.
fn capture_ledger_files(paths: Vec<PathBuf>) -> anyhow::Result<Vec<LedgerFile>> {
    paths.into_iter().map(|path| {
        let file = File::open(&path)
            .with_context(|| format!("Failed to open usage ledger: {}", path.display()))?;
        let length = file.metadata()?.len();
        Ok(LedgerFile { path, file, length })
    }).collect()
}

/// Decode the snapshot outside the writer lock. Directory/file order retains
/// first-seen entry identity semantics, even for concurrent external purges.
fn read_captured_ledger(files: Vec<LedgerFile>) -> anyhow::Result<UsageLedger> {
    let mut ledger = UsageLedger::default();
    let mut seen = HashSet::new();
    for file in files {
        read_ledger_file(file, &mut seen, &mut ledger)?;
    }
    ledger.entries.sort_by(|left, right| {
        left.observed_at()
            .cmp(right.observed_at())
            .then_with(|| left.entry_id().cmp(right.entry_id()))
    });
    Ok(ledger)
}

fn ledger_month_files(
    ledger_dir: &Path,
    include_stem: &impl Fn(&str) -> bool,
) -> anyhow::Result<Vec<PathBuf>> {
    let mut paths = match checked_operation!(DirectoryScan, fs::read_dir(ledger_dir)) {
        Ok(entries) => entries
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| path.extension().is_some_and(|value| value == "jsonl"))
            .filter(|path| {
                path.file_stem()
                    .and_then(|stem| stem.to_str())
                    .is_some_and(include_stem)
            })
            .collect::<Vec<_>>(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(error)
                .with_context(|| format!("Failed to read usage ledger: {}", ledger_dir.display()));
        }
    };
    paths.sort();
    Ok(paths)
}

fn read_ledger_file(
    captured: LedgerFile,
    seen: &mut HashSet<String>,
    ledger: &mut UsageLedger,
) -> anyhow::Result<()> {
    let LedgerFile { path, file, length } = captured;
    #[cfg(test)]
    if USAGE_LOCK_DEPTH.with(|depth| depth.get() > 0) {
        LOCKED_PARSE_BYTES.with(|bytes| bytes.set(bytes.get() + length));
    }
    for (index, line) in BufReader::new(file.take(length)).lines().enumerate() {
        let line_number = index + 1;
        let line = match line {
            Ok(line) => line,
            Err(error) => {
                ledger.warnings.push(format!(
                    "{}:{line_number}: failed to read usage ledger line: {error}",
                    path.display()
                ));
                continue;
            }
        };
        if line.trim().is_empty() {
            continue;
        }
        let entry = match serde_json::from_str::<UsageLedgerEntry>(&line) {
            Ok(entry) => entry,
            Err(error) => {
                ledger.warnings.push(format!(
                    "{}:{line_number}: ignored invalid usage ledger JSON: {error}",
                    path.display()
                ));
                continue;
            }
        };
        if let Err(error) = entry.validate() {
            ledger.warnings.push(format!(
                "{}:{line_number}: ignored invalid usage ledger entry: {error:#}",
                path.display()
            ));
            continue;
        }
        if seen.insert(entry.entry_id().to_string()) {
            ledger.entries.push(entry);
        }
    }
    Ok(())
}

fn with_usage_store_lock<T>(
    root: &Path,
    action: impl FnOnce(&Path, &Path) -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    let mut guard = UsageStoreGuard::lock(root)?;
    let result = action(&root.join(USAGE_STATE_FILE), &root.join(USAGE_LEDGER_DIR));
    let unlock = guard.release();
    result.and_then(|value| unlock.map(|()| value))
}

#[cfg(test)]
thread_local! {
    static USAGE_LOCK_DEPTH: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    static LOCKED_PARSE_BYTES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}
// r290 P8: expose the existing lock-parse counter to attribution regression tests.
#[cfg(test)]
pub(super) fn locked_parse_bytes() -> u64 { LOCKED_PARSE_BYTES.with(|value| value.get()) }

#[cfg(test)]
struct TestLockDepth;
#[cfg(test)]
impl TestLockDepth {
    fn enter() -> Self { USAGE_LOCK_DEPTH.with(|n|n.set(n.get()+1)); Self }
}
#[cfg(test)]
impl Drop for TestLockDepth {
    fn drop(&mut self) { USAGE_LOCK_DEPTH.with(|n|n.set(n.get()-1)); }
}

#[cfg(test)]
#[path = "store_scale_tests.rs"]
mod scale_tests;

pub(super) fn load_usage_state(path: &Path) -> anyhow::Result<UsageStateFile> {
    let state = match fs::read(path) {
        Ok(bytes) => serde_json::from_slice::<UsageStateFile>(&bytes)
            .with_context(|| format!("Failed to parse management v2 usage: {}", path.display()))?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => UsageStateFile::default(),
        Err(error) => {
            return Err(error).with_context(|| {
                format!("Failed to read management v2 usage: {}", path.display())
            });
        }
    };
    state.validate()?;
    Ok(state)
}

pub(super) fn write_usage_state(path: &Path, state: &UsageStateFile) -> anyhow::Result<()> {
    write_private_pretty_json_atomic(path, state, "management v2 session usage")
}

pub(super) fn open_private_lock(path: &Path) -> anyhow::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;

        options.mode(0o600);
    }
    let file = options.open(path)?;
    secure_file(path)?;
    Ok(file)
}

#[cfg(unix)]
pub(super) fn secure_directory(path: &Path) -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt;

    fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    Ok(())
}

#[cfg(not(unix))]
pub(super) fn secure_directory(_path: &Path) -> anyhow::Result<()> {
    Ok(())
}

#[cfg(unix)]
pub(super) fn secure_file(path: &Path) -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt;

    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    Ok(())
}

#[cfg(not(unix))]
pub(super) fn secure_file(_path: &Path) -> anyhow::Result<()> {
    Ok(())
}

#[cfg(test)]
pub(super) fn state_path(root: &Path) -> std::path::PathBuf {
    root.join(USAGE_STATE_FILE)
}

#[cfg(test)]
mod cleanup_tests {
    use super::*;
    #[test]
    fn deleted_projection_keeps_other_sessions_and_ledger() {
        let root = std::env::temp_dir().join(format!("usage-cleanup-{}", uuid::Uuid::new_v4()));
        with_usage_store_lock(&root, |path, ledger| {
            let mut state = UsageStateFile::default();
            state.sessions.insert("gone".into(), Default::default());
            state.sessions.insert("keep".into(), Default::default());
            fs::create_dir_all(ledger)?;
            fs::write(ledger.join("2026-10.jsonl"), b"ledger fixture")?;
            write_usage_state(path, &state)
        }).unwrap();
        forget_deleted_session_at(&root, "gone").unwrap();
        let loaded = load_usage_state(&state_path(&root)).unwrap();
        assert!(!loaded.sessions.contains_key("gone"));
        assert!(loaded.sessions.contains_key("keep"));
        assert!(loaded.deleted_sessions.contains("gone"));
        // Deleting a session that never received usage must fence its first late event too.
        forget_deleted_session_at(&root, "not-yet-observed").unwrap();
        assert!(load_usage_state(&state_path(&root)).unwrap().deleted_sessions.contains("not-yet-observed"));
        assert_eq!(fs::read(root.join(USAGE_LEDGER_DIR).join("2026-10.jsonl")).unwrap(), b"ledger fixture");
        fs::remove_dir_all(root).unwrap();
    }
}

/// The usage store lock as a value, for a reader that must release it
/// partway (after pinning its index snapshot). Dropping it unlocks.
pub(super) struct UsageStoreGuard {
    attempt: crate::platform::lock_accounting::Attempt,
    file: Option<File>,
    process: Option<std::sync::MutexGuard<'static, ()>>,
    #[cfg(test)]
    depth: Option<TestLockDepth>,
}

impl UsageStoreGuard {
    fn lock(root: &Path) -> anyhow::Result<Self> {
        use crate::platform::lock_accounting::{Attempt, Kind, Lock};
        fs::create_dir_all(root)?;
        secure_directory(root)?;
        let file = open_private_lock(&root.join(USAGE_LOCK_FILE))?;
        let mut attempt = Attempt::begin(Lock::Usage, Kind::Blocking);
        let process = USAGE_STORE_LOCK
            .get_or_init(|| Mutex::new(()))
            .lock()
            .map_err(|_| anyhow::anyhow!("management v2 usage lock was poisoned"))?;
        file.lock_exclusive()?;
        attempt.acquired();
        Ok(Self {
            attempt,
            file: Some(file),
            process: Some(process),
            #[cfg(test)]
            depth: Some(TestLockDepth::enter()),
        })
    }
}

impl UsageStoreGuard {
    fn release(&mut self) -> anyhow::Result<()> {
        #[cfg(test)]
        self.depth.take();
        let unlock = self.file.take().map(|file| file.unlock()).transpose();
        self.process.take();
        self.attempt.released();
        unlock?;
        Ok(())
    }
}

impl Drop for UsageStoreGuard {
    fn drop(&mut self) {
        if self.file.is_some() {
            let _ = self.release();
        }
    }
}

//! Read-only discovery and reference authority for owner-triggered runtime pruning.
use crate::platform::lock_accounting::checked_operation;
#[path = "runtime_prune_budget.rs"]
pub(super) mod budget;
#[path = "runtime_prune_path_index.rs"]
mod path_index;
#[path = "runtime_prune_timing.rs"]
pub(super) mod timing;
#[path = "runtime_prune_sizes.rs"]
pub(super) mod sizes;
#[cfg(test)]
use crate::session::model::CutexSessionStore;
use crate::upgrade::layout::Layout;
use anyhow::{ensure, Context};
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

pub(super) const RUNTIME_COMPONENTS: &[(&str, &str)] = &[
    ("claude", "claude-runtime"),
    ("dsh", "dsh-runtime"),
    ("kimi", "kimi-runtime"),
    ("antigravity", crate::runtime::antigravity::COMPONENT),
];

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Version {
    pub id: String,
    pub kind: String,
    pub release: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(flatten)]
    pub claude_display: Option<crate::components::claude_runtime::DisplayVersion>,
    pub bytes: u64,
    /// Directory sizes are advisory: the plan walks them within a bounded allowance and caches
    /// them by filesystem identity; a directory that did not fit stays estimated.
    pub bytes_estimated: bool,
    pub can_prune: bool,
    pub blocked_reasons: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub claude_process_inspection: Option<super::runtime_prune_processes::UnresolvedClaude>,
    /// Agents whose pins or upgrade undo records keep this version (pins first, at most
    /// [`MAX_REFERENCES`]); `reference_count` is exact.
    pub references: Vec<Reference>,
    pub reference_count: usize,
    /// Undo records `discardUndo` may remove so the version can go.
    #[serde(skip)]
    pub undo: Vec<UndoRecord>,
    #[serde(skip)]
    pub targets: Vec<PathBuf>,
    #[serde(skip)]
    pub target_identities: Vec<[u64; 3]>,
}

pub struct Inventory {
    pub versions: Vec<Version>,
}

pub const MAX_REFERENCES: usize = 20;

/// Who keeps a version, for the owner's cleanup panel: no paths, no credentials.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Reference {
    pub cutex_session_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub archived: bool,
    /// `pin`: the agent runs, or next starts, on this version. `undo`: only the undo record
    /// of an earlier upgrade of that agent keeps it.
    pub via: &'static str,
}

/// An upgrade undo record the owner may give up (`discardUndo`). Never serialized.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UndoRecord {
    /// The ACP repin history of one session (`runtime/acp-repin-previous`).
    AcpPrevious { session_id: String, file: PathBuf },
    /// `previous-deployment.json` in a Claude state directory.
    ClaudePrevious { file: PathBuf },
    /// A moved item of a revertable runtime-package upgrade run.
    PackageRun { run_id: String, session_id: String },
}

/// Reference paths with the agent (and undo record) each belongs to.
#[derive(Default)]
struct Attributed {
    entries: Vec<(PathBuf, usize)>,
    refs: Vec<(Reference, Option<UndoRecord>)>,
}

impl Attributed {
    fn add(&mut self, reference: Reference, undo: Option<UndoRecord>, paths: impl IntoIterator<Item = PathBuf>) {
        let index = self.refs.len();
        let before = self.entries.len();
        self.entries.extend(paths.into_iter().map(|path| (path, index)));
        if self.entries.len() > before {
            self.refs.push((reference, undo));
        }
    }
}

fn reference(id: &str, row: Option<&crate::session::store::RuntimeReferences>, via: &'static str) -> Reference {
    Reference {
        cutex_session_id: id.to_owned(),
        name: row.and_then(|row| row.name.clone()).filter(|name| !name.trim().is_empty()),
        archived: row.is_some_and(|row| row.archived),
        via,
    }
}

pub(super) fn executable_sha() -> anyhow::Result<String> {
    static SHA: std::sync::OnceLock<Result<String, String>> = std::sync::OnceLock::new();
    SHA.get_or_init(|| {
        std::env::current_exe()
            .map_err(anyhow::Error::from)
            .and_then(|path| crate::agent_management::file_sha256(&path))
            .map(|sha| sha.as_str().to_owned())
            .map_err(|_| "active executable unreadable".into())
    })
    .clone()
    .map_err(anyhow::Error::msg)
}

pub fn read_json(path: &Path) -> anyhow::Result<Value> {
    use std::io::Read;
    budget::check()?;
    if let Some(value) = budget::json(path) {
        return Ok(value);
    }
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(8 * 1024 * 1024 + 1)
        .read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() <= 8 * 1024 * 1024,
        "runtime reference metadata too large"
    );
    let value: Value = serde_json::from_slice(&bytes)?;
    budget::save_json(path.to_path_buf(), value.clone(), bytes.len());
    budget::check()?;
    Ok(value)
}

pub fn optional_json(path: &Path) -> anyhow::Result<Option<Value>> {
    budget::check()?;
    match std::fs::metadata(path) {
        Ok(_) => read_json(path).map(Some),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Compare existing paths by canonical identity, absent references lexically. Windows aliases
/// and case are normalized without accepting parent traversal in deletion targets.
pub fn normalized(path: &Path) -> PathBuf {
    if budget::check().is_err() {
        return path.to_path_buf();
    }
    if let Some(value) = budget::path(path) {
        return value;
    }
    let key = path.to_path_buf();
    let path = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    #[cfg(windows)]
    {
        let value = PathBuf::from(
            crate::agent_management::strip_verbatim_prefix(&path.to_string_lossy()).to_lowercase(),
        );
        budget::save_path(key, value.clone());
        value
    }
    #[cfg(not(windows))]
    {
        budget::save_path(key, path.clone());
        path
    }
}

pub fn overlaps(target: &Path, reference: &Path) -> bool {
    let target = normalized(target);
    let reference = normalized(reference);
    target == reference || reference.starts_with(&target)
}

/// Path references only, never credential contents or user prose. Declared homes/state paths
/// also protect a version directory if a custom deployment placed user data inside it.
fn references(value: &Value, out: &mut Vec<PathBuf>) {
    match value {
        Value::Object(map) => {
            for (key, value) in map {
                if matches!(
                    key.as_str(),
                    "python"
                        | "adapter_source"
                        | "claude_cli"
                        | "tui_binary"
                        | "adapter"
                        | "node"
                        | "dsh_cli"
                        | "kimi_cli"
                        | "rg"
                        | "patch"
                        | "install_root"
                        | "runtime_dir"
                        | "native_path"
                        | "facade_path"
                ) {
                    if let Some(path) = value
                        .as_str()
                        .map(PathBuf::from)
                        .filter(|p| p.is_absolute())
                    {
                        out.push(path);
                    }
                }
                references(value, out);
            }
        }
        Value::Array(values) => {
            for value in values {
                references(value, out);
            }
        }
        _ => {}
    }
}

fn data_references(value: &Value, out: &mut Vec<PathBuf>) {
    match value {
        Value::Object(map) => {
            for (key, value) in map {
                if matches!(key.as_str(), "native_home" | "claude_home" | "state_dir") {
                    if let Some(path) = value
                        .as_str()
                        .map(PathBuf::from)
                        .filter(|p| p.is_absolute())
                    {
                        out.push(path);
                    }
                }
                data_references(value, out);
            }
        }
        Value::Array(values) => {
            for value in values {
                data_references(value, out);
            }
        }
        _ => {}
    }
}

fn bundle(path: &Path, out: &mut Vec<PathBuf>) -> anyhow::Result<()> {
    let value = read_json(path).context("read pinned bundle")?;
    out.push(path.to_path_buf());
    for role in [
        "executable",
        "cli",
        "code_mode_host",
        "facade",
        "schema",
        "shared_config",
        "shared_auth",
    ] {
        if let Some(path) = value
            .get(role)
            .and_then(|v| v.get("path"))
            .and_then(Value::as_str)
        {
            ensure!(Path::new(path).is_absolute(), "relative bundle artifact");
            out.push(PathBuf::from(path));
        }
    }
    ensure!(
        value
            .pointer("/executable/path")
            .and_then(Value::as_str)
            .is_some(),
        "bundle executable missing"
    );
    Ok(())
}

fn contracts(value: &Value, out: &mut Vec<PathBuf>) -> anyhow::Result<()> {
    if let Value::Object(map) = value {
        for (key, value) in map {
            if key == "bundle_manifest" {
                if let Some(path) = value.as_str() {
                    bundle(Path::new(path), out)?;
                }
            } else {
                contracts(value, out)?;
            }
        }
    } else if let Value::Array(values) = value {
        for value in values {
            contracts(value, out)?;
        }
    }
    Ok(())
}

#[derive(Default)]
struct SessionPaths {
    pins: BTreeSet<PathBuf>,
    data: BTreeSet<PathBuf>,
}

fn session_references(
    home: &Path,
    layout: Option<&Layout>,
    store: &crate::session::store::RuntimeReferenceSnapshot,
    live: &mut SessionPaths,
    archived: &mut SessionPaths,
    repin_undo: &mut Vec<PathBuf>,
    attributed: &mut Attributed,
) -> anyhow::Result<()> {
    let mut bundles = BTreeMap::<PathBuf, Vec<PathBuf>>::new();
    // State directory -> (pending pins, previous (undo) pins, data references).
    let mut claude_states = BTreeMap::<PathBuf, (Vec<PathBuf>, Vec<PathBuf>, Vec<PathBuf>)>::new();
    let mut pins = Vec::new();
    let mut data = Vec::new();
    // All durable rows, including hidden, paused, offline and restorable retired rows.
    for (id, record) in store {
        budget::check()?;
        let paths = if record.archived {
            &mut *archived
        } else {
            &mut *live
        };
        if let Some(contract) = &record.explicit_launch {
            if !bundles.contains_key(&contract.bundle_manifest) {
                let mut artifacts = Vec::new();
                bundle(&contract.bundle_manifest, &mut artifacts)?;
                bundles.insert(contract.bundle_manifest.clone(), artifacts);
            }
            pins.extend(bundles[&contract.bundle_manifest].iter().cloned());
            paths.data.insert(contract.native_home.clone());
        }
        if let Some(session) = &record.claude_session {
            paths.data.extend([
                session.state_dir.clone(),
                session.deployment.claude_home.clone(),
            ]);
            references(&serde_json::to_value(&session.deployment)?, &mut pins);
            // Shared state directories and their missing pins need only one lookup per inspection.
            if !claude_states.contains_key(&session.state_dir) {
                let (mut pending, mut previous, mut state_data) = (Vec::new(), Vec::new(), Vec::new());
                if let Some(value) = optional_json(&session.state_dir.join(crate::runtime::claude_pin::PENDING_FILE))? {
                    references(&value, &mut pending);
                    data_references(&value, &mut state_data);
                }
                if let Some(value) = optional_json(&session.state_dir.join(crate::runtime::claude_pin::PREVIOUS_FILE))? {
                    references(&value, &mut previous);
                    data_references(&value, &mut state_data);
                }
                claude_states.insert(session.state_dir.clone(), (pending, previous, state_data));
            }
            let (pending, previous, state_data) = &claude_states[&session.state_dir];
            pins.extend(pending.iter().cloned());
            paths.data.extend(state_data.iter().cloned());
            if !previous.is_empty() {
                repin_undo.extend(previous.iter().cloned());
                attributed.add(
                    reference(id, Some(record), "undo"),
                    Some(UndoRecord::ClaudePrevious { file: session.state_dir.join(crate::runtime::claude_pin::PREVIOUS_FILE) }),
                    previous.iter().cloned(),
                );
            }
        }
        if let Some(session) = &record.dsh_session {
            data.push(session.state_dir.clone());
            references(&serde_json::to_value(session)?, &mut pins);
            if let Some(layout) = layout {
                if session.flavor == crate::runtime::dsh::AcpFlavor::Antigravity
                    && crate::upgrade::layout::valid_label(&session.deployment_version)
                {
                    pins.push(crate::components::version_dir(
                        layout, crate::runtime::antigravity::COMPONENT, &session.deployment_version,
                    ));
                }
            }
        }
        data.push(PathBuf::from(&record.cwd));
        if let Some(binding) = &record.profile_binding {
            references(&serde_json::to_value(binding)?, &mut pins);
        }
        attributed.add(reference(id, Some(record), "pin"), None, pins.iter().cloned());
        paths.pins.extend(pins.drain(..));
        paths.data.extend(data.drain(..));
    }
    for adapter in super::acp_runtime_repin::adapter_references_at(home)? {
        let row = store.get(&adapter.session_id);
        if adapter.undo {
            repin_undo.push(adapter.path.clone());
            attributed.add(
                reference(&adapter.session_id, row, "undo"),
                Some(UndoRecord::AcpPrevious { session_id: adapter.session_id.clone(), file: adapter.file }),
                [adapter.path],
            );
        } else {
            attributed.add(reference(&adapter.session_id, row, "pin"), None, [adapter.path.clone()]);
            live.pins.insert(adapter.path);
        }
    }
    Ok(())
}

fn selected(
    home: &Path,
    layout: Option<&Layout>,
    out: &mut Vec<PathBuf>,
    data: &mut Vec<PathBuf>,
) -> anyhow::Result<()> {
    for kind in ["light", "claude", "dsh", "kimi", "antigravity"] {
        if let Some(value) = optional_json(&home.join(kind).join("deployment.json"))? {
            references(&value, out);
            data_references(&value, data);
            contracts(&value, out)?;
        }
    }
    if let Some(layout) = layout {
        if let Some(value) = optional_json(&layout.base.join("components/state.json"))? {
            let state = value
                .as_object()
                .context("invalid component selection state")?;
            for &(_, name) in RUNTIME_COMPONENTS {
                if let Some(entry) = state.get(name) {
                    let version = entry
                        .get("selected")
                        .and_then(Value::as_str)
                        .context("component selected version missing")?;
                    ensure!(
                        crate::upgrade::layout::valid_label(version),
                        "invalid selected version"
                    );
                    out.push(crate::components::version_dir(layout, name, version));
                }
            }
        }
    }
    Ok(())
}

fn rollback(home: &Path, layout: Option<&Layout>, out: &mut Vec<PathBuf>) -> anyhow::Result<()> {
    let value = read_json(&home.join("prune-protection.json"))
        .context("current kit rollback protection unavailable")?;
    ensure!(
        value["schema"] == "cutex/runtime-prune-protection/v1",
        "unknown rollback protection schema"
    );
    ensure!(
        value["kitOperation"]
            .as_str()
            .is_some_and(|s| !s.is_empty()),
        "rollback operation missing"
    );
    ensure!(
        value["activeExecutableSha256"].as_str() == Some(executable_sha()?.as_str()),
        "rollback protection belongs to another active binary"
    );
    let operation = PathBuf::from(value["kitOperation"].as_str().unwrap());
    ensure!(operation.is_absolute(), "relative kit operation");
    for (file, key) in [
        ("operation.json", "operationSha256"),
        ("backup-manifest.json", "backupManifestSha256"),
        ("originals-manifest.json", "originalsManifestSha256"),
    ] {
        ensure!(
            value["provenance"][key].as_str()
                == Some(crate::agent_management::file_sha256(&operation.join(file))?.as_str()),
            "rollback evidence changed"
        );
    }
    let paths = value["protectedPaths"]
        .as_array()
        .context("rollback paths missing")?;
    ensure!(!paths.is_empty(), "empty rollback proof");
    for path in paths {
        budget::check()?;
        let path = PathBuf::from(path.as_str().context("invalid rollback path")?);
        ensure!(path.is_absolute(), "relative rollback path");
        out.push(path);
    }
    if let Some(layout) = layout.filter(|l| l.install_record_path().exists()) {
        let install = layout.read_install()?;
        if let Some(previous) = install.previous_release {
            crate::upgrade::layout::ensure_label(&previous, "previous release")?;
            out.push(layout.release_dir(&previous));
        }
    }
    Ok(())
}

/// Runtime-package runs: a running run keeps everything it names (`out`, reported as
/// `rollback`); a revertable upgrade keeps each moved agent's previous bundle until the owner
/// reverts, discards that undo, or it ages out (`undo`, reported as `upgrade_undo`).
fn package_runs(
    home: &Path,
    store: &crate::session::store::RuntimeReferenceSnapshot,
    out: &mut Vec<PathBuf>,
    undo: &mut Vec<PathBuf>,
    attributed: &mut Attributed,
) -> anyhow::Result<()> {
    use super::runtime_packages::{revert_items, revertable, reverted_agents, RunState, Selection};
    let runs = home.join("package-upgrade-runs");
    if !runs.exists() {
        return Ok(());
    }
    let mut all = Vec::new();
    for entry in checked_operation!(DirectoryScan, std::fs::read_dir(runs))? {
        let path = entry?.path();
        if path.extension().is_some_and(|e| e == "json") {
            all.push(serde_json::from_value::<super::runtime_packages::Run>(read_json(&path)?)?);
        }
    }
    let now = chrono::Utc::now();
    for run in &all {
        if run.state == RunState::Running {
            contracts(&serde_json::to_value(run)?, out)?;
        } else if revertable(run, &all, now) {
            let plan = revert_items(run, &reverted_agents(run, &all), &Selection::All);
            for (session_id, source) in &plan.sources {
                let mut paths = Vec::new();
                contracts(&source.previous_contract, &mut paths)?;
                undo.extend(paths.iter().cloned());
                attributed.add(
                    reference(session_id, store.get(session_id), "undo"),
                    Some(UndoRecord::PackageRun { run_id: run.run_id.clone(), session_id: session_id.clone() }),
                    paths,
                );
            }
        }
    }
    Ok(())
}

fn direct_children(root: &Path) -> anyhow::Result<Vec<PathBuf>> {
    budget::check()?;
    if !root.exists() {
        return Ok(Vec::new());
    }
    let mut paths = Vec::new();
    for entry in checked_operation!(DirectoryScan, std::fs::read_dir(root))? {
        budget::check()?;
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            paths.push(entry.path());
        }
    }
    Ok(paths)
}

/// A version root must be an ordinary owned object. Contained links are removable directory
/// entries, not permission to inspect/delete their destinations (bundled Python uses symlinks).
pub fn target_bytes(path: &Path) -> anyhow::Result<u64> {
    let metadata = checked_root(path)?;
    let _ = metadata;
    tree_bytes(path)
}

pub(super) fn checked_root(path: &Path) -> anyhow::Result<std::fs::Metadata> {
    budget::check()?;
    let metadata = std::fs::symlink_metadata(path)?;
    ensure!(!metadata.file_type().is_symlink(), "linked runtime root");
    ensure!(
        metadata.is_file() || metadata.is_dir(),
        "special runtime artifact"
    );
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        ensure!(
            metadata.file_attributes() & 0x400 == 0,
            "reparse runtime root"
        );
    }
    Ok(metadata)
}

/// Bind a preview to a filesystem object. All paths still go through the
/// normal managed-root and reference checks before they can be staged.
pub(super) fn inspect_target(path: &Path) -> anyhow::Result<(std::fs::Metadata, [u64; 3])> {
    let metadata = checked_root(path)?;
    #[cfg(windows)]
    {
        use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_READ_ATTRIBUTES,
            FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE,
        };
        let file = std::fs::OpenOptions::new()
            .access_mode(FILE_READ_ATTRIBUTES)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)?;
        let opened = file.metadata()?;
        ensure!(
            opened.file_attributes() & 0x400 == 0 && opened.is_dir() == metadata.is_dir(),
            "runtime root changed while opening"
        );
        let (volume, index) = crate::platform::private_fs::identity(&file)?.publication_key();
        let identity = [volume, index, opened.creation_time()];
        Ok((opened, identity))
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let created = metadata
            .created()
            .ok()
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(0, |age| age.as_nanos() as u64);
        let identity = [metadata.dev(), metadata.ino(), created];
        Ok((metadata, identity))
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = metadata;
        anyhow::bail!("runtime target identity unsupported")
    }
}

/// Logical bytes of entries removed. Never follow a contained link/junction out of the version.
pub fn tree_bytes(path: &Path) -> anyhow::Result<u64> {
    budget::check()?;
    let metadata = std::fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink() {
        return Ok(metadata.len());
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if metadata.file_attributes() & 0x400 != 0 {
            return Ok(metadata.len());
        }
    }
    if metadata.is_file() {
        return Ok(metadata.len());
    }
    ensure!(metadata.is_dir(), "special runtime artifact");
    let mut bytes = 0u64;
    for entry in checked_operation!(DirectoryScan, std::fs::read_dir(path))? {
        bytes = bytes
            .checked_add(tree_bytes(&entry?.path())?)
            .context("runtime size overflow")?;
    }
    Ok(bytes)
}

fn candidate(
    kind: &str,
    release: String,
    version: Option<String>,
    targets: Vec<PathBuf>,
) -> Version {
    let mut digest = Sha256::new();
    digest.update(kind.as_bytes());
    for path in &targets {
        digest.update(normalized(path).to_string_lossy().as_bytes());
        digest.update([0]);
    }
    Version {
        id: format!("{:x}", digest.finalize()),
        kind: kind.into(),
        release,
        version,
        claude_display: None,
        bytes: 0,
        bytes_estimated: false,
        can_prune: false,
        blocked_reasons: Vec::new(),
        claude_process_inspection: None,
        references: Vec::new(),
        reference_count: 0,
        undo: Vec::new(),
        targets,
        target_identities: Vec::new(),
    }
}

#[cfg(test)]
pub(super) fn inspect_with_processes(
    home: &Path,
    layout: Option<&Layout>,
    store: &CutexSessionStore,
    known_processes: Option<anyhow::Result<Vec<PathBuf>>>,
) -> anyhow::Result<Inventory> {
    inspect_reference_snapshot(
        home,
        layout,
        &crate::session::store::runtime_references_from_store(store),
        known_processes,
        false,
    )
}

pub(super) fn inspect_reference_snapshot(
    home: &Path,
    layout: Option<&Layout>,
    store: &crate::session::store::RuntimeReferenceSnapshot,
    known_processes: Option<anyhow::Result<Vec<PathBuf>>>,
    preview: bool,
) -> anyhow::Result<Inventory> {
    let discovery_stage = timing::stage("candidate_discovery");
    let _scope = budget::Scope::enter(
        std::time::Duration::from_secs(10),
        std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
    );
    budget::check()?;
    let registry =
        crate::launch::version_registry::load(&home.join("native-version-registry-v1.json"))?;
    let mut versions = Vec::new();
    let mut groups = BTreeMap::<String, BTreeSet<PathBuf>>::new();
    if let Some(registry) = registry {
        for (path, record) in registry.runtime_paths {
            budget::check()?;
            if Path::new(&path).is_file() {
                groups
                    .entry(record.version)
                    .or_default()
                    .insert(PathBuf::from(path));
            }
        }
    }
    for (version, paths) in groups {
        budget::check()?;
        let mut unique = BTreeMap::new();
        for path in paths {
            unique.entry(normalized(&path)).or_insert(path);
        }
        let release = super::runtime_packages::native_release(Some(&version), None)
            .unwrap_or_else(|| version.clone());
        versions.push(candidate(
            "native",
            release,
            Some(version),
            unique.into_values().collect(),
        ));
    }
    // Dedicated managed native trees also include helpers/schema; never remove the bundles index.
    for path in direct_children(&home.join("native"))? {
        let label = path.file_name().and_then(|s| s.to_str()).unwrap_or("");
        if label == "bundles" || label.starts_with('.') {
            continue;
        }
        let owners = versions
            .iter()
            .enumerate()
            .filter(|(_, v)| {
                v.targets
                    .iter()
                    .any(|p| normalized(p).starts_with(normalized(&path)))
            })
            .map(|(index, _)| index)
            .collect::<Vec<_>>();
        if owners.len() == 1 {
            let version = &mut versions[owners[0]];
            version
                .targets
                .retain(|p| !normalized(p).starts_with(normalized(&path)));
            version.targets.push(path);
        }
    }
    if let Some(layout) = layout {
        for &(kind, component) in RUNTIME_COMPONENTS {
            for path in direct_children(&crate::components::components_dir(layout).join(component))?
            {
                let label = path
                    .file_name()
                    .and_then(|s| s.to_str())
                    .unwrap_or("")
                    .to_owned();
                if !label.starts_with('.') && crate::components::read_receipt(&path).is_some() {
                    let display = (kind == "claude")
                        .then(|| crate::components::claude_runtime::display_version(&path, &label));
                    let mut version = candidate(kind, label, None, vec![path]);
                    version.claude_display = display;
                    versions.push(version);
                }
            }
        }
        for path in direct_children(&layout.runtimes_dir())? {
            let label = path
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("")
                .to_owned();
            if !label
                .strip_prefix("claude-r")
                .is_some_and(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
                || !optional_json(&path.join("runtime-receipt.json"))
                    .ok()
                    .flatten()
                    .is_some_and(|receipt| receipt["runtime"].as_str() == Some(label.as_str()))
            {
                continue;
            }
            let Some(adapter) = [path.clone(), path.join("adapter"), path.join("cute-claude")]
                .into_iter()
                .find(|dir| dir.join("src/cute_claude/__main__.py").is_file())
            else {
                continue;
            };
            let display = crate::components::claude_runtime::display_version(&adapter, &label);
            let mut version = candidate("claude", label, None, vec![path]);
            version.claude_display = Some(display);
            versions.push(version);
        }
    }
    drop(discovery_stage);
    let authority_stage = timing::stage("authority_references");
    let mut chosen = Vec::new();
    let (mut live, mut archived) = (SessionPaths::default(), SessionPaths::default());
    let mut recovery = Vec::new();
    let mut data = Vec::new();
    // Keep generic inspection_failed for existing clients, and report which
    // authority was unavailable without exposing paths or credential metadata.
    let selected_complete = selected(home, layout, &mut chosen, &mut data).is_ok();
    let (mut repin_undo, mut package_undo, mut attributed) = (Vec::new(), Vec::new(), Attributed::default());
    let pins_complete = session_references(home, layout, store, &mut live, &mut archived, &mut repin_undo, &mut attributed).is_ok();
    let rollback_complete = rollback(home, layout, &mut recovery).is_ok()
        && package_runs(home, store, &mut recovery, &mut package_undo, &mut attributed).is_ok();
    drop(authority_stage);
    let all_targets = versions
        .iter()
        .flat_map(|v| v.targets.iter().cloned())
        .collect::<Vec<_>>();
    let inspection = match known_processes {
        Some(paths) => paths.map(super::runtime_prune_processes::ProcessInspection::from_paths),
        None if preview => super::runtime_prune_processes::preview_processes(&all_targets),
        None => super::runtime_prune_processes::inspect_processes(&all_targets),
    };
    let (processes, unresolved_claude) = match inspection {
        Ok(inspection) => (Ok(inspection.paths), inspection.unresolved_claude),
        Err(error) => (Err(error), Default::default()),
    };
    let index_stage = timing::stage("path_index");
    timing::count("versions", versions.len());
    timing::count("targets", all_targets.len());
    timing::count("selectedReferences", chosen.len());
    timing::count("pinReferences", live.pins.len() + archived.pins.len());
    timing::count("rollbackReferences", recovery.len());
    timing::count(
        "dataReferences",
        data.len() + live.data.len() + archived.data.len(),
    );
    let index = |paths: Vec<PathBuf>| path_index::Index::new(paths.iter().map(|p| normalized(p)));
    let chosen = index(chosen);
    let live_pins = index(live.pins.into_iter().collect());
    let archived_pins = index(archived.pins.into_iter().collect());
    let live_data = index(live.data.into_iter().collect());
    let archived_data = index(archived.data.into_iter().collect());
    let recovery = index(
        recovery
            .into_iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect(),
    );
    let data = index(data);
    let repin_undo = index(repin_undo);
    let package_undo = index(package_undo);
    let attributed_paths = attributed.entries.iter().map(|(path, owner)| (normalized(path), *owner)).collect::<Vec<_>>();
    let unresolved = processes.as_ref().is_ok_and(|paths| {
        paths
            .iter()
            .any(|p| p == Path::new(super::runtime_prune_processes::UNKNOWN_CLAUDE))
    });
    let processes = processes.map(index);
    let mut roots = vec![normalized(&home.join("native"))];
    let layout_roots = layout.map(|l| {
        (
            normalized(&l.runtimes_dir()),
            normalized(&crate::components::components_dir(l)),
        )
    });
    if let Some(l) = layout {
        roots.extend(
            [
                l.releases_dir(),
                l.runtimes_dir(),
                l.natives_dir(),
                crate::components::components_dir(l),
            ]
            .iter()
            .map(|p| normalized(p)),
        );
    }
    drop(index_stage);
    let _eligibility_stage = timing::stage("eligibility");
    let mut sizing = sizes::Walk::default();
    for version in &mut versions {
        budget::check()?;
        version.id = candidate(
            &version.kind,
            version.release.clone(),
            version.version.clone(),
            version.targets.clone(),
        )
        .id;
        let mut reasons = BTreeSet::new();
        if !selected_complete || !pins_complete || !rollback_complete {
            reasons.insert("inspection_failed");
        }
        if !selected_complete {
            reasons.insert("selected_reference_inspection_failed");
        }
        if !pins_complete {
            reasons.insert("session_reference_inspection_failed");
        }
        if !rollback_complete {
            reasons.insert("rollback_protection_unavailable");
        }
        let mut hash = Sha256::new();
        hash.update(version.id.as_bytes());
        let mut protected_by_other = false;
        let mut protected_by_archived = false;
        let (mut by_repin_undo, mut by_package_undo, mut by_recovery) = (false, false, false);
        let mut owners = BTreeSet::new();
        for target in &version.targets {
            let canonical = normalized(target);
            for (path, owner) in &attributed_paths {
                if path.starts_with(&canonical) || canonical.starts_with(path) {
                    owners.insert(*owner);
                }
            }
            by_repin_undo |= repin_undo.either(&canonical);
            by_package_undo |= package_undo.either(&canonical);
            let managed = roots.iter().any(|root| canonical.starts_with(root));
            if !managed {
                reasons.insert("unmanaged");
            }
            if version.kind == "native"
                && layout_roots
                    .as_ref()
                    .is_some_and(|(runtime_root, component_root)| {
                        canonical.starts_with(component_root)
                            || canonical
                                .strip_prefix(runtime_root)
                                .ok()
                                .and_then(|p| p.components().next())
                                .is_some_and(|c| {
                                    c.as_os_str().to_string_lossy().starts_with("claude-r")
                                })
                    })
            {
                reasons.insert("unmanaged");
            }
            if version.kind == "native" && target.is_file() {
                let name = target
                    .file_name()
                    .and_then(|s| s.to_str())
                    .unwrap_or("")
                    .to_ascii_lowercase();
                let name = name.strip_suffix(".exe").unwrap_or(&name);
                if !matches!(
                    name,
                    "codex" | "cute-codex" | "codex-app-server" | "codex-code-mode-host"
                ) {
                    reasons.insert("unmanaged");
                }
            }
            if chosen.either(&canonical) {
                reasons.insert("selected");
            }
            protected_by_other |= live_pins.either(&canonical)
                || live_data.descendant(&canonical)
                || data.descendant(&canonical);
            protected_by_archived |=
                archived_pins.either(&canonical) || archived_data.descendant(&canonical);
            if recovery.either(&canonical) {
                by_recovery = true;
                reasons.insert("rollback");
            }
            match &processes {
                Ok(_) if version.kind == "claude" && unresolved => {
                    reasons.insert("inspection_failed");
                    reasons.insert("claude_process_unresolved");
                }
                Ok(paths) if paths.descendant(&canonical) => {
                    reasons.insert("running");
                }
                Err(_) => {
                    reasons.insert("inspection_failed");
                    reasons.insert("process_inspection_failed");
                }
                _ => {}
            }
            match inspect_target(target) {
                Ok((metadata, identity)) => {
                    for part in identity {
                        hash.update(part.to_be_bytes());
                    }
                    version.target_identities.push(identity);
                    if metadata.is_file() {
                        version.bytes = version.bytes.saturating_add(metadata.len());
                    } else if let Some(bytes) = preview.then(|| sizing.size(target, identity)).flatten() {
                        version.bytes = version.bytes.saturating_add(bytes);
                    } else {
                        version.bytes_estimated = true;
                    }
                }
                Err(_) => {
                    reasons.insert("inspection_failed");
                    reasons.insert("runtime_size_inspection_failed");
                }
            }
        }
        if version.target_identities.len() == version.targets.len() {
            version.id = format!("{:x}", hash.finalize());
        }
        if protected_by_other || protected_by_archived {
            reasons.insert("pinned");
        }
        if pins_complete && selected_complete && protected_by_archived && !protected_by_other {
            reasons.insert("pinned_archived_only");
        }
        // Undo records of earlier upgrades: older clients keep reading `pinned` (ACP / Claude
        // repin) and `rollback` (runtime-package runs).
        if by_repin_undo {
            reasons.extend(["pinned", "repin_undo"]);
        }
        if by_package_undo {
            reasons.extend(["rollback", "upgrade_undo"]);
        }
        if (by_repin_undo || by_package_undo)
            && !protected_by_other
            && !protected_by_archived
            && !by_recovery
            && reasons.iter().all(|reason| matches!(*reason, "pinned" | "rollback" | "repin_undo" | "upgrade_undo"))
        {
            reasons.insert("undo_only");
        }
        let mut refs = owners.into_iter().map(|owner| &attributed.refs[owner]).collect::<Vec<_>>();
        refs.sort_by_key(|(reference, _)| (reference.via != "pin", reference.archived, reference.name.clone()));
        version.undo = Vec::new();
        for undo in refs.iter().filter_map(|(_, undo)| undo.as_ref()) {
            if !version.undo.contains(undo) {
                version.undo.push(undo.clone());
            }
        }
        let mut seen = BTreeSet::new();
        let unique = refs.into_iter().map(|(reference, _)| reference).filter(|reference| seen.insert((reference.cutex_session_id.clone(), reference.via))).collect::<Vec<_>>();
        version.reference_count = unique.len();
        version.references = unique.into_iter().take(MAX_REFERENCES).cloned().collect();
        version.blocked_reasons = reasons.into_iter().map(str::to_owned).collect();
        if version
            .blocked_reasons
            .iter()
            .any(|reason| reason == "claude_process_unresolved")
        {
            version.claude_process_inspection = Some(unresolved_claude.clone());
        }
        version.can_prune = version.blocked_reasons.is_empty();
    }
    versions.sort_by(|a, b| (&a.kind, &a.release, &a.id).cmp(&(&b.kind, &b.release, &b.id)));
    budget::check()?;
    Ok(Inventory { versions })
}

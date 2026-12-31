//! Occurrence-bound Native scratch. Only the generated ingress binding is
//! daemon scratch. Shell TMPDIR contents and pre-upgrade entries are distinct.
use super::{
    storage_cleanup::Candidate, storage_cleanup_fs as files, storage_cleanup_state as state,
};
use crate::agent_management::{StockPublication, StockRuntimeReceipt};
use crate::launch::stock::ExternalInputBinding;
use crate::session::model::{CutexAppServerRuntimeBinding, CutexSessionRecord, NativeStopReceipt};
use anyhow::{ensure, Context};
use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::{
    ffi::OsStr,
    fs::{self, File},
    io,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const ROOT: &str = "runtime/stock-tmp";
const MANAGED: &str = "occurrences";
const INGRESS: &str = "external-input.json";
const EXTERNAL: &str = "external-stock-tmp";

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Owner {
    claim: String,
    session: String,
    generation: u64,
    directory: String,
    shell: Option<(u64, u64)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    external_shell_root: Option<String>,
    scratch: Option<(u64, u64)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    home_occurrence: Option<(u64, u64)>,
    binding: Option<CutexAppServerRuntimeBinding>,
    publication: Option<StockPublication>,
    #[serde(default)]
    stopped: bool,
    owned_scratch: Option<files::Fingerprint>,
    moving: bool,
    done: bool,
}

fn id(runtime: &Path) -> anyhow::Result<&str> {
    let id = runtime
        .file_name()
        .and_then(OsStr::to_str)
        .context("stock runtime directory identity")?;
    ensure!(
        id.len() == 12 && id.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid stock runtime directory identity"
    );
    Ok(id)
}

fn base(directory: &str) -> PathBuf {
    Path::new(ROOT).join(MANAGED).join(directory)
}

fn owner_reader(home: &Path) -> anyhow::Result<Option<rusqlite::Connection>> {
    if !home.join("runtime/storage/storage.sqlite3").is_file() {
        return Ok(None);
    }
    let db = rusqlite::Connection::open_with_flags(
        home.join("runtime/storage/storage.sqlite3"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='stock_temp_owners' AND type='table')",
        [], |r| r.get(0),
    )?;
    if !exists {
        return Ok(None);
    }
    Ok(Some(db))
}

fn load(home: &Path, directory: &str) -> anyhow::Result<Option<Owner>> {
    read_owner(owner_reader(home)?.as_ref(), directory)
}

fn read_owner(db: Option<&rusqlite::Connection>, directory: &str) -> anyhow::Result<Option<Owner>> {
    let Some(db) = db else {
        return Ok(None);
    };
    let row: Option<String> = db
        .query_row(
            "SELECT value FROM stock_temp_owners WHERE id=?1",
            [directory],
            |r| r.get(0),
        )
        .optional()?;
    row.map(|value| serde_json::from_str(&value).map_err(Into::into))
        .transpose()
}

fn owner_page(home: &Path, after: &str, limit: usize) -> anyhow::Result<Vec<Owner>> {
    if !home.join("runtime/storage/storage.sqlite3").is_file() {
        return Ok(Vec::new());
    }
    let db = state::database(home)?;
    let mut query =
        db.prepare("SELECT value FROM stock_temp_owners WHERE id>?1 ORDER BY id LIMIT ?2")?;
    let rows = query.query_map(params![after, i64::try_from(limit)?], |row| {
        row.get::<_, String>(0)
    })?;
    rows.map(|row| Ok(serde_json::from_str(&row?)?)).collect()
}

fn save(home: &Path, owner: &Owner, create: bool) -> anyhow::Result<()> {
    let sql = if create {
        "INSERT INTO stock_temp_owners(id,value) VALUES(?1,?2)"
    } else {
        "UPDATE stock_temp_owners SET value=?2 WHERE id=?1"
    };
    ensure!(
        state::database(home)?
            .execute(sql, params![owner.directory, serde_json::to_string(owner)?])?
            == 1,
        "stock temp receipt changed"
    );
    Ok(())
}

pub struct Directories {
    pub shell: Option<PathBuf>,
    pub scratch: Option<PathBuf>,
}

#[derive(Default)]
struct ProvisionedDirectories(Vec<(PathBuf, PathBuf, (u64, u64))>);

impl ProvisionedDirectories {
    fn create(&mut self, root: &Path, path: &Path) -> anyhow::Result<(u64, u64)> {
        let identity = files::new_stock_directory(root, path)?;
        self.0.push((root.to_owned(), path.to_owned(), identity));
        Ok(identity)
    }
}

impl Drop for ProvisionedDirectories {
    fn drop(&mut self) {
        for (root, path, identity) in self.0.drain(..).rev() {
            let _ = files::remove_empty_directory(&root, &path, identity);
        }
    }
}

pub fn register(
    runtime: &Path,
    receipt: &StockRuntimeReceipt,
    shell: bool,
    scratch: bool,
    temp_root: Option<&str>,
) -> anyhow::Result<Directories> {
    let home = crate::config::paths::config_dir()?;
    let _state_guard = files::pin_storage_state(&home)?;
    let directory = id(runtime)?.to_owned();
    let parent = base(&directory);
    let external = temp_root.filter(|_| shell);
    let external_root = external.map(|id| super::storage_directories::open_temp_at(&home, id)).transpose()?;
    let shell_path = (shell && external.is_none()).then(|| parent.join("shell"));
    let scratch_path = scratch.then(|| parent.join("scratch"));
    let mut provisioned = ProvisionedDirectories::default();
    let home_occurrence = (shell_path.is_some() || scratch_path.is_some())
        .then(|| provisioned.create(&home, &parent))
        .transpose()?;
    let mut owner = Owner {
        claim: receipt.claim_id.clone(),
        session: receipt.review.subject.cutex_session_id.as_str().to_owned(),
        generation: receipt.expected_generation,
        directory,
        shell: shell_path.as_ref().map(|path| provisioned.create(&home, path)).transpose()?,
        external_shell_root: external.map(str::to_owned),
        scratch: scratch_path.as_ref().map(|path| provisioned.create(&home, path)).transpose()?,
        home_occurrence,
        binding: None,
        publication: None,
        stopped: false,
        owned_scratch: None,
        moving: false,
        done: false,
    };
    let shell = if let Some(root) = external_root {
        let occurrence = Path::new("occurrences").join(&owner.directory);
        provisioned.create(&root.path, &occurrence)?;
        let path = occurrence.join("shell");
        owner.shell = Some(provisioned.create(&root.path, &path)?);
        Some(super::storage_directories::strip(&root.path.join(path)))
    } else {
        shell_path.map(|path| home.join(path))
    };
    save(&home, &owner, true)?;
    provisioned.0.clear();
    Ok(Directories {
        shell,
        scratch: scratch_path.map(|path| home.join(path)),
    })
}

pub fn bind(
    receipt: &StockRuntimeReceipt,
    binding: &CutexAppServerRuntimeBinding,
) -> anyhow::Result<()> {
    let home = crate::config::paths::config_dir()?;
    let _state_guard = files::pin_storage_state(&home)?;
    let mut owner =
        load(&home, id(Path::new(&binding.runtime_dir))?)?.context("stock temp receipt missing")?;
    ensure!(
        owner.claim == receipt.claim_id && owner.binding.is_none(),
        "stock temp receipt does not own this launch"
    );
    if let Some(identity) = owner.scratch {
        let path = base(&owner.directory).join("scratch");
        let expected = files::fingerprint(&home, &path)?;
        ensure!(
            (expected.only_regular_children(&[INGRESS]) || expected.only_regular_children(&[INGRESS,"external-input-images-v1.json"])) && expected.root_identity() == Some(identity),
            "stock scratch changed before launch publication"
        );
        owner.owned_scratch = Some(expected);
    }
    owner.binding = Some(binding.clone());
    owner.publication = Some(
        receipt
            .publication
            .clone()
            .context("stock temp publication unbound")?,
    );
    save(&home, &owner, false)
}

pub fn verify_workspace_migration_temp(record: &CutexSessionRecord) -> anyhow::Result<()> {
    let home = crate::config::paths::config_dir()?;
    let binding = record.app_server_runtime.as_ref().context("stock migration runtime not bound")?;
    let occurrence = id(Path::new(&binding.runtime_dir))?;
    let owner = load(&home, occurrence)?.context("stock migration temp ownership missing")?;
    ensure!(owner.binding.as_ref() == Some(binding) && owner.generation == record.runtime_generation,
        "stock migration temp belongs to another runtime");
    // No allocated shell directory means the existing explicit TMPDIR was used.
    let Some(identity) = owner.shell else { return Ok(()); };
    ensure!(owner.external_shell_root == record.runtime_temp_root_id, "stock migration temp root does not match");
    let actual = if let Some(root) = &owner.external_shell_root {
        super::storage_directories::migrated_shell_identity(&home, root, occurrence)?
    } else {
        files::stock_directory_identity(&home,&base(occurrence).join("shell"))?
    };
    ensure!(actual == identity, "stock migration temporary directory changed");
    Ok(())
}

/// Verify ingress for the exact published launch, including after the
/// cleanup database has been rebuilt. Resolving ingress never creates
/// ownership evidence for a cleanup.
pub fn ingress_directory(runtime: &Path, receipt: &StockRuntimeReceipt) -> anyhow::Result<PathBuf> {
    ingress_directory_at(&crate::config::paths::config_dir()?, runtime, receipt)
}

fn ingress_directory_at(
    home: &Path,
    runtime: &Path,
    receipt: &StockRuntimeReceipt,
) -> anyhow::Result<PathBuf> {
    let binding = ExternalInputBinding::from_review(receipt);
    let Ok(directory) = id(runtime) else {
        binding.verify(runtime)?;
        return Ok(runtime.into());
    };
    let path = base(directory).join("scratch");
    let selected = if let Some(owner) = load(home, directory)? {
        ensure!(
            owner.directory == directory
                && owner.claim == receipt.claim_id
                && owner.generation == receipt.expected_generation,
            "ingress scratch belongs to another launch"
        );
        ensure!(
            Some(files::stock_directory_identity(home, &path)?) == owner.scratch,
            "ingress scratch directory replaced"
        );
        home.join(path)
    } else {
        match files::stock_directory_identity(home, &path) {
            Ok(_) => {
                // The published binding supplies the exact runtime layout;
                // the owner-private ingress file supplies session/thread/generation.
                ensure!(
                    runtime == home.join("runtime/app-server").join(directory)
                        && receipt.binding.as_ref().is_some_and(|published| {
                            Path::new(&published.runtime_dir) == runtime
                        }),
                    "ingress scratch has no matching published runtime"
                );
                home.join(path)
            }
            Err(error)
                if error
                    .downcast_ref::<io::Error>()
                    .is_some_and(|e| e.kind() == io::ErrorKind::NotFound) =>
            {
                runtime.into()
            }
            Err(error) => return Err(error),
        }
    };
    binding.verify(&selected)?;
    Ok(selected)
}

fn stopped_occurrence(
    owner: &Owner,
    current: &CutexSessionRecord,
    latest_stop: Option<&NativeStopReceipt>,
) -> bool {
    let Some(binding) = &owner.binding else {
        return false;
    };
    let clear = current.runtime_generation > owner.generation
        || (current.runtime_generation == owner.generation
            && current.pending_launch_id.is_none()
            && !crate::session::archive::record_has_runtime_claim(current));
    clear
        && (owner.stopped
            || latest_stop.is_some_and(|stop| {
                stop.generation == owner.generation && stop.binding.as_ref() == Some(binding)
            }))
}

fn committed_stop(home: &Path, owner: &Owner) -> anyhow::Result<bool> {
    let proof = crate::session::store::stock_temp_stop_at(
        &home.join("cutex-sessions.json"),
        &owner.session,
    )?;
    Ok(proof.is_some_and(|(current, stop)| stopped_occurrence(owner, &current, stop.as_ref())))
}

#[cfg(any(windows, target_os = "linux"))]
fn original_pid_is_gone(binding: &CutexAppServerRuntimeBinding) -> anyhow::Result<bool> {
    let expected = chrono::DateTime::parse_from_rfc3339(&binding.started_at)?;
    match crate::platform::process::process_started_at(binding.pid) {
        Ok(actual) => Ok(actual != expected),
        Err(error) => {
            #[cfg(windows)]
            let absent = error.chain().any(|cause| {
                cause
                    .downcast_ref::<io::Error>()
                    .is_some_and(|e| e.raw_os_error() == Some(87))
            });
            #[cfg(target_os = "linux")]
            let absent = fs::symlink_metadata(format!("/proc/{}/stat", binding.pid))
                .is_err_and(|e| e.kind() == io::ErrorKind::NotFound);
            if absent {
                Ok(true)
            } else {
                Err(error)
            }
        }
    }
}

fn lock_released(home: &Path, owner: &Owner) -> anyhow::Result<File> {
    let binding = owner.binding.as_ref().context("launch was not published")?;
    let publication = owner
        .publication
        .as_ref()
        .context("publication identity missing")?;
    ensure!(
        uuid::Uuid::parse_str(&owner.claim)?.to_string() == owner.claim,
        "invalid claim identity"
    );
    let path = Path::new("runtime/stock-claims").join(format!("{}.lock", owner.claim));
    let lease = files::stock_claim_file(home, &path, (publication.device, publication.inode))?;
    fs2::FileExt::try_lock_exclusive(&lease).context("launch lease is held")?;
    #[cfg(any(windows, target_os = "linux"))]
    ensure!(
        original_pid_is_gone(binding)?,
        "runtime process still holds the occurrence"
    );
    #[cfg(windows)]
    {
        let job_name = format!(
            "Global\\CutexRuntime-{:016x}{:016x}",
            publication.device, publication.inode
        );
        if let Some(job) = crate::platform::windows_job::open_agent_job(&job_name)? {
            ensure!(
                crate::platform::windows_job::active_processes(&job)? == 0,
                "stock Job Object is populated"
            );
        }
    }
    #[cfg(target_os = "linux")]
    {
        ensure!(
            binding.linux_scope,
            "stock runtime has no verified Linux scope"
        );
        let scope = crate::runtime::process_scope::LinuxRuntimeScope::new(
            &owner.session,
            "stock",
            Path::new(&binding.runtime_dir),
        );
        ensure!(scope.is_empty()?, "stock Linux scope is populated");
    }
    #[cfg(not(any(windows, target_os = "linux")))]
    {
        let _ = (binding, lease);
        anyhow::bail!("runtime descendant proof is unavailable on this platform")
    }
    #[cfg(any(windows, target_os = "linux"))]
    Ok(lease)
}

fn blocked(relative: PathBuf, code: &str, reason: &str) -> Candidate {
    Candidate {
        stock_owner: None,
        relative,
        eligible: false,
        code: code.into(),
        reason: reason.into(),
    }
}

fn shell_owner(home: &Path, path: &Path) -> anyhow::Result<Option<Owner>> {
    let Some(rest) = path.strip_prefix(Path::new(ROOT).join(MANAGED)).ok() else {
        return Ok(None);
    };
    let mut parts = rest.iter();
    let Some(directory) = parts.next().and_then(OsStr::to_str) else {
        return Ok(None);
    };
    if parts.next() != Some(OsStr::new("shell")) || parts.next().is_some() {
        return Ok(None);
    }
    load(home, directory)
}

fn shell_label(owner: &Owner) -> PathBuf {
    if let Some(id) = &owner.external_shell_root {
        return Path::new(EXTERNAL).join(id).join(MANAGED).join(&owner.directory).join("shell");
    }
    base(&owner.directory).join("shell")
}

pub(super) struct ExternalShell {
    pub(super) root: super::storage_directories::OpenRoot,
    pub(super) relative: PathBuf,
}

pub(super) fn external_label_root(path: &Path) -> Option<&str> {
    path.strip_prefix(EXTERNAL).ok()?.iter().next()?.to_str()
}

fn external_owner(home: &Path, path: &Path) -> anyhow::Result<Option<Owner>> {
    let Ok(rest) = path.strip_prefix(EXTERNAL) else { return Ok(None); };
    let mut parts = rest.iter();
    let root_id = parts.next().and_then(OsStr::to_str).context("external stock root ID missing")?;
    ensure!(root_id.len() == 64 && root_id.bytes().all(|b| b.is_ascii_hexdigit()), "invalid external stock root ID");
    ensure!(parts.next() == Some(OsStr::new(MANAGED)), "invalid external stock occurrence path");
    let directory = id(Path::new(parts.next().context("external stock occurrence missing")?))?;
    ensure!(parts.next() == Some(OsStr::new("shell")) && parts.next().is_none(), "invalid external stock shell path");
    let owner = load(home,directory)?.context("external stock ownership missing")?;
    ensure!(owner.directory == directory && owner.external_shell_root.as_deref() == Some(root_id)
        && owner.shell.is_some(), "external stock ownership changed");
    Ok(Some(owner))
}

pub(super) fn external_shell(home: &Path, path: &Path) -> anyhow::Result<Option<ExternalShell>> {
    match external_owner(home, path)? {
        Some(owner) => open_external_shell(home, &owner),
        None => Ok(None),
    }
}

fn open_external_shell(home: &Path, owner: &Owner) -> anyhow::Result<Option<ExternalShell>> {
    owner.external_shell_root.as_deref().map(|id| {
        Ok(ExternalShell {
            root: super::storage_directories::open_temp_at(home, id)?,
            relative: Path::new(MANAGED).join(&owner.directory).join("shell"),
        })
    }).transpose()
}

/// The lease survives the final rename. No other launch can reuse this
/// occurrence directory. The existing session-store fence detects mutations.
pub(super) struct ShellTicket {
    directory: (u64, u64),
    _lease: File,
}
impl ShellTicket {
    pub(super) fn unchanged(&self, home: &Path, path: &Path) -> anyhow::Result<bool> {
        Ok(files::stock_directory_identity(home, path)? == self.directory)
    }
}

fn shell_ticket(home: &Path, root: &Path, path: &Path, owner: &Owner) -> anyhow::Result<ShellTicket> {
    let directory = owner.shell.context("stock shell directory not recorded")?;
    ensure!(
        files::stock_directory_identity(root, path)? == directory,
        "stock shell directory replaced"
    );
    ensure!(
        committed_stop(home, owner)?,
        "stock runtime stop is unproven"
    );
    Ok(ShellTicket {
        directory,
        _lease: lock_released(home, owner)?,
    })
}

pub(super) fn prepare(home: &Path, path: &Path) -> anyhow::Result<ShellTicket> {
    let external_path = path.starts_with(EXTERNAL);
    let owner = if external_path {
        external_owner(home, path)?
    } else {
        shell_owner(home, path)?
    }.context("stock temp ownership unknown")?;
    ensure!(external_path == owner.external_shell_root.is_some(), "stock shell root changed");
    let external = open_external_shell(home, &owner)?;
    let (root, relative) = external.as_ref().map_or((home, path), |shell| {
        (shell.root.path.as_path(), shell.relative.as_path())
    });
    shell_ticket(home, root, relative, &owner)
}

fn shell_candidate(home: &Path, owner: Owner) -> Option<Candidate> {
    let expected = owner.shell?;
    let path = shell_label(&owner);
    let external = match open_external_shell(home, &owner) {
        Ok(external) => external,
        Err(error) => {
            let mut item = blocked(
                path,
                "stock_temp_root_unavailable",
                &format!("External temporary root is unavailable: {error}"),
            );
            item.stock_owner = Some((owner.session, owner.generation));
            return Some(item);
        }
    };
    let (root, relative) = external.as_ref().map_or((home, path.as_path()), |shell| {
        (shell.root.path.as_path(), shell.relative.as_path())
    });
    if fs::symlink_metadata(root.join(relative))
        .is_err_and(|error| error.kind() == io::ErrorKind::NotFound)
    {
        return None;
    }
    let mut item = if files::stock_directory_identity(root, relative).ok() != Some(expected) {
        blocked(path, "stock_temp_replaced", "Recorded launch directory identity has changed")
    } else if owner.binding.is_some() && shell_ticket(home, root, relative, &owner).is_ok() {
        Candidate {
            stock_owner: None,
            relative: path,
            eligible: true,
            code: "stock_temp_stopped".into(),
            reason: format!(
                "{} · generation {} · stopped; publication lease released",
                owner.session, owner.generation
            ),
        }
    } else {
        blocked(
            path,
            "stock_temp_held",
            &format!(
                "{} · generation {} · no complete stop or holder evidence",
                owner.session, owner.generation
            ),
        )
    };
    item.stock_owner = Some((owner.session, owner.generation));
    Some(item)
}

/// Preview order. What the owner can remove comes first, so older data of
/// unknown ownership can never hide it. A position names the last entry read.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Phase {
    Stopped,
    Recorded,
    Unrecorded,
    Other,
}
const PHASES: [(Phase, &str); 4] = [
    (Phase::Stopped, "stopped"),
    (Phase::Recorded, "recorded"),
    (Phase::Unrecorded, "unrecorded"),
    (Phase::Other, "other"),
];
fn position(phase: Phase, name: &str) -> String {
    let (_, label) = PHASES[phase as usize];
    format!("{label}:{name}")
}
fn parse_position(cursor: &str) -> anyhow::Result<(Phase, String)> {
    let parsed = cursor.split_once(':').and_then(|(label, name)| {
        let (phase, _) = PHASES.iter().find(|(_, known)| *known == label)?;
        Some((*phase, name.to_owned()))
    });
    parsed.filter(|_| cursor.len() <= 1024).context("invalid cleanup preview cursor")
}
/// Whether a preview continued from here can still find something to remove.
pub(super) fn more_eligible(cursor: &str) -> bool {
    parse_position(cursor).is_ok_and(|(phase, _)| phase == Phase::Stopped)
}

pub(super) struct Listing {
    /// Candidates with their positions, in preview order.
    pub(super) items: Vec<(Candidate, String)>,
    /// Why and where the listing stopped before the end.
    pub(super) partial: Option<(&'static str, String)>,
}

pub(super) fn candidates(
    home: &Path,
    after: Option<&str>,
    deadline: Instant,
    limit: usize,
) -> anyhow::Result<Listing> {
    let (first, mut after) = match after {
        Some(cursor) => parse_position(cursor)?,
        None => (Phase::Stopped, String::new()),
    };
    let mut items = Vec::new();
    for (phase, _) in PHASES {
        if phase < first {
            continue;
        }
        // Stop only after an entry was read, so every page makes progress.
        let full = |items: &Vec<_>, name: &str| {
            let reason = if items.len() >= limit {
                "item_limit"
            } else if Instant::now() >= deadline {
                "time_budget"
            } else {
                return None;
            };
            Some((reason, position(phase, name)))
        };
        if matches!(phase, Phase::Stopped | Phase::Recorded) {
            loop {
                let page = owner_page(home, &after, 128)?;
                if page.is_empty() {
                    break;
                }
                for owner in page {
                    after.clone_from(&owner.directory);
                    // stopped_occurrence cannot admit an unpublished launch.
                    // Inspect it once in Recorded, retaining its exact reason.
                    // Still advance and check the deadline on every row.
                    if phase == Phase::Recorded || owner.binding.is_some() {
                        if let Some(item) = shell_candidate(home, owner) {
                            if item.eligible == (phase == Phase::Stopped) {
                                items.push((item, position(phase, &after)));
                            }
                        }
                    }
                    if let Some(partial) = full(&items, &after) {
                        return Ok(Listing { items, partial: Some(partial) });
                    }
                }
            }
        } else {
            let (directory, reason) = if phase == Phase::Unrecorded {
                (Path::new(ROOT).join(MANAGED), "No launch ownership receipt was published")
            } else {
                (PathBuf::from(ROOT), "Ownership unknown; older Native or tool temporary data")
            };
            let entries = match files::stock_children(home, &directory) {
                Ok(entries) => entries,
                Err(error) if error.kind() == io::ErrorKind::NotFound => Vec::new(),
                Err(_) if phase == Phase::Unrecorded => Vec::new(),
                Err(error) => return Err(error.into()),
            };
            let mut entries: Vec<_> = entries
                .into_iter()
                .map(|entry| (entry.to_string_lossy().into_owned(), entry))
                .filter(|(name, _)| *name > after)
                .collect();
            entries.sort();
            // Reuse a read-only connection for this batch. Each query still
            // reads the current committed receipt without holding a transaction
            // during directory IO. Unknown launches are always ineligible.
            let owners = if phase == Phase::Unrecorded { owner_reader(home)? } else { None };
            for (name, entry) in entries {
                let skip = match phase {
                    Phase::Unrecorded => read_owner(owners.as_ref(), &name)?.is_some(),
                    _ => entry == OsStr::new(MANAGED),
                };
                if !skip {
                    let item = blocked(directory.join(entry), "stock_temp_unknown", reason);
                    items.push((item, position(phase, &name)));
                }
                if let Some(partial) = full(&items, &name) {
                    return Ok(Listing { items, partial: Some(partial) });
                }
            }
        }
        after.clear();
    }
    Ok(Listing { items, partial: None })
}

fn reclaim(home: &Path, owner: &mut Owner) -> anyhow::Result<Option<u64>> {
    if owner.done || owner.scratch.is_none() || !committed_stop(home, owner)? {
        return Ok(None);
    }
    let _lease = lock_released(home, owner)?;
    owner.stopped = true;
    let occurrence = base(&owner.directory);
    let path = occurrence.join("scratch");
    let trash = files::trash_relative(&owner.claim, &owner.claim)?;
    let expected = owner
        .owned_scratch
        .as_ref()
        .context("scratch fingerprint missing")?
        .clone();
    let trash_exists = match fs::symlink_metadata(home.join(&trash)) {
        Ok(_) => true,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            if owner.moving
                && fs::symlink_metadata(home.join(&path))
                    .is_err_and(|e| e.kind() == io::ErrorKind::NotFound)
            {
                owner.done = true;
                owner.moving = false;
                save(home, owner, false)?;
                files::prune_empty_trash_run(home, &owner.claim);
                if let Some(identity) = owner.home_occurrence {
                    let _ = files::remove_empty_directory(home, &occurrence, identity);
                }
                eprintln!(
                    "stock temp cleanup recovered absent paths: run={} generation={}",
                    owner.claim, owner.generation
                );
                return Ok(None);
            }
            false
        }
        Err(error) => return Err(error.into()),
    };
    let file_identity = expected
        .entry_identity(INGRESS)
        .context("owned stock scratch leaf missing from receipt")?;
    let scratch_file = if trash_exists {
        ensure!(owner.moving, "unrecorded scratch in quarantine");
        files::lock_stock_scratch(home, &trash.join(INGRESS), file_identity)?
    } else {
        let file = files::lock_stock_scratch(home, &path.join(INGRESS), file_identity)?;
        ensure!(
            file.is_some(),
            "recorded stock scratch file absent before staging"
        );
        file
    };
    if !trash_exists {
        let Some(prepared) =
            files::prepare_rename(home, &path, &owner.claim, &owner.claim, &expected)?
        else {
            anyhow::bail!("scratch moved or replaced before reclamation");
        };
        if !owner.moving {
            if owner.home_occurrence.is_none() {
                owner.home_occurrence = Some(files::stock_directory_identity(home, &occurrence)?);
            }
            owner.moving = true;
            save(home, owner, false)?;
        }
        ensure!(
            super::storage_cleanup::move_stock_scratch(home, prepared, || committed_stop(
                home, owner
            ))?,
            "stock stop evidence or scratch identity changed during staging"
        );
    }
    // The staged path is private and detached from the runtime. In particular,
    // close the Windows handle before deleting its parent directory.
    drop(scratch_file);
    if files::delete_trash(home, &trash, &expected)? {
        owner.done = true;
        owner.moving = false;
        save(home, owner, false)?;
        if let Some(identity) = owner.home_occurrence {
            let _ = files::remove_empty_directory(home, &occurrence, identity);
        }
        return Ok(Some(expected.bytes));
    }
    Ok(None)
}

pub(super) fn drain(home: &Path) -> anyhow::Result<()> {
    let mut cursor = String::new();
    loop {
        let mut pending = owner_page(home, &cursor, 128)?;
        let Some(last) = pending.last() else {
            return Ok(());
        };
        cursor.clone_from(&last.directory);
        for owner in &mut pending {
            match reclaim(home, owner) {
                Ok(Some(bytes)) => eprintln!(
                    "stock temp reclaimed: run={} generation={} bytes={bytes}",
                    owner.claim, owner.generation,
                ),
                Ok(None) => {}
                Err(error) => eprintln!(
                    "stock temp retained: run={} generation={} reason={error}",
                    owner.claim, owner.generation,
                ),
            }
        }
    }
}

pub fn wake_after_stop(record: &crate::session::model::CutexSessionRecord) {
    let result = (|| {
        let home = crate::config::paths::config_dir()?;
        let Some(binding) = record.app_server_runtime.as_ref() else {
            return Ok(());
        };
        let Ok(directory) = id(Path::new(&binding.runtime_dir)) else {
            return Ok(());
        };
        if let Some(owner) = load(&home, directory)? {
            ensure!(
                owner.session == record.cutex_session_id
                    && owner.binding.as_ref() == Some(binding)
                    && owner.generation == record.runtime_generation,
                "stock temporary stop occurrence changed"
            );
            let _state_guard = files::pin_storage_state(&home)?;
            if !owner.stopped {
                // Merge just the stop fact. A recovery worker may have staged a move.
                state::database(&home)?.execute(
                    "UPDATE stock_temp_owners SET value=json_set(value,'$.stopped',json('true')) WHERE id=?1",
                    [directory],
                )?;
            }
            super::storage_cleanup::spawn_resume(&home)?;
        }
        Ok::<_, anyhow::Error>(())
    })();
    if let Err(error) = result {
        eprintln!("stock temp worker unavailable; evidence retained: {error}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::model::CutexSessionStore;

    struct Fixture(PathBuf);
    impl Fixture {
        fn new() -> Self {
            let root =
                std::env::temp_dir().join(format!("stock-temp-test-{}", uuid::Uuid::new_v4()));
            fs::create_dir(&root).unwrap();
            Self(root.canonicalize().unwrap())
        }

        fn owner(&self) -> Owner {
            let home = &self.0;
            let directory = "2f47a8ba9631".to_owned();
            let claim = uuid::Uuid::new_v4().to_string();
            let path = Path::new("runtime/stock-claims").join(format!("{claim}.lock"));
            files::test_stock_claim(home, &path, b"private fixture").unwrap();
            let lock = files::test_stock_claim_identity(home, &path).unwrap();
            let scratch_path = base(&directory).join("scratch");
            let scratch = files::new_stock_directory(home, &scratch_path).unwrap();
            files::test_stock_claim(home, &scratch_path.join(INGRESS), b"rebuildable").unwrap();
            let fingerprint = files::fingerprint(home, &scratch_path).unwrap();
            let shell_path = base(&directory).join("shell");
            let shell = files::new_stock_directory(home, &shell_path).unwrap();
            fs::write(
                home.join(&shell_path).join("browser-data"),
                b"owned by shell",
            )
            .unwrap();
            let binding = serde_json::from_value(serde_json::json!({
                "transport":"unix_socket",
                "endpoint":"unix:///tmp/private-native.sock",
                "pid":std::process::id(),
                "runtime_dir":home.join("runtime/app-server").join(&directory),
                "diagnostic_journal_path":home.join("synthetic-journal"),
                "schema_version":"stock","schema_sha256":"a".repeat(64),
                "started_at":"2001-01-01T00:00:00Z",
                "linux_scope":true
            }))
            .unwrap();
            let home_occurrence = Some(files::stock_directory_identity(home, &base(&directory)).unwrap());
            Owner {
                claim,
                session: "cutex.stock-temp-fixture".into(),
                generation: 7,
                directory,
                shell: Some(shell),
                external_shell_root: None,
                scratch: Some(scratch),
                home_occurrence,
                binding: Some(binding),
                publication: Some(StockPublication {
                    path: home.join(path),
                    device: lock.0,
                    inode: lock.1,
                }),
                stopped: false,
                owned_scratch: Some(fingerprint),
                moving: false,
                done: false,
            }
        }

        fn publish(&self, owner: &Owner, runtime_active: bool) -> CutexSessionStore {
            let _pin = files::pin_storage_state(&self.0).unwrap();
            save(&self.0, owner, true).unwrap();
            let mut store = CutexSessionStore::default();
            let mut record = CutexSessionRecord::new(
                owner.session.clone(),
                None,
                "stock temp fixture".into(),
                self.0.to_string_lossy().into(),
                None,
            )
            .unwrap();
            record.runtime_generation = owner.generation;
            if runtime_active {
                record.app_server_runtime = owner.binding.clone();
            }
            store.sessions.insert(owner.session.clone(), record);
            store.native_stop_receipts.insert(
                owner.session.clone(),
                NativeStopReceipt {
                    native_id: None,
                    generation: owner.generation,
                    binding: owner.binding.clone(),
                },
            );
            crate::session::store::save_cutex_session_store_to_path(
                &self.0.join("cutex-sessions.json"),
                &store,
            )
            .unwrap();
            store
        }
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn published_ingress_reconnects_after_ownership_record_is_lost() {
        use serde_json::json;

        let fixture = Fixture::new();
        let home = &fixture.0;
        let owner = fixture.owner();
        let runtime = Path::new(&owner.binding.as_ref().unwrap().runtime_dir);
        let receipt: StockRuntimeReceipt = serde_json::from_value(json!({
            "action_id":"stock-temp-reconnect",
            "review":{
                "subject":{
                    "cutex_session_id":owner.session,"formal_name":"fixture",
                    "durable_sha256":"a".repeat(64),"authority_sha256":"a".repeat(64),
                    "current_project_id":null,"revision":1,"runtime_generation":6
                },
                "contract":{
                    "version":2,"native_id":"2de32ab1-6e84-42bd-86d1-15a62ece9c31",
                    "native_home":home,"bundle_manifest":home.join("manifest"),
                    "bundle_sha256":"b".repeat(64)
                },
                "configuration":{
                    "profile_name":"alpha","profile_id":"private-profile","inherited":false,
                    "profile_sha256":"c".repeat(64),"account_sha256":"d".repeat(64),
                    "model":"private-model","model_provider":"private",
                    "provider":{"name":"private","base_url":"http://127.0.0.1:1/v1",
                        "wire_api":"responses","requires_openai_auth":false,"supports_websockets":false},
                    "sandbox":"read-only","approval":"on-request"
                },
                "restart":true
            },
            "stage":"ready","claim_id":owner.claim,"runtime_agent_id":"stock.fixture",
            "expected_generation":owner.generation,"binding":owner.binding,
            "publication":owner.publication,"error":null,"updated_at":"2026-11-24T00:00:00Z"
        })).unwrap();
        let scratch = home.join(base(&owner.directory).join("scratch"));
        fs::remove_file(scratch.join(INGRESS)).unwrap();
        let expected = ExternalInputBinding::from_review(&receipt);
        expected.stage(&scratch).unwrap();
        assert_eq!(
            ingress_directory_at(home, runtime, &receipt).unwrap(),
            scratch
        );
        assert!(!home.join("runtime/storage/storage.sqlite3").exists());

        fixture.publish(&owner, true);
        assert_eq!(
            ingress_directory_at(home, runtime, &receipt).unwrap(),
            scratch
        );

        // Rebuilding the database leaves an empty owner table.
        state::database(home)
            .unwrap()
            .execute(
                "DELETE FROM stock_temp_owners WHERE id=?1",
                [&owner.directory],
            )
            .unwrap();
        assert_eq!(
            ingress_directory_at(home, runtime, &receipt).unwrap(),
            scratch
        );
        assert!(load(home, &owner.directory).unwrap().is_none());
        assert!(prepare(home, &base(&owner.directory).join("shell")).is_err());

        // A private but stale binding cannot authenticate a different launch.
        let mut wrong_receipt = receipt.clone();
        wrong_receipt.expected_generation += 1;
        assert!(ingress_directory_at(home, runtime, &wrong_receipt).is_err());
        wrong_receipt = receipt.clone();
        wrong_receipt
            .binding
            .as_mut()
            .unwrap()
            .runtime_dir
            .push_str("-unrelated");
        assert!(ingress_directory_at(home, runtime, &wrong_receipt).is_err());

        // A pre-upgrade launch has only the old runtime-dir ingress file.
        fs::remove_file(scratch.join(INGRESS)).unwrap();
        fs::remove_dir(&scratch).unwrap();
        files::new_stock_directory(
            home,
            &Path::new("runtime/app-server").join(&owner.directory),
        )
        .unwrap();
        expected.stage(runtime).unwrap();
        assert_eq!(
            ingress_directory_at(home, runtime, &receipt).unwrap(),
            runtime
        );
    }

    #[test]
    fn owner_preview_reports_legacy_scratch_as_unknown() {
        let fixture = Fixture::new();
        let home = &fixture.0;
        let old = Path::new(ROOT).join("old-browser");
        files::new_stock_directory(home, &old).unwrap();
        fs::write(
            home.join(&old).join("profile"),
            b"legacy potentially valuable",
        )
        .unwrap();
        let result = super::super::storage_cleanup::preview(
            home,
            serde_json::json!({"action":"stock-tmp"}),
            serde_json::json!({"principal":"owner","clientName":"fixture","deviceId":null}),
        )
        .unwrap();
        let item = &result["items"][0];
        assert_eq!(item["code"], "stock_temp_unknown");
        assert_eq!(item["blockingReason"], "stock_temp_unknown");
        assert!(item.get("sessionId").is_none());
        assert!(item.get("generation").is_none());
        assert_eq!(item["eligible"], false);
        assert_eq!(item["bytes"], b"legacy potentially valuable".len());
        assert_eq!(result["freeableBytes"], 0);
        assert!(home.join(old).exists());
    }

    fn pages(home: &Path, budget: Duration) -> Vec<serde_json::Value> {
        let mut pages: Vec<serde_json::Value> = Vec::new();
        loop {
            let mut request = serde_json::json!({"action":"stock-tmp"});
            if let Some(cursor) = pages.last().map(|page| page["nextCursor"].clone()) {
                if cursor.is_null() {
                    return pages;
                }
                request["cursor"] = cursor;
            }
            let page = super::super::storage_cleanup::preview_with_limits(
                home,
                request,
                serde_json::json!({"principal":"owner","clientName":"desktop","deviceId":null}),
                budget,
                10_000,
            )
            .unwrap();
            super::super::schema_export::assert_valid("storage-cleanup", "preview", &page);
            assert_eq!(page["complete"], pages.is_empty() && page["nextCursor"].is_null());
            assert!(page["items"].as_array().unwrap().len() <= 800);
            pages.push(page);
            assert!(pages.len() < 40, "the preview does not advance");
        }
    }

    fn paths(pages: &[serde_json::Value]) -> Vec<String> {
        pages
            .iter()
            .flat_map(|page| page["items"].as_array().unwrap())
            .map(|item| item["path"].as_str().unwrap().to_owned())
            .collect()
    }

    #[test]
    fn preview_offers_removable_data_first_and_pages_through_the_rest() {
        let fixture = Fixture::new();
        let home = &fixture.0;
        let stopped = fixture.owner();
        fixture.publish(&stopped, false);
        // Launches without stop evidence that sort before the stopped one,
        // and older data of unknown ownership.
        let mut expected = vec![shell_label(&stopped)];
        let mut db = state::database(home).unwrap();
        let transaction = db.transaction().unwrap();
        for index in 0..805u32 {
            let mut held = stopped.clone();
            held.directory = format!("{index:012x}");
            held.scratch = None;
            held.binding = None;
            let label = shell_label(&held);
            fs::create_dir_all(home.join(&label)).unwrap();
            held.shell = Some(files::stock_directory_identity(home, &label).unwrap());
            transaction
                .execute(
                    "INSERT INTO stock_temp_owners(id,value) VALUES(?1,?2)",
                    params![held.directory, serde_json::to_string(&held).unwrap()],
                )
                .unwrap();
            expected.push(label);
        }
        transaction.commit().unwrap();
        for index in 0..30 {
            let old = Path::new(ROOT).join(format!("old-{index:02}"));
            files::new_stock_directory(home, &old).unwrap();
            expected.push(old);
        }
        let unrecorded = Path::new(ROOT).join(MANAGED).join("unrecorded");
        fs::create_dir(home.join(&unrecorded)).unwrap();
        expected.push(unrecorded);

        let pages = pages(home, Duration::from_secs(60));
        assert_eq!(pages.len(), 2);
        assert_eq!(pages[0]["partialReason"], "item_limit");
        assert_eq!(pages[0]["moreEligible"], false);
        // A selected path is found wherever it is in the listing.
        let late = "runtime/stock-tmp/old-29";
        let chosen = super::super::storage_cleanup::preview_with_limits(
            home,
            serde_json::json!({"action":"stock-tmp","items":[late]}),
            serde_json::json!({}),
            Duration::from_secs(60),
            10_000,
        )
        .unwrap();
        assert_eq!(chosen["items"].as_array().unwrap().len(), 1);
        assert_eq!(chosen["items"][0]["path"], late);
        assert_eq!(chosen["complete"], true);
        // Linux also asks the systemd user manager whether the runtime's scope
        // is empty. Tests may not reach it, so whether the stopped entry can be
        // removed (and its place in the order) is not fixed there.
        #[cfg(windows)]
        {
            let first = &pages[0]["items"][0];
            assert_eq!(first["path"], shell_label(&stopped).to_string_lossy().replace('\\', "/"));
            assert_eq!(first["eligible"], true, "{first}");
        }
        let mut listed = paths(&pages);
        let mut expected: Vec<_> = expected
            .iter()
            .map(|path| path.to_string_lossy().replace('\\', "/"))
            .collect();
        listed.sort();
        expected.sort();
        assert_eq!(listed, expected);
    }

    #[test]
    fn preview_without_time_left_still_advances_through_every_item() {
        let fixture = Fixture::new();
        let home = &fixture.0;
        let stopped = fixture.owner();
        fixture.publish(&stopped, false);
        for index in 0..5 {
            files::new_stock_directory(home, &Path::new(ROOT).join(format!("old-{index}"))).unwrap();
        }
        let pages = pages(home, Duration::ZERO);
        assert!(pages.len() > 1);
        assert_eq!(pages[0]["partialReason"], "time_budget");
        let mut listed = paths(&pages);
        listed.sort();
        listed.dedup();
        assert_eq!(listed.len(), 6);
        // Not fixed on Linux, see the test above.
        #[cfg(windows)]
        assert!(pages[0]["items"][0]["eligible"] == true && pages[0]["items"][0]["bytes"] != 0);
        let preview = |request| {
            super::super::storage_cleanup::preview(home, request, serde_json::json!({}))
        };
        assert!(preview(serde_json::json!({"action":"stock-tmp","cursor":"elsewhere:x"})).is_err());
        assert!(preview(serde_json::json!({"action":"old-logs","cursor":"other:x"})).is_err());
    }

    #[test]
    fn stock_temp_preview_exposes_recorded_owner_and_final_blocking_code() {
        let fixture = Fixture::new();
        let owner = fixture.owner();
        fixture.publish(&owner, true);
        let preview = || {
            super::super::storage_cleanup::preview(
                &fixture.0,
                serde_json::json!({"action":"stock-tmp"}),
                serde_json::json!({"principal":"owner","clientName":"fixture","deviceId":null}),
            )
            .unwrap()
        };
        let held = preview();
        let item = &held["items"][0];
        assert_eq!(item["eligible"], false);
        assert_eq!(item["sessionId"], owner.session);
        assert_eq!(item["generation"], owner.generation);
        assert_eq!(item["blockingReason"], "stock_temp_held");
        assert_eq!(item["blockingReason"], item["code"]);
        assert!(item["reason"]
            .as_str()
            .unwrap()
            .contains("no complete stop or holder evidence"));

        let shell = base(&owner.directory).join("shell");
        let source = fixture.0.join(&shell);
        fs::rename(&source, source.with_extension("prior")).unwrap();
        files::new_stock_directory(&fixture.0, &shell).unwrap();
        let replaced = preview();
        let item = &replaced["items"][0];
        assert_eq!(item["sessionId"], owner.session);
        assert_eq!(item["generation"], owner.generation);
        assert_eq!(item["blockingReason"], "stock_temp_replaced");
        assert_eq!(item["code"], "stock_temp_replaced");
    }

    #[test]
    fn pending_and_same_generation_claims_are_protected() {
        let fixture = Fixture::new();
        let owner = fixture.owner();
        let mut store = fixture.publish(&owner, true);
        assert!(!stopped_occurrence(
            &owner,
            store.sessions.get(&owner.session).unwrap(),
            store.native_stop_receipts.get(&owner.session)
        ));
        let record = store.sessions.get_mut(&owner.session).unwrap();
        record.app_server_runtime = None;
        record.pending_launch_id = Some("another launch".into());
        assert!(!stopped_occurrence(
            &owner,
            store.sessions.get(&owner.session).unwrap(),
            store.native_stop_receipts.get(&owner.session)
        ));
        let record = store.sessions.get_mut(&owner.session).unwrap();
        record.pending_launch_id = None;
        assert!(stopped_occurrence(
            &owner,
            store.sessions.get(&owner.session).unwrap(),
            store.native_stop_receipts.get(&owner.session)
        ));
        let record = store.sessions.get_mut(&owner.session).unwrap();
        record.runtime_generation += 1;
        record.app_server_launch_claim_id = Some("new claim".into());
        assert_ne!(
            record.app_server_launch_claim_id.as_deref(),
            Some(owner.claim.as_str())
        );
        assert!(stopped_occurrence(
            &owner,
            store.sessions.get(&owner.session).unwrap(),
            store.native_stop_receipts.get(&owner.session)
        ));
    }

    #[cfg(any(windows, target_os = "linux"))]
    #[test]
    fn exact_pid_is_live_but_reused_pid_is_not_the_old_owner() {
        let fixture = Fixture::new();
        let mut owner = fixture.owner();
        let binding = owner.binding.as_mut().unwrap();
        assert!(original_pid_is_gone(binding).unwrap());
        binding.started_at = crate::platform::process::process_started_at(binding.pid)
            .unwrap()
            .to_rfc3339();
        assert!(!original_pid_is_gone(binding).unwrap());
    }

    #[test]
    fn replaced_claim_and_directory_are_rejected() {
        let fixture = Fixture::new();
        let owner = fixture.owner();
        let publication = owner.publication.as_ref().unwrap();
        let relative = publication.path.strip_prefix(&fixture.0).unwrap();
        let old = publication.path.with_extension("previous");
        fs::rename(&publication.path, &old).unwrap();
        files::test_stock_claim(&fixture.0, relative, b"new inode").unwrap();
        assert!(files::stock_claim_file(
            &fixture.0,
            relative,
            (publication.device, publication.inode)
        )
        .is_err());
        let shell = base(&owner.directory).join("shell");
        fs::rename(
            fixture.0.join(&shell),
            fixture.0.join(&shell).with_extension("previous"),
        )
        .unwrap();
        assert_ne!(
            Some(files::new_stock_directory(&fixture.0, &shell).unwrap()),
            owner.shell
        );
    }

    #[cfg(any(windows, unix))]
    #[test]
    fn an_open_scratch_handle_or_lease_is_protected() {
        let fixture = Fixture::new();
        let owner = fixture.owner();
        let file = base(&owner.directory).join("scratch").join(INGRESS);
        let id = owner
            .owned_scratch
            .as_ref()
            .unwrap()
            .entry_identity(INGRESS)
            .unwrap();
        let mut options = fs::OpenOptions::new();
        options.read(true);
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            options.share_mode(1 | 4);
        }
        let reader = options.open(fixture.0.join(&file)).unwrap();
        #[cfg(unix)]
        fs2::FileExt::lock_shared(&reader).unwrap();
        assert!(files::lock_stock_scratch(&fixture.0, &file, id).is_err());
        drop(reader);
        assert!(files::lock_stock_scratch(&fixture.0, &file, id)
            .unwrap()
            .is_some());
    }

    #[cfg(unix)]
    #[test]
    fn directory_link_cannot_claim_an_occurrence() {
        let fixture = Fixture::new();
        let owner = fixture.owner();
        let path = base(&owner.directory).join("shell");
        let shell = fixture.0.join(&path);
        let target = shell.with_extension("target");
        fs::rename(&shell, &target).unwrap();
        std::os::unix::fs::symlink(&target, &shell).unwrap();
        assert!(files::stock_directory_identity(&fixture.0, &path).is_err());
        assert!(target.join("browser-data").is_file());
    }

    #[cfg(windows)]
    #[test]
    fn junction_cannot_claim_an_occurrence() {
        let fixture = Fixture::new();
        let owner = fixture.owner();
        let relative = base(&owner.directory).join("shell");
        let shell = fixture.0.join(&relative);
        let target = shell.with_extension("target");
        fs::rename(&shell, &target).unwrap();
        let output = std::process::Command::new("cmd.exe")
            .arg("/c")
            .arg("mklink")
            .arg("/J")
            .arg(&shell)
            .arg(&target)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(files::stock_directory_identity(&fixture.0, &relative).is_err());
        assert!(target.join("browser-data").is_file());
    }

    #[cfg(windows)]
    #[test]
    fn active_job_keeps_scratch_and_resume_after_rename_keeps_shell() {
        use std::{os::windows::process::CommandExt, process::Command};
        use windows_sys::Win32::System::Threading::CREATE_SUSPENDED;
        let fixture = Fixture::new();
        let mut owner = fixture.owner();
        fixture.publish(&owner, false);
        let publication = owner.publication.as_ref().unwrap();
        let job_name = format!(
            "Global\\CutexRuntime-{:016x}{:016x}",
            publication.device, publication.inode
        );
        let job = crate::platform::windows_job::create_agent_job(&job_name).unwrap();
        let exe = PathBuf::from(std::env::var_os("SystemRoot").unwrap())
            .join("System32/WindowsPowerShell/v1.0/powershell.exe");
        let mut child = Command::new(exe)
            .args(["-NoProfile", "-Command", "Start-Sleep 60"])
            .creation_flags(CREATE_SUSPENDED)
            .spawn()
            .unwrap();
        let adopted = crate::platform::windows_job::adopt_suspended_child(&job, &child);
        if let Err(error) = adopted {
            let _ = child.kill();
            let _ = child.wait();
            panic!("private Job Object fixture failed: {error}");
        }
        let refused = reclaim(&fixture.0, &mut owner);
        crate::platform::windows_job::terminate_job(&job).unwrap();
        child.wait().unwrap();
        assert!(
            crate::platform::windows_job::wait_for_job_empty(&job, Duration::from_secs(5)).unwrap()
        );
        assert!(refused
            .unwrap_err()
            .to_string()
            .contains("Job Object is populated"));

        let scratch_path = base(&owner.directory).join("scratch");
        let expected = owner.owned_scratch.as_ref().unwrap();
        owner.moving = true;
        save(&fixture.0, &owner, false).unwrap();
        let prepared = files::prepare_rename(
            &fixture.0,
            &scratch_path,
            &owner.claim,
            &owner.claim,
            expected,
        )
        .unwrap()
        .unwrap();
        assert!(matches!(
            files::rename_prepared(prepared, Instant::now() + Duration::from_secs(5)).unwrap(),
            files::MoveOutcome::Moved { .. }
        ));
        drop(owner);
        drain(&fixture.0).unwrap();
        assert!(!fixture.0.join(scratch_path).exists());
        let owner = owner_page(&fixture.0, "", 4).unwrap().pop().unwrap();
        assert!(owner.done);
        assert!(fixture
            .0
            .join(base(&owner.directory).join("shell/browser-data"))
            .is_file());
        assert!(prepare(&fixture.0, &base(&owner.directory).join("shell")).is_ok());
        let preview = super::super::storage_cleanup::preview(
            &fixture.0,
            serde_json::json!({"action":"stock-tmp"}),
            serde_json::json!({"principal":"owner","clientName":"fixture","deviceId":null}),
        )
        .unwrap();
        let item = &preview["items"][0];
        assert_eq!(item["eligible"], true);
        assert_eq!(item["sessionId"], owner.session);
        assert_eq!(item["generation"], owner.generation);
        assert_eq!(item["code"], "stock_temp_stopped");
        assert!(item.get("blockingReason").is_none());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn external_stock_temp_cleanup_requires_receipt_stop_and_released_lease() {
        use serde_json::json;
        use super::super::{storage_cleanup, storage_cleanup_state, storage_directories};

        let fixture = Fixture::new();
        let home = &fixture.0;
        let external = Fixture::new();
        let root = external.0.join("external");
        let root_id = storage_directories::configure_temp_for_test(home, &root);
        let mut owner = fixture.owner();
        let relative = Path::new("occurrences").join(&owner.directory).join("shell");
        owner.shell = Some(files::new_stock_directory(&root, &relative).unwrap());
        owner.external_shell_root = Some(root_id.clone());
        let shell = root.join(&relative);
        fs::write(shell.join("owned"), b"stock file").unwrap();
        let unknown = Path::new("occurrences/unrecorded/shell");
        files::new_stock_directory(&root, unknown).unwrap();
        let mut sessions = fixture.publish(&owner, true);
        // Old ownership receipts survive shell cleanup and may precede the
        // current launch in more than one page.
        let mut db = storage_cleanup_state::database(home).unwrap();
        let transaction = db.transaction().unwrap();
        for index in 0..810u32 {
            let mut history = owner.clone();
            history.directory = format!("{index:012x}");
            history.shell = None;
            history.scratch = None;
            history.done = true;
            transaction.execute(
                "INSERT INTO stock_temp_owners(id,value) VALUES(?1,?2)",
                params![history.directory, serde_json::to_string(&history).unwrap()],
            ).unwrap();
        }
        transaction.commit().unwrap();
        let actor = json!({"principal":"owner","clientName":"desktop","deviceId":null});
        let label = shell_label(&owner);
        let preview = || {
            let plan = storage_cleanup::preview(home, json!({"action":"stock-tmp"}), actor.clone()).unwrap();
            let items = plan["items"].as_array().unwrap();
            assert_eq!(items.len(), 1, "{plan}");
            assert_eq!(items[0]["path"], label.to_string_lossy().as_ref());
            assert_eq!(items[0]["rootId"], root_id);
            plan
        };
        assert_eq!(preview()["items"][0]["eligible"], false);
        let marker = root.join(".cutex-storage-root-v1.json");
        let parked = external.0.join("marker");
        fs::rename(&marker, &parked).unwrap();
        let unavailable = preview();
        assert_eq!(unavailable["items"][0]["code"], "stock_temp_root_unavailable");
        assert!(shell.join("owned").is_file());
        fs::rename(&parked, &marker).unwrap();
        sessions.sessions.get_mut(&owner.session).unwrap().app_server_runtime = None;
        crate::session::store::save_cutex_session_store_to_path(&home.join("cutex-sessions.json"), &sessions).unwrap();
        let publication = owner.publication.as_ref().unwrap();
        let lease = files::stock_claim_file(
            home,
            Path::new("runtime/stock-claims").join(format!("{}.lock", owner.claim)).as_path(),
            (publication.device, publication.inode),
        ).unwrap();
        fs2::FileExt::try_lock_exclusive(&lease).unwrap();
        assert_eq!(preview()["items"][0]["eligible"], false);
        drop(lease);

        if crate::config::env::var_os("CUTEX_STOCK_TEMP_SCOPE_TEST").is_none() {
            return;
        }
        let scope = crate::runtime::process_scope::LinuxRuntimeScope::new(
            &owner.session, "stock", Path::new(&owner.binding.as_ref().unwrap().runtime_dir),
        );
        let mut child = std::process::Command::new("systemd-run")
            .args(["--user", "--scope", "--quiet", "--unit", scope.unit(), "/bin/sleep", "20"])
            .spawn().unwrap();
        let deadline = Instant::now() + Duration::from_secs(8);
        while !scope.is_empty().is_ok_and(|empty| !empty) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(25));
        }
        let populated = scope.is_empty().is_ok_and(|empty| !empty);
        let refused = prepare(home, &label);
        scope.terminate(true).unwrap();
        child.wait().unwrap();
        assert!(populated);
        assert!(refused.err().unwrap().to_string().contains("Linux scope is populated"));

        let plan = preview();
        assert_eq!(plan["items"][0]["eligible"], true, "{plan}");
        assert_eq!(plan["items"][0]["absolutePath"], shell.to_string_lossy().as_ref());
        assert!(plan["items"][0].get("externalRootIdentity").is_none());
        let run = storage_cleanup::execute(home, json!({
            "requestId":uuid::Uuid::new_v4().to_string(),
            "previewId":plan["previewId"],"items":[plan["items"][0]["id"]],"confirmed":true,"confirmText":"删除",
        }), actor).unwrap();
        let id = run["runId"].as_str().unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let receipt = storage_cleanup_state::run(home, id).unwrap().unwrap();
            if receipt["state"] != "running" {
                assert_eq!(receipt["state"], "completed", "{receipt}");
                assert_eq!(receipt["freedBytes"], 10, "{receipt}");
                break;
            }
            assert!(Instant::now() < deadline, "{receipt}");
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(!shell.parent().unwrap().exists());
        assert!(!root.join("runtime/storage/trash").join(id).exists());
        assert!(root.join(unknown).is_dir());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn live_systemd_scope_keeps_scratch() {
        if crate::config::env::var_os("CUTEX_STOCK_TEMP_SCOPE_TEST").is_none() {
            eprintln!("real scope test requires CUTEX_STOCK_TEMP_SCOPE_TEST");
            return;
        }
        let fixture = Fixture::new();
        let mut owner = fixture.owner();
        fixture.publish(&owner, false);
        let binding = owner.binding.as_ref().unwrap();
        let scope = crate::runtime::process_scope::LinuxRuntimeScope::new(
            &owner.session,
            "stock",
            Path::new(&binding.runtime_dir),
        );
        let mut child = std::process::Command::new("systemd-run")
            .args([
                "--user",
                "--scope",
                "--quiet",
                "--unit",
                scope.unit(),
                "/bin/sleep",
                "20",
            ])
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(8);
        while !scope.is_empty().is_ok_and(|empty| !empty) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(25));
        }
        let refused = reclaim(&fixture.0, &mut owner);
        scope.terminate(true).unwrap();
        child.wait().unwrap();
        assert!(refused
            .unwrap_err()
            .to_string()
            .contains("Linux scope is populated"));
        assert_eq!(reclaim(&fixture.0, &mut owner).unwrap(), Some(11));
        assert!(fixture
            .0
            .join(base(&owner.directory).join("shell/browser-data"))
            .is_file());
    }
}

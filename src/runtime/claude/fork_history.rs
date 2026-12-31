//! Transfer an already-created native Claude fork between accounts of the same provider.
//! Only projects/<one slug>/<UUID>.jsonl and that UUID's optional history directory are copied.
//! The caller holds the session mutation lease and must not resume the target until this succeeds.
//! Source files (including the SDK's new-fork backup) are never written, renamed or deleted.
use std::ffi::{OsStr, OsString};
use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use anyhow::{ensure, Context};
use sha2::{Digest, Sha256};

pub(crate) mod account_files;

#[derive(Debug, Clone)]
pub struct CopiedForkHistory {
    pub source_transcript: PathBuf,
    pub target_transcript: PathBuf,
    pub total_bytes: u64,
    pub files: u64,
}

fn validate_id(id: &str) -> anyhow::Result<()> {
    let uuid = uuid::Uuid::parse_str(id).context("native Claude session id must be a UUID")?;
    ensure!(
        id == uuid.hyphenated().to_string(),
        "native Claude session id must be a lowercase hyphenated UUID"
    );
    Ok(())
}

fn leaf(name: &OsStr) -> io::Result<()> {
    let text = name
        .to_str()
        .ok_or_else(|| io::Error::other("native history name is not Unicode"))?;
    let mut components = Path::new(name).components();
    if text.is_empty()
        || matches!(text, "." | "..")
        || text.ends_with(['.', ' '])
        || text.contains(['/', '\\', ':', '\0'])
        || !matches!(components.next(), Some(Component::Normal(_)))
        || components.next().is_some()
    {
        return Err(io::Error::other("unsafe native history path component"));
    }
    Ok(())
}

fn credential_name(name: &OsStr) -> bool {
    let name = name.to_string_lossy().to_ascii_lowercase();
    matches!(
        name.as_str(),
        "auth.json"
            | "accounts.json"
            | "config.json"
            | ".claude.json"
            | "claude-api-account.json"
            | "credentials.json"
            | ".credentials.json"
            | "tokens.json"
            | "token.json"
            | ".env"
            | "id_rsa"
            | "id_ed25519"
    ) || name.ends_with(".pem")
        || name.ends_with(".key")
        || name.starts_with(".env.")
}

/// Locate exactly one native transcript without entering other account directories or following links.
/// None is not proof of an empty history: only the adapter's empty-fork receipt can authorize that.
pub fn locate_fork_transcript(home: &Path, native_id: &str) -> anyhow::Result<Option<PathBuf>> {
    validate_id(native_id)?;
    let home = Dir::absolute(home)?;
    let projects = match home.directory(OsStr::new("projects")) {
        Ok(dir) => dir,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let filename = OsString::from(format!("{native_id}.jsonl"));
    let mut found = None;
    for slug in projects.entries()? {
        match projects.kind(&slug)? {
            Kind::Directory => {
                let project = projects.directory(&slug)?;
                match project.kind(&filename) {
                    Ok(Kind::File) => {
                        ensure!(
                            found.is_none(),
                            "native Claude fork UUID is ambiguous between project directories"
                        );
                        found = Some(project.path.join(&filename));
                    }
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Ok(_) => anyhow::bail!("native Claude transcript is not a regular file"),
                    Err(error) => return Err(error.into()),
                }
            }
            Kind::Link => anyhow::bail!("linked Claude project directories are not allowed"),
            _ => {}
        }
    }
    Ok(found)
}

/// One native entry a session deletion moves aside, relative to its account home.
#[derive(Debug, Clone)]
struct HistoryEntry {
    relative: PathBuf,
    kind: Kind,
}

/// A session's native Claude data inside one account home, for every native id the session
/// used (reverts and account switches replace the id and leave the older copies in place):
/// transcripts and sidecars, `tasks/<id>` and `file-history/<id>`, and the account-switch
/// copies Cutex retained (or prepared) for it. Files shared by several sessions, such as
/// `history.jsonl`, stay in place.
#[derive(Debug)]
pub struct SessionDeleteHistory {
    home: PathBuf,
    #[cfg(windows)]
    _native_pin: Option<NativeAccountPin>,
    /// The current native id's transcript in this account, if it has one.
    pub transcript: Option<PathBuf>,
    entries: Vec<HistoryEntry>,
}

impl SessionDeleteHistory {
    pub fn home(&self) -> &Path {
        &self.home
    }

    /// Entries relative to `home()`, in move order.
    pub fn relative_paths(&self) -> impl Iterator<Item = &Path> {
        self.entries.iter().map(|entry| entry.relative.as_path())
    }

    pub fn paths(&self) -> impl Iterator<Item = PathBuf> + '_ {
        self.entries.iter().map(|entry| self.home.join(&entry.relative))
    }

    pub fn move_aside(&self, destination: &Path) -> anyhow::Result<()> {
        move_history_aside(std::slice::from_ref(self), destination).map(drop)
    }

    /// Each moved entry's original path and its path below the recovery directory.
    pub fn recovery_map(&self) -> Vec<(PathBuf, PathBuf)> {
        let key = PathBuf::from(self.account_key());
        self.entries
            .iter()
            .map(|entry| (self.home.join(&entry.relative), key.join(&entry.relative)))
            .collect()
    }

    pub fn recovery_transcript(&self) -> anyhow::Result<Option<PathBuf>> {
        self.transcript
            .as_ref()
            .map(|transcript| Ok(PathBuf::from(self.account_key()).join(transcript.strip_prefix(&self.home)?)))
            .transpose()
    }

    /// Recovery moves are renames. Refuse an account directory on another volume than
    /// `recovery_root` (or its nearest existing ancestor) before anything moves.
    pub fn ensure_same_volume(&self, recovery_root: &Path) -> anyhow::Result<()> {
        let mut existing = recovery_root;
        while !existing.try_exists()? {
            existing = existing.parent().context("recovery directory has no existing ancestor")?;
        }
        let recovery = volume(&Dir::absolute(existing)?.file)?;
        let root = Dir::absolute(&self.home)?;
        for entry in &self.entries {
            let (source, _) = pin_parent(&root, &entry.relative)?;
            ensure!(volume(&source.file)? == recovery, cross_volume(&self.home.join(&entry.relative), recovery_root));
        }
        Ok(())
    }

    fn account_key(&self) -> String {
        format!("{:x}", Sha256::digest(self.home.as_os_str().as_encoded_bytes()))
    }
}

fn cross_volume(path: &Path, recovery: &Path) -> String {
    format!(
        "Claude history {} is on a different volume from the recovery directory {}; deleting it \
         would need a copy across volumes, which is not supported, so nothing was moved. Keep \
         the Claude account directory on the same volume as the cutex directory to delete this session",
        path.display(),
        recovery.display()
    )
}

fn volume(file: &File) -> io::Result<u64> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(file.metadata()?.dev())
    }
    #[cfg(windows)]
    {
        crate::platform::private_fs::identity(file).map(|identity| identity.volume).map_err(io::Error::other)
    }
}

/// Keep both spellings fixed from inventory through the handle-relative moves.
#[cfg(windows)]
#[derive(Debug)]
struct NativeAccountPin {
    _profile: crate::config::paths::windows::ManagedRoot,
    _account: File,
}

/// Only the exact native default below the independently selected user profile
/// can use a profile junction. A deployment can also name an arbitrary external
/// home, so its "default" status alone cannot authorize following links.
#[cfg(windows)]
fn external_delete_home(
    requested: &Path,
    profile: Option<&Path>,
) -> anyhow::Result<Option<(PathBuf, Option<NativeAccountPin>)>> {
    use crate::config::paths::windows::{spelling, ManagedRoot};
    use crate::platform::private_fs::{
        hold_direct_directory, hold_owned_directory, hold_owned_junction, identity, PrivateFsError,
    };
    let home = spelling(requested)?;
    let strict = || -> anyhow::Result<_> {
        match Dir::absolute(&home) {
            Ok(_) => Ok(Some((home.clone(), None))),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    };
    let Some(profile) = profile else { return strict() };
    let profile = spelling(profile)?;
    if home != profile.join(".claude") {
        return strict();
    }

    // Inspect each ancestor without following it. Authorize junctions only,
    // and retain the handles while ManagedRoot binds the two directory IDs.
    let mut held = Vec::new();
    let mut redirected = false;
    for component in profile.ancestors().collect::<Vec<_>>().into_iter().rev() {
        if component.file_name().is_none() {
            continue;
        }
        held.push(match hold_direct_directory(component) {
            Ok(file) => file,
            Err(PrivateFsError::ReparsePoint) => {
                redirected = true;
                hold_owned_junction(component)?
            }
            Err(e) => return Err(e.into()),
        });
    }
    if !redirected {
        return strict();
    }
    let profile = ManagedRoot::open(&profile)?;
    let owner = hold_owned_directory(profile.path())?;
    ensure!(identity(&owner)? == identity(&profile.duplicate()?)?, "Claude profile changed");
    let physical = profile.path().join(".claude");
    let account = match hold_owned_directory(&physical) {
        Ok(file) => file,
        Err(e) if e.io_kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let recorded = hold_owned_directory(&home)?;
    ensure!(identity(&recorded)? == identity(&account)?, "Claude account directory changed");
    Ok(Some((physical, Some(NativeAccountPin { _profile: profile, _account: account }))))
}

pub fn session_delete_history(record: &crate::session::model::CutexSessionRecord) -> anyhow::Result<Vec<SessionDeleteHistory>> {
    use crate::runtime::claude_accounts::same_path;
    let Some(session) = &record.claude_session else { return Ok(Vec::new()) };
    let state = &session.state_dir;
    #[cfg(windows)]
    let root = crate::config::paths::windows::ManagedRoot::open(&crate::config::paths::config_dir()?)?;
    #[cfg(windows)]
    let state = &root.resolve(state)?;
    let refusal = || format!(
        "cannot read the Claude account switch receipts in {}; deletion is refused so the copies they list are not left behind",
        state.display()
    );
    let binding = super::account_switch_history::LineageReceipt::open(state).with_context(refusal)?;
    let switched = super::account_switch_history::session_switch_copies(state).with_context(refusal)?;
    let mut ids = std::collections::BTreeSet::new();
    ids.extend(session.native_session_id.clone());
    ids.extend(binding.as_ref().map(|binding| binding.native_id.clone()));
    ids.extend(switched.native_ids.iter().cloned());
    ids.extend(adapter_revert_ids(state, &session.thread_id)?);
    for id in &ids {
        validate_id(id).with_context(|| format!("Claude session {} recorded native id {id:?}", record.cutex_session_id))?;
    }
    let mut homes = vec![session.deployment.claude_home.clone()];
    let lineage = binding.map(|binding| binding.homes).unwrap_or_default();
    for home in lineage.into_iter().chain(switched.homes.iter().cloned()) {
        if !homes.iter().any(|previous| same_path(previous, &home)) {
            homes.push(home);
        }
    }
    let ids: Vec<_> = ids.into_iter().collect();
    let mut history = Vec::new();
    for home in homes {
        crate::config::instance::require_inside_home(&home, "Claude history account home")?;
        let copies: Vec<_> = switched.copies.iter().filter(|copy| same_path(&copy.home, &home)).collect();
        #[cfg(windows)]
        let (home, pin) = if let Some(managed) = root.resolve_member(&home)? {
            if !managed.try_exists()? {
                continue;
            }
            (managed, None)
        } else {
            let profile = if crate::config::instance::is_isolated() {
                None
            } else {
                crate::config::paths::home_dir()
            };
            let Some(verified) = external_delete_home(&home, profile.as_deref())? else {
                continue;
            };
            verified
        };
        #[cfg(not(windows))]
        if !home.try_exists()? {
            continue;
        }
        if let Some(found) = session_home_history(home, session.native_session_id.as_deref(), &ids, &copies)? {
            #[cfg(windows)]
            let found = SessionDeleteHistory { _native_pin: pin, ..found };
            history.push(found);
        }
    }
    if !history.is_empty() {
        for id in &ids {
            check_session_history_owner(record, id)?;
        }
    }
    Ok(history)
}

/// Native ids an adapter revert replaced (the backups it keeps) or created for `thread`.
fn adapter_revert_ids(state_dir: &Path, thread: &str) -> anyhow::Result<Vec<String>> {
    use rusqlite::{Connection, OpenFlags};
    let path = state_dir.join("state.sqlite3");
    if !path.try_exists()? {
        return Ok(Vec::new());
    }
    let read = || -> anyhow::Result<Vec<String>> {
        let database = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        database.busy_timeout(std::time::Duration::from_secs(5))?;
        let present: bool = database.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='session_operations')",
            [],
            |row| row.get(0),
        )?;
        if !present {
            return Ok(Vec::new());
        }
        let mut statement = database.prepare("SELECT data FROM session_operations WHERE thread_id=?1 AND kind='revert'")?;
        let rows = statement.query_map([thread], |row| row.get::<_, String>(0))?;
        let mut ids = Vec::new();
        for row in rows {
            let data: serde_json::Value = serde_json::from_str(&row?)?;
            for key in ["sourceSessionId", "nativeSessionId"] {
                if let Some(id) = data.get(key).and_then(serde_json::Value::as_str) {
                    ids.push(id.to_owned());
                }
            }
        }
        Ok(ids)
    };
    read().with_context(|| format!("read Claude revert records in {}", path.display()))
}

pub(super) fn session_home_history(
    home: PathBuf,
    current: Option<&str>,
    ids: &[String],
    copies: &[&super::account_switch_history::SwitchCopy],
) -> anyhow::Result<Option<SessionDeleteHistory>> {
    let root = Dir::absolute(&home)?;
    let mut entries = Vec::new();
    let mut current_transcript = None;
    for native_id in ids {
        validate_id(native_id)?;
        let transcript = match locate_fork_transcript(&home, native_id)? {
            Some(transcript) => Some(transcript),
            None => locate_transcriptless_history(&home, native_id)?.map(|(path, _)| path),
        };
        if let Some(transcript) = &transcript {
            let (project, slug, filename) = source_project(&home, native_id, transcript)?;
            let relative = Path::new("projects").join(slug);
            add_history_entry(&mut entries, &project, &relative, &filename.to_string_lossy(), Kind::File)?;
            add_history_entry(&mut entries, &project, &relative, native_id, Kind::Directory)?;
            if Some(native_id.as_str()) == current && project.exists(&filename)? {
                current_transcript = Some(transcript.clone());
            }
        }
    }
    for copy in copies {
        let Some(transcript) = &copy.transcript else { continue };
        let file = format!("{}.jsonl", copy.native_id);
        // The receipt built this path from its own home key, so strip that exact prefix.
        let slug = match transcript.strip_prefix(&copy.home).map(|relative| relative.components().collect::<Vec<_>>()) {
            Ok(parts) if parts.len() == 3
                && parts[0] == Component::Normal(OsStr::new("projects"))
                && parts[2] == Component::Normal(OsStr::new(&file)) => parts[1].as_os_str().to_owned(),
            _ => anyhow::bail!("Claude account switch copy {} is not projects/<slug>/{file}", transcript.display()),
        };
        let Some(project) = optional_child(&root, OsStr::new("projects"))?
            .map(|projects| optional_child(&projects, &slug))
            .transpose()?
            .flatten()
        else {
            continue;
        };
        let relative = Path::new("projects").join(&slug);
        let operation = copy.operation;
        let (transcript_name, tree_name) = if copy.prepared {
            (format!(".cutex-account-switch-{operation}.prepared-transcript"), format!(".cutex-account-switch-{operation}.prepared-history"))
        } else {
            (format!(".cutex-account-switch-{operation}.transcript"), format!(".cutex-account-switch-{operation}.history"))
        };
        add_history_entry(&mut entries, &project, &relative, &transcript_name, Kind::File)?;
        add_history_entry(&mut entries, &project, &relative, &tree_name, Kind::Directory)?;
    }
    for directory in account_files::SessionDirectory::ALL {
        let Some(parent) = optional_child(&root, directory.name())? else { continue };
        let relative = Path::new(directory.name());
        for native_id in ids {
            add_history_entry(&mut entries, &parent, relative, native_id, Kind::Directory)?;
        }
        for copy in copies {
            let operation = copy.operation;
            let name = if copy.prepared {
                format!(".cutex-account-switch-{operation}.prepared")
            } else {
                format!(".cutex-account-switch-{operation}.retained")
            };
            add_history_entry(&mut entries, &parent, relative, &name, Kind::Directory)?;
        }
    }
    Ok((!entries.is_empty()).then_some(SessionDeleteHistory {
        home,
        #[cfg(windows)]
        _native_pin: None,
        transcript: current_transcript,
        entries,
    }))
}

fn optional_child(parent: &Arc<Dir>, name: &OsStr) -> anyhow::Result<Option<Arc<Dir>>> {
    match parent.directory(name) {
        Ok(directory) => Ok(Some(directory)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Record `parent/name` when it exists with the expected type; links and other types refuse.
fn add_history_entry(entries: &mut Vec<HistoryEntry>, parent: &Dir, relative_parent: &Path, name: &str, expected: Kind) -> anyhow::Result<()> {
    match parent.kind(OsStr::new(name)) {
        Ok(kind) if kind == expected => {}
        Ok(_) => anyhow::bail!("Claude history entry {} has an unexpected type", parent.path.join(name).display()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    }
    let relative = relative_parent.join(name);
    if !entries.iter().any(|entry: &HistoryEntry| entry.relative == relative) {
        entries.push(HistoryEntry { relative, kind: expected });
    }
    Ok(())
}

fn check_session_history_owner(record: &crate::session::model::CutexSessionRecord, native_id: &str) -> anyhow::Result<()> {
    let shared = crate::session::store::with_cutex_session_store(|store| {
        store.sessions.values().any(|other| other.cutex_session_id != record.cutex_session_id
            && other.claude_session.as_ref().and_then(|session| session.native_session_id.as_deref()) == Some(native_id))
    })?;
    ensure!(!shared, "another Cutex session still references Claude native history {native_id}");
    Ok(())
}

/// Open the no-follow parent directory of `relative` below `root`.
fn pin_parent(root: &Arc<Dir>, relative: &Path) -> anyhow::Result<(Arc<Dir>, OsString)> {
    let name = relative.file_name().context("Claude history entry has no name")?.to_owned();
    let mut parent = root.clone();
    for component in relative.parent().unwrap_or(Path::new("")).components() {
        let Component::Normal(component) = component else {
            anyhow::bail!("unsafe Claude history entry {}", relative.display());
        };
        parent = parent.directory(component)?;
    }
    Ok((parent, name))
}

struct PlannedMove {
    source: Arc<Dir>,
    target: Arc<Dir>,
    name: OsString,
    identity: (u64, u64),
    kind: Kind,
}

/// History already moved into the recovery directory. A caller whose later step fails
/// puts it back with [`MovedHistory::restore`].
#[must_use]
pub struct MovedHistory {
    moved: Vec<PlannedMove>,
}

impl MovedHistory {
    pub fn restore(self) -> anyhow::Result<()> {
        restore_moves(&self.moved)
    }
}

fn restore_moves(moved: &[PlannedMove]) -> anyhow::Result<()> {
    let mut retained = Vec::new();
    for planned in moved.iter().rev() {
        if let Err(error) = planned.target.rename_entry_to(&planned.name, &planned.source, &planned.name, planned.identity, planned.kind) {
            retained.push(format!("{} ({error})", planned.target.path.join(&planned.name).display()));
        }
    }
    ensure!(retained.is_empty(), "restore failed, history retained at {}", retained.join(", "));
    Ok(())
}

#[cfg(test)]
thread_local! {
    /// Fail the move with this index, to exercise restoring the earlier ones.
    static FAIL_MOVE_AT: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

/// Move every account's entries below `destination/<account key>/`. All sources are pinned,
/// all destinations checked free and on the same volume before anything moves; a failed move
/// puts back everything moved before it, in every account.
pub fn move_history_aside(copies: &[SessionDeleteHistory], destination: &Path) -> anyhow::Result<MovedHistory> {
    let mut planned = Vec::new();
    for copy in copies {
        let root = Dir::absolute(&copy.home)?;
        let destination = destination.join(copy.account_key());
        for entry in &copy.entries {
            let (source, name) = pin_parent(&root, &entry.relative)?;
            let identity = match entry.kind {
                Kind::Directory => file_identity(&source.directory(&name)?.file)?,
                _ => file_identity(&source.read_file(&name)?)?,
            };
            let target_parent = destination.join(entry.relative.parent().unwrap_or(Path::new("")));
            std::fs::create_dir_all(&target_parent)?;
            let target = Dir::absolute(&target_parent)?;
            ensure!(!target.exists(&name)?, "Claude recovery destination already contains {}", target_parent.join(&name).display());
            ensure!(volume(&source.file)? == volume(&target.file)?, cross_volume(&copy.home.join(&entry.relative), &target_parent));
            planned.push(PlannedMove { source, target, name, identity, kind: entry.kind });
        }
    }
    for (index, step) in planned.iter().enumerate() {
        #[cfg(test)]
        let injected = FAIL_MOVE_AT.with(|at| at.get()) == Some(index);
        #[cfg(not(test))]
        let injected = false;
        let result = if injected {
            Err(io::Error::other("injected move failure"))
        } else {
            step.source.rename_entry_to(&step.name, &step.target, &step.name, step.identity, step.kind)
        };
        let Err(error) = result else { continue };
        let error = anyhow::Error::new(error).context(format!("move Claude history {}", step.source.path.join(&step.name).display()));
        return match restore_moves(&planned[..index]) {
            Ok(()) => Err(error),
            Err(restore) => Err(anyhow::anyhow!("{error:#}; {restore:#}")),
        };
    }
    Ok(MovedHistory { moved: planned })
}

/// The adapter can leave native project state before it creates a transcript.
/// Return its corresponding transcript path so retention uses the same names.
pub(crate) fn locate_transcriptless_history(home: &Path, native_id: &str) -> anyhow::Result<Option<(PathBuf, String)>> {
    validate_id(native_id)?;
    let projects = match Dir::absolute(home)?.directory(OsStr::new("projects")) {
        Ok(projects) => projects,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let tree = OsStr::new(native_id);
    let mut found = None;
    for name in projects.entries()? {
        let project = match projects.kind(&name)? {
            Kind::Directory => projects.directory(&name)?,
            Kind::Link => anyhow::bail!("linked Claude project directories are not allowed"),
            _ => continue,
        };
        if project.exists(tree)? {
            ensure!(found.is_none(), "native Claude history is ambiguous between project directories");
            found = Some((project.path.join(format!("{native_id}.jsonl")), project_tree_fingerprint(&project, tree)?));
        }
    }
    Ok(found)
}

fn project_tree_fingerprint(project: &Arc<Dir>, name: &OsStr) -> anyhow::Result<String> {
    let tree = project.directory(name)?;
    let (mut files, mut directories) = (Vec::new(), Vec::new());
    collect(&tree, Path::new(""), 0, &mut files, &mut directories, None)?;
    let mut fingerprint = Sha256::new();
    fingerprint.update(b"cutex-claude-account-project-directory/v1\0");
    fingerprint_tree(&mut fingerprint, files, directories)?;
    Ok(format!("{:x}", fingerprint.finalize()))
}

pub fn copy_fork_history(
    source_home: &Path,
    target_home: &Path,
    native_id: &str,
    source_transcript: &Path,
) -> anyhow::Result<CopiedForkHistory> {
    copy_with(
        source_home,
        target_home,
        native_id,
        source_transcript,
        &crate::config::paths::config_dir()?,
        || Ok(()),
    )
}

/// A crashed cross-account transfer may have atomically published its final
/// file before the session row committed. Never overwrite a different copy.
pub fn confirmed_fork_copy(
    source_home: &Path, target_home: &Path, native_id: &str, source: &Path,
) -> anyhow::Result<Option<u64>> {
    let Some(target) = locate_fork_transcript(target_home, native_id)? else {
        return Ok(None);
    };
    ensure!(history_fingerprint(source_home, native_id, source)?
        == history_fingerprint(target_home, native_id, &target)?,
        "an existing destination transcript differs from the completed Claude fork");
    measure_fork_history(target_home, native_id, &target).map(Some)
}

/// Measure the same selected history for a same-account fork, without modifying either account.
pub fn measure_fork_history(
    home: &Path,
    native_id: &str,
    transcript: &Path,
) -> anyhow::Result<u64> {
    let (source, _, filename) = source_project(home, native_id, transcript)?;
    let mut bytes = source.read_file(&filename)?.metadata()?.len();
    let mut planned = Vec::new();
    let mut directories = Vec::new();
    match source.directory(OsStr::new(native_id)) {
        Ok(dir) => collect(&dir, Path::new(""), 0, &mut planned, &mut directories, None)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    for (_, parent, name) in planned {
        bytes = bytes
            .checked_add(parent.read_file(&name)?.metadata()?.len())
            .context("native history byte count overflow")?;
    }
    Ok(bytes)
}

/// Fingerprint the transcript and its native session directory, using the same
/// no-follow reads and exclusions as the transfer. Each account switch can
/// compare the destination to its last recorded copy before replacing it.
pub(crate) fn history_fingerprint(
    home: &Path,
    native_id: &str,
    transcript: &Path,
) -> anyhow::Result<String> {
    let (source, _, filename) = source_project(home, native_id, transcript)?;
    history_fingerprint_at(&source, &filename, OsStr::new(native_id))
}

fn history_fingerprint_at(source: &Arc<Dir>, filename: &OsStr, tree: &OsStr) -> anyhow::Result<String> {
    let mut files = Vec::new();
    let mut directories = Vec::new();
    match source.directory(tree) {
        Ok(dir) => collect(&dir, Path::new(""), 0, &mut files, &mut directories, None)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let mut digest = Sha256::new();
    digest.update(b"cutex-claude-account-history/v1\0");
    digest.update(fingerprint_file(source.read_file(filename)?)?);
    fingerprint_tree(&mut digest, files, directories)?;
    Ok(format!("{:x}", digest.finalize()))
}

fn fingerprint_tree(digest: &mut Sha256, mut files: Vec<PlannedFile>, mut directories: Vec<PathBuf>) -> anyhow::Result<()> {
    directories.sort();
    files.sort_by(|a, b| a.0.cmp(&b.0));
    for path in directories {
        digest.update(b"directory\0");
        digest.update(path.as_os_str().as_encoded_bytes());
        digest.update(b"\0");
    }
    for (path, parent, name) in files {
        digest.update(b"file\0");
        digest.update(path.as_os_str().as_encoded_bytes());
        digest.update(b"\0");
        digest.update(fingerprint_file(parent.read_file(&name)?)?);
    }
    Ok(())
}

/// Make room for a returning session while keeping the old, verified copy.
/// The caller persists `operation` and `expected` before the first rename.
/// Replaying that receipt after interruption completes any outstanding rename.
pub(crate) fn retain_previous_history(
    home: &Path,
    native_id: &str,
    transcript: &Path,
    expected: &str,
    operation: uuid::Uuid,
) -> anyhow::Result<()> {
    let (project, _, filename) = source_project(home, native_id, transcript)?;
    let tree = OsStr::new(native_id);
    let retained_file = OsString::from(format!(".cutex-account-switch-{operation}.transcript"));
    let retained_tree = OsString::from(format!(".cutex-account-switch-{operation}.history"));
    let file_location = retained_entry(&project, &filename, &retained_file)?;
    let tree_location = retained_entry(&project, tree, &retained_tree)?;
    ensure!(
        history_fingerprint_at(&project, file_location, tree_location)? == expected,
        "destination Claude history differs from the last verified copy"
    );
    if file_location == filename.as_os_str() {
        let identity = file_identity(&project.read_file(&filename)?)?;
        project.publish_file(&filename, &retained_file, identity)?;
        project.sync()?;
    }
    if tree_location == tree && project.exists(tree)? {
        let identity = file_identity(&project.directory(tree)?.file)?;
        project.rename_entry(tree, &retained_tree, identity, Kind::Directory)?;
        project.sync()?;
    }
    Ok(())
}

pub(crate) fn remove_retained_history(
    home: &Path,
    native_id: &str,
    transcript: &Path,
    operation: uuid::Uuid,
) -> anyhow::Result<()> {
    let (project, _, _) = source_project(home, native_id, transcript)?;
    remove_retained_entry(&project, &format!(".cutex-account-switch-{operation}.transcript"), Kind::File)?;
    remove_retained_entry(&project, &format!(".cutex-account-switch-{operation}.history"), Kind::Directory)
}

pub(crate) fn retain_transcriptless_history(home: &Path, native_id: &str, transcript: &Path, expected: &str, operation: uuid::Uuid) -> anyhow::Result<()> {
    let (project, _, filename) = source_project(home, native_id, transcript)?;
    ensure!(!project.exists(&filename)?, "Claude transcript appeared before retention");
    let tree = OsStr::new(native_id);
    let retained = OsString::from(format!(".cutex-account-switch-{operation}.history"));
    let previous = retained_entry(&project, tree, &retained)?;
    ensure!(project_tree_fingerprint(&project, previous)? == expected,
        "target Claude project history changed before retention");
    if previous == tree {
        let identity = file_identity(&project.directory(tree)?.file)?;
        project.rename_entry(tree, &retained, identity, Kind::Directory)?;
        project.sync()?;
    }
    Ok(())
}

fn remove_retained_entry(parent: &Dir, name: &str, expected: Kind) -> anyhow::Result<()> {
    let path = parent.path.join(name);
    match parent.kind(OsStr::new(name)) {
        Ok(kind) => ensure!(kind == expected, "unexpected Claude retained copy type"),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    }
    match expected {
        Kind::File => fs::remove_file(path)?,
        Kind::Directory => fs::remove_dir_all(path)?,
        _ => unreachable!(),
    }
    parent.sync()?;
    Ok(())
}

fn retained_entry<'a>(project: &Dir, current: &'a OsStr, retained: &'a OsStr) -> anyhow::Result<&'a OsStr> {
    if project.exists(retained)? {
        ensure!(!project.exists(current)?, "both current and retained Claude history exist");
        Ok(retained)
    } else {
        Ok(current)
    }
}

fn prepared_names(operation: uuid::Uuid) -> (OsString, OsString) {
    (
        format!(".cutex-account-switch-{operation}.prepared-transcript").into(),
        format!(".cutex-account-switch-{operation}.prepared-history").into(),
    )
}

pub(crate) fn prepare_account_history(
    source_home: &Path,
    target_home: &Path,
    native_id: &str,
    transcript: &Path,
    operation: uuid::Uuid,
    receipt_home: &Path,
) -> anyhow::Result<(PathBuf, String)> {
    let (_, slug, filename) = source_project(source_home, native_id, transcript)?;
    let source = history_fingerprint(source_home, native_id, transcript)?;
    let names = prepared_names(operation);
    copy_to(source_home, target_home, native_id, transcript, receipt_home, Some(&names), || Ok(()))?;
    let project = Dir::absolute(target_home)?.directory(OsStr::new("projects"))?.directory(&slug)?;
    ensure!(history_fingerprint_at(&project, &names.0, &names.1)? == source,
        "prepared Claude history differs from the source session");
    Ok((project.path.join(filename), source))
}

/// The previous copy has already been retained. Publish the prepared tree
/// first, making the session visible to Claude Code only with the final rename.
pub(crate) fn publish_account_history(
    home: &Path,
    native_id: &str,
    transcript: &Path,
    operation: uuid::Uuid,
    expected: &str,
) -> anyhow::Result<()> {
    let (project, _, filename) = source_project(home, native_id, transcript)?;
    let tree = OsStr::new(native_id);
    let (prepared_file, prepared_tree) = prepared_names(operation);
    let actual_file = retained_entry(&project, &filename, &prepared_file)?;
    let actual_tree = retained_entry(&project, tree, &prepared_tree)?;
    ensure!(history_fingerprint_at(&project, actual_file, actual_tree)? == expected,
        "prepared Claude history changed before publication");
    if actual_tree == prepared_tree.as_os_str() {
        let identity = file_identity(&project.directory(actual_tree)?.file)?;
        project.rename_entry(actual_tree, tree, identity, Kind::Directory)?;
        project.sync()?;
    }
    if actual_file == prepared_file.as_os_str() {
        let identity = file_identity(&project.read_file(actual_file)?)?;
        project.publish_file(actual_file, &filename, identity)?;
        project.sync()?;
    }
    Ok(())
}

fn fingerprint_file(mut file: File) -> anyhow::Result<[u8; 32]> {
    let before = file.metadata()?;
    let mut content = Sha256::new();
    let bytes = io::copy(&mut (&mut file).take(before.len()), &mut content)?;
    let after = file.metadata()?;
    ensure!(
        bytes == before.len() && after.len() == before.len() && before.modified()? == after.modified()?,
        "native Claude history changed during verification"
    );
    Ok(content.finalize().into())
}

fn source_project(
    home: &Path,
    native_id: &str,
    transcript: &Path,
) -> anyhow::Result<(Arc<Dir>, OsString, OsString)> {
    validate_id(native_id)?;
    let relative = transcript
        .strip_prefix(home)
        .context("native transcript is outside its source account")?;
    let parts: Vec<_> = relative.components().collect();
    let filename = OsString::from(format!("{native_id}.jsonl"));
    ensure!(
        parts.len() == 3
            && parts[0] == Component::Normal(OsStr::new("projects"))
            && matches!(parts[1], Component::Normal(_))
            && parts[2] == Component::Normal(&filename),
        "native transcript must be projects/<one project slug>/<native UUID>.jsonl"
    );
    let slug = parts[1].as_os_str().to_owned();
    leaf(&slug)?;
    let source = Dir::absolute(home)?
        .directory(OsStr::new("projects"))?
        .directory(&slug)?;
    Ok((source, slug, filename))
}

fn copy_with(
    source_home: &Path,
    target_home: &Path,
    native_id: &str,
    source_transcript: &Path,
    receipt_home: &Path,
    before_publish: impl FnOnce() -> anyhow::Result<()>,
) -> anyhow::Result<CopiedForkHistory> {
    copy_to(source_home, target_home, native_id, source_transcript, receipt_home, None, before_publish)
}

fn copy_to(
    source_home: &Path,
    target_home: &Path,
    native_id: &str,
    source_transcript: &Path,
    receipt_home: &Path,
    prepared: Option<&(OsString, OsString)>,
    before_publish: impl FnOnce() -> anyhow::Result<()>,
) -> anyhow::Result<CopiedForkHistory> {
    let (source, slug, filename) = source_project(source_home, native_id, source_transcript)?;
    let (target_file_name, target_tree_name) = prepared.map_or(
        (filename.as_os_str(), OsStr::new(native_id)),
        |(file, tree)| (file.as_os_str(), tree.as_os_str()),
    );
    let mut main = source.read_file(&filename)?;
    // Preflight all optional history files before creating anything in the target account.
    let mut planned = Vec::new();
    let mut directories = Vec::new();
    let source_tree = match source.directory(OsStr::new(native_id)) {
        Ok(dir) => {
            collect(&dir, Path::new(""), 0, &mut planned, &mut directories, None)?;
            Some(dir)
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.into()),
    };
    let target = Dir::absolute(target_home)?
        .directory_or_create(OsStr::new("projects"))?
        .directory_or_create(&slug)?;
    ensure!(
        !target.exists(target_file_name)?,
        "target Claude transcript already exists; refusing to overwrite it"
    );
    // An exclusive UUID directory also reserves this transfer against another cooperating writer.
    // On failure it is retained for inspection; we never recursively delete partial user data.
    let staging_name = OsString::from(format!(".cutex-fork-{}.partial", uuid::Uuid::new_v4()));
    let staging_path = target.path.join(&staging_name);
    let target_path = target.path.join(target_file_name);
    // Persist visibility before creating any residue, including on process death.
    // This is an inspection receipt, never authority to delete external account paths.
    let receipt_path = receipt_home.join("runtime/claude/fork-copy-leftovers")
        .join(format!("{}.json", uuid::Uuid::new_v4()));
    let receipt = serde_json::json!({
        "version": 1, "kind": "claude-fork-copy", "state": "prepared",
        "nativeId": native_id, "createdAt": chrono::Utc::now().to_rfc3339(),
        "sourceBackup": source_transcript,
        "targetDirectory": target.path.join(target_tree_name),
        "stagedTranscript": staging_path, "publishedTranscript": target_path,
        "cleanup": "manual-required"
    });
    crate::config::atomic::write_private_pretty_json_atomic(&receipt_path, &receipt, "Claude fork copy inspection receipt")?;
    let target_tree = target
        .new_directory(target_tree_name)
        .with_context(|| format!("target Claude history directory already exists or cannot be reserved; inspection receipt {}", receipt_path.display()))?;
    let transfer = (|| -> anyhow::Result<CopiedForkHistory> {
        let mut staged = target
            .create_file(&staging_name)
            .context("create staged native transcript")?;
        let transcript_bytes = copy_bytes(&mut main, &mut staged)
            .context("copy and flush staged native transcript")?;
        let (history_bytes, history_files) = copy_tree(&target_tree, &planned, &directories)?;
        let total_bytes = transcript_bytes.checked_add(history_bytes).context("native history byte count overflow")?;
        before_publish()?;
        // Publish a complete transcript last by an atomic rename that cannot replace an existing
        // name. Drop the staged handle first so Windows can rename it, then check the file identity.
        let staged_identity = file_identity(&staged)?;
        drop(staged);
        target
            .publish_file(&staging_name, target_file_name, staged_identity)
            .context("publish staged native transcript without replacement")?;
        let published = target
            .read_file(target_file_name)
            .context("open published native transcript for identity verification")?;
        ensure!(
            file_identity(&published)? == staged_identity,
            "staged native history was replaced during publication"
        );
        target.sync()?;
        drop(published);
        drop(source_tree);
        Ok(CopiedForkHistory {
            source_transcript: source_transcript.into(),
            target_transcript: target_path.clone(),
            total_bytes,
            files: history_files + 1,
        })
    })();
    if transfer.is_ok() {
        // Only our own bookkeeping receipt is removed. Native history is never pruned here.
        let _ = fs::remove_file(&receipt_path);
    }
    transfer.with_context(|| format!("Claude fork history transfer failed; source backup preserved at {}; partial target directory {}; staged transcript {}; owner inspection receipt {}",
        source_transcript.display(), target_tree.path.display(), staging_path.display(), receipt_path.display()))
}

type PlannedFile = (PathBuf, Arc<Dir>, OsString);

fn copy_tree(target: &Arc<Dir>, planned: &[PlannedFile], directories: &[PathBuf]) -> anyhow::Result<(u64, u64)> {
    let mut bytes = 0u64;
    let mut files = 0u64;
    for relative in directories {
        let mut destination = target.clone();
        for component in relative.components() {
            destination = destination.directory_or_create(component.as_os_str())?;
        }
    }
    for (relative, source, name) in planned {
        let mut destination = target.clone();
        if let Some(parent_path) = relative.parent() {
            for component in parent_path.components() {
                destination = destination.directory_or_create(component.as_os_str())?;
            }
        }
        let mut input = source.read_file(name)?;
        let mut output = destination.create_file(name)?;
        bytes = bytes.checked_add(copy_bytes(&mut input, &mut output)?).context("native history byte count overflow")?;
        destination.sync()?;
        files += 1;
    }
    Ok((bytes, files))
}

fn collect(
    dir: &Arc<Dir>,
    relative: &Path,
    depth: usize,
    files: &mut Vec<PlannedFile>,
    directories: &mut Vec<PathBuf>,
    ignored_root_leaf: Option<&OsStr>,
) -> anyhow::Result<()> {
    ensure!(depth <= 64, "native history directory nesting is too deep");
    for name in dir.entries()? {
        leaf(&name)?;
        if depth == 0 && ignored_root_leaf == Some(name.as_os_str()) {
            continue;
        }
        ensure!(
            !credential_name(&name),
            "credential-like files are not allowed in native session history"
        );
        let child = relative.join(&name);
        match dir.kind(&name)? {
            Kind::Directory => {
                directories.push(child.clone());
                collect(
                    &dir.directory(&name)?,
                    &child,
                    depth + 1,
                    files,
                    directories,
                    ignored_root_leaf,
                )?;
            }
            Kind::File => files.push((child, dir.clone(), name)),
            Kind::Link | Kind::Other => {
                anyhow::bail!("native history contains a link, reparse point or special file")
            }
        }
    }
    Ok(())
}

fn copy_bytes(source: &mut File, destination: &mut File) -> anyhow::Result<u64> {
    let before = source.metadata()?;
    ensure!(before.is_file(), "native history is not a regular file");
    let bytes = io::copy(&mut (&mut *source).take(before.len()), destination)?;
    let after = source.metadata()?;
    ensure!(
        bytes == before.len()
            && after.len() == before.len()
            && before.modified()? == after.modified()?,
        "native fork history changed during copy; keep the mutation lease held"
    );
    destination.sync_all()?;
    Ok(bytes)
}

#[cfg(unix)]
fn file_identity(file: &File) -> io::Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let metadata = file.metadata()?;
    Ok((metadata.dev(), metadata.ino()))
}
#[cfg(windows)]
fn file_identity(file: &File) -> io::Result<(u64, u64)> {
    crate::platform::private_fs::identity(file)
        .map(|id| id.publication_key())
        .map_err(io::Error::other)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Directory,
    File,
    Link,
    Other,
}

/// All child operations are relative to no-follow directory descriptors. Windows permits directory
/// writes (including unrelated atomic saves), denies deletion, and never resolves children by path.
struct Dir {
    file: File,
    path: PathBuf,
    _parent: Option<Arc<Dir>>,
}

impl Dir {
    fn publish_file(&self, from: &OsStr, to: &OsStr, expected: (u64, u64)) -> io::Result<()> {
        self.rename_entry(from, to, expected, Kind::File)
    }

    fn absolute(path: &Path) -> io::Result<Arc<Self>> {
        if !path.is_absolute() {
            return Err(io::Error::other("Claude account home must be absolute"));
        }
        let mut root = PathBuf::new();
        let mut names = Vec::new();
        for c in path.components() {
            match c {
                Component::Prefix(_) | Component::RootDir => root.push(c.as_os_str()),
                Component::Normal(name) => names.push(name.to_owned()),
                _ => return Err(io::Error::other("account home contains a parent traversal")),
            }
        }
        let mut dir = Arc::new(Self {
            file: open_root(&root)?,
            path: root,
            _parent: None,
        });
        for name in names {
            dir = dir.directory(&name)?;
        }
        Ok(dir)
    }

    fn directory(self: &Arc<Self>, name: &OsStr) -> io::Result<Arc<Self>> {
        leaf(name)?;
        let file = open_directory(self, name)?;
        Ok(Arc::new(Self {
            file,
            path: self.path.join(name),
            _parent: Some(self.clone()),
        }))
    }
    fn new_directory(self: &Arc<Self>, name: &OsStr) -> io::Result<Arc<Self>> {
        leaf(name)?;
        mkdir(self, name)?;
        self.sync()?;
        self.directory(name)
    }
    fn directory_or_create(self: &Arc<Self>, name: &OsStr) -> io::Result<Arc<Self>> {
        match self.directory(name) {
            Ok(dir) => Ok(dir),
            Err(error) if error.kind() == io::ErrorKind::NotFound => match self.new_directory(name)
            {
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => self.directory(name),
                result => result,
            },
            Err(error) => Err(error),
        }
    }
    fn exists(&self, name: &OsStr) -> io::Result<bool> {
        match self.kind(name) {
            Ok(_) => Ok(true),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e),
        }
    }
    fn read_file(&self, name: &OsStr) -> io::Result<File> {
        leaf(name)?;
        open_file(self, name, false)
    }
    fn create_file(&self, name: &OsStr) -> io::Result<File> {
        leaf(name)?;
        open_file(self, name, true)
    }
    fn sync(&self) -> io::Result<()> {
        #[cfg(unix)]
        {
            self.file.sync_all()
        }
        // Directory FlushFileBuffers is not supported on all Windows filesystems. Every copied
        // file is flushed, and publication is a no-overwrite local filesystem operation.
        #[cfg(windows)]
        {
            Ok(())
        }
    }
}

#[cfg(unix)]
mod unix {
    use super::*;
    use std::ffi::{CStr, CString};
    use std::os::fd::{AsRawFd, FromRawFd};
    use std::os::unix::ffi::{OsStrExt, OsStringExt};
    use std::os::unix::fs::OpenOptionsExt;

    fn name(name: &OsStr) -> io::Result<CString> {
        CString::new(name.as_bytes()).map_err(io::Error::other)
    }
    fn file(fd: libc::c_int) -> io::Result<File> {
        if fd < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(unsafe { File::from_raw_fd(fd) })
        }
    }
    pub(super) fn open_root(path: &Path) -> io::Result<File> {
        fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(path)
    }
    pub(super) fn open_directory(dir: &Dir, child: &OsStr) -> io::Result<File> {
        file(unsafe {
            libc::openat(
                dir.file.as_raw_fd(),
                name(child)?.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            )
        })
    }
    pub(super) fn mkdir(dir: &Dir, child: &OsStr) -> io::Result<()> {
        if unsafe { libc::mkdirat(dir.file.as_raw_fd(), name(child)?.as_ptr(), 0o700) } < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
    pub(super) fn open_file(dir: &Dir, child: &OsStr, create: bool) -> io::Result<File> {
        let flags = if create {
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL
        } else {
            libc::O_RDONLY | libc::O_NONBLOCK
        };
        let file = file(unsafe {
            libc::openat(
                dir.file.as_raw_fd(),
                name(child)?.as_ptr(),
                flags | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                0o600,
            )
        })?;
        if !file.metadata()?.is_file() {
            return Err(io::Error::other("native history is not a regular file"));
        }
        Ok(file)
    }
    impl Dir {
        pub(super) fn kind(&self, child: &OsStr) -> io::Result<Kind> {
            leaf(child)?;
            let mut stat = std::mem::MaybeUninit::<libc::stat>::uninit();
            if unsafe {
                libc::fstatat(
                    self.file.as_raw_fd(),
                    name(child)?.as_ptr(),
                    stat.as_mut_ptr(),
                    libc::AT_SYMLINK_NOFOLLOW,
                )
            } < 0
            {
                return Err(io::Error::last_os_error());
            }
            let mode = unsafe { stat.assume_init() }.st_mode;
            Ok(if mode & libc::S_IFMT == libc::S_IFLNK {
                Kind::Link
            } else if mode & libc::S_IFMT == libc::S_IFDIR {
                Kind::Directory
            } else if mode & libc::S_IFMT == libc::S_IFREG {
                Kind::File
            } else {
                Kind::Other
            })
        }
        pub(super) fn entries(&self) -> io::Result<Vec<OsString>> {
            struct Stream(*mut libc::DIR);
            impl Drop for Stream {
                fn drop(&mut self) {
                    unsafe {
                        libc::closedir(self.0);
                    }
                }
            }
            let fd = unsafe { libc::dup(self.file.as_raw_fd()) };
            if fd < 0 {
                return Err(io::Error::last_os_error());
            }
            let stream = unsafe { libc::fdopendir(fd) };
            if stream.is_null() {
                unsafe {
                    libc::close(fd);
                }
                return Err(io::Error::last_os_error());
            }
            let stream = Stream(stream);
            unsafe {
                libc::rewinddir(stream.0);
            }
            let mut names = Vec::new();
            loop {
                // readdir reports both EOF and failure as null; clear/check errno to distinguish them.
                #[cfg(any(target_os = "linux", target_os = "android"))]
                let errno = unsafe { libc::__errno_location() };
                #[cfg(any(
                    target_os = "macos",
                    target_os = "ios",
                    target_os = "freebsd",
                    target_os = "openbsd",
                    target_os = "netbsd",
                    target_os = "dragonfly"
                ))]
                let errno = unsafe { libc::__error() };
                unsafe {
                    *errno = 0;
                }
                let entry = unsafe { libc::readdir(stream.0) };
                if entry.is_null() {
                    if unsafe { *errno } != 0 {
                        return Err(io::Error::last_os_error());
                    }
                    break;
                }
                let bytes = unsafe { CStr::from_ptr((*entry).d_name.as_ptr()) }.to_bytes();
                if bytes != b"." && bytes != b".." {
                    names.push(OsString::from_vec(bytes.to_vec()));
                }
            }
            names.sort();
            Ok(names)
        }
        pub(super) fn rename_entry(
            &self,
            from: &OsStr,
            to: &OsStr,
            expected: (u64, u64),
            expected_kind: Kind,
        ) -> io::Result<()> {
            self.rename_entry_to(from, self, to, expected, expected_kind)
        }
        pub(super) fn rename_entry_to(
            &self,
            from: &OsStr,
            target: &Self,
            to: &OsStr,
            expected: (u64, u64),
            expected_kind: Kind,
        ) -> io::Result<()> {
            leaf(from)?;
            leaf(to)?;
            let source = if expected_kind == Kind::Directory {
                open_directory(self, from)?
            } else {
                self.read_file(from)?
            };
            if file_identity(&source)? != expected {
                return Err(io::Error::other("native history entry changed before rename"));
            }
            #[cfg(target_os = "linux")]
            let result = unsafe {
                // The syscall also works with libc implementations lacking a renameat2 wrapper.
                libc::syscall(
                    libc::SYS_renameat2,
                    self.file.as_raw_fd(),
                    name(from)?.as_ptr(),
                    target.file.as_raw_fd(),
                    name(to)?.as_ptr(),
                    libc::RENAME_NOREPLACE,
                )
            };
            #[cfg(target_os = "macos")]
            let result = unsafe {
                libc::renameatx_np(
                    self.file.as_raw_fd(),
                    name(from)?.as_ptr(),
                    target.file.as_raw_fd(),
                    name(to)?.as_ptr(),
                    libc::RENAME_EXCL,
                )
            };
            #[cfg(not(any(target_os = "linux", target_os = "macos")))]
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "atomic no-replace native history publication is unsupported on this platform",
            ));
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            if result < 0 {
                return Err(io::Error::last_os_error());
            }
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            Ok(())
        }
    }
}
#[cfg(unix)]
use unix::{mkdir, open_directory, open_file, open_root};

#[cfg(windows)]
mod windows {
    use super::*;
    use std::os::windows::ffi::OsStrExt;
    use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
    use std::os::windows::io::{AsRawHandle, FromRawHandle};
    use windows_sys::Win32::Storage::FileSystem::{
        DELETE, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_READ_ATTRIBUTES,
        FILE_RENAME_INFO, FILE_SHARE_READ, FILE_SHARE_WRITE, SYNCHRONIZE,
    };

    #[repr(C)]
    union IoStatusValue {
        status: i32,
        pointer: *mut std::ffi::c_void,
    }
    #[repr(C)]
    struct IoStatusBlock {
        value: IoStatusValue,
        information: usize,
    }
    #[repr(C)]
    struct UnicodeString {
        length: u16,
        maximum_length: u16,
        buffer: *mut u16,
    }
    #[repr(C)]
    struct ObjectAttributes {
        length: u32,
        root: *mut std::ffi::c_void,
        name: *mut UnicodeString,
        attributes: u32,
        security: *mut std::ffi::c_void,
        quality: *mut std::ffi::c_void,
    }
    #[link(name = "ntdll")]
    unsafe extern "system" {
        fn NtCreateFile(
            file: *mut *mut std::ffi::c_void,
            access: u32,
            attributes: *mut ObjectAttributes,
            status: *mut IoStatusBlock,
            allocation_size: *const i64,
            file_attributes: u32,
            share: u32,
            disposition: u32,
            options: u32,
            ea: *const std::ffi::c_void,
            ea_length: u32,
        ) -> i32;
        fn NtQueryDirectoryFile(
            file: *mut std::ffi::c_void,
            event: *mut std::ffi::c_void,
            apc: *mut std::ffi::c_void,
            context: *mut std::ffi::c_void,
            status: *mut IoStatusBlock,
            information: *mut std::ffi::c_void,
            length: u32,
            class: i32,
            single: u8,
            name: *const UnicodeString,
            restart: u8,
        ) -> i32;
        fn NtSetInformationFile(
            file: *mut std::ffi::c_void,
            status: *mut IoStatusBlock,
            information: *const std::ffi::c_void,
            length: u32,
            class: i32,
        ) -> i32;
        fn RtlNtStatusToDosError(status: i32) -> u32;
    }

    fn nt_result(status: i32) -> io::Result<()> {
        if status < 0 {
            Err(io::Error::from_raw_os_error(
                unsafe { RtlNtStatusToDosError(status) } as i32,
            ))
        } else {
            Ok(())
        }
    }

    // An owner-only protected DACL is supplied at creation, before any history bytes are written.
    // Obtain the account SID from TokenUser, including when running with an elevated TokenOwner.
    struct PrivateDescriptor(*mut std::ffi::c_void);
    impl Drop for PrivateDescriptor {
        fn drop(&mut self) {
            unsafe {
                windows_sys::Win32::Foundation::LocalFree(self.0);
            }
        }
    }
    fn private_descriptor() -> io::Result<PrivateDescriptor> {
        use windows_sys::Win32::Foundation::{CloseHandle, LocalFree};
        use windows_sys::Win32::Security::Authorization::{
            ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW,
        };
        use windows_sys::Win32::Security::{
            GetTokenInformation, TokenUser, TOKEN_QUERY, TOKEN_USER,
        };
        use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};
        let mut token = std::ptr::null_mut();
        if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
            return Err(io::Error::last_os_error());
        }
        let mut length = 0;
        unsafe {
            GetTokenInformation(token, TokenUser, std::ptr::null_mut(), 0, &mut length);
        }
        let mut data = vec![0usize; (length as usize).div_ceil(std::mem::size_of::<usize>())];
        let ok = unsafe {
            GetTokenInformation(
                token,
                TokenUser,
                data.as_mut_ptr().cast(),
                length,
                &mut length,
            )
        };
        let error = io::Error::last_os_error();
        unsafe {
            CloseHandle(token);
        }
        if ok == 0 {
            return Err(error);
        }
        let user = unsafe { &*data.as_ptr().cast::<TOKEN_USER>() };
        let mut sid = std::ptr::null_mut();
        if unsafe { ConvertSidToStringSidW(user.User.Sid, &mut sid) } == 0 {
            return Err(io::Error::last_os_error());
        }
        let mut count = 0;
        unsafe {
            while *sid.add(count) != 0 {
                count += 1;
            }
        }
        let sid_text = String::from_utf16_lossy(unsafe { std::slice::from_raw_parts(sid, count) });
        unsafe {
            LocalFree(sid.cast());
        }
        let sddl: Vec<u16> = format!("O:{sid_text}D:P(A;;FA;;;{sid_text})")
            .encode_utf16()
            .chain(Some(0))
            .collect();
        let mut descriptor = std::ptr::null_mut();
        if unsafe {
            ConvertStringSecurityDescriptorToSecurityDescriptorW(
                sddl.as_ptr(),
                1,
                &mut descriptor,
                std::ptr::null_mut(),
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(PrivateDescriptor(descriptor))
    }

    /// A single leaf is resolved against the already-open parent object, even if a writable
    /// ancestor has subsequently acquired a reparse point. OPEN_REPARSE_POINT applies to the leaf.
    fn child_handle(
        dir: &Dir,
        child: &OsStr,
        access: u32,
        disposition: u32,
        options: u32,
        directory: bool,
    ) -> io::Result<File> {
        leaf(child)?;
        let parent_identity = file_identity(&dir.file)?;
        if !matches!(kind(&dir.file.metadata()?), Kind::Directory) {
            return Err(io::Error::other(
                "native history parent became a reparse point",
            ));
        }
        let mut text: Vec<u16> = child.encode_wide().collect();
        let length = u16::try_from(
            text.len()
                .checked_mul(2)
                .ok_or_else(|| io::Error::other("native history name too long"))?,
        )
        .map_err(io::Error::other)?;
        let mut name = UnicodeString {
            length,
            maximum_length: length,
            buffer: text.as_mut_ptr(),
        };
        let security = if disposition == 2 {
            Some(private_descriptor()?)
        } else {
            None
        };
        let mut attributes = ObjectAttributes {
            length: std::mem::size_of::<ObjectAttributes>() as u32,
            root: dir.file.as_raw_handle(),
            name: &mut name,
            attributes: 0x40, // OBJ_CASE_INSENSITIVE
            security: security.as_ref().map_or(std::ptr::null_mut(), |s| s.0),
            quality: std::ptr::null_mut(),
        };
        let mut completion = IoStatusBlock {
            value: IoStatusValue { status: 0 },
            information: 0,
        };
        let mut handle = std::ptr::null_mut();
        let status = unsafe {
            NtCreateFile(
                &mut handle,
                access | SYNCHRONIZE,
                &mut attributes,
                &mut completion,
                std::ptr::null(),
                0,
                if directory {
                    FILE_SHARE_READ | FILE_SHARE_WRITE
                } else {
                    FILE_SHARE_READ
                },
                disposition,
                options | 0x0020_0000 | 0x20, // FILE_OPEN_REPARSE_POINT | FILE_SYNCHRONOUS_IO_NONALERT
                std::ptr::null(),
                0,
            )
        };
        nt_result(status)?;
        let file = unsafe { File::from_raw_handle(handle) };
        // Verify the opened object before reading any content or returning a writable output.
        // Comparing handle paths also rejects filesystem-specific unexpected root-reparse behavior.
        let expected = handle_path(&dir.file)?.join(child);
        let actual = handle_path(&file)?;
        if !paths_equal(&actual, &expected)?
            || file_identity(&dir.file)? != parent_identity
            || !matches!(kind(&dir.file.metadata()?), Kind::Directory)
        {
            return Err(io::Error::other("native history parent binding changed"));
        }
        // Materialize the final handle identity now, before the caller can read/copy bytes.
        file_identity(&file)?;
        Ok(file)
    }

    /// Use Windows ordinal casing on the original UTF-16. Unicode lowercase or
    /// lossy UTF-8 can reject valid native paths or equate distinct filenames.
    pub(super) fn paths_equal(actual: &Path, expected: &Path) -> io::Result<bool> {
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn CompareStringOrdinal(
                first: *const u16, first_len: i32,
                second: *const u16, second_len: i32, ignore_case: i32,
            ) -> i32;
        }
        let actual: Vec<u16> = actual.as_os_str().encode_wide().collect();
        let expected: Vec<u16> = expected.as_os_str().encode_wide().collect();
        let actual_len = i32::try_from(actual.len()).map_err(io::Error::other)?;
        let expected_len = i32::try_from(expected.len()).map_err(io::Error::other)?;
        // Explicit lengths preserve all code units; TRUE must be exactly 1.
        let comparison = unsafe {
            CompareStringOrdinal(actual.as_ptr(), actual_len, expected.as_ptr(), expected_len, 1)
        };
        match comparison {
            0 => Err(io::Error::last_os_error()),
            2 => Ok(true), // CSTR_EQUAL
            _ => Ok(false),
        }
    }

    fn handle_path(file: &File) -> io::Result<PathBuf> {
        use std::os::windows::ffi::OsStringExt;
        use windows_sys::Win32::Storage::FileSystem::GetFinalPathNameByHandleW;
        let mut path = vec![0u16; 32768];
        let length = unsafe {
            GetFinalPathNameByHandleW(
                file.as_raw_handle(),
                path.as_mut_ptr(),
                path.len() as u32,
                0,
            )
        };
        if length == 0 {
            return Err(io::Error::last_os_error());
        }
        if length as usize >= path.len() {
            return Err(io::Error::other("native history handle path too long"));
        }
        Ok(PathBuf::from(OsString::from_wide(&path[..length as usize])))
    }
    fn kind(meta: &fs::Metadata) -> Kind {
        if meta.file_attributes() & 0x400 != 0 || meta.file_type().is_symlink() {
            Kind::Link
        } else if meta.is_dir() {
            Kind::Directory
        } else if meta.is_file() {
            Kind::File
        } else {
            Kind::Other
        }
    }
    pub(super) fn open_root(path: &Path) -> io::Result<File> {
        let file = fs::OpenOptions::new()
            .read(true)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)?;
        if !matches!(kind(&file.metadata()?), Kind::Directory) {
            return Err(io::Error::other(
                "linked/reparse Claude history directories are not allowed",
            ));
        }
        Ok(file)
    }
    pub(super) fn open_directory(dir: &Dir, child: &OsStr) -> io::Result<File> {
        let file = child_handle(dir, child, 1 | FILE_READ_ATTRIBUTES, 1, 1, true)?;
        if !matches!(kind(&file.metadata()?), Kind::Directory) {
            return Err(io::Error::other(
                "linked/reparse Claude history directories are not allowed",
            ));
        }
        Ok(file)
    }
    pub(super) fn mkdir(dir: &Dir, child: &OsStr) -> io::Result<()> {
        // FILE_CREATE, FILE_DIRECTORY_FILE: no overwrite and no lookup through an ancestor path.
        child_handle(dir, child, 1 | FILE_READ_ATTRIBUTES, 2, 1, true).map(|_| ())
    }
    pub(super) fn open_file(dir: &Dir, child: &OsStr, create: bool) -> io::Result<File> {
        // FILE_NON_DIRECTORY_FILE; output is owner-private at creation. Reads hold no-write and
        // no-delete file handles, so a leaf cannot become a reparse point while its bytes are read.
        let access = if create { 0xC000_0000 } else { 0x8000_0000 }; // GENERIC_READ [| GENERIC_WRITE]
        let file = child_handle(dir, child, access, if create { 2 } else { 1 }, 0x40, false)?;
        if !matches!(kind(&file.metadata()?), Kind::File) {
            return Err(io::Error::other(
                "native history is a link/reparse point or special file",
            ));
        }
        Ok(file)
    }
    impl Dir {
        pub(super) fn kind(&self, child: &OsStr) -> io::Result<Kind> {
            leaf(child)?;
            let file = child_handle(self, child, FILE_READ_ATTRIBUTES, 1, 0, true)?;
            Ok(kind(&file.metadata()?))
        }
        pub(super) fn entries(&self) -> io::Result<Vec<OsString>> {
            // Enumerate the directory object itself, never a path through writable ancestors.
            // FILE_NAMES_INFORMATION has next/index/name-byte-length followed by UTF-16 at +12.
            use std::os::windows::ffi::OsStringExt;
            let mut names = Vec::new();
            let mut buffer = vec![0u32; 16 * 1024];
            let mut first = true;
            loop {
                if !matches!(kind(&self.file.metadata()?), Kind::Directory) {
                    return Err(io::Error::other(
                        "native history directory became a reparse point",
                    ));
                }
                let mut completion = IoStatusBlock {
                    value: IoStatusValue { status: 0 },
                    information: 0,
                };
                let status = unsafe {
                    NtQueryDirectoryFile(
                        self.file.as_raw_handle(),
                        std::ptr::null_mut(),
                        std::ptr::null_mut(),
                        std::ptr::null_mut(),
                        &mut completion,
                        buffer.as_mut_ptr().cast(),
                        (buffer.len() * 4) as u32,
                        12,
                        1,
                        std::ptr::null(),
                        u8::from(first),
                    )
                };
                first = false;
                if status as u32 == 0x8000_0006 {
                    break;
                } // STATUS_NO_MORE_FILES
                nt_result(status)?;
                let bytes = buffer[2] as usize;
                if completion.information < 12
                    || bytes % 2 != 0
                    || bytes > completion.information - 12
                    || completion.information > buffer.len() * 4
                {
                    return Err(io::Error::other("invalid native history directory entry"));
                }
                let name = OsString::from_wide(unsafe {
                    std::slice::from_raw_parts(buffer.as_ptr().cast::<u16>().add(6), bytes / 2)
                });
                if name != OsStr::new(".") && name != OsStr::new("..") {
                    names.push(name);
                }
            }
            names.sort();
            Ok(names)
        }
        pub(super) fn rename_entry(
            &self,
            from: &OsStr,
            to: &OsStr,
            expected: (u64, u64),
            expected_kind: Kind,
        ) -> io::Result<()> {
            self.rename_entry_to(from, self, to, expected, expected_kind)
        }
        pub(super) fn rename_entry_to(
            &self,
            from: &OsStr,
            target: &Self,
            to: &OsStr,
            expected: (u64, u64),
            expected_kind: Kind,
        ) -> io::Result<()> {
            leaf(from)?;
            leaf(to)?;
            // Open relative to the pinned directory, then publish relative to this source handle.
            let directory = expected_kind == Kind::Directory;
            let options = if directory { 1 } else { 0x40 };
            let source = child_handle(self, from, DELETE | FILE_READ_ATTRIBUTES, 1, options, directory)?;
            if kind(&source.metadata()?) != expected_kind || file_identity(&source)? != expected {
                return Err(io::Error::other(
                    "staged native history changed before publication",
                ));
            }
            // FILE_RENAME_INFO has the native FILE_RENAME_INFORMATION layout (the initial union
            // is zero, meaning ReplaceIfExists=false). Keep a trailing WCHAR, excluded from the
            // length, and the full struct's padding when extending its flexible filename array.
            // Cross-directory moves name the leaf relative to the pinned target handle. The
            // native call accepts NT paths only (a Win32 drive path fails with 0xC0000033), and
            // the handle avoids resolving the destination's ancestors again.
            let filename: Vec<u16> = to.encode_wide().chain(Some(0)).collect();
            let name_bytes = (filename.len() - 1)
                .checked_mul(2)
                .ok_or_else(|| io::Error::other("native history name is too long"))?;
            let size = std::mem::size_of::<FILE_RENAME_INFO>()
                .checked_add(name_bytes)
                .and_then(|size| size.checked_add(std::mem::size_of::<u16>()))
                .ok_or_else(|| io::Error::other("native history rename buffer is too large"))?;
            let size_u32 = u32::try_from(size).map_err(io::Error::other)?;
            // usize storage supplies FILE_RENAME_INFO's pointer alignment and owns its flexible
            // trailing WCHAR array. No pathname lookup of the destination's parent is needed.
            let mut storage = vec![0usize; size.div_ceil(std::mem::size_of::<usize>())];
            let info = storage.as_mut_ptr().cast::<FILE_RENAME_INFO>();
            unsafe {
                (*info).Anonymous.ReplaceIfExists = false;
                (*info).RootDirectory = if std::ptr::eq(self, target) {
                    std::ptr::null_mut()
                } else {
                    target.file.as_raw_handle() as _
                };
                (*info).FileNameLength = name_bytes as u32;
                std::ptr::copy_nonoverlapping(
                    filename.as_ptr(),
                    std::ptr::addr_of_mut!((*info).FileName).cast::<u16>(),
                    filename.len(),
                );
            }
            let mut completion = IoStatusBlock {
                value: IoStatusValue { status: 0 },
                information: 0,
            };
            // std::fs opens a synchronous, non-overlapped handle above, so this native request
            // completes before its stack-owned buffer/status block may be dropped.
            let status = unsafe {
                NtSetInformationFile(
                    source.as_raw_handle(),
                    &mut completion,
                    info.cast(),
                    size_u32,
                    10, // FileRenameInformation (native enum, not Win32 FileRenameInfo = 3).
                )
            };
            if status < 0 {
                return Err(io::Error::from_raw_os_error(
                    unsafe { RtlNtStatusToDosError(status) } as i32,
                ));
            }
            Ok(())
        }
    }
}
#[cfg(windows)]
use windows::{mkdir, open_directory, open_file, open_root};

#[cfg(test)]
mod tests {
    use super::*;
    const ID: &str = "550e8400-e29b-41d4-a716-446655440000";
    const OTHER: &str = "660e8400-e29b-41d4-a716-446655440001";
    const HISTORY: &[u8] = b"{\"type\":\"assistant\",\"message\":{\"content\":[{\"type\":\"thinking\",\"thinking\":\"fixture\",\"signature\":\"opaque-signature\"},{\"type\":\"redacted_thinking\",\"data\":\"opaque-data\"}]}}\n";

    struct Fixture {
        root: PathBuf,
        source: PathBuf,
        target: PathBuf,
        project: PathBuf,
        transcript: PathBuf,
    }
    impl Fixture {
        fn new() -> Self {
            let root =
                std::env::temp_dir().join(format!("cutex-fork-history-{}", uuid::Uuid::new_v4()));
            let source = root.join("source account");
            let target = root.join("target account");
            let project = source.join("projects").join("D--Work-native-cwd");
            fs::create_dir_all(&project).unwrap();
            fs::create_dir_all(&target).unwrap();
            let transcript = project.join(format!("{ID}.jsonl"));
            fs::write(&transcript, HISTORY).unwrap();
            fs::write(
                project.join(format!("{OTHER}.jsonl")),
                b"original-session-backup",
            )
            .unwrap();
            Self {
                root,
                source,
                target,
                project,
                transcript,
            }
        }
        fn target_project(&self) -> PathBuf {
            self.target.join("projects/D--Work-native-cwd")
        }
        fn children(&self) {
            let sub = self.project.join(ID).join("subagents/workflows/run-1");
            fs::create_dir_all(&sub).unwrap();
            fs::create_dir_all(self.project.join(ID).join("empty")).unwrap();
            fs::write(sub.join("agent-child.jsonl"), b"child-history\n").unwrap();
            fs::write(
                sub.join("agent-child.meta.json"),
                b"{\"parentToolUseId\":\"tool-1\"}",
            )
            .unwrap();
        }
        fn copy(&self) -> anyhow::Result<CopiedForkHistory> {
            copy_with(&self.source, &self.target, ID, &self.transcript, &self.root, || Ok(()))
        }
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    fn files_below(root: &Path) -> Vec<PathBuf> {
        let mut found = Vec::new();
        for entry in fs::read_dir(root).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                found.extend(files_below(&path));
            } else {
                found.push(path);
            }
        }
        found
    }

    /// Seed `id`'s transcript, sidecar, tasks and file-history in `home`; returns the paths.
    fn seed_session(home: &Path, id: &str) -> Vec<PathBuf> {
        let project = home.join("projects/D--Work-native-cwd");
        let paths = vec![
            project.join(format!("{id}.jsonl")),
            project.join(id),
            home.join("tasks").join(id),
            home.join("file-history").join(id),
        ];
        fs::create_dir_all(paths[1].join("subagents")).unwrap();
        fs::write(&paths[0], id).unwrap();
        fs::write(paths[1].join("subagents/agent.jsonl"), id).unwrap();
        for directory in &paths[2..] {
            fs::create_dir_all(directory).unwrap();
            fs::write(directory.join("1.json"), id).unwrap();
        }
        paths
    }

    #[cfg(windows)]
    #[test]
    fn windows_native_default_history_accepts_only_the_owned_profile_junction() -> anyhow::Result<()> {
        use crate::platform::shared_assets::link_directory;
        let fixture = Fixture::new();
        let base = fixture.root.canonicalize()?;
        let user = base.join("user");
        let profile = base.join("profile");
        let other = base.join("other-alias");
        let native = user.join(".claude");
        let original = seed_session(&native, ID);
        link_directory(&user, &profile)?;
        link_directory(&user, &other)?;
        let requested = profile.join(".claude");
        let arbitrary = profile.join("account");
        fs::create_dir(&arbitrary)?;
        let direct = external_delete_home(&user.join("account"), Some(&profile))?.unwrap();
        assert!(direct.1.is_none());
        assert!(external_delete_home(&arbitrary, Some(&profile)).is_err());
        assert!(external_delete_home(&other.join(".claude"), Some(&profile)).is_err());
        assert!(external_delete_home(&requested, None).is_err());
        let (physical, pin) = external_delete_home(&requested, Some(&profile))?.unwrap();
        assert!(pin.is_some());
        assert_eq!(physical.canonicalize()?, native.canonicalize()?);
        assert!(fs::rename(&profile, base.join("changed")).is_err());
        assert!(fs::rename(&native, user.join("changed")).is_err());
        let mut copy = session_home_history(physical, Some(ID), &[ID.to_owned()], &[])?.unwrap();
        copy._native_pin = pin;
        let recovery = base.join("recovery");
        fs::create_dir(&recovery)?;
        copy.ensure_same_volume(&recovery)?;
        let moved = move_history_aside(std::slice::from_ref(&copy), &recovery)?;
        assert!(!original[0].exists());
        moved.restore()?;
        assert!(original[0].is_file());
        drop(copy);

        // Neither the account directory nor an entry inside it inherits
        // permission to follow a junction from the user profile.
        let real = user.join("real-account");
        fs::rename(&native, &real)?;
        link_directory(&real, &native)?;
        assert!(external_delete_home(&requested, Some(&profile)).is_err());
        fs::remove_dir(&native)?;
        fs::rename(&real, &native)?;
        let projects = native.join("projects");
        let elsewhere = native.join("elsewhere");
        fs::rename(&projects, &elsewhere)?;
        link_directory(&elsewhere, &projects)?;
        let (physical, _pin) = external_delete_home(&requested, Some(&profile))?.unwrap();
        assert!(session_home_history(physical, Some(ID), &[ID.to_owned()], &[]).is_err());
        assert!(original[0].is_file());
        Ok(())
    }

    #[test]
    fn a_failed_move_in_a_later_account_restores_every_account() {
        let fixture = Fixture::new();
        let ids = [ID.to_owned()];
        let mut seeded = seed_session(&fixture.target, ID);
        seeded.push(fixture.transcript.clone());
        let first = session_home_history(fixture.source.clone(), Some(ID), &ids, &[]).unwrap().unwrap();
        let second = session_home_history(fixture.target.clone(), Some(ID), &ids, &[]).unwrap().unwrap();
        let recovery = fixture.root.join("recovery");
        let failing = first.relative_paths().count() + 2;
        FAIL_MOVE_AT.with(|at| at.set(Some(failing)));
        let error = move_history_aside(&[first, second], &recovery).err().unwrap();
        FAIL_MOVE_AT.with(|at| at.set(None));
        assert!(format!("{error:#}").contains("injected move failure"), "{error:#}");
        for path in &seeded {
            assert!(path.exists(), "{} was not put back", path.display());
        }
        let left = files_below(&recovery);
        assert!(left.is_empty(), "{left:?}");

        // A later step of the caller failing puts everything back too.
        let first = session_home_history(fixture.source.clone(), Some(ID), &ids, &[]).unwrap().unwrap();
        let second = session_home_history(fixture.target.clone(), Some(ID), &ids, &[]).unwrap().unwrap();
        let moved = move_history_aside(&[first, second], &fixture.root.join("recovery-2")).unwrap();
        assert!(seeded.iter().all(|path| !path.exists()));
        moved.restore().unwrap();
        assert!(seeded.iter().all(|path| path.exists()));
    }

    #[test]
    fn revert_records_name_the_ids_a_revert_replaced() {
        let fixture = Fixture::new();
        let state = fixture.root.join("state");
        fs::create_dir_all(&state).unwrap();
        assert!(adapter_revert_ids(&state, "thread-a").unwrap().is_empty());
        let database = rusqlite::Connection::open(state.join("state.sqlite3")).unwrap();
        assert!(adapter_revert_ids(&state, "thread-a").unwrap().is_empty(), "a store without the table has no reverts");
        database.execute_batch("CREATE TABLE session_operations(id TEXT PRIMARY KEY, thread_id TEXT NOT NULL, kind TEXT NOT NULL, state TEXT NOT NULL, data TEXT NOT NULL, created REAL NOT NULL)").unwrap();
        for (row, thread, kind, data) in [
            ("1", "thread-a", "revert", format!(r#"{{"sourceSessionId":"{ID}","nativeSessionId":"{OTHER}"}}"#)),
            ("2", "thread-a", "revert", r#"{"sourceSessionId":"770e8400-e29b-41d4-a716-446655440009"}"#.to_owned()),
            ("3", "thread-b", "revert", r#"{"sourceSessionId":"880e8400-e29b-41d4-a716-446655440009"}"#.to_owned()),
            ("4", "thread-a", "fork", r#"{"sourceSessionId":"990e8400-e29b-41d4-a716-446655440009"}"#.to_owned()),
        ] {
            database.execute("INSERT INTO session_operations VALUES(?1,?2,?3,'committed',?4,0)", rusqlite::params![row, thread, kind, data]).unwrap();
        }
        drop(database);
        let mut ids = adapter_revert_ids(&state, "thread-a").unwrap();
        ids.sort();
        assert_eq!(ids, [ID, OTHER, "770e8400-e29b-41d4-a716-446655440009"]);
    }

    #[test]
    fn deletion_recovery_moves_only_the_selected_transcript_and_sidecar() {
        let fixture = Fixture::new();
        fixture.children();
        let bytes = measure_fork_history(&fixture.source, ID, &fixture.transcript).unwrap();
        let recovery = fixture.root.join("recovery");
        assert!(bytes > HISTORY.len() as u64);
        for directory in ["tasks", "file-history"] {
            for id in [ID, OTHER] {
                let path = fixture.source.join(directory).join(id);
                fs::create_dir_all(&path).unwrap();
                fs::write(path.join("1.json"), id).unwrap();
            }
        }
        let history = session_home_history(fixture.source.clone(), Some(ID), &[ID.to_owned()], &[]).unwrap().unwrap();
        assert_eq!(history.transcript.as_deref(), Some(fixture.transcript.as_path()));
        assert_eq!(history.relative_paths().count(), 4);

        // A taken destination refuses before anything moves.
        let key = recovery.join(history.account_key());
        fs::create_dir_all(key.join("file-history").join(ID)).unwrap();
        assert!(history.move_aside(&recovery).is_err());
        assert!(fixture.transcript.is_file());
        assert!(fixture.source.join("tasks").join(ID).is_dir());
        fs::remove_dir_all(&recovery).unwrap();

        history.move_aside(&recovery).unwrap();
        assert!(!fixture.transcript.exists());
        assert!(!fixture.project.join(ID).exists());
        assert!(fixture.project.join(format!("{OTHER}.jsonl")).is_file());
        for directory in ["tasks", "file-history"] {
            assert!(!fixture.source.join(directory).join(ID).exists());
            assert!(fixture.source.join(directory).join(OTHER).join("1.json").is_file());
            assert_eq!(fs::read(key.join(directory).join(ID).join("1.json")).unwrap(), ID.as_bytes());
        }
        assert!(session_home_history(fixture.source.clone(), Some(ID), &[ID.to_owned()], &[]).unwrap().is_none());
        let saved = key.join(fixture.project.strip_prefix(&fixture.source).unwrap());
        assert_eq!(fs::read(saved.join(format!("{ID}.jsonl"))).unwrap(), HISTORY);
        assert_eq!(fs::read(saved.join(ID).join("subagents/workflows/run-1/agent-child.jsonl")).unwrap(), b"child-history\n");
        assert!(locate_fork_transcript(&fixture.source, ID).unwrap().is_none());
    }

    #[test]
    fn fingerprint_includes_child_transcripts_and_ignores_other_sessions() {
        let f = Fixture::new();
        f.children();
        let copied = f.copy().unwrap();
        let source = || history_fingerprint(&f.source, ID, &f.transcript).unwrap();
        let target = || history_fingerprint(&f.target, ID, &copied.target_transcript).unwrap();
        let original = source();
        assert_eq!(original, target());
        fs::write(f.project.join(format!("{OTHER}.jsonl")), b"unrelated").unwrap();
        assert_eq!(original, source());
        fs::write(
            f.target_project().join(ID).join("subagents/workflows/run-1/agent-child.jsonl"),
            b"changed child\n",
        )
        .unwrap();
        assert_ne!(original, target());
    }

    #[test]
    fn retaining_a_previous_history_is_verified_and_replayable() {
        let f = Fixture::new();
        f.children();
        let copied = f.copy().unwrap();
        let operation = uuid::Uuid::new_v4();
        let retain = |expected| retain_previous_history(&f.target, ID, &copied.target_transcript, expected, operation);
        let expected = history_fingerprint(&f.target, ID, &copied.target_transcript).unwrap();
        assert!(retain("foreign digest").is_err());
        assert!(copied.target_transcript.is_file());

        // Simulate termination after the transcript rename and before the directory rename.
        let retained = f.target_project().join(format!(".cutex-account-switch-{operation}.transcript"));
        fs::rename(&copied.target_transcript, &retained).unwrap();
        retain(&expected).unwrap();
        retain(&expected).unwrap();
        assert_eq!(fs::read(retained).unwrap(), HISTORY);
        assert!(!f.target_project().join(ID).exists());
        assert!(f.target_project().join(format!(".cutex-account-switch-{operation}.history"))
            .join("subagents/workflows/run-1/agent-child.jsonl").is_file());
    }

    #[test]
    fn prepared_switch_transcript_is_unlisted_until_publish_and_can_switch_back() {
        let f = Fixture::new();
        f.children();
        let forward = uuid::Uuid::new_v4();
        let source_hash = history_fingerprint(&f.source, ID, &f.transcript).unwrap();
        let (destination, hash) = prepare_account_history(&f.source, &f.target, ID, &f.transcript, forward, &f.root).unwrap();
        assert_eq!(hash, source_hash);
        assert!(locate_fork_transcript(&f.target, ID).unwrap().is_none());
        publish_account_history(&f.target, ID, &destination, forward, &hash).unwrap();
        publish_account_history(&f.target, ID, &destination, forward, &hash).unwrap();
        assert_eq!(fs::read(&destination).unwrap(), HISTORY);
        let updated = [HISTORY, b"{\"type\":\"user\",\"message\":\"new turn\"}\n"].concat();
        fs::write(&destination, &updated).unwrap();

        let reverse = uuid::Uuid::new_v4();
        let (return_path, updated_hash) = prepare_account_history(&f.target, &f.source, ID, &destination, reverse, &f.root).unwrap();
        assert_eq!(return_path, f.transcript);
        retain_previous_history(&f.source, ID, &return_path, &source_hash, reverse).unwrap();
        publish_account_history(&f.source, ID, &return_path, reverse, &updated_hash).unwrap();
        assert_eq!(fs::read(&return_path).unwrap(), updated);
        assert_eq!(fs::read(&destination).unwrap(), updated);
    }

    #[test]
    fn account_switch_carries_native_tasks_without_copying_the_task_lock() {
        use account_files::SessionDirectory::Tasks;
        let f = Fixture::new();
        let source_tasks = f.source.join("tasks").join(ID);
        let target_tasks = f.target.join("tasks").join(ID);
        fs::create_dir_all(&source_tasks).unwrap();
        fs::write(source_tasks.join("1.json"), b"{\"status\":\"pending\"}").unwrap();
        fs::write(source_tasks.join(".lock"), b"source occurrence only").unwrap();
        let forward = uuid::Uuid::new_v4();
        let first = Tasks.prepare(&f.source, &f.target, ID, forward).unwrap();
        assert!(!target_tasks.exists());
        Tasks.publish(&f.target, ID, forward, first.as_deref()).unwrap();
        assert!(!target_tasks.join(".lock").exists());
        assert_eq!(fs::read(target_tasks.join("1.json")).unwrap(), b"{\"status\":\"pending\"}");
        let updated = b"{\"status\":\"completed\"}";
        fs::write(target_tasks.join("1.json"), updated).unwrap();
        let reverse = uuid::Uuid::new_v4();
        let second = Tasks.prepare(&f.target, &f.source, ID, reverse).unwrap();
        Tasks.retain(&f.source, ID, reverse, first.as_deref()).unwrap();
        Tasks.retain(&f.source, ID, reverse, first.as_deref()).unwrap();
        Tasks.publish(&f.source, ID, reverse, second.as_deref()).unwrap();
        assert_eq!(fs::read(source_tasks.join("1.json")).unwrap(), updated);
        assert!(!source_tasks.join(".lock").exists());
    }

    #[cfg(windows)]
    fn atomic_unrelated_save(directory: &Path) {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::Storage::FileSystem::{
            MoveFileExW, MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH,
        };
        let destination = directory.join("unrelated.json");
        let staged = directory.join("unrelated.json.tmp");
        fs::write(&destination, b"old unrelated fixture").unwrap();
        fs::write(&staged, b"new unrelated fixture").unwrap();
        let from: Vec<u16> = staged.as_os_str().encode_wide().chain(Some(0)).collect();
        let to: Vec<u16> = destination
            .as_os_str()
            .encode_wide()
            .chain(Some(0))
            .collect();
        assert_ne!(
            unsafe {
                MoveFileExW(
                    from.as_ptr(),
                    to.as_ptr(),
                    MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
                )
            },
            0,
            "atomic sibling save in {}: {}",
            directory.display(),
            io::Error::last_os_error()
        );
        assert_eq!(fs::read(destination).unwrap(), b"new unrelated fixture");
    }

    #[cfg(windows)]
    #[test]
    fn directory_handles_allow_unrelated_atomic_saves_during_transfer() {
        let f = Fixture::new();
        f.children();
        let source = Dir::absolute(&f.source).unwrap();
        let projects = source.directory(OsStr::new("projects")).unwrap();
        let project = projects
            .directory(OsStr::new("D--Work-native-cwd"))
            .unwrap();
        let selected = project.directory(OsStr::new(ID)).unwrap();
        let target = Dir::absolute(&f.target).unwrap();
        // Hold the exact helper handles, including every ancestor, while saving sibling files.
        for directory in [
            &f.root,
            &f.source,
            &f.target,
            &f.source.join("projects"),
            &f.project,
        ] {
            atomic_unrelated_save(directory);
        }
        let copied = copy_with(&f.source, &f.target, ID, &f.transcript, &f.root, || {
            // The transfer also holds its source files and destination directories at this point.
            for directory in [
                &f.root,
                &f.source,
                &f.target,
                &f.project,
                &f.target_project(),
            ] {
                atomic_unrelated_save(directory);
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(fs::read(&copied.target_transcript).unwrap(), HISTORY);
        assert_eq!(fs::read(&f.transcript).unwrap(), HISTORY);
        drop((selected, project, projects, source, target));
    }

    #[test]
    fn copies_only_selected_native_history_preserving_opaque_thinking_and_source_backups() {
        let f = Fixture::new();
        f.children();
        // These account-level fixtures are deliberately outside the only permitted copy roots.
        fs::write(f.source.join("auth.json"), b"fake-never-read").unwrap();
        fs::write(f.source.join(".credentials.json"), b"fake-never-read").unwrap();
        assert_eq!(
            locate_fork_transcript(&f.source, ID).unwrap(),
            Some(f.transcript.clone())
        );
        let measured = measure_fork_history(&f.source, ID, &f.transcript).unwrap();
        let copied = f.copy().unwrap();
        assert_eq!(copied.source_transcript, f.transcript);
        assert_eq!(
            copied.target_transcript,
            f.target_project().join(format!("{ID}.jsonl"))
        );
        let child = b"child-history\n";
        let metadata = b"{\"parentToolUseId\":\"tool-1\"}";
        assert_eq!(
            copied.total_bytes,
            (HISTORY.len() + child.len() + metadata.len()) as u64
        );
        assert_eq!(measured, copied.total_bytes);
        assert_eq!(copied.files, 3);
        assert_eq!(fs::read(&copied.target_transcript).unwrap(), HISTORY);
        assert_eq!(
            fs::read(
                f.target_project()
                    .join(ID)
                    .join("subagents/workflows/run-1/agent-child.jsonl")
            )
            .unwrap(),
            child
        );
        assert!(f.target_project().join(ID).join("empty").is_dir());
        assert!(!f.target.join("auth.json").exists());
        assert!(!f.target.join(".credentials.json").exists());
        assert!(!f.target_project().join(format!("{OTHER}.jsonl")).exists());
        assert!(fs::read_dir(f.target_project()).unwrap().all(|e| !e
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".cutex-fork-")));
        fs::write(&copied.target_transcript, b"target-edited").unwrap();
        assert_eq!(
            fs::read(&f.transcript).unwrap(),
            HISTORY,
            "target history is independent from source history"
        );
        assert_eq!(
            fs::read(f.project.join(format!("{OTHER}.jsonl"))).unwrap(),
            b"original-session-backup"
        );
    }

    #[test]
    fn claude_fork_recovery_accepts_only_an_identical_published_copy() {
        let f = Fixture::new();
        let copied = f.copy().unwrap();
        let verify = || confirmed_fork_copy(&f.source, &f.target, ID, &f.transcript);
        assert_eq!(verify().unwrap(), Some(copied.total_bytes));
        fs::write(&copied.target_transcript, b"newer history").unwrap();
        assert!(verify().is_err());
        assert_eq!(fs::read(&copied.target_transcript).unwrap(), b"newer history");
    }

    #[test]
    fn copies_a_transcript_without_an_optional_subagent_directory() {
        let f = Fixture::new();
        assert_eq!(
            measure_fork_history(&f.source, ID, &f.transcript).unwrap(),
            HISTORY.len() as u64
        );
        let copied = f.copy().unwrap();
        assert_eq!(
            (copied.files, copied.total_bytes),
            (1, HISTORY.len() as u64)
        );
        assert_eq!(fs::read(&copied.target_transcript).unwrap(), HISTORY);
    }

    #[test]
    fn rejects_existing_target_transcript_or_history_directory_without_overwrite() {
        let f = Fixture::new();
        let project = f.target_project();
        fs::create_dir_all(&project).unwrap();
        let target = project.join(format!("{ID}.jsonl"));
        fs::write(&target, b"existing-transcript").unwrap();
        assert!(f.copy().is_err());
        assert_eq!(fs::read(&target).unwrap(), b"existing-transcript");
        assert!(!project.join(ID).exists());
        fs::remove_file(&target).unwrap();
        fs::create_dir(project.join(ID)).unwrap();
        fs::write(project.join(ID).join("existing.txt"), b"existing-child").unwrap();
        assert!(f.copy().is_err());
        assert_eq!(
            fs::read(project.join(ID).join("existing.txt")).unwrap(),
            b"existing-child"
        );
        assert!(!target.exists());
        assert_eq!(fs::read(&f.transcript).unwrap(), HISTORY);
    }

    #[test]
    fn successful_copy_removes_only_its_inspection_receipt() {
        let f = Fixture::new();
        f.children();
        f.copy().unwrap();
        assert_eq!(fs::read_dir(f.root.join("runtime/claude/fork-copy-leftovers")).unwrap().count(), 0);
        assert_eq!(fs::read(f.target_project().join(format!("{ID}.jsonl"))).unwrap(), HISTORY);
        assert!(f.target_project().join(ID).is_dir());
        assert_eq!(fs::read(&f.transcript).unwrap(), HISTORY);
    }

    #[test]
    fn failed_publication_preserves_new_fork_backup_and_partial_target_without_a_resumable_jsonl() {
        let f = Fixture::new();
        f.children();
        let error = copy_with(&f.source, &f.target, ID, &f.transcript, &f.root, || {
            anyhow::bail!("injected pre-publication failure")
        })
        .unwrap_err();
        assert!(error.to_string().contains("source backup preserved"));
        assert_eq!(fs::read(&f.transcript).unwrap(), HISTORY);
        assert_eq!(
            fs::read(f.project.join(format!("{OTHER}.jsonl"))).unwrap(),
            b"original-session-backup"
        );
        assert!(!f.target_project().join(format!("{ID}.jsonl")).exists());
        assert!(f
            .target_project()
            .join(ID)
            .join("subagents/workflows/run-1/agent-child.jsonl")
            .is_file());
        let staged: Vec<_> = fs::read_dir(f.target_project())
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().starts_with(".cutex-fork-"))
            .collect();
        assert_eq!(staged.len(), 1);
        assert_eq!(fs::read(staged[0].path()).unwrap(), HISTORY);
        let receipts: Vec<_> = fs::read_dir(f.root.join("runtime/claude/fork-copy-leftovers")).unwrap().map(Result::unwrap).collect();
        assert_eq!(receipts.len(), 1);
        let receipt: serde_json::Value = serde_json::from_slice(&fs::read(receipts[0].path()).unwrap()).unwrap();
        assert_eq!(receipt["cleanup"], "manual-required");
        assert_eq!(Path::new(receipt["targetDirectory"].as_str().unwrap()), f.target_project().join(ID));
        assert_eq!(Path::new(receipt["stagedTranscript"].as_str().unwrap()), staged[0].path());
    }

    #[test]
    fn publication_refuses_a_target_created_after_preflight() {
        let f = Fixture::new();
        let target = f.target_project().join(format!("{ID}.jsonl"));
        let error = copy_with(&f.source, &f.target, ID, &f.transcript, &f.root, || {
            fs::write(&target, b"another-writer")?;
            Ok(())
        })
        .unwrap_err();
        assert!(error.to_string().contains("source backup preserved"));
        assert_eq!(
            fs::read(&target).unwrap(),
            b"another-writer",
            "no-replace publication must preserve the racing target"
        );
        assert_eq!(fs::read(&f.transcript).unwrap(), HISTORY);
        let staged: Vec<_> = fs::read_dir(f.target_project())
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().starts_with(".cutex-fork-"))
            .collect();
        assert_eq!(staged.len(), 1);
        assert_eq!(fs::read(staged[0].path()).unwrap(), HISTORY);
    }

    #[test]
    fn credential_like_files_inside_session_history_fail_before_target_creation() {
        let f = Fixture::new();
        fs::create_dir_all(f.project.join(ID).join("subagents")).unwrap();
        fs::write(
            f.project.join(ID).join("subagents/config.json"),
            b"fake-never-read",
        )
        .unwrap();
        assert!(f.copy().is_err());
        assert!(measure_fork_history(&f.source, ID, &f.transcript).is_err());
        assert!(!f.target.join("projects").exists());
        assert_eq!(fs::read(&f.transcript).unwrap(), HISTORY);
    }

    #[test]
    fn validates_uuid_exact_source_scope_and_ambiguous_native_ids() {
        let f = Fixture::new();
        for id in [
            "../escape",
            "",
            "not-a-uuid",
            "550e8400e29b41d4a716446655440000",
        ] {
            assert!(locate_fork_transcript(&f.source, id).is_err());
            assert!(copy_fork_history(&f.source, &f.target, id, &f.transcript).is_err());
        }
        assert!(copy_fork_history(
            &f.source,
            &f.target,
            ID,
            &f.root.join(format!("{ID}.jsonl"))
        )
        .is_err());
        assert_eq!(
            locate_fork_transcript(&f.source, "770e8400-e29b-41d4-a716-446655440002").unwrap(),
            None
        );
        let second = f.source.join("projects/second-slug");
        fs::create_dir(&second).unwrap();
        fs::write(second.join(format!("{ID}.jsonl")), HISTORY).unwrap();
        assert!(locate_fork_transcript(&f.source, ID).is_err());
    }

    #[test]
    fn simultaneous_transfers_reserve_the_target_uuid_once() {
        let f = Fixture::new();
        let results = std::thread::scope(|scope| {
            let a = scope.spawn(|| f.copy());
            let b = scope.spawn(|| f.copy());
            [a.join().unwrap(), b.join().unwrap()]
        });
        assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
        assert_eq!(
            fs::read(f.target_project().join(format!("{ID}.jsonl"))).unwrap(),
            HISTORY
        );
        assert_eq!(fs::read(&f.transcript).unwrap(), HISTORY);
    }

    #[cfg(unix)]
    #[test]
    fn unix_rejects_links_in_source_transcript_subtree_and_target_ancestors() {
        use std::os::unix::fs::symlink;
        let f = Fixture::new();
        let outside = f.root.join("outside");
        fs::create_dir(&outside).unwrap();
        let external = outside.join("external.jsonl");
        fs::write(&external, b"must-not-copy").unwrap();
        fs::remove_file(&f.transcript).unwrap();
        symlink(&external, &f.transcript).unwrap();
        assert!(locate_fork_transcript(&f.source, ID).is_err());
        assert!(f.copy().is_err());
        fs::remove_file(&f.transcript).unwrap();
        fs::write(&f.transcript, HISTORY).unwrap();
        fs::create_dir(f.project.join(ID)).unwrap();
        symlink(&outside, f.project.join(ID).join("subagents")).unwrap();
        assert!(f.copy().is_err());
        fs::remove_file(f.project.join(ID).join("subagents")).unwrap();
        symlink(&outside, f.target.join("projects")).unwrap();
        assert!(f.copy().is_err());
        assert_eq!(fs::read(&external).unwrap(), b"must-not-copy");
        assert!(!outside.join("D--Work-native-cwd").exists());
    }

    #[cfg(unix)]
    #[test]
    fn unix_directory_descriptors_do_not_follow_a_replaced_project_path() {
        use std::os::unix::fs::symlink;
        let f = Fixture::new();
        let dir = Dir::absolute(&f.source)
            .unwrap()
            .directory(OsStr::new("projects"))
            .unwrap()
            .directory(OsStr::new("D--Work-native-cwd"))
            .unwrap();
        let moved = f.root.join("moved");
        fs::rename(&f.project, &moved).unwrap();
        let outside = f.root.join("outside");
        fs::create_dir(&outside).unwrap();
        fs::write(outside.join(format!("{ID}.jsonl")), b"must-not-read").unwrap();
        symlink(&outside, &f.project).unwrap();
        let mut bytes = Vec::new();
        dir.read_file(OsStr::new(&format!("{ID}.jsonl")))
            .unwrap()
            .read_to_end(&mut bytes)
            .unwrap();
        assert_eq!(bytes, HISTORY);
    }

    #[cfg(windows)]
    #[test]
    fn windows_handle_path_comparison_uses_unicode_ordinal_casing_without_loss() {
        use std::os::windows::ffi::OsStringExt;
        for (a, b) in [(r"C:\ÉTÉ\ЖЕНЕВА\Ω", r"c:\été\женева\ω"),
            (r"\\?\C:\ÉTÉ\entry", r"\\?\c:\été\ENTRY")]
        {
            assert!(windows::paths_equal(Path::new(a), Path::new(b)).unwrap());
        }
        assert!(!windows::paths_equal(Path::new(r"C:\straße"), Path::new(r"C:\STRASSE")).unwrap());
        assert!(!windows::paths_equal(Path::new(r"C:\é"), Path::new("C:\\e\u{0301}")).unwrap());
        let unpaired = PathBuf::from(OsString::from_wide(&[0x43, 0x3a, 0x5c, 0xd800]));
        let replacement = PathBuf::from(OsString::from_wide(&[0x43, 0x3a, 0x5c, 0xfffd]));
        assert!(!windows::paths_equal(&unpaired, &replacement).unwrap());
    }

    #[cfg(windows)]
    #[test]
    fn windows_copies_history_when_non_ascii_project_case_differs() {
        let f = Fixture::new();
        let canonical = f.source.join("projects/ЖЕНЕВА");
        fs::rename(&f.project, &canonical).unwrap();
        let requested = f.source.join("projects/женева").join(format!("{ID}.jsonl"));
        let copied = copy_fork_history(&f.source, &f.target, ID, &requested).unwrap();
        assert_eq!(fs::read(&copied.target_transcript).unwrap(), HISTORY);
        assert_eq!(fs::read(canonical.join(format!("{ID}.jsonl"))).unwrap(), HISTORY);
    }

    #[cfg(windows)]
    #[test]
    fn windows_rejects_junctions_without_following_them() {
        let f = Fixture::new();
        let outside = f.root.join("outside");
        fs::create_dir(&outside).unwrap();
        let junction = f.target.join("projects");
        let result = std::process::Command::new("cmd")
            .args(["/d", "/c", "mklink", "/J"])
            .arg(&junction)
            .arg(&outside)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        assert!(f.copy().is_err());
        assert!(!outside.join("D--Work-native-cwd").exists());
        fs::remove_dir(&junction).unwrap();
        fs::create_dir_all(f.project.join(ID)).unwrap();
        let junction = f.project.join(ID).join("subagents");
        let result = std::process::Command::new("cmd")
            .args(["/d", "/c", "mklink", "/J"])
            .arg(&junction)
            .arg(&outside)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        assert!(f.copy().is_err());
        fs::remove_dir(&junction).unwrap();
    }
}

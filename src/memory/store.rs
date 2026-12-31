//! File store for one project's memory directory.
//!
//! Layout: `<dir>/<file>.md` (one fact per file, YAML frontmatter) plus the
//! `<dir>/MEMORY.md` index. File names are restricted to
//! `[a-z0-9][a-z0-9._-]*\.md` (or exactly `MEMORY.md`), so a request can never
//! name a path outside the directory. Revisions are content hashes
//! (`sha256:<hex>`) used for optimistic concurrency by the Management API.

use std::fs;
use std::io::{self, Read};
use std::path::Path;
use std::path::PathBuf;

use anyhow::Context;
use serde::Serialize;
use sha2::Digest;
use sha2::Sha256;

use crate::agent_management::ProjectId;

#[path = "index.rs"]
mod index;
#[path = "project_delete.rs"]
pub(crate) mod project_delete;
#[path = "history.rs"]
pub(crate) mod history;
pub use index::{MemoryIndexView, MemoryProblem};
pub(crate) use index::is_index_companion;

pub const MEMORY_INDEX_FILE: &str = "MEMORY.md";
pub const MEMORY_TYPES: [&str; 4] = ["user", "feedback", "project", "reference"];
pub const MAX_MEMORY_FILE_NAME_CHARS: usize = 128;
pub const MAX_MEMORY_FILE_BYTES: usize = 64 * 1024;
pub const MAX_MEMORY_INDEX_BYTES: usize = 256 * 1024;
pub const MAX_MEMORY_NAME_CHARS: usize = 64;
pub const MAX_MEMORY_DESCRIPTION_CHARS: usize = 300;

/// `~/.cutex/projects` (honours the debug private-home boundary).
pub fn projects_root() -> anyhow::Result<PathBuf> {
    Ok(crate::config::paths::config_dir()?.join("projects"))
}

/// Filesystem-safe, deterministic directory key for a project id.
///
/// Project ids may contain `:` and differ only by case, neither of which is
/// safe on Windows, so the key is a readable lowercase slug plus a short hash
/// of the exact id.
pub fn project_memory_key(project_id: &str) -> String {
    let mut slug = String::new();
    for ch in project_id.chars() {
        let ch = ch.to_ascii_lowercase();
        if ch.is_ascii_alphanumeric() {
            slug.push(ch);
        } else if !slug.ends_with('-') && !slug.is_empty() {
            slug.push('-');
        }
        if slug.len() >= 48 {
            break;
        }
    }
    let slug = slug.trim_end_matches('-');
    let hash = hex(&Sha256::digest(project_id.as_bytes()));
    if slug.is_empty() {
        format!("project-{}", &hash[..12])
    } else {
        format!("{slug}-{}", &hash[..12])
    }
}

/// `~/.cutex/projects/<project-key>/memory`.
pub fn project_memory_dir(project_id: &ProjectId) -> anyhow::Result<PathBuf> {
    if project_id.as_str().starts_with("pa-") && project_id.as_str().ends_with("-home")
        && crate::personal_assistants::Store::present()? {
        if let Some(row)=crate::personal_assistants::Store::open_default()?.for_coordination_project(project_id.as_str())? {
            if row.runtime_policy.is_some() {
                return Ok(crate::personal_assistants::runtime_policy::workspace(&row)?.join("memory"));
            }
        }
    }
    legacy_project_memory_dir(project_id)
}

/// Original location, retained as the source of an explicit PA migration.
pub fn legacy_project_memory_dir(project_id: &ProjectId) -> anyhow::Result<PathBuf> {
    Ok(projects_root()?
        .join(project_memory_key(project_id.as_str()))
        .join("memory"))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MemoryFileName {
    Index,
    Entry(String),
}

impl MemoryFileName {
    pub fn parse(value: &str) -> Result<Self, MemoryError> {
        if value == MEMORY_INDEX_FILE {
            return Ok(Self::Index);
        }
        let valid = !value.eq_ignore_ascii_case(MEMORY_INDEX_FILE)
            && value.len() <= MAX_MEMORY_FILE_NAME_CHARS
            && value.len() > ".md".len()
            && value.ends_with(".md")
            && value
                .bytes()
                .next()
                .is_some_and(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
            && value.bytes().all(|byte| {
                byte.is_ascii_lowercase()
                    || byte.is_ascii_digit()
                    || matches!(byte, b'.' | b'_' | b'-')
            });
        if valid {
            Ok(Self::Entry(value.to_string()))
        } else {
            Err(MemoryError::InvalidFileName)
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Index => MEMORY_INDEX_FILE,
            Self::Entry(name) => name,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct MemoryFrontmatter {
    pub name: Option<String>,
    pub description: Option<String>,
    #[serde(rename = "type")]
    pub memory_type: Option<String>,
    pub areas: Vec<String>,
    pub review: Option<String>,
    #[serde(skip)]
    invalid_areas: bool,
    #[serde(skip)]
    invalid_review: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MemoryEntry {
    pub file: String,
    pub name: Option<String>,
    pub description: Option<String>,
    #[serde(rename = "type")]
    pub memory_type: Option<String>,
    pub bytes: u64,
    pub updated_at: Option<String>,
    pub revision: String,
    pub areas: Vec<String>,
    pub review: Option<String>,
    pub created_at: String,
    pub problems: Vec<MemoryProblem>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MemoryDocument {
    pub file: String,
    pub content: String,
    /// `None` for `MEMORY.md` and for files without a frontmatter block.
    pub frontmatter: Option<MemoryFrontmatter>,
    pub revision: String,
    pub bytes: u64,
    pub updated_at: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MemoryChange {
    Created,
    Updated,
    Deleted,
}

impl MemoryChange {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::Updated => "updated",
            Self::Deleted => "deleted",
        }
    }
}

/// Optimistic concurrency precondition for a mutation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExpectedRevision {
    /// No precondition.
    Any,
    /// The file must not exist (create-only).
    Absent,
    /// The current content hash must equal this revision.
    Exact(String),
}

#[derive(Debug)]
pub enum MemoryError {
    InvalidFileName,
    InvalidContent(String),
    IndexReadOnly,
    NotFound,
    RevisionConflict { current: Option<String> },
    Io(anyhow::Error),
}

impl std::fmt::Display for MemoryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidFileName => write!(
                f,
                "memory file names must match [a-z0-9][a-z0-9._-]*.md (max {MAX_MEMORY_FILE_NAME_CHARS} chars) or be MEMORY.md"
            ),
            Self::InvalidContent(message) => write!(f, "{message}"),
            Self::IndexReadOnly => write!(f, "cutex generates MEMORY.md from the topic files"),
            Self::NotFound => write!(f, "memory file not found"),
            Self::RevisionConflict { .. } => write!(f, "memory file revision does not match expectedRevision"),
            Self::Io(error) => write!(f, "memory store unavailable: {error:#}"),
        }
    }
}

impl std::error::Error for MemoryError {}

impl From<anyhow::Error> for MemoryError {
    fn from(error: anyhow::Error) -> Self {
        Self::Io(error)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemoryWriteOutcome {
    pub created_version_id: Option<String>,
    pub change: MemoryChange,
    pub document: MemoryDocument,
    pub index_updated: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemoryDeleteOutcome {
    pub created_version_id: Option<String>,
    pub index_updated: bool,
}

pub fn content_revision(content: &[u8]) -> String {
    format!("sha256:{}", hex(&Sha256::digest(content)))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Parse the leading `---` YAML frontmatter block. Only the keys cutex needs
/// are understood: top-level `name`, `description`, and `metadata.type`
/// (top-level `type` is accepted as a fallback). Returns `None` when the file
/// has no closed frontmatter block.
pub fn parse_frontmatter(content: &str) -> Option<MemoryFrontmatter> {
    let content = content.strip_prefix('\u{feff}').unwrap_or(content);
    let mut lines = content.lines();
    if lines.next()?.trim_end() != "---" {
        return None;
    }
    let mut frontmatter = MemoryFrontmatter::default();
    let mut top_level_type = None;
    let mut metadata = false;
    let mut metadata_indent = None;
    let mut block_areas = false;
    let mut raw_areas = Vec::new();
    let mut closed = false;
    for line in lines {
        let trimmed_end = line.trim_end();
        if trimmed_end == "---" || trimmed_end == "..." {
            closed = true;
            break;
        }
        let body = trimmed_end.trim_start();
        if body.is_empty() || body.starts_with('#') {
            continue;
        }
        let indent = trimmed_end.len() - body.len();
        if block_areas && metadata_indent.is_some_and(|level| indent >= level) {
            if let Some(item) = body.strip_prefix("- ") {
                raw_areas.push(unquote_yaml_scalar(item.trim()));
                continue;
            }
        }
        block_areas = false;
        let Some((key, raw_value)) = body.split_once(':') else {
            continue;
        };
        let key = key.trim();
        let value = unquote_yaml_scalar(raw_value.trim());
        if indent == 0 {
            metadata = key == "metadata" && value.is_empty();
            metadata_indent = None;
            match key {
                "name" => frontmatter.name = Some(value),
                "description" => frontmatter.description = Some(value),
                "type" => top_level_type = Some(value),
                _ => {}
            }
        } else if metadata && indent == *metadata_indent.get_or_insert(indent) {
            match key {
                "type" if !value.is_empty() => frontmatter.memory_type = Some(value),
                "areas" => {
                    block_areas = value.is_empty();
                    raw_areas = parse_inline_areas(&value);
                }
                "review" if !value.is_empty() => {
                    frontmatter.review = parse_review(&value);
                    frontmatter.invalid_review = frontmatter.review.is_none();
                }
                _ => {}
            }
        }
    }
    for area in raw_areas {
        if !is_kebab_slug(&area) || frontmatter.areas.contains(&area) || frontmatter.areas.len() == 3 {
            frontmatter.invalid_areas = true;
        } else {
            frontmatter.areas.push(area);
        }
    }
    if !closed {
        return None;
    }
    if frontmatter.memory_type.is_none() {
        frontmatter.memory_type = top_level_type;
    }
    Some(frontmatter)
}

fn parse_inline_areas(value: &str) -> Vec<String> {
    let list = value.strip_prefix('[').and_then(|value| value.strip_suffix(']')).unwrap_or(value);
    if list.trim().is_empty() {
        return Vec::new();
    }
    list.split(',').map(|item| unquote_yaml_scalar(item.trim())).collect()
}

fn parse_review(value: &str) -> Option<String> {
    let date = chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d").ok()?;
    (value.len() == 10 && date.format("%Y-%m-%d").to_string() == value).then(|| value.to_string())
}

fn unquote_yaml_scalar(value: &str) -> String {
    let value = match value.find(" #") {
        Some(index) if !value.starts_with('"') && !value.starts_with('\'') => {
            value[..index].trim_end()
        }
        _ => value,
    };
    if value.len() >= 2 && value.starts_with('"') && value.ends_with('"') {
        value[1..value.len() - 1]
            .replace("\\\"", "\"")
            .replace("\\\\", "\\")
    } else if value.len() >= 2 && value.starts_with('\'') && value.ends_with('\'') {
        value[1..value.len() - 1].replace("''", "'")
    } else {
        value.to_string()
    }
}

pub fn is_kebab_slug(value: &str) -> bool {
    !value.is_empty()
        && value.chars().count() <= MAX_MEMORY_NAME_CHARS
        && value.split('-').all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        })
}

/// Validate a memory entry (not `MEMORY.md`) written through the API.
pub fn validate_memory_content(content: &str) -> Result<MemoryFrontmatter, MemoryError> {
    if content.len() > MAX_MEMORY_FILE_BYTES {
        return Err(MemoryError::InvalidContent(format!(
            "memory files are limited to {MAX_MEMORY_FILE_BYTES} bytes"
        )));
    }
    let frontmatter = parse_frontmatter(content).ok_or_else(|| {
        MemoryError::InvalidContent(
            "memory content must start with a closed --- YAML frontmatter block".to_string(),
        )
    })?;
    match frontmatter.name.as_deref() {
        Some(name) if is_kebab_slug(name) => {}
        _ => {
            return Err(MemoryError::InvalidContent(format!(
            "frontmatter name must be a kebab-case slug of at most {MAX_MEMORY_NAME_CHARS} chars"
        )))
        }
    }
    match frontmatter.description.as_deref() {
        Some(description)
            if !description.trim().is_empty()
                && description.chars().count() <= MAX_MEMORY_DESCRIPTION_CHARS
                && !description.chars().any(char::is_control) => {}
        _ => {
            return Err(MemoryError::InvalidContent(format!(
                "frontmatter description must be one non-empty line of at most {MAX_MEMORY_DESCRIPTION_CHARS} chars"
            )))
        }
    }
    match frontmatter.memory_type.as_deref() {
        Some(memory_type) if MEMORY_TYPES.contains(&memory_type) => {}
        _ => {
            return Err(MemoryError::InvalidContent(
                "frontmatter metadata.type must be one of user, feedback, project, reference"
                    .to_string(),
            ))
        }
    }
    Ok(frontmatter)
}

#[derive(Clone, Debug)]
pub struct MemoryStore {
    dir: PathBuf,
}

impl MemoryStore {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }

    pub fn for_project(project_id: &ProjectId) -> anyhow::Result<Self> {
        Ok(Self::new(project_memory_dir(project_id)?))
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Create the directory (agents need it to exist before writing).
    pub fn ensure_dir(&self) -> anyhow::Result<()> {
        fs::create_dir_all(&self.dir)
            .with_context(|| format!("failed to create memory dir {}", self.dir.display()))
    }

    fn path(&self, file: &MemoryFileName) -> PathBuf {
        self.dir.join(file.as_str())
    }

    /// Serialises cooperating API writers across daemon/CLI processes, including the revision
    /// check, topic mutation and generated index. Direct agent file writes do not participate in this advisory lock.
    fn write_lock(&self) -> anyhow::Result<fs::File> {
        let lock = self.lock_before_recovery()?;
        history::History::recover(self)?;
        Ok(lock)
    }

    // Only receipt lookup may precede recovery. Hold the same directory
    // lock from lookup through recovery and any subsequent mutation.
    fn lock_before_recovery(&self) -> anyhow::Result<fs::File> {
        self.ensure_dir()?;
        history::History::location(self)?;
        let mut options = fs::OpenOptions::new();
        options.create(true).truncate(false).read(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        }
        #[cfg(windows)] {
            use std::os::windows::fs::OpenOptionsExt;
            options.custom_flags(windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT);
        }
        let lock = options.open(self.dir.join(".memory.lock"))?;
        anyhow::ensure!(is_regular(&lock.metadata()?), "unsafe_memory_link");
        fs2::FileExt::lock_exclusive(&lock).context("lock memory mutations")?;
        Ok(lock)
    }

    fn read_raw(
        &self,
        file: &MemoryFileName,
    ) -> Result<Option<(Vec<u8>, fs::Metadata)>, MemoryError> {
        let limit = match file {
            MemoryFileName::Index => MAX_MEMORY_INDEX_BYTES,
            MemoryFileName::Entry(_) => MAX_MEMORY_FILE_BYTES,
        };
        self.read_raw_bounded(file, limit as u64 + 1)
    }

    fn read_raw_bounded(
        &self,
        file: &MemoryFileName,
        limit: u64,
    ) -> Result<Option<(Vec<u8>, fs::Metadata)>, MemoryError> {
        let path = self.path(file);
        let metadata = match fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => {
                return Err(MemoryError::Io(
                    anyhow::Error::new(error).context(format!("failed to stat {}", path.display())),
                ))
            }
        };
        if !is_regular(&metadata) {
            // Symlinks and directories are never followed or served.
            return Ok(None);
        }
        let mut bytes = Vec::new();
        match open_without_following_links(&path) {
            Ok(file) if is_regular(&file.metadata().context("stat open memory file")?) => file.take(limit).read_to_end(&mut bytes)
                .with_context(|| format!("failed to read {}", path.display()))?,
            Ok(_) => return Ok(None),
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(anyhow::Error::new(error).context(format!("failed to open {}", path.display())).into()),
        };

        Ok(Some((bytes, metadata)))
    }

    fn document(file: &MemoryFileName, bytes: Vec<u8>, metadata: &fs::Metadata) -> MemoryDocument {
        let revision = content_revision(&bytes);
        let size = bytes.len() as u64;
        let content = String::from_utf8_lossy(&bytes).into_owned();
        let frontmatter = match file {
            MemoryFileName::Index => None,
            MemoryFileName::Entry(_) => parse_frontmatter(&content),
        };
        MemoryDocument {
            file: file.as_str().to_string(),
            content,
            frontmatter,
            revision,
            bytes: size,
            updated_at: modified_rfc3339(metadata),
        }
    }

    pub fn read(&self, file: &MemoryFileName) -> Result<MemoryDocument, MemoryError> {
        if *file == MemoryFileName::Index {
            return self.read_index()?.ok_or(MemoryError::NotFound);
        }
        let (bytes, metadata) = self.read_raw_bounded(file, u64::MAX)?.ok_or(MemoryError::NotFound)?;
        Ok(Self::document(file, bytes, &metadata))
    }

    pub fn read_index(&self) -> Result<Option<MemoryDocument>, MemoryError> {
        Ok(self.index_view_with_diagnostics(false)?.index)
    }

    #[cfg(test)]
    fn list(&self) -> Result<Vec<MemoryEntry>, MemoryError> {
        Ok(self.index_view()?.entries)
    }

    fn check_expected(
        current: Option<&str>,
        expected: &ExpectedRevision,
    ) -> Result<(), MemoryError> {
        let ok = match expected {
            ExpectedRevision::Any => true,
            ExpectedRevision::Absent => current.is_none(),
            ExpectedRevision::Exact(revision) => current == Some(revision.as_str()),
        };
        if ok {
            Ok(())
        } else {
            Err(MemoryError::RevisionConflict {
                current: current.map(str::to_string),
            })
        }
    }

    /// Validate and write the topic under the same lock as index generation.
    /// Keep accepting the old updateIndex argument from existing clients.
    pub fn write(
        &self,
        file: &MemoryFileName,
        content: &str,
        expected: &ExpectedRevision,
        _update_index: bool,
    ) -> Result<MemoryWriteOutcome, MemoryError> {
        if *file == MemoryFileName::Index {
            return Err(MemoryError::IndexReadOnly);
        }
        validate_memory_content(content)?;
        let _guard = self.write_lock()?;
        let current = self.entry_revision(file)?;
        Self::check_expected(current.as_deref(), expected)?;
        let journal = history::History::begin_management(self, file)?;
        crate::config::atomic::write_private_bytes_atomic(&self.path(file), content.as_bytes())?;
        let created_version_id = journal.map(|h| h.management(self, file, Some(content.as_bytes()))).transpose()?.flatten();
        let index_updated = self.reconcile_after_mutation();
        let document = self.read(file)?;
        Ok(MemoryWriteOutcome {
            created_version_id,
            change: if current.is_some() {
                MemoryChange::Updated
            } else {
                MemoryChange::Created
            },
            document,
            index_updated,
        })
    }

    /// Delete one topic and rebuild its index.
    pub fn delete(
        &self,
        file: &MemoryFileName,
        expected: &ExpectedRevision,
    ) -> Result<MemoryDeleteOutcome, MemoryError> {
        if *file == MemoryFileName::Index {
            return Err(MemoryError::IndexReadOnly);
        }
        let _guard = self.write_lock()?;
        let current = self.entry_revision(file)?.ok_or(MemoryError::NotFound)?;
        Self::check_expected(Some(&current), expected)?;
        let journal = history::History::begin_management(self, file)?;
        let path = self.path(file);
        fs::remove_file(&path).with_context(|| format!("failed to delete {}", path.display()))?;
        let created_version_id = journal.map(|h| h.management(self, file, None)).transpose()?.flatten();
        Ok(MemoryDeleteOutcome { created_version_id, index_updated: self.reconcile_after_mutation() })
    }

    fn entry_revision(&self, file: &MemoryFileName) -> Result<Option<String>, MemoryError> {
        let Some((bytes, _)) = self.read_raw(file)? else { return Ok(None) };
        if bytes.len() <= MAX_MEMORY_FILE_BYTES {
            return Ok(Some(content_revision(&bytes)));
        }
        // Existing direct-write files may be over budget. Preserve the hash
        // precondition without loading their entire contents into memory.
        use std::io::BufReader;
        let input = open_without_following_links(&self.path(file)).context("open memory topic")?;
        if !is_regular(&input.metadata().context("stat open memory topic")?) {
            return Ok(None);
        }
        let mut input = BufReader::new(input);
        let mut hasher = Sha256::new();
        io::copy(&mut input, &mut hasher).context("hash memory topic")?;
        Ok(Some(format!("sha256:{}", hex(&hasher.finalize()))))
    }

    fn reconcile_after_mutation(&self) -> bool {
        match self.reconcile_index_locked(false) {
            Ok((_, updated)) => updated,
            Err(error) => {
                eprintln!("memory topic changed but its index refresh failed: {error}");
                false
            }
        }
    }
}

fn open_without_following_links(path: &Path) -> io::Result<fs::File> {
    let mut options = fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT;
        options.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    }
    options.open(path)
}

fn is_regular(metadata: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
        if metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return false;
        }
    }
    metadata.is_file()
}

fn modified_rfc3339(metadata: &fs::Metadata) -> Option<String> {
    metadata
        .modified()
        .ok()
        .map(|time| chrono::DateTime::<chrono::Utc>::from(time).to_rfc3339())
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) fn temp_store() -> MemoryStore {
        MemoryStore::new(
            std::env::temp_dir()
                .join(format!("cutex-memory-store-{}", uuid::Uuid::new_v4()))
                .join("memory"),
        )
    }

    const FEEDBACK: &str = "---\nname: test-style\ndescription: Prefer real DB in integration tests\nmetadata:\n  type: feedback\n---\n\nDo not mock the database.\n**Why:** a mock hid a migration bug.\n**How to apply:** integration tests.\n";

    #[test]
    fn memory_store_process_mutation() {
        let Some(dir) = crate::config::env::var_os("CUTEX_MEMORY_LOCK_TEST_DIR") else { return };
        let store = MemoryStore::new(PathBuf::from(dir));
        let mode = crate::config::env::var("CUTEX_MEMORY_LOCK_TEST_MODE").unwrap();
        fs::write(store.dir.join(format!("ready-{mode}")), b"").unwrap();
        if mode == "write" || mode == "delete" {
            let file = MemoryFileName::parse("shared.md").unwrap();
            let expected = ExpectedRevision::Exact(content_revision(FEEDBACK.as_bytes()));
            let conflict = if mode == "write" {
                store.write(&file, &format!("{FEEDBACK}child\n"), &expected, true).map(|_| ()).unwrap_err()
            } else {
                store.delete(&file, &expected).map(|_| ()).unwrap_err()
            };
            assert!(matches!(conflict, MemoryError::RevisionConflict { .. }));
        } else {
            for i in 0..8 {
                let file = MemoryFileName::parse(&format!("{mode}-{i}.md")).unwrap();
                store.write(&file, FEEDBACK, &ExpectedRevision::Absent, true).unwrap();
            }
        }
    }

    fn mutation_child(store: &MemoryStore, mode: &str) -> std::process::Child {
        std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "memory::store::tests::memory_store_process_mutation", "--nocapture"])
            .env_remove("TETHYS_UNE_MEMORY_LOCK_TEST_DIR")
            .env("CUTEX_MEMORY_LOCK_TEST_DIR", &store.dir)
            .env_remove("TETHYS_UNE_MEMORY_LOCK_TEST_MODE")
            .env("CUTEX_MEMORY_LOCK_TEST_MODE", mode)
            .spawn().unwrap()
    }

    fn wait_ready(store: &MemoryStore, modes: &[&str]) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while !modes.iter().all(|mode| store.dir.join(format!("ready-{mode}")).exists()) {
            assert!(std::time::Instant::now() < deadline, "memory children did not reach the mutation lock");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }

    #[test]
    fn cross_process_writes_and_deletes_check_revision_under_the_directory_lock() {
        // The parent and both workers resolve the default projects root for history.
        if crate::test_support::test_runs_in_private_home(
            "memory::store::tests::cross_process_writes_and_deletes_check_revision_under_the_directory_lock",
        ) {
            return;
        }
        let store = temp_store();
        let file = MemoryFileName::parse("shared.md").unwrap();
        store.write(&file, FEEDBACK, &ExpectedRevision::Absent, true).unwrap();
        let lock = store.write_lock().unwrap();
        let mut children = [mutation_child(&store, "write"), mutation_child(&store, "delete")];
        wait_ready(&store, &["write", "delete"]);
        // Simulate another cooperating writer finishing its critical section while both subprocess
        // mutations wait on the same OS lock. They must compare revisions only after it releases.
        let updated = format!("{FEEDBACK}parent\n");
        crate::config::atomic::write_private_bytes_atomic(&store.path(&file), updated.as_bytes()).unwrap();
        drop(lock);
        for child in &mut children { assert!(child.wait().unwrap().success()); }
        assert_eq!(store.read(&file).unwrap().content, updated);
        fs::remove_dir_all(store.dir.parent().unwrap()).unwrap();
    }

    #[test]
    fn cross_process_entry_writes_preserve_every_index_line() {
        // Workers must not inherit a sibling fixture's transient HOME.
        if crate::test_support::test_runs_in_private_home(
            "memory::store::tests::cross_process_entry_writes_preserve_every_index_line",
        ) {
            return;
        }
        let store = temp_store();
        let lock = store.write_lock().unwrap();
        let mut children = [mutation_child(&store, "a"), mutation_child(&store, "b")];
        wait_ready(&store, &["a", "b"]);
        drop(lock);
        for child in &mut children { assert!(child.wait().unwrap().success()); }
        assert_eq!(store.list().unwrap().len(), 16);
        let index = store.read_index().unwrap().unwrap().content;
        for mode in ["a", "b"] { for i in 0..8 {
            assert!(index.contains(&format!("]({mode}-{i}.md)")), "{index}");
        } }
        fs::remove_dir_all(store.dir.parent().unwrap()).unwrap();
    }

    #[test]
    fn project_key_is_safe_deterministic_and_case_distinct() {
        let key = project_memory_key("Team:Alpha");
        assert!(key.starts_with("team-alpha-"), "{key}");
        assert_eq!(key, project_memory_key("Team:Alpha"));
        assert_ne!(key, project_memory_key("team:alpha"));
        assert!(key
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-'));
        assert!(project_memory_key("::").starts_with("project-"));
    }

    #[test]
    fn file_names_reject_traversal_and_odd_names() {
        assert_eq!(
            MemoryFileName::parse("MEMORY.md").unwrap(),
            MemoryFileName::Index
        );
        assert!(MemoryFileName::parse("feedback_testing.md").is_ok());
        assert!(MemoryFileName::parse("a.b-c.md").is_ok());
        for bad in [
            "../x.md",
            "..\\x.md",
            "x/y.md",
            ".hidden.md",
            "Upper.md",
            "x.txt",
            ".md",
            "memory.MD",
            "x.md.",
            "",
            "a b.md",
            "C:x.md",
            "x%2F.md",
        ] {
            assert!(MemoryFileName::parse(bad).is_err(), "{bad}");
        }
        assert!(MemoryFileName::parse(&format!("{}.md", "a".repeat(126))).is_err());
    }

    #[test]
    fn frontmatter_parses_metadata_type_quotes_and_fallback() {
        let parsed = parse_frontmatter(FEEDBACK).unwrap();
        assert_eq!(parsed.name.as_deref(), Some("test-style"));
        assert_eq!(parsed.memory_type.as_deref(), Some("feedback"));
        let quoted = "---\nname: \"x-y\"\ndescription: 'it''s fine' \ntype: user\n---\nbody";
        let parsed = parse_frontmatter(quoted).unwrap();
        assert_eq!(parsed.name.as_deref(), Some("x-y"));
        assert_eq!(parsed.description.as_deref(), Some("it's fine"));
        assert_eq!(parsed.memory_type.as_deref(), Some("user"));
        assert!(parse_frontmatter("no frontmatter").is_none());
        assert!(parse_frontmatter("---\nname: open\n").is_none());
    }

    #[test]
    fn validation_requires_slug_description_and_type() {
        assert!(validate_memory_content(FEEDBACK).is_ok());
        for bad in [
            "body only",
            "---\nname: Bad Name\ndescription: d\nmetadata:\n  type: user\n---\n",
            "---\nname: ok\ndescription: \nmetadata:\n  type: user\n---\n",
            "---\nname: ok\ndescription: d\nmetadata:\n  type: secret\n---\n",
            "---\nname: ok\ndescription: d\n---\n",
        ] {
            assert!(validate_memory_content(bad).is_err(), "{bad}");
        }
        let huge = format!("{FEEDBACK}{}", "x".repeat(MAX_MEMORY_FILE_BYTES));
        assert!(validate_memory_content(&huge).is_err());
    }

    #[test]
    fn store_round_trip_with_revisions_and_index_maintenance() {
        // Each revision check resolves the projects root during history recovery.
        if crate::test_support::test_runs_in_private_home(
            "memory::store::tests::store_round_trip_with_revisions_and_index_maintenance",
        ) {
            return;
        }
        let store = temp_store();
        assert!(store.list().unwrap().is_empty());
        assert!(store.read_index().unwrap().is_none());
        let file = MemoryFileName::parse("test-style.md").unwrap();

        let created = store
            .write(&file, FEEDBACK, &ExpectedRevision::Absent, true)
            .unwrap();
        assert_eq!(created.change, MemoryChange::Created);
        assert!(created.index_updated);
        assert_eq!(
            created.document.revision,
            content_revision(FEEDBACK.as_bytes())
        );
        let index = store.read_index().unwrap().unwrap();
        assert!(index.content.contains("](test-style.md)"));
        assert!(index.frontmatter.is_none());

        let conflict = store
            .write(&file, FEEDBACK, &ExpectedRevision::Absent, true)
            .unwrap_err();
        assert!(matches!(
            conflict,
            MemoryError::RevisionConflict { current: Some(_) }
        ));
        let stale = store
            .write(
                &file,
                FEEDBACK,
                &ExpectedRevision::Exact("sha256:00".into()),
                true,
            )
            .unwrap_err();
        assert!(matches!(stale, MemoryError::RevisionConflict { .. }));

        let updated_content = FEEDBACK.replace("Prefer real DB", "Use the real DB");
        let updated = store
            .write(
                &file,
                &updated_content,
                &ExpectedRevision::Exact(created.document.revision.clone()),
                true,
            )
            .unwrap();
        assert_eq!(updated.change, MemoryChange::Updated);
        assert!(updated.index_updated);
        let index = store.read_index().unwrap().unwrap().content;
        assert!(index.contains("Use the real DB") && !index.contains("Prefer real DB"));
        assert_eq!(index.lines().count(), 1);

        let entries = store.list().unwrap();
        assert_eq!(entries.len(), 1, "MEMORY.md is not an entry");
        assert_eq!(entries[0].file, "test-style.md");
        assert_eq!(entries[0].name.as_deref(), Some("test-style"));
        assert_eq!(entries[0].memory_type.as_deref(), Some("feedback"));
        assert_eq!(entries[0].bytes, updated_content.len() as u64);
        assert!(entries[0].updated_at.is_some());

        // Unknown or unsafe files in the directory are ignored by list.
        fs::write(store.dir().join("Notes.txt"), "x").unwrap();
        assert_eq!(store.list().unwrap().len(), 1);

        assert!(matches!(
            store.write(&file, "no frontmatter", &ExpectedRevision::Any, true),
            Err(MemoryError::InvalidContent(_))
        ));
        assert!(matches!(
            store.delete(&MemoryFileName::Index, &ExpectedRevision::Any),
            Err(MemoryError::IndexReadOnly)
        ));
        assert!(matches!(
            store.delete(&file, &ExpectedRevision::Exact("sha256:00".into())),
            Err(MemoryError::RevisionConflict { .. })
        ));
        let deleted = store
            .delete(&file, &ExpectedRevision::Exact(updated.document.revision))
            .unwrap();
        assert!(deleted.index_updated);
        assert!(matches!(store.read(&file), Err(MemoryError::NotFound)));
        assert_eq!(store.read_index().unwrap().unwrap().content, "");
        assert!(matches!(
            store.delete(&file, &ExpectedRevision::Any),
            Err(MemoryError::NotFound)
        ));

        assert!(matches!(
            store.write(&MemoryFileName::Index, "# anything\n", &ExpectedRevision::Any, true),
            Err(MemoryError::IndexReadOnly)
        ));
        fs::remove_dir_all(store.dir().parent().unwrap()).unwrap();
    }
}

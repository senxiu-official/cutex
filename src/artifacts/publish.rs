//! Publishing a file as a version (MCP `artifact_publish`, owner `POST
//! /v2/artifact-store`, auto capture): path rules, reading / hashing, git
//! provenance, the store write, the quota notice and the events.

use crate::platform::lock_accounting::checked_operation;
use std::collections::HashMap;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use serde_json::{json, Value};

use super::host::{ArtifactHost, QUOTA_NOTIFIED_KEY};
use super::paths::{self, PathError, Resolved};
use super::store::{ArtifactStore, Content, NewVersion, Outcome, StoreError};
use super::{GitInfo, Producer, Scope};
use crate::config::artifacts::ArtifactSettings;

#[derive(Clone, Debug)]
pub struct PublishRequest {
    pub notify_readers: bool,
    pub scope: Scope,
    pub path: String,
    /// Relative paths are joined to this.
    pub base: Option<PathBuf>,
    /// The file must be inside one of these.
    pub roots: Vec<PathBuf>,
    /// Narrow PA-only workspace exception, supplied by the authenticated host.
    pub private_workspaces: Vec<paths::PrivateWorkspace>,
    /// Default names are relative to the first of these containing the file.
    pub name_bases: Vec<PathBuf>,
    pub name: Option<String>,
    pub kind: Option<String>,
    pub audience: Option<String>,
    pub purpose: Option<String>,
    pub note: Option<String>,
    pub producer: Producer,
}

#[derive(Debug)]
pub enum PublishError {
    Invalid(String),
    Forbidden(String),
    QuotaFull { used: u64, quota: u64 },
    Store(anyhow::Error),
}

impl std::fmt::Display for PublishError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(message) | Self::Forbidden(message) => f.write_str(message),
            Self::QuotaFull { used, quota } => write!(f, "the artifact store is full ({used} of {quota} bytes used)"),
            Self::Store(error) => write!(f, "the artifact store is unavailable: {error:#}"),
        }
    }
}

impl From<PathError> for PublishError {
    fn from(error: PathError) -> Self {
        match error {
            PathError::Invalid(message) => Self::Invalid(message),
            PathError::Forbidden(message) => Self::Forbidden(message),
            PathError::Busy(message) => Self::Store(anyhow::anyhow!(message)),
        }
    }
}

impl From<StoreError> for PublishError {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::QuotaFull { used, quota } => Self::QuotaFull { used, quota },
            StoreError::Invalid(message) => Self::Invalid(message),
            other => Self::Store(anyhow::anyhow!("{other}")),
        }
    }
}

/// Stream a file's sha256.
pub fn hash_file(path: &Path) -> std::io::Result<String> {
    hash_reader(&mut std::fs::File::open(path)?)
}

fn hash_reader(file: &mut std::fs::File) -> std::io::Result<String> {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; 1024 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(format!("{:x}", hasher.finalize()))
}

/// Read a resolved file: copied when it fits `maxBlobBytes`, else
/// registered (hashed up to `hashExternalMaxBytes` when `hash_external`).
pub fn read_content(resolved: &Resolved, settings: &ArtifactSettings, hash_external: bool) -> Result<(Content, Vec<u8>), PublishError> {
    let cannot = |error: std::io::Error| PublishError::Invalid(format!("cannot read {}: {error}", resolved.display()));
    if resolved.bytes <= settings.max_blob_bytes {
        let mut bytes = Vec::with_capacity(resolved.bytes as usize);
        std::fs::File::open(&resolved.path)
            .map_err(cannot)?
            .take(settings.max_blob_bytes + 1)
            .read_to_end(&mut bytes)
            .map_err(cannot)?;
        if bytes.len() as u64 <= settings.max_blob_bytes {
            let sha256 = crate::asks::sha256_hex(&bytes);
            let sample = bytes[..bytes.len().min(8192)].to_vec();
            return Ok((Content::Blob { bytes, sha256 }, sample));
        }
    }
    let source_stamp = std::fs::File::open(&resolved.path).and_then(|file| super::raw::SourceStamp::of(&file)).map_err(cannot)?;
    let sha256 = if hash_external && resolved.bytes <= settings.hash_external_max_bytes {
        Some(hash_file(&resolved.path).map_err(cannot)?)
    } else {
        None
    };
    let mut sample = Vec::new();
    if let Ok(file) = std::fs::File::open(&resolved.path) {
        let _ = file.take(8192).read_to_end(&mut sample);
    }
    let after = std::fs::File::open(&resolved.path).and_then(|file| super::raw::SourceStamp::of(&file)).map_err(cannot)?;
    if after != source_stamp || after.bytes != resolved.bytes || Some((after.modified_ns / 1_000_000) as i64) != resolved.mtime_ms {
        return Err(PublishError::Invalid("the external source changed while publishing; retry".into()));
    }
    Ok((Content::External { sha256, bytes: resolved.bytes, source_stamp: Some(source_stamp) }, sample))
}

fn read_content_with_workspace(resolved: &Resolved, settings: &ArtifactSettings, hash_external: bool, workspace: Option<&paths::PrivateWorkspace>) -> Result<(Content, Vec<u8>), PublishError> {
    let Some(workspace) = workspace.filter(|workspace| workspace.contains(&resolved.path)) else {
        return read_content(resolved, settings, hash_external);
    };
    let cannot = |error: std::io::Error| PublishError::Invalid(format!("cannot read {}: {error}", resolved.display()));
    let mut file = workspace.open_for_publish(&resolved.path)?;
    let validate = |file: &std::fs::File| -> Result<(), PublishError> {
        workspace.validate_file(file).map_err(|error| PublishError::Forbidden(error.to_string()))?;
        Ok(())
    };
    let source_stamp = super::raw::SourceStamp::of(&file).map_err(cannot)?;
    if resolved.bytes <= settings.max_blob_bytes {
        let mut bytes = Vec::with_capacity(resolved.bytes as usize);
        (&mut file)
            .take(settings.max_blob_bytes + 1)
            .read_to_end(&mut bytes)
            .map_err(cannot)?;
        if bytes.len() as u64 <= settings.max_blob_bytes {
            validate(&file)?;
            let sha256 = crate::asks::sha256_hex(&bytes);
            let sample = bytes[..bytes.len().min(8192)].to_vec();
            return Ok((Content::Blob { bytes, sha256 }, sample));
        }
    }
    file.seek(SeekFrom::Start(0)).map_err(cannot)?;
    let sha256 = if hash_external && resolved.bytes <= settings.hash_external_max_bytes {
        Some(hash_reader(&mut file).map_err(cannot)?)
    } else {
        None
    };
    let mut sample = Vec::new();
    file.seek(SeekFrom::Start(0)).map_err(cannot)?;
    (&mut file).take(8192).read_to_end(&mut sample).map_err(cannot)?;
    validate(&file)?;
    let after = super::raw::SourceStamp::of(&file).map_err(cannot)?;
    if after != source_stamp || after.bytes != resolved.bytes || Some((after.modified_ns / 1_000_000) as i64) != resolved.mtime_ms {
        return Err(PublishError::Invalid("the external source changed while publishing; retry".into()));
    }
    Ok((Content::External { sha256, bytes: resolved.bytes, source_stamp: Some(source_stamp) }, sample))
}

/// Git provenance of files, cached per directory and work tree.
///
/// The work tree is agent-controlled (its `.git/config`, `info/attributes`
/// and any nested `.git` an agent plants), while this runs unsandboxed in
/// the management / bus process. So only object reads run: no `git status`
/// (it would run `core.fsmonitor`, clean / process filters and promisor
/// fetches the repository configures), transports are refused and lazy
/// fetches are off. `dirty` = the file differs from its `HEAD` version (or
/// is not in `HEAD`); compared without filters, so a CRLF checkout of an LF
/// blob still counts as clean.
#[derive(Default)]
pub struct GitCache {
    /// Directory → work tree root (None: not in a work tree).
    roots: HashMap<PathBuf, Option<PathBuf>>,
    commits: HashMap<PathBuf, Option<String>>,
}

/// Files over this size are reported dirty without hashing.
const GIT_COMPARE_MAX_BYTES: u64 = 64 * 1024 * 1024;

impl GitCache {
    /// `{commit, dirty}` of the work tree holding `file`, `None` outside a
    /// work tree or without a commit or git.
    pub fn info(&mut self, file: &Path) -> Option<GitInfo> {
        let dir = file.parent()?.to_path_buf();
        let root = match self.roots.get(&dir) {
            Some(root) => root.clone(),
            None => {
                let root = dir.ancestors().find(|candidate| candidate.join(".git").exists()).map(Path::to_path_buf);
                self.roots.insert(dir, root.clone());
                root
            }
        }?;
        let commit = match self.commits.get(&root) {
            Some(commit) => commit.clone(),
            None => {
                let commit = head_commit(&root);
                self.commits.insert(root.clone(), commit.clone());
                commit
            }
        }?;
        let dirty = !matches_head(&root, file);
        Some(GitInfo { commit, dirty })
    }
}

fn git_command(dir: &Path, args: &[&str]) -> std::process::Command {
    let mut command = std::process::Command::new("git");
    command
        .current_dir(dir)
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_NO_LAZY_FETCH", "1")
        .env("LC_ALL", "C")
        .args(["-c", "core.quotepath=false", "-c", "color.ui=false", "-c", "core.fsmonitor=false"])
        .args(["-c", "protocol.allow=never"]);
    for protocol in ["file", "ext", "ssh", "git", "http", "https"] {
        command.args(["-c", &format!("protocol.{protocol}.allow=never")]);
    }
    // Windows Rust 1.95 drains two pipes together. A single captured pipe
    // would take the blocking read_to_end path on an overlapped handle.
    command.args(args).stderr(std::process::Stdio::piped()).stdout(std::process::Stdio::piped());
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        command.creation_flags(windows_sys::Win32::System::Threading::CREATE_NO_WINDOW);
    }
    command
}

fn git(dir: &Path, args: &[&str]) -> Option<String> {
    let output = git_command(dir, args).stdin(std::process::Stdio::null()).output().ok()?;
    output.status.success().then(|| String::from_utf8_lossy(&output.stdout).trim().to_string())
}

/// `git hash-object --no-filters --stdin` of `bytes` (the repository's
/// object format).
fn hash_object(dir: &Path, bytes: &[u8]) -> Option<String> {
    let command = git_command(dir, &["hash-object", "--no-filters", "--stdin"]);
    let output = git_output_with_input(command, bytes)?;
    output.status.success().then(|| String::from_utf8_lossy(&output.stdout).trim().to_string())
}

fn git_output_with_input(mut command: std::process::Command, bytes: &[u8]) -> Option<std::process::Output> {
    use std::io::Write as _;

    let (child_stdin, mut stdin) = std::io::pipe().ok()?;
    command.stdin(child_stdin);
    std::thread::scope(|scope| {
        // A Git diagnostic may fill stderr before Git finishes reading stdin.
        let writer = std::thread::Builder::new().spawn_scoped(scope, move || stdin.write_all(bytes)).ok()?;
        let child = command.spawn();
        drop(command); // Close this copy of the read end, including on spawn failure.
        let output = checked_operation!(ProcessWait, child.ok()?.wait_with_output()).ok()?;
        checked_operation!(ThreadWait, writer.join()).ok()?.ok()?;
        Some(output)
    })
}

fn head_commit(root: &Path) -> Option<String> {
    let commit = git(root, &["rev-parse", "--verify", "--quiet", "HEAD^{commit}"])?;
    (commit.len() >= 7 && commit.bytes().all(|b| b.is_ascii_hexdigit())).then_some(commit)
}

/// Whether `file` has the content of its `HEAD` blob (raw, or with CRLF
/// line ends of an LF blob).
fn matches_head(root: &Path, file: &Path) -> bool {
    let Some(rel) = paths::relative(file, root).filter(|rel| !rel.is_empty()) else {
        return false;
    };
    let Some(blob) = git(root, &["rev-parse", "--verify", "--quiet", &format!("HEAD:{rel}")]) else {
        return false;
    };
    let Ok(metadata) = std::fs::metadata(file) else {
        return false;
    };
    if !metadata.is_file() || metadata.len() > GIT_COMPARE_MAX_BYTES {
        return false;
    }
    let Ok(bytes) = std::fs::read(file) else {
        return false;
    };
    if hash_object(root, &bytes).as_deref() == Some(blob.as_str()) {
        return true;
    }
    if bytes.windows(2).any(|pair| pair == b"\r\n") {
        let mut lf = Vec::with_capacity(bytes.len());
        let mut index = 0;
        while index < bytes.len() {
            if bytes[index] == b'\r' && bytes.get(index + 1) == Some(&b'\n') {
                index += 1;
                continue;
            }
            lf.push(bytes[index]);
            index += 1;
        }
        return hash_object(root, &lf).as_deref() == Some(blob.as_str());
    }
    false
}

/// Validate and read a publish request into a [`NewVersion`].
pub fn prepare(request: &PublishRequest, settings: &ArtifactSettings, git: &mut GitCache) -> Result<NewVersion, PublishError> {
    for (label, value, allowed) in [("audience", &request.audience, super::AUDIENCES), ("purpose", &request.purpose, super::PURPOSES)] {
        if value.as_deref().is_some_and(|v| !allowed.contains(&v)) {
            return Err(PublishError::Invalid(format!("{label}: one of {}", allowed.join(", "))));
        }
    }
    if let Some(kind) = &request.kind {
        if !super::is_kind(kind) {
            return Err(PublishError::Invalid(format!("kind: one of {}", super::KINDS.join(", "))));
        }
    }
    let name = match &request.name {
        Some(name) => Some(
            super::clean_name(name).ok_or_else(|| PublishError::Invalid(format!("name: 1-{} characters", super::MAX_NAME_CHARS)))?,
        ),
        None => None,
    };
    if request.private_workspaces.iter().any(|workspace| !workspace.permits_producer(&request.producer, &request.scope)) {
        return Err(PublishError::Forbidden("the private workspace belongs to a different producer".into()));
    }
    let resolved = paths::resolve_with_workspaces(&request.path, request.base.as_deref(), &request.roots, &request.private_workspaces)?;
    let name = name.unwrap_or_else(|| paths::default_name(&resolved.path, &request.name_bases));
    let workspace = request.private_workspaces.iter().find(|workspace| workspace.contains(&resolved.path));
    let (content, sample) = read_content_with_workspace(&resolved, settings, true, workspace)?;
    let source_path = resolved.display();
    Ok(NewVersion {
        notify_readers: request.notify_readers,
        scope: request.scope.clone(),
        default_kind: paths::default_kind_of(&name, &source_path).to_string(),
        media_type: paths::media_type(&source_path, &name, &sample),
        name,
        kind: request.kind.clone(),
        audience: request.audience.clone(),
        purpose: request.purpose.clone(),
        content,
        source_path,
        source_mtime_ms: resolved.mtime_ms,
        note: super::clean_note(request.note.as_deref()),
        git: git.info(&resolved.path),
        producer: request.producer.clone(),
    })
}

/// Write a prepared version: quota notice once per full episode, events.
pub fn commit(host: &dyn ArtifactHost, store: &ArtifactStore, new: NewVersion, now: DateTime<Utc>) -> Result<Outcome, PublishError> {
    let settings = host.settings();
    let name = new.name.clone();
    let session = new.producer.session_id.clone();
    match store.publish(new, settings.quota_bytes, now) {
        Ok(outcome) => {
            if store.meta(QUOTA_NOTIFIED_KEY).ok().flatten().is_some() {
                let _ = store.set_meta(QUOTA_NOTIFIED_KEY, None);
            }
            emit_outcome(host, &outcome);
            Ok(outcome)
        }
        Err(StoreError::QuotaFull { used, quota }) => {
            if store.meta(QUOTA_NOTIFIED_KEY).ok().flatten().is_none() {
                let _ = store.set_meta(QUOTA_NOTIFIED_KEY, Some(&crate::asks::now_rfc3339(now)));
                host.quota_full(session.as_deref(), &name, used, quota);
            }
            Err(PublishError::QuotaFull { used, quota })
        }
        Err(error) => Err(error.into()),
    }
}

/// [`prepare`] + [`commit`].
pub fn publish(host: &dyn ArtifactHost, request: &PublishRequest, now: DateTime<Utc>) -> Result<Outcome, PublishError> {
    let settings = host.settings();
    let store = host.store().map_err(PublishError::Store)?;
    let new = prepare(request, &settings, &mut GitCache::default())?;
    commit(host, &store, new, now)
}

pub fn published_event(outcome: &Outcome) -> Value {
    json!({
        "artifactId": outcome.artifact.artifact_id,
        "version": outcome.version.version,
        "scope": outcome.artifact.scope,
        "name": outcome.artifact.name,
        "kind": outcome.artifact.kind,
        "producer": outcome.version.producer,
        "newVersion": outcome.new_version,
    })
}

pub fn updated_event(artifact: &super::ArtifactSummary, change: &str) -> Value {
    json!({
        "artifactId": artifact.artifact_id,
        "scope": artifact.scope,
        "change": change,
        "revision": artifact.revision,
    })
}

/// `published` (also for a no-op publish) plus `updated` for the metadata
/// changes the publish made.
pub fn emit_outcome(host: &dyn ArtifactHost, outcome: &Outcome) {
    host.emit(super::EVENT_PUBLISHED, published_event(outcome));
    for change in &outcome.changes {
        host.emit(super::EVENT_UPDATED, updated_event(&outcome.artifact, change));
    }
}

#[cfg(test)]
mod tests {
    use super::super::host::tests::TestHost;
    use super::*;

    fn request(_host: &TestHost, workspace: &Path, path: &str) -> PublishRequest {
        PublishRequest {
            notify_readers: false,
            scope: Scope::project("proj-a"),
            path: path.into(),
            base: Some(workspace.to_path_buf()),
            roots: vec![workspace.to_path_buf()],
            private_workspaces: Vec::new(),
            name_bases: vec![workspace.to_path_buf()],
            name: None,
            kind: None,
            audience: None,
            purpose: None,
            note: Some(" first ".into()),
            producer: super::super::store::tests::agent("cutex.a"),
        }
    }

    /// The desktop's 「从工作区发布…」 sends an owner label as the name; the
    /// media type and default kind still follow the published file.
    #[test]
    fn a_label_name_keeps_the_files_media_type_and_kind() {
        let host = TestHost::new("publish-label");
        let workspace = host.workspace("ws");
        std::fs::create_dir_all(workspace.join("out")).unwrap();
        std::fs::write(workspace.join("out/page.html"), "<!DOCTYPE html>\n<html><body><h1>Hi</h1></body></html>\n").unwrap();
        std::fs::write(workspace.join("out/paper.pdf"), b"%PDF-1.4\n%\xe2\xe3\xcf\xd3\n1 0 obj\n").unwrap();
        std::fs::write(workspace.join("out/photo.JPG"), [0xff, 0xd8, 0xff, 0xe0, 0x00, 0x10, b'J', b'F', b'I', b'F', 0x00]).unwrap();
        let now = Utc::now();
        for (path, label, media, kind) in [
            ("out/page.html", "round2-html-artifact", "text/html", "report"),
            ("out/paper.pdf", "round2-pdf-artifact", "application/pdf", "report"),
            ("out/photo.JPG", "Holiday photo", "image/jpeg", "figure"),
        ] {
            let mut named = request(&host, &workspace, path);
            named.name = Some(label.into());
            let published = publish(&host, &named, now).unwrap();
            assert_eq!((published.version.media_type.as_str(), published.artifact.kind.as_str()), (media, kind), "{path}");
        }
    }

    #[test]
    fn publishes_blobs_externals_and_emits_events() {
        let host = TestHost::new("publish");
        let workspace = host.workspace("ws");
        std::fs::create_dir_all(workspace.join("reports")).unwrap();
        std::fs::write(workspace.join("reports/r.md"), "# R\n").unwrap();
        let now = Utc::now();
        let first = publish(&host, &request(&host, &workspace, "reports/r.md"), now).unwrap();
        assert_eq!(first.artifact.name, "reports/r.md");
        assert_eq!(first.artifact.kind, "report");
        assert_eq!(first.version.media_type, "text/markdown");
        assert_eq!(first.version.note.as_deref(), Some("first"));
        assert_eq!(first.version.storage, "blob");
        assert!(first.version.source_path.ends_with("r.md"));
        assert!(!first.version.source_path.starts_with(r"\\?\"));
        assert_eq!(host.methods(), vec![super::super::EVENT_PUBLISHED]);
        let again = publish(&host, &request(&host, &workspace, "reports/r.md"), now).unwrap();
        assert!(!again.new_version);
        assert_eq!(host.events.borrow()[1].1["newVersion"], false);
        // Over maxBlobBytes: registered, hashed (under hashExternalMaxBytes).
        host.settings.borrow_mut().max_blob_bytes = 4;
        std::fs::write(workspace.join("reports/big.csv"), "a,b\n1,2\n").unwrap();
        let big = publish(&host, &request(&host, &workspace, "reports/big.csv"), now).unwrap();
        assert_eq!((big.version.storage.as_str(), big.version.bytes), ("external", 8));
        assert!(big.version.sha256.is_some());
        assert_eq!(big.artifact.kind, "table");
        host.settings.borrow_mut().hash_external_max_bytes = 0;
        std::fs::write(workspace.join("reports/big.csv"), "a,b\n3,4\n").unwrap();
        let unhashed = publish(&host, &request(&host, &workspace, "reports/big.csv"), now).unwrap();
        assert!(unhashed.version.sha256.is_none());
        assert!(unhashed.new_version);
        // Explicit name / kind; bad kind; forbidden path.
        let mut named = request(&host, &workspace, "reports/r.md");
        named.name = Some("Regression".into());
        named.kind = Some("plan".into());
        let named = publish(&host, &named, now).unwrap();
        assert_eq!((named.artifact.name.as_str(), named.artifact.kind.as_str()), ("Regression", "plan"));
        assert_eq!(named.version.media_type, "text/markdown");
        let mut bad = request(&host, &workspace, "reports/r.md");
        bad.kind = Some("poem".into());
        assert!(matches!(publish(&host, &bad, now), Err(PublishError::Invalid(_))));
        let outside = host.workspace("outside");
        std::fs::write(outside.join("x.md"), "x").unwrap();
        let escape = request(&host, &workspace, &outside.join("x.md").display().to_string());
        assert!(matches!(publish(&host, &escape, now), Err(PublishError::Forbidden(_))));
    }

    #[test]
    fn quota_full_notifies_once_per_episode() {
        let host = TestHost::new("quota");
        let workspace = host.workspace("ws");
        host.settings.borrow_mut().quota_bytes = 10;
        std::fs::write(workspace.join("a.md"), "12345678").unwrap();
        std::fs::write(workspace.join("b.md"), "abcdefgh").unwrap();
        std::fs::write(workspace.join("c.md"), "ABCDEFGH").unwrap();
        let now = Utc::now();
        publish(&host, &request(&host, &workspace, "a.md"), now).unwrap();
        assert!(matches!(publish(&host, &request(&host, &workspace, "b.md"), now), Err(PublishError::QuotaFull { .. })));
        assert!(matches!(publish(&host, &request(&host, &workspace, "c.md"), now), Err(PublishError::QuotaFull { .. })));
        assert_eq!(host.quota_notices.borrow().len(), 1, "once per full episode");
        assert_eq!(host.quota_notices.borrow()[0], (Some("cutex.a".to_string()), "b.md".to_string()));
        host.settings.borrow_mut().quota_bytes = 100;
        publish(&host, &request(&host, &workspace, "b.md"), now).unwrap();
        host.settings.borrow_mut().quota_bytes = 16;
        assert!(publish(&host, &request(&host, &workspace, "c.md"), now).is_err());
        assert_eq!(host.quota_notices.borrow().len(), 2, "a new episode notifies again");
    }

    #[test]
    fn artifact_git_captures_large_stdout_and_hashes_stdin() {
        let host = TestHost::new("git-large-output");
        let workspace = host.workspace("repo");
        git(&workspace, &["init", "-q"]).expect("initialize fixture repository");
        let contents = vec![b'a'; 128 * 1024];
        std::fs::write(workspace.join("large.txt"), &contents).unwrap();
        let oid = git(&workspace, &["hash-object", "-w", "--no-filters", "large.txt"])
            .expect("write the fixture blob");
        let captured = git(&workspace, &["cat-file", "blob", &oid]).expect("read the fixture blob");
        assert_eq!(captured.as_bytes(), contents);
        assert_eq!(hash_object(&workspace, &contents).as_deref(), Some(oid.as_str()));
    }

    #[test]
    fn artifact_git_drains_stderr_before_child_reads_stdin() {
        use std::io::{Read, Write};
        use std::process::{Command, Stdio};
        use std::time::Duration;

        const CASE: &str = "artifacts::publish::tests::artifact_git_drains_stderr_before_child_reads_stdin";
        const CHILD: &str = "CUTEX_ARTIFACT_GIT_DRAIN_TEST_CHILD";
        const SIZE: usize = 128 * 1024;
        if crate::config::env::var_os(CHILD).is_some() {
            std::thread::spawn(|| {
                std::thread::sleep(Duration::from_secs(15));
                std::process::exit(1);
            });
            std::io::stderr().write_all(&vec![b'e'; SIZE]).unwrap();
            let mut input = Vec::new();
            std::io::stdin().read_to_end(&mut input).unwrap();
            assert_eq!(input, vec![b'i'; SIZE]);
            return;
        }
        let mut command = Command::new(std::env::current_exe().unwrap());
        command.args(["--exact", CASE, "--nocapture"]).env_remove(crate::config::env::current_name(CHILD).as_ref()).env(CHILD, "1")
            .stdout(Stdio::piped()).stderr(Stdio::piped());
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            command.creation_flags(windows_sys::Win32::System::Threading::CREATE_NO_WINDOW);
        }
        let output = git_output_with_input(command, &vec![b'i'; SIZE]).expect("capture Git process output");
        assert!(output.status.success());
        assert_eq!(output.stderr, vec![b'e'; SIZE]);
    }

    #[test]
    fn git_provenance_of_the_work_tree() {
        let host = TestHost::new("git");
        let workspace = host.workspace("repo");
        let ok = |args: &[&str]| {
            std::process::Command::new("git")
                .current_dir(&workspace)
                .args(args)
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .status()
                .is_ok_and(|status| status.success())
        };
        if !ok(&["init", "-q"]) {
            eprintln!("git unavailable; skipped");
            return;
        }
        std::fs::write(workspace.join("a.md"), "a").unwrap();
        let mut cache = GitCache::default();
        assert_eq!(cache.info(&workspace.join("a.md")), None, "no commit yet");
        assert!(ok(&["add", "a.md"]));
        assert!(ok(&["-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false", "commit", "-q", "-m", "init"]));
        let info = GitCache::default().info(&workspace.join("a.md")).unwrap();
        assert!(!info.dirty);
        // A CRLF checkout of the LF blob is clean; an untracked file is not.
        std::fs::write(workspace.join("a.md"), "a").unwrap();
        std::fs::write(workspace.join("b.md"), "x\ny\n").unwrap();
        assert!(ok(&["add", "b.md"]));
        assert!(ok(&["-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false", "commit", "-q", "-m", "b"]));
        std::fs::write(workspace.join("b.md"), "x\r\ny\r\n").unwrap();
        assert!(!GitCache::default().info(&workspace.join("b.md")).unwrap().dirty);
        std::fs::write(workspace.join("new.md"), "n").unwrap();
        assert!(GitCache::default().info(&workspace.join("new.md")).unwrap().dirty);
        std::fs::write(workspace.join("a.md"), "changed").unwrap();
        // Programs the (agent-controlled) repository configures never run.
        let marker = workspace.join("pwned");
        let payload = "echo x > pwned; cat";
        assert!(ok(&["config", "filter.evil.clean", payload]));
        assert!(ok(&["config", "core.fsmonitor", "echo x > pwned"]));
        std::fs::write(workspace.join(".gitattributes"), "*.md filter=evil\n").unwrap();
        assert!(GitCache::default().info(&workspace.join("a.md")).unwrap().dirty);
        assert!(!marker.exists(), "provenance ran a repository-configured program");
        let outside = host.workspace("plain");
        std::fs::write(outside.join("b.md"), "b").unwrap();
        let in_plain = GitCache::default().info(&outside.join("b.md"));
        // The temp dir may itself sit in a work tree on some hosts.
        if let Some(in_plain) = in_plain {
            assert_ne!(in_plain.commit, info.commit);
        }
    }
}

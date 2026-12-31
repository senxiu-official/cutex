//! Durable reservation for an owner-created Git checkout.

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::Context;
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};

use super::user_input::UserInputExecutionError;
use super::workspace_git::{checkout_worktree_git, inspect_worktree_git};

pub(super) mod ownership;
pub(super) const CHECKOUT_WARNING: &str = "worktree_checkout_filters_disabled";

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorktreeOption {
    pub base_sha: String,
}

impl WorktreeOption {
    pub fn validate(&self) -> Result<(), UserInputExecutionError> {
        if matches!(self.base_sha.len(), 40 | 64)
            && self.base_sha.bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            Ok(())
        } else {
            Err(error(
                "worktree_invalid_base",
                "baseSha must be a full Git commit ID",
                false,
            ))
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeReservation {
    id: String,
    source: PathBuf,
    repo_path: PathBuf,
    base_sha: String,
    branch: String,
    path: PathBuf,
    cwd: PathBuf,
    native_started: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    checkout_id: Option<ownership::CheckoutId>,
}

impl WorktreeReservation {
    pub fn cwd(&self) -> &Path {
        &self.cwd
    }

    pub fn native_started(&self) -> bool {
        self.native_started
    }
}

pub fn error(code: &str, message: impl Into<String>, retryable: bool) -> UserInputExecutionError {
    UserInputExecutionError {
        stage: "worktree".into(),
        code: code.into(),
        message: message.into(),
        retryable,
        details: json!({}),
        outcome_unknown: false,
    }
}

fn prepare_error(cause: impl std::fmt::Display) -> UserInputExecutionError {
    error("worktree_create_failed", cause.to_string(), true)
}

fn normalized(path: &Path) -> anyhow::Result<PathBuf> {
    let canonical = path.canonicalize()?;
    let path = canonical
        .to_str()
        .context("worktree path must be Unicode")?;
    Ok(crate::agent_management::strip_verbatim_prefix(path).into())
}

fn git(dir: &Path, args: &[&str]) -> anyhow::Result<String> {
    let result = if args.starts_with(&["worktree", "add"]) {
        checkout_worktree_git(dir, args)?
    } else {
        inspect_worktree_git(dir, args)?
    };
    anyhow::ensure!(
        result.status.success(),
        "git {} failed: {}",
        args[0],
        String::from_utf8_lossy(&result.stderr)
            .chars()
            .take(2000)
            .collect::<String>(),
    );
    Ok(String::from_utf8(result.stdout)?
        .trim_end_matches(['\r', '\n'])
        .into())
}

fn repo_path(dir: &Path) -> anyhow::Result<PathBuf> {
    normalized(Path::new(&git(
        dir,
        &["rev-parse", "--path-format=absolute", "--git-common-dir"],
    )?))
}

fn reservation_id(scope: &str, request_id: &str) -> String {
    let mut hash = Sha256::new();
    hash.update((scope.len() as u64).to_le_bytes());
    hash.update(scope);
    hash.update(request_id);
    format!("{:x}", hash.finalize())[..32].into()
}

pub fn creation_action(scope: &str, request_id: &str) -> String {
    format!("managed-worktree:{}", reservation_id(scope, request_id))
}

fn reservation_path(root: &Path, id: &str) -> PathBuf {
    root.join(format!("{id}.json"))
}

fn root() -> anyhow::Result<PathBuf> {
    let root = crate::config::paths::config_dir()?.join("wt");
    super::human_sessions::create_private_dir(&root, true)?;
    let root = normalized(root.parent().expect("worktree directory parent"))?.join("wt");
    validate_root(&root)?;
    Ok(root)
}

fn validate_root(root: &Path) -> anyhow::Result<()> {
    anyhow::ensure!(
        normalized(root)? == root && !fs::symlink_metadata(root)?.file_type().is_symlink(),
        "worktree directory is linked"
    );
    Ok(())
}

/// Held through request settlement to exclude concurrent daemons while
/// deciding if the original request reached native thread creation.
pub(super) struct WorktreeRequestGuard {
    _file: fs::File,
    pub safe_to_recover: bool,
}

pub(super) fn reserve_request(
    scope: &str,
    request_id: &str,
) -> anyhow::Result<Option<WorktreeRequestGuard>> {
    let root = root()?;
    let id = reservation_id(scope, request_id);
    let path = root.join(format!("{id}.lock"));
    #[cfg(windows)]
    let file = crate::platform::private_fs::open_private_file_path(&path, true, false)?;
    #[cfg(not(windows))]
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)?;
    match FileExt::try_lock_exclusive(&file) {
        Ok(()) => {}
        Err(error) if crate::platform::file_lock::lock_contended(&error) => return Ok(None),
        Err(error) => return Err(error.into()),
    }
    let safe_to_recover = load(&root, &id)?.is_none_or(|record| !record.native_started);
    Ok(Some(WorktreeRequestGuard {
        _file: file,
        safe_to_recover,
    }))
}

fn load(root: &Path, id: &str) -> anyhow::Result<Option<WorktreeReservation>> {
    match fs::read(reservation_path(root, id)) {
        Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

pub fn prepare(
    scope: &str,
    request_id: &str,
    name: &str,
    source: &Path,
    options: &WorktreeOption,
) -> Result<WorktreeReservation, UserInputExecutionError> {
    let root = root().map_err(prepare_error)?;
    prepare_in(&root, scope, request_id, name, source, options)
}

fn prepare_in(
    root: &Path,
    scope: &str,
    request_id: &str,
    name: &str,
    source: &Path,
    options: &WorktreeOption,
) -> Result<WorktreeReservation, UserInputExecutionError> {
    options.validate()?;
    let id = reservation_id(scope, request_id);
    let source =
        normalized(source).map_err(|err| error("worktree_not_git", err.to_string(), false))?;
    let top = git(&source, &["rev-parse", "--show-toplevel"])
        .and_then(|value| normalized(Path::new(&value)))
        .map_err(|err| error("worktree_not_git", err.to_string(), false))?;
    let repo = repo_path(&top).map_err(prepare_error)?;
    let base_sha = options.base_sha.to_ascii_lowercase();
    let relative = source.strip_prefix(&top).map_err(|_| {
        error(
            "worktree_not_git",
            "source cwd is outside the Git checkout",
            false,
        )
    })?;
    if !relative.as_os_str().is_empty() {
        let relative_git = relative
            .components()
            .map(|part| part.as_os_str().to_string_lossy())
            .collect::<Vec<_>>()
            .join("/");
        let object = format!("{base_sha}:{relative_git}");
        if git(&top, &["cat-file", "-t", &object]).as_deref().ok() != Some("tree") {
            return Err(error(
                "worktree_invalid_base",
                "the selected commit does not contain the working subdirectory",
                false,
            ));
        }
    }
    fs::create_dir_all(root).map_err(prepare_error)?;
    let root = normalized(root).map_err(prepare_error)?;
    let path = root.join(&id);
    let cwd = path.join(relative);
    let conflict = |message| error("worktree_conflict", message, false);
    let mut reservation = match load(&root, &id).map_err(prepare_error)? {
        Some(saved) => {
            if saved.id != id
                || saved.source != source
                || saved.repo_path != repo
                || saved.base_sha != base_sha
                || saved.path != path
                || saved.cwd != cwd
            {
                return Err(conflict(
                    "the source directory or commit differs from the reservation",
                ));
            }
            if saved.native_started {
                return Err(conflict(
                    "native creation already started for this worktree",
                ));
            }
            saved
        }
        None => {
            let object_type = git(&top, &["cat-file", "-t", &base_sha]);
            if object_type.as_deref().ok() != Some("commit") {
                return Err(error(
                    "worktree_invalid_base",
                    "the target repository does not contain the selected commit",
                    false,
                ));
            }
            let slug: String = name
                .chars()
                .map(|c| {
                    if c.is_ascii_alphanumeric() {
                        c.to_ascii_lowercase()
                    } else {
                        '-'
                    }
                })
                .take(32)
                .collect();
            let slug = slug.trim_matches('-');
            let slug = if slug.is_empty() { "agent" } else { slug };
            let record = WorktreeReservation {
                id: id.clone(),
                source,
                repo_path: repo,
                base_sha,
                branch: format!("cutex/{slug}-{id}"),
                path,
                cwd,
                native_started: false,
                checkout_id: None,
            };
            write(&root, &record).map_err(prepare_error)?;
            record
        }
    };
    match fs::symlink_metadata(&reservation.path) {
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            restore_checkout(&top, &reservation)?;
        }
        Err(err) => return Err(prepare_error(err)),
    }
    verify_checkout(&top, &reservation).map_err(|err| {
        let mut failure = error("worktree_conflict", err.to_string(), false);
        failure.details = json!({ "path": reservation.path });
        failure
    })?;
    let id = ownership::checkout_id(&reservation.path).map_err(prepare_error)?;
    if reservation.checkout_id != Some(id) {
        reservation.checkout_id = Some(id);
        write(&root, &reservation).map_err(prepare_error)?;
    }
    Ok(reservation)
}

fn restore_checkout(
    top: &Path,
    record: &WorktreeReservation,
) -> Result<(), UserInputExecutionError> {
    let path = record.path.to_str().expect("normalized Unicode path");
    let wanted_ref = format!("refs/heads/{}", record.branch);
    let branch = inspect_worktree_git(top, &["rev-parse", "--verify", "--quiet", &wanted_ref])
        .map_err(prepare_error)?;
    let exists = match branch.status.code() {
        Some(0) if String::from_utf8_lossy(&branch.stdout).trim() == record.base_sha => true,
        Some(0) => {
            return Err(error(
                "worktree_conflict",
                "the reserved branch no longer points at baseSha",
                false,
            ))
        }
        Some(1) => false,
        _ => return Err(prepare_error(String::from_utf8_lossy(&branch.stderr))),
    };
    let listing = git(top, &["worktree", "list", "--porcelain", "-z"]).map_err(prepare_error)?;
    let mut stale = false;
    for entry in listing.split("\0\0") {
        let fields = entry.split('\0').collect::<Vec<_>>();
        let Some(checkout) = fields
            .first()
            .and_then(|field| field.strip_prefix("worktree "))
        else {
            continue;
        };
        if Path::new(checkout) == record.path {
            if !fields.iter().any(|field| field.starts_with("prunable"))
                || fields.iter().any(|field| field.starts_with("locked"))
            {
                return Err(error(
                    "worktree_conflict",
                    "the reserved path already has an active or locked registration",
                    false,
                ));
            }
            stale = true;
        } else if fields
            .iter()
            .any(|field| field.strip_prefix("branch ") == Some(&wanted_ref))
        {
            return Err(error(
                "worktree_conflict",
                "the reserved branch is checked out elsewhere",
                false,
            ));
        }
    }
    if stale {
        quarantine_stale_registration(record)
            .map_err(|err| error("worktree_conflict", err.to_string(), false))?;
    }
    let args = if exists {
        vec!["worktree", "add", "--", path, &record.branch]
    } else {
        vec![
            "worktree",
            "add",
            "-b",
            &record.branch,
            "--",
            path,
            &record.base_sha,
        ]
    };
    git(top, &args).map_err(prepare_error)?;
    Ok(())
}

fn quarantine_stale_registration(record: &WorktreeReservation) -> anyhow::Result<()> {
    // Git's prune command could remove every missing registration in this
    // repository, including owner-maintained worktrees on unmounted disks.
    // Move only the administrative entry whose backlink names our path.
    let registrations = record.repo_path.join("worktrees");
    anyhow::ensure!(
        normalized(&registrations)? == registrations,
        "Git registration directory is linked"
    );
    let mut found = None;
    for entry in fs::read_dir(&registrations)? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() || normalized(&entry.path())? != entry.path() {
            continue;
        }
        let backlink = entry.path().join("gitdir");
        if !fs::symlink_metadata(&backlink)
            .is_ok_and(|meta| meta.file_type().is_file() && meta.len() <= 32768)
        {
            continue;
        }
        let text = fs::read_to_string(&backlink)?;
        let text = text.trim_end_matches(['\r', '\n']);
        let text = crate::agent_management::strip_verbatim_prefix(text);
        let backlink = Path::new(&text);
        let resolved = if backlink.is_absolute() {
            backlink.to_path_buf()
        } else {
            let mut resolved = entry.path();
            for component in backlink.components() {
                match component {
                    std::path::Component::ParentDir => {
                        resolved.pop();
                    }
                    std::path::Component::Normal(name) => resolved.push(name),
                    _ => {}
                }
            }
            resolved
        };
        if resolved == record.path.join(".git") {
            anyhow::ensure!(
                found.is_none(),
                "more than one stale registration for this checkout"
            );
            found = Some(entry.path());
        }
    }
    let entry = found.context("stale Git registration could not be verified")?;
    let quarantine = record.repo_path.join("cutex-stale-worktrees");
    super::human_sessions::create_private_dir(&quarantine, true)?;
    anyhow::ensure!(
        normalized(&quarantine)? == quarantine,
        "stale registration directory is linked"
    );
    anyhow::ensure!(
        fs::symlink_metadata(&record.path)
            .is_err_and(|err| err.kind() == std::io::ErrorKind::NotFound)
            && fs::symlink_metadata(entry.join("locked"))
                .is_err_and(|err| err.kind() == std::io::ErrorKind::NotFound),
        "the checkout reappeared or its registration is now locked",
    );
    fs::rename(
        entry,
        quarantine.join(format!("{}-{}", record.id, uuid::Uuid::new_v4().simple())),
    )?;
    Ok(())
}

fn verify_checkout(top: &Path, record: &WorktreeReservation) -> anyhow::Result<()> {
    anyhow::ensure!(
        normalized(&record.path)? == record.path,
        "the worktree path resolves to another directory"
    );
    let listing = git(top, &["worktree", "list", "--porcelain", "-z"])?;
    let wanted_ref = format!("refs/heads/{}", record.branch);
    let found = listing.split("\0\0").any(|row| {
        let mut fields = row.split('\0');
        let Some(path) = fields
            .next()
            .and_then(|field| field.strip_prefix("worktree "))
        else {
            return false;
        };
        Path::new(path) == record.path
            && fields.any(|field| field.strip_prefix("branch ") == Some(&wanted_ref))
    });
    anyhow::ensure!(
        found && repo_path(&record.path)? == record.repo_path,
        "the reserved worktree is not registered in the source repository"
    );
    anyhow::ensure!(
        git(&record.path, &["rev-parse", "HEAD"])? == record.base_sha,
        "the worktree HEAD changed before binding"
    );
    anyhow::ensure!(
        git(
            &record.path,
            &["status", "--porcelain=v1", "-z", "--untracked-files=all"]
        )?
        .is_empty(),
        "the reserved worktree contains local changes or an incomplete checkout"
    );
    anyhow::ensure!(
        record.cwd.is_dir() && normalized(&record.cwd)? == record.cwd,
        "the selected commit does not provide the source working subdirectory"
    );
    Ok(())
}

fn write(root: &Path, record: &WorktreeReservation) -> anyhow::Result<()> {
    crate::config::atomic::write_private_pretty_json_atomic(
        &reservation_path(root, &record.id),
        record,
        "managed worktree reservation",
    )
}

/// A late Claude receipt may bind the original checkout only. Do not
/// recreate it or change its ownership if it has moved since the request.
pub fn verify_fork_checkout(
    scope: &str, request_id: &str, source: &Path, cwd: &Path, options: &WorktreeOption,
) -> anyhow::Result<()> {
    let root = normalized(&root()?)?;
    let id = reservation_id(scope, request_id);
    let record = load(&root, &id)?.context("missing worktree reservation")?;
    anyhow::ensure!(record.native_started && record.id == id && record.path == root.join(&id)
        && record.cwd == cwd && record.source == normalized(source)?
        && record.base_sha.eq_ignore_ascii_case(&options.base_sha)
        && record.checkout_id == Some(ownership::checkout_id(&record.path)?),
        "fork worktree no longer matches its reservation");
    let top = normalized(Path::new(&git(source, &["rev-parse", "--show-toplevel"])?))?;
    verify_checkout(&top, &record)
}

/// From this point on a lost response can represent a created native thread.
pub fn mark_native_started(
    record: &mut WorktreeReservation,
) -> Result<(), UserInputExecutionError> {
    let root = record
        .path
        .parent()
        .expect("worktree reservation directory");
    record.native_started = true;
    if let Err(cause) = write(root, record) {
        record.native_started = false;
        return Err(prepare_error(cause));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn managed_worktree_resumes_pre_native_and_isolates_a_and_b() {
        let temp = std::env::temp_dir().join(format!("wt-{}", uuid::Uuid::new_v4().simple()));
        let source = temp.join("source");
        let root = temp.join("worktrees");
        let dir = source.join("component");
        fs::create_dir_all(&dir).unwrap();
        git(&source, &["init", "-q"]).unwrap();
        fs::write(dir.join("tracked.txt"), "committed\n").unwrap();
        git(&source, &["add", "."]).unwrap();
        git(
            &source,
            &[
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.test",
                "commit",
                "-qm",
                "first",
            ],
        )
        .unwrap();
        let base_sha = git(&source, &["rev-parse", "HEAD"]).unwrap();
        let options = WorktreeOption { base_sha };
        fs::write(dir.join("tracked.txt"), "source dirty\n").unwrap();
        fs::write(dir.join("source-only.txt"), "untracked\n").unwrap();
        let mut a = prepare_in(&root, "create", "a", "Worker A", &dir, &options).unwrap();
        let b = prepare_in(&root, "create", "b", "Worker B", &dir, &options).unwrap();
        let retry = prepare_in(&root, "create", "a", "Worker A", &dir, &options).unwrap();
        assert_eq!(a.path, retry.path);
        assert_eq!(a.branch, retry.branch);
        assert_ne!(a.path, b.path);
        assert_eq!(a.repo_path, b.repo_path);
        assert_eq!(a.cwd, a.path.join("component"));
        assert!(!a.cwd.join("source-only.txt").exists());
        assert_eq!(
            git(&source, &["worktree", "list", "--porcelain", "-z"])
                .unwrap()
                .split("\0\0")
                .filter(|row| !row.is_empty())
                .count(),
            3
        );

        mark_native_started(&mut a).unwrap();
        let error = prepare_in(&root, "create", "a", "Worker A", &dir, &options)
            .err()
            .unwrap();
        assert_eq!(error.code, "worktree_conflict");
        fs::write(a.cwd.join("tracked.txt"), "a edits\n").unwrap();
        assert_eq!(
            fs::read_to_string(b.cwd.join("tracked.txt"))
                .unwrap()
                .trim(),
            "committed"
        );
        fs::write(b.cwd.join("tracked.txt"), "b edits\n").unwrap();
        assert_eq!(
            fs::read_to_string(a.cwd.join("tracked.txt")).unwrap(),
            "a edits\n"
        );
        assert_eq!(
            fs::read_to_string(dir.join("tracked.txt")).unwrap(),
            "source dirty\n"
        );
        fs::remove_dir_all(temp).unwrap();
    }

    #[test]
    fn managed_worktree_rejects_arbitrary_revision_expressions() {
        for base in ["HEAD", "--help", "abcd", &"g".repeat(40)] {
            let options = WorktreeOption {
                base_sha: base.into(),
            };
            assert_eq!(
                options.validate().unwrap_err().code,
                "worktree_invalid_base"
            );
        }
    }

    #[test]
    fn managed_worktree_recovers_reserved_branch_and_only_its_stale_registration() {
        let tmp = std::env::temp_dir().join(format!("wr-{}", uuid::Uuid::new_v4().simple()));
        let source = tmp.join("repo");
        fs::create_dir_all(&source).unwrap();
        let tmp = normalized(&tmp).unwrap();
        let source = tmp.join("repo");
        let root = tmp.join("managed");
        git(&source, &["init", "-q"]).unwrap();
        fs::write(source.join("file"), "base").unwrap();
        git(&source, &["add", "."]).unwrap();
        git(
            &source,
            &[
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=test@example.test",
                "commit",
                "-qm",
                "first",
            ],
        )
        .unwrap();
        let options = WorktreeOption {
            base_sha: git(&source, &["rev-parse", "HEAD"]).unwrap(),
        };
        let nonexistent = source.join("untracked-dir");
        fs::create_dir(&nonexistent).unwrap();
        let error = prepare_in(&root, "test", "bad", "Name", &nonexistent, &options)
            .err()
            .unwrap();
        assert_eq!(error.code, "worktree_invalid_base");
        assert!(!root.exists());

        // An interrupted Git add may have made this ref before making the directory.
        let id = reservation_id("test", "retry");
        let branch = format!("cutex/name-{id}");
        let branch_ref = format!("refs/heads/{branch}");
        git(&source, &["update-ref", &branch_ref, &options.base_sha]).unwrap();
        let original = prepare_in(&root, "test", "retry", "Name", &source, &options).unwrap();
        assert_eq!(original.branch, branch);
        assert!(original.path.join("file").is_file());

        let other = tmp.join("external");
        git(
            &source,
            &[
                "worktree",
                "add",
                "--detach",
                other.to_str().unwrap(),
                &options.base_sha,
            ],
        )
        .unwrap();
        fs::rename(&other, tmp.join("moved-external")).unwrap();
        fs::rename(&original.path, tmp.join("moved-managed")).unwrap();
        let restored = prepare_in(&root, "test", "retry", "Name", &source, &options).unwrap();
        assert_eq!(restored.path, original.path);
        let expected = other.to_string_lossy().replace('\\', "/");
        assert!(git(&source, &["worktree", "list", "--porcelain"])
            .unwrap()
            .contains(&expected));
        assert_eq!(
            fs::read_dir(restored.repo_path.join("cutex-stale-worktrees"))
                .unwrap()
                .count(),
            1
        );
        assert_eq!(
            fs::read_to_string(tmp.join("moved-managed/file")).unwrap(),
            "base"
        );

        fs::rename(&restored.path, tmp.join("moved-retry")).unwrap();
        fs::write(source.join("file"), "new").unwrap();
        git(&source, &["add", "."]).unwrap();
        git(
            &source,
            &[
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=test@example.test",
                "commit",
                "-qm",
                "second",
            ],
        )
        .unwrap();
        git(&source, &["update-ref", &branch_ref, "HEAD"]).unwrap();
        let error = prepare_in(&root, "test", "retry", "Name", &source, &options)
            .err()
            .unwrap();
        assert_eq!(error.code, "worktree_conflict");
        assert!(!error.retryable);
        fs::remove_dir_all(tmp).unwrap();
    }
}

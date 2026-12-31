//! Workspace git routes (shelling out to `git`): status and unified diff,
//! plus the ignore/file-list helpers used by the file routes. Paths in
//! responses are relative to the workspace root, which may be a
//! subdirectory of the repository.

use crate::platform::lock_accounting::checked_operation;
use std::collections::HashMap;
use std::collections::HashSet;
use std::io::{Read, Write};
use std::time::{Duration, Instant};
use std::path::Path;
use std::process::Command;
use std::process::Output;
use std::process::Stdio;

use serde_json::json;
use serde_json::Value;

use super::workspace::ResolvedRoot;
use super::workspace::WorkspaceError;
use super::workspace::WorkspaceResult;

const MAX_DIFF_BYTES: usize = 8 * 1024 * 1024;
const IGNORE_TIMEOUT: Duration = Duration::from_millis(500);

// r290 integration: real-Git semantics fixtures retain a bounded test budget;
// production and timeout-contract tests keep the 500 ms admission budget.
#[cfg(test)]
thread_local! {
    static TEST_IGNORE_BUDGET: std::cell::Cell<Option<Duration>> = const { std::cell::Cell::new(None) };
}
#[cfg(test)]
pub(super) fn with_test_ignore_budget<T>(budget: Duration, run: impl FnOnce() -> T) -> T {
    struct Restore(Option<Duration>);
    impl Drop for Restore {
        fn drop(&mut self) { TEST_IGNORE_BUDGET.set(self.0); }
    }
    let _restore = Restore(TEST_IGNORE_BUDGET.replace(Some(budget)));
    run()
}
fn ignore_budget() -> Duration {
    #[cfg(test)]
    if let Some(budget) = TEST_IGNORE_BUDGET.get() { return budget; }
    IGNORE_TIMEOUT
}


#[path = "git_status_capacity.rs"]
mod status_capacity;
pub(crate) fn invalidate_status(root: &Path) { status_capacity::invalidate(root); }
pub(crate) fn status_diagnostics() -> Value { status_capacity::diagnostics() }

fn fixed_git_config() -> Vec<(String,String)> {
    let mut config=[
        ("core.quotepath","false"),("color.ui","false"),("core.fsmonitor","false"),
        ("protocol.allow","never"),("log.showSignature","false"),
        ("core.hooksPath","/dev/null"),("credential.helper",""),("core.askPass",""),
        ("diff.external",""),("submodule.recurse","false"),
    ].into_iter().map(|(key,value)|(key.to_string(),value.to_string())).collect::<Vec<_>>();
    for protocol in ["file","ext","ssh","git","http","https"] {
        config.push((format!("protocol.{protocol}.allow"),"never".into()));
    }
    config
}

// Config keys may contain '=' inside a subsection. argv `-c key=value`
// cannot encode those keys; use Git's separate key/value environment fields.
fn git_config(command: &mut Command, config: &[(String,String)]) {
    command.env_remove("GIT_CONFIG_PARAMETERS").env("GIT_CONFIG_COUNT",config.len().to_string());
    for (index,(key,value)) in config.iter().enumerate() {
        command.env(format!("GIT_CONFIG_KEY_{index}"),key).env(format!("GIT_CONFIG_VALUE_{index}"),value);
    }
}

fn git_command(dir: &Path) -> Command {
    let mut command = Command::new("git");
    command.current_dir(dir)
        .env("GIT_OPTIONAL_LOCKS","0").env("GIT_TERMINAL_PROMPT","0")
        .env("GIT_NO_LAZY_FETCH","1").env("GIT_PAGER","").env("PAGER","")
        .env("GIT_ASKPASS","").env("SSH_ASKPASS","").env("LC_ALL","C")
        .arg("--no-pager")
        .stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
    git_config(&mut command,&fixed_git_config());
    #[cfg(windows)] {
        use std::os::windows::process::CommandExt;
        command.creation_flags(windows_sys::Win32::System::Threading::CREATE_NO_WINDOW);
    }
    command
}

thread_local! {
    static STATUS_DEADLINE: std::cell::Cell<Option<Instant>> = const { std::cell::Cell::new(None) };
}

struct GitDeadline(Option<Instant>);
impl GitDeadline {
    fn within(budget: Duration) -> Self {
        let limit = Instant::now() + budget;
        let previous = STATUS_DEADLINE.get();
        STATUS_DEADLINE.set(Some(previous.map_or(limit, |old| old.min(limit))));
        Self(previous)
    }
}
impl Drop for GitDeadline { fn drop(&mut self) { STATUS_DEADLINE.set(self.0); } }

// Drain both pipes while polling: waiting before reading can deadlock on a
// large status response. Only this command's own child is killed on timeout.
// Windows limit: cmd/git.exe launchers can leave a descendant holding pipes.
// Use Git's direct mingw64/bin/git.exe for a strict bound; this runner does not
// own a kill-on-close job for descendants (see docs/security/workspace-git.md).
fn git_output(mut command: Command, input: Option<&[u8]>) -> std::io::Result<Output> {
    let Some(deadline) = STATUS_DEADLINE.get() else {
        if input.is_none() { return checked_operation!(ProcessStart, command.output()); }
        let (stdin_child, mut stdin) = std::io::pipe()?;
        command.stdin(stdin_child);
        let bytes = input.unwrap_or_default().to_vec();
        let writer = std::thread::Builder::new().spawn(move || { let _ = stdin.write_all(&bytes); })?;
        let mut child = checked_operation!(ProcessStart, command.spawn())?;
        drop(command);
        let output = checked_operation!(ProcessWait, child.wait_with_output());
        let _ = checked_operation!(ThreadWait, writer.join());
        return output;
    };
    if Instant::now() >= deadline {
        return Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "git scan timed out"));
    }
    // On Windows, Stdio::piped uses overlapped parent handles. These workers
    // use blocking Read/Write, which require the synchronous std::io::pipe
    // handles. Set up the workers before starting Git so a failed worker
    // allocation cannot leave a child running without an output reader.
    let (stdout, stdout_child) = std::io::pipe()?;
    let (stderr, stderr_child) = std::io::pipe()?;
    command.stdout(stdout_child).stderr(stderr_child);
    let out = git_pipe_reader(stdout)?;
    let err = git_pipe_reader(stderr)?;
    let writer = if let Some(input) = input {
        let (stdin_child, mut stdin) = std::io::pipe()?;
        command.stdin(stdin_child);
        let bytes = input.to_vec();
        Some(std::thread::Builder::new().spawn(move || { let _ = stdin.write_all(&bytes); })?)
    } else {
        None
    };
    let mut child = checked_operation!(ProcessStart, command.spawn())?;
    // Command retains the child-side handles and would otherwise prevent EOF.
    drop(command);
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break Ok(status),
            Ok(None) if Instant::now() < deadline => checked_operation!(RetrySleep, std::thread::sleep(Duration::from_millis(10))),
            result => {
                let _ = checked_operation!(ProcessStop, child.kill());
                let _ = checked_operation!(ProcessWait, child.wait());
                break match result {
                    Err(error) => Err(error),
                    _ => Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "git scan timed out")),
                };
            }
        }
    };
    if let Some(writer) = writer { let _ = checked_operation!(ThreadWait, writer.join()); }
    let stdout = checked_operation!(ThreadWait, out.join()).map_err(|_| std::io::Error::other("git stdout reader panicked"))??;
    let stderr = checked_operation!(ThreadWait, err.join()).map_err(|_| std::io::Error::other("git stderr reader panicked"))??;
    Ok(Output { status: status?, stdout, stderr })
}

fn git_pipe_reader(mut pipe: std::io::PipeReader) -> std::io::Result<std::thread::JoinHandle<std::io::Result<Vec<u8>>>> {
    std::thread::Builder::new().spawn(move || {
        let mut bytes = Vec::new();
        pipe.read_to_end(&mut bytes)?;
        Ok(bytes)
    })
}

/// Run git in `dir`; `input` is written to stdin when present.
pub(super) fn run_git(dir: &Path, args: &[&str], input: Option<&[u8]>) -> std::io::Result<Output> {
    run_git_with(dir, args, input, git_command, false)
}

pub(super) fn run_worktree_git(dir: &Path, args: &[&str]) -> std::io::Result<Output> {
    run_git_with(dir, args, None, |dir| {
        let mut command = git_command(dir);
        // A daemon may have been launched from a shell inside another worktree.
        for key in [
            "GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR", "GIT_INDEX_FILE",
            "GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES",
            "GIT_QUARANTINE_PATH", "GIT_NAMESPACE", "GIT_REPLACE_REF_BASE",
            "GIT_PREFIX", "GIT_IMPLICIT_WORK_TREE",
        ] {
            command.env_remove(key);
        }
        command.env("GIT_NO_REPLACE_OBJECTS", "1");
        command
    }, true)
}

pub(super) fn inspect_worktree_git(dir: &Path, args: &[&str]) -> std::io::Result<Output> {
    let _deadline = GitDeadline::within(Duration::from_secs(5));
    run_worktree_git(dir, args)
}

pub(super) fn checkout_worktree_git(dir: &Path, args: &[&str]) -> std::io::Result<Output> {
    let _deadline = GitDeadline::within(Duration::from_secs(120));
    run_worktree_git(dir, args)
}

pub(super) fn worktree_status(bytes: &[u8]) -> (Option<String>, Option<String>, usize) {
    let status = parse_porcelain_v2(bytes, "");
    let count = status.files.iter().map(|entry| &entry.path).collect::<HashSet<_>>().len();
    (status.branch, status.oid, count)
}

pub(super) fn git_repository_missing(output: &Output) -> bool {
    output.status.code() == Some(128)
        && output.stderr.starts_with(b"fatal: not a git repository")
}

#[derive(Debug)]
pub(super) struct GitRepositoryMissing;

impl std::fmt::Display for GitRepositoryMissing {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Git repository is missing")
    }
}

impl std::error::Error for GitRepositoryMissing {}

fn run_git_with(
    dir: &Path,
    args: &[&str],
    input: Option<&[u8]>,
    command_for: impl Fn(&Path) -> Command,
    disable_all_filters: bool,
) -> std::io::Result<Output> {
    crate::artifacts::paths::validate_resolved_local_path(dir).map_err(|_|std::io::ErrorKind::PermissionDenied)?;
    crate::artifacts::paths::validate_resolved_local_path(&dir.join(".git")).map_err(|_|std::io::ErrorKind::PermissionDenied)?;
    let mut command = command_for(dir);
    // These reads execute in the daemon, outside the agent's sandbox. Git
    // status/diff may otherwise run repository-defined clean/process filters.
    // Config inspection itself invokes no filters or hooks. Override every
    // driver, including drivers brought in through config includes.
    let mut inspect = command_for(dir);
    inspect.args([
        "config", "--null", "--show-scope", "--name-only", "--get-regexp",
        r"^filter\..*\.(clean|smudge|process|required)$",
    ]);
    let config = git_output(inspect, None)?;
    if !config.status.success() && config.status.code() != Some(1) {
        if disable_all_filters && git_repository_missing(&config) {
            return Err(std::io::Error::other(GitRepositoryMissing));
        }
        return Err(std::io::Error::new(std::io::ErrorKind::PermissionDenied,
            "cannot inspect Git filter configuration"));
    }
    let records=config.stdout.split(|byte|*byte==0).filter(|field|!field.is_empty()).collect::<Vec<_>>();
    if records.len()%2!=0 {return Err(std::io::Error::new(std::io::ErrorKind::InvalidData,"invalid scoped Git configuration"));}
    let mut overrides=fixed_git_config();
    #[cfg(windows)]
    if disable_all_filters {
        overrides.push(("core.longpaths".into(), "true".into()));
    }
    for record in records.chunks_exact(2) {
        // Global/system filters (e.g. owner-installed LFS) are trusted. Included
        // files inherit their including scope; local/worktree includes are blocked.
        if !disable_all_filters && record[0]!=b"local" && record[0]!=b"worktree" {continue;}
        let key=std::str::from_utf8(record[1]).map_err(|_|std::io::Error::new(
            std::io::ErrorKind::InvalidData,"invalid Git filter configuration key"))?;
        let value=if key.ends_with(".required"){"false"}else{""};
        overrides.push((key.to_string(),value.to_string()));
    }
    git_config(&mut command,&overrides);
    command.args(args);
    git_output(command, input)
}

/// Names (entries of `dir`) that `.gitignore` rules ignore. Empty when `dir`
/// is not inside a repository or git is unavailable.
pub fn check_ignored(dir: &Path, names: &[&str]) -> HashSet<String> {
    check_ignored_with(names, |input| run_git(dir, &["check-ignore", "-z", "--stdin"], Some(input)))
}

fn check_ignored_with(names: &[&str], run: impl FnOnce(&[u8]) -> std::io::Result<Output>) -> HashSet<String> {
    // The watcher must recover conservatively if Git is slow or unavailable.
    let _deadline = GitDeadline::within(ignore_budget());
    if names.is_empty() {
        return HashSet::new();
    }
    let mut input = Vec::new();
    for name in names {
        input.extend_from_slice(name.as_bytes());
        input.push(0);
    }
    match run(&input) {
        Ok(output) if output.status.code() == Some(0) => split_nul(&output.stdout)
            .into_iter()
            .map(|path| path.trim_end_matches('/').to_string())
            .collect(),
        _ => HashSet::new(),
    }
}

/// Tracked + untracked-not-ignored files under `root` (root-relative), or
/// `None` when `root` is not inside a git work tree.
pub fn list_files(root: &Path) -> Option<Vec<String>> {
    let output = run_git(
        root,
        &[
            "ls-files",
            "-z",
            "--cached",
            "--others",
            "--exclude-standard",
            "--deduplicate",
        ],
        None,
    )
    .ok()?;
    if !output.status.success() {
        return None;
    }
    Some(
        split_nul(&output.stdout)
            .into_iter()
            .filter(|path| {
                !path
                    .split('/')
                    .any(|part| part.eq_ignore_ascii_case(".git"))
            })
            .collect(),
    )
}

fn split_nul(bytes: &[u8]) -> Vec<String> {
    bytes
        .split(|byte| *byte == 0)
        .filter(|part| !part.is_empty())
        .map(|part| String::from_utf8_lossy(part).into_owned())
        .collect()
}

/// Repository prefix of `root` (`""` at the top level, else `"sub/dir/"`),
/// or `None` when not in a work tree.
fn repo_prefix(root: &Path) -> Option<String> {
    let output = run_git(
        root,
        &["rev-parse", "--is-inside-work-tree", "--show-prefix"],
        None,
    )
    .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout);
    let mut lines = text.lines();
    if lines.next()? != "true" {
        return None;
    }
    Some(lines.next().unwrap_or("").to_string())
}

fn status_label(code: char) -> &'static str {
    match code {
        'M' => "modified",
        'A' => "added",
        'D' => "deleted",
        'R' => "renamed",
        'C' => "copied",
        'T' => "typechange",
        'U' => "conflicted",
        _ => "modified",
    }
}

fn numstat(root: &Path, cached: bool) -> HashMap<String, (Option<u64>, Option<u64>)> {
    let mut args = vec!["diff", "--numstat", "-z", "--relative", "--no-renames",
        "--no-ext-diff", "--no-textconv", "--ignore-submodules=all"];
    if cached {
        args.push("--cached");
    }
    let mut map = HashMap::new();
    let Ok(output) = run_git(root, &args, None) else {
        return map;
    };
    for record in split_nul(&output.stdout) {
        let mut fields = record.splitn(3, '\t');
        let (Some(added), Some(deleted), Some(path)) =
            (fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        map.insert(path.to_string(), (added.parse().ok(), deleted.parse().ok()));
    }
    map
}

/// `GET {scope}/git/status`.
pub fn status_resource(root: &ResolvedRoot) -> WorkspaceResult<std::sync::Arc<Value>> {
    let _credentials = super::host_files::credential_request();
    status_capacity::get(&root.canonical, || status_uncached(root))
}

fn status_uncached(root: &ResolvedRoot) -> WorkspaceResult<Value> {
    let _reset = GitDeadline::within(status_capacity::SCAN_TIMEOUT);
    let deadline = STATUS_DEADLINE.get().expect("scan deadline");
    let result = status_scan(root);
    // Auxiliary reads may deliberately tolerate Git errors. The whole scan
    // deadline still wins over a partial or misleading non-repository result.
    if Instant::now() >= deadline {
        return Err(status_capacity::busy());
    }
    result
}

fn status_scan(root: &ResolvedRoot) -> WorkspaceResult<Value> {
    let dir = &root.canonical;
    let Some(prefix) = repo_prefix(dir) else {
        return Ok(json!({
            "isRepo": false,
            "branch": null,
            "upstream": null,
            "ahead": null,
            "behind": null,
            "head": null,
            "files": [],
        }));
    };
    let output = run_git(
        dir,
        &[
            "status",
            "--porcelain=v2",
            "-b",
            "-z",
            "--untracked-files=all",
            "--ignore-submodules=all",
            "--",
            ".",
        ],
        None,
    )
    .map_err(|error| WorkspaceError::new(503, "git_unavailable", error.to_string()))?;
    if !output.status.success() {
        return Err(WorkspaceError::new(
            500,
            "git_failed",
            String::from_utf8_lossy(&output.stderr).trim().to_string(),
        ));
    }
    let parsed = parse_porcelain_v2(&output.stdout, &prefix);
    let unstaged = numstat(dir, false);
    let staged = numstat(dir, true);
    let files: Vec<Value> = parsed
        .files
        .iter()
        .map(|file| {
            let counts = if file.status == "untracked" {
                // Porcelain already reports the path. Leave additions
                // unknown until the caller requests this file's diff.
                (None, Some(0))
            } else if file.staged {
                staged.get(&file.path).copied().unwrap_or((None, None))
            } else {
                unstaged.get(&file.path).copied().unwrap_or((None, None))
            };
            json!({
                "path": file.path,
                "origPath": file.orig_path,
                "status": file.status,
                "staged": file.staged,
                "added": counts.0,
                "deleted": counts.1,
            })
        })
        .collect();
    let head = match &parsed.oid {
        Some(_) => run_git(dir, &["log", "--no-show-signature", "-1", "--format=%H%x00%s"], None)
            .ok()
            .filter(|output| output.status.success())
            .and_then(|output| {
                let text = String::from_utf8_lossy(&output.stdout)
                    .trim_end()
                    .to_string();
                let (sha, subject) = text.split_once('\0')?;
                Some(json!({"sha": sha, "subject": subject}))
            })
            .unwrap_or(Value::Null),
        None => Value::Null,
    };
    Ok(json!({
        "isRepo": true,
        "branch": parsed.branch,
        "upstream": parsed.upstream,
        "ahead": parsed.ahead,
        "behind": parsed.behind,
        "head": head,
        "files": files,
    }))
}

#[derive(Debug, Default)]
struct PorcelainStatus {
    oid: Option<String>,
    branch: Option<String>,
    upstream: Option<String>,
    ahead: Option<u64>,
    behind: Option<u64>,
    files: Vec<StatusFile>,
}

#[derive(Debug, PartialEq, Eq)]
struct StatusFile {
    path: String,
    orig_path: Option<String>,
    status: &'static str,
    staged: bool,
}

fn strip_prefix_path(path: &str, prefix: &str) -> Option<String> {
    path.strip_prefix(prefix).map(str::to_string)
}

/// Parse `git status --porcelain=v2 -b -z`. Repo-root paths are made
/// relative to `prefix` (entries outside it are dropped). One entry per
/// (path, index/worktree) side that changed.
fn parse_porcelain_v2(bytes: &[u8], prefix: &str) -> PorcelainStatus {
    let mut status = PorcelainStatus::default();
    let records = split_nul(bytes);
    let mut index = 0;
    while index < records.len() {
        let record = &records[index];
        index += 1;
        if let Some(header) = record.strip_prefix("# ") {
            let (key, value) = header.split_once(' ').unwrap_or((header, ""));
            match key {
                "branch.oid" if value != "(initial)" => status.oid = Some(value.to_string()),
                "branch.head" if value != "(detached)" => status.branch = Some(value.to_string()),
                "branch.upstream" => status.upstream = Some(value.to_string()),
                "branch.ab" => {
                    for part in value.split(' ') {
                        if let Some(ahead) = part.strip_prefix('+') {
                            status.ahead = ahead.parse().ok();
                        } else if let Some(behind) = part.strip_prefix('-') {
                            status.behind = behind.parse().ok();
                        }
                    }
                }
                _ => {}
            }
            continue;
        }
        let kind = record.chars().next().unwrap_or(' ');
        let (path, orig_path, xy) = match kind {
            '1' => {
                let fields: Vec<&str> = record.splitn(9, ' ').collect();
                if fields.len() < 9 {
                    continue;
                }
                (fields[8].to_string(), None, fields[1].to_string())
            }
            '2' => {
                let fields: Vec<&str> = record.splitn(10, ' ').collect();
                let orig = records.get(index).cloned();
                index += 1;
                if fields.len() < 10 {
                    continue;
                }
                (fields[9].to_string(), orig, fields[1].to_string())
            }
            'u' => {
                let fields: Vec<&str> = record.splitn(11, ' ').collect();
                if fields.len() < 11 {
                    continue;
                }
                if let Some(path) = strip_prefix_path(fields[10], prefix) {
                    status.files.push(StatusFile {
                        path,
                        orig_path: None,
                        status: "conflicted",
                        staged: false,
                    });
                }
                continue;
            }
            '?' => {
                if let Some(path) = record
                    .get(2..)
                    .and_then(|path| strip_prefix_path(path, prefix))
                {
                    status.files.push(StatusFile {
                        path,
                        orig_path: None,
                        status: "untracked",
                        staged: false,
                    });
                }
                continue;
            }
            _ => continue,
        };
        let Some(path) = strip_prefix_path(&path, prefix) else {
            continue;
        };
        let orig_path =
            orig_path.map(|orig| orig.strip_prefix(prefix).unwrap_or(&orig).to_string());
        let mut chars = xy.chars();
        let (x, y) = (chars.next().unwrap_or('.'), chars.next().unwrap_or('.'));
        if x != '.' {
            status.files.push(StatusFile {
                path: path.clone(),
                orig_path: orig_path.clone(),
                status: status_label(x),
                staged: true,
            });
        }
        if y != '.' {
            status.files.push(StatusFile {
                path,
                orig_path: None,
                status: status_label(y),
                staged: false,
            });
        }
    }
    status
}

// The caller joins an already validated root-relative path to the
// canonical workspace root. Windows canonicalize adds a local-drive verbatim
// prefix; it is not raw client input. The resolved validator still refuses
// UNC/device/ADS forms and unsafe existing path components.
fn validate_resolved_diff_file(file: &Path) -> WorkspaceResult<()> {
    crate::artifacts::paths::validate_resolved_local_path(file)
        .map_err(|_| WorkspaceError::new(403, "path_forbidden", "network, device and alternate-stream paths are unavailable"))?;
    super::host_files::refuse_root_credential_file(file)
}

fn validate_diff_secret_paths(dir: &Path, raw: Option<&String>, staged: bool) -> WorkspaceResult<()> {
    if crate::management::users::request_has_owner_local_secret_access() { return Ok(()); }
    let rel = raw.filter(|path| !path.is_empty()).map(|path| lexical_rel(path)).transpose()?;
    if let Some(path) = &rel {
        let file = dir.join(path);
        validate_resolved_diff_file(&file)?;
    }
    // A regular-looking tracked file can be a hard link to a host control
    // credential. Check changed files, not just the repository root.
    let mut names = vec!["diff", "--name-only", "-z", "--relative", "--no-ext-diff", "--no-textconv", "--ignore-submodules=all"];
    if staged { names.push("--cached"); }
    names.extend(["--", rel.as_deref().unwrap_or(".")]);
    let output = run_git(dir, &names, None)
        .map_err(|error| WorkspaceError::new(503, "git_unavailable", error.to_string()))?;
    if !output.status.success() {
        return Err(WorkspaceError::new(503, "git_unavailable", "cannot validate the diff's file paths"));
    }
    for path in split_nul(&output.stdout) {
        let file = dir.join(lexical_rel(&path)?);
        validate_resolved_diff_file(&file)?;
    }
    Ok(())
}

/// `GET {scope}/git/diff?path=&staged=`. Without `path`, the whole root.
/// An untracked `path` is diffed against /dev/null.
pub fn diff_resource(
    root: &ResolvedRoot,
    params: &HashMap<String, String>,
) -> WorkspaceResult<Value> {
    let _credentials = super::host_files::credential_request();
    super::host_files::refuse_private_tree(&root.canonical)?;
    let staged = match params.get("staged").map(String::as_str) {
        None | Some("false") | Some("0") => false,
        Some("true") | Some("1") => true,
        Some(_) => return Err(WorkspaceError::bad_request("staged must be true or false")),
    };
    let dir = &root.canonical;
    if repo_prefix(dir).is_none() {
        return Err(WorkspaceError::new(
            409,
            "not_a_git_repository",
            "the workspace root is not in a git work tree",
        ));
    }
    validate_diff_secret_paths(dir, params.get("path"), staged)?;
    let rel = match params.get("path").filter(|path| !path.is_empty()) {
        // Deleted files no longer exist, so only validate the lexical form.
        Some(raw) => Some(lexical_rel(raw)?),
        None => None,
    };
    let mut args = vec!["diff", "--relative", "--no-ext-diff", "--no-textconv",
        "--ignore-submodules=all", "--no-color"];
    if staged {
        args.push("--cached");
    }
    args.push("--");
    args.push(rel.as_deref().unwrap_or("."));
    let output = run_git(dir, &args, None)
        .map_err(|error| WorkspaceError::new(503, "git_unavailable", error.to_string()))?;
    if !output.status.success() {
        return Err(WorkspaceError::new(
            400,
            "git_failed",
            String::from_utf8_lossy(&output.stderr).trim().to_string(),
        ));
    }
    let mut diff = output.stdout;
    if diff.is_empty() && !staged {
        if let Some(rel) = rel.as_deref() {
            let untracked = run_git(
                dir,
                &[
                    "ls-files",
                    "--others",
                    "--exclude-standard",
                    "-z",
                    "--",
                    rel,
                ],
                None,
            )
            .map(|output| !output.stdout.is_empty())
            .unwrap_or(false);
            // The file itself must stay inside the root (no symlink escape).
            let contained = std::fs::canonicalize(dir.join(rel))
                .is_ok_and(|path| path.starts_with(dir) && path.is_file());
            if untracked && contained {
                // Exit status 1 means "differences found" for --no-index.
                if let Ok(output) = run_git(
                    dir,
                    &["diff", "--no-index", "--no-ext-diff", "--no-textconv", "--no-color", "--", "/dev/null", rel],
                    None,
                ) {
                    diff = output.stdout;
                }
            }
        }
    }
    let truncated = diff.len() > MAX_DIFF_BYTES;
    diff.truncate(MAX_DIFF_BYTES);
    Ok(json!({
        "path": rel.unwrap_or_default(),
        "staged": staged,
        "diff": String::from_utf8_lossy(&diff),
        "truncated": truncated,
    }))
}

fn lexical_rel(raw: &str) -> WorkspaceResult<String> {
    if raw.contains('\0')
        || (cfg!(windows) && raw.contains(':'))
        || raw.starts_with('/')
        || raw.starts_with('\\')
    {
        return Err(WorkspaceError::bad_request("path must be root-relative"));
    }
    let mut parts = Vec::new();
    let normalized = raw.replace('\\', "/");
    for part in normalized.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                return Err(WorkspaceError::new(
                    403,
                    "path_outside_root",
                    "path must not contain '..'",
                ))
            }
            name if name.eq_ignore_ascii_case(".git") => {
                return Err(WorkspaceError::new(
                    403,
                    "path_forbidden",
                    ".git internals are not exposed",
                ))
            }
            name => parts.push(name),
        }
    }
    if parts.is_empty() {
        return Err(WorkspaceError::bad_request("path must name a file"));
    }
    Ok(parts.join("/"))
}

#[cfg(test)]
mod tests {
    use super::super::workspace::Scope;
    use super::super::workspace::ScopeKind;
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn git_status_ignore_probe_timeout_is_conservative_and_restores_deadline() {
        const CHILD: &str = "CUTEX_GIT_IGNORE_TIMEOUT_CHILD";
        if crate::config::env::var_os(CHILD).is_some() {
            std::thread::sleep(Duration::from_secs(5));
            return;
        }
        let previous = STATUS_DEADLINE.get();
        let started = Instant::now();
        let ignored = check_ignored_with(&["target/build.out"], |_| {
            let mut command = Command::new(std::env::current_exe().unwrap());
            command.args(["git_status_ignore_probe_timeout_is_conservative_and_restores_deadline", "--nocapture"])
                .env_remove(crate::config::env::current_name(CHILD).as_ref())
                .env(CHILD, "1").stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
            #[cfg(windows)] {
                use std::os::windows::process::CommandExt;
                command.creation_flags(windows_sys::Win32::System::Threading::CREATE_NO_WINDOW);
            }
            git_output(command, None)
        });
        assert!(ignored.is_empty(), "timeout must leave all changed paths relevant");
        assert!(started.elapsed() >= IGNORE_TIMEOUT);
        assert!(started.elapsed() < Duration::from_secs(3));
        assert_eq!(STATUS_DEADLINE.get(), previous);
        let _outer = GitDeadline::within(Duration::from_millis(50));
        let outer = STATUS_DEADLINE.get();
        let ignored = check_ignored_with(&["target/build.out"], |_| {
            assert_eq!(STATUS_DEADLINE.get(), outer, "ignore probe must not extend an existing deadline");
            Err(std::io::ErrorKind::TimedOut.into())
        });
        assert!(ignored.is_empty());
        assert_eq!(STATUS_DEADLINE.get(), outer);
    }

    #[test]
    fn git_status_process_deadline_reaps_its_own_child() {
        const CHILD: &str = "CUTEX_GIT_TIMEOUT_CHILD";
        if crate::config::env::var_os(CHILD).is_some() {
            std::thread::sleep(Duration::from_secs(10));
            return;
        }
        let mut command = Command::new(std::env::current_exe().unwrap());
        command.args(["git_status_process_deadline_reaps_its_own_child", "--nocapture"])
            .env_remove(crate::config::env::current_name(CHILD).as_ref())
            .env(CHILD, "1").stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
        #[cfg(windows)] {
            use std::os::windows::process::CommandExt;
            command.creation_flags(windows_sys::Win32::System::Threading::CREATE_NO_WINDOW);
        }
        let started = Instant::now();
        let prior = STATUS_DEADLINE.replace(Some(started + Duration::from_millis(200)));
        let result = git_output(command, None);
        STATUS_DEADLINE.set(prior);
        assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::TimedOut);
        assert!(started.elapsed() < Duration::from_secs(3));
    }

    #[test]
    fn git_deadline_captures_large_stdout_and_stderr_with_stdin() {
        const CHILD: &str = "CUTEX_GIT_CAPTURE_TEST_CHILD";
        const SIZE: usize = 128 * 1024;
        if crate::config::env::var_os(CHILD).is_some() {
            let mut input = Vec::new();
            std::io::stdin().read_to_end(&mut input).unwrap();
            assert_eq!(input, vec![b'i'; SIZE]);
            std::io::stdout().write_all(&vec![b'o'; SIZE]).unwrap();
            std::io::stderr().write_all(&vec![b'e'; SIZE]).unwrap();
            return;
        }
        for timed in [true, false] {
            let mut command = Command::new(std::env::current_exe().unwrap());
            command.args(["git_deadline_captures_large_stdout_and_stderr_with_stdin", "--nocapture"])
                .env_remove(crate::config::env::current_name(CHILD).as_ref())
                .env(CHILD, "1")
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            #[cfg(windows)] {
                use std::os::windows::process::CommandExt;
                command.creation_flags(windows_sys::Win32::System::Threading::CREATE_NO_WINDOW);
            }
            let _deadline = timed.then(|| GitDeadline::within(Duration::from_secs(10)));
            let output = git_output(command, Some(&vec![b'i'; SIZE])).unwrap();
            assert!(output.status.success());
            assert!(output.stdout.windows(SIZE).any(|chunk| chunk.iter().all(|byte| *byte == b'o')));
            assert_eq!(output.stderr, vec![b'e'; SIZE]);
        }
    }

    #[test]
    #[cfg(unix)]
    fn status_never_verifies_a_repository_supplied_signature() {
        use std::os::unix::fs::PermissionsExt;
        let (dir,root)=temp_repo("signature-exec");
        std::fs::write(dir.join("a.txt"),"before\n").unwrap();
        git(&dir,&["add","a.txt"]);git(&dir,&["commit","-q","-m","fixture"]);
        let raw=run_git(&dir,&["cat-file","commit","HEAD"],None).unwrap();
        let text=String::from_utf8(raw.stdout).unwrap().replacen("\n\n","\ngpgsig -----BEGIN PGP SIGNATURE-----\n fake signature\n -----END PGP SIGNATURE-----\n\n",1);
        let hashed=run_git(&dir,&["hash-object","-t","commit","-w","--stdin"],Some(text.as_bytes())).unwrap();
        assert!(hashed.status.success());
        git(&dir,&["update-ref","HEAD",String::from_utf8_lossy(&hashed.stdout).trim()]);
        let marker=dir.join("gpg-executed");let script=dir.join("fake-gpg");
        std::fs::write(&script,format!("#!/bin/sh\ntouch '{}'\nexit 1\n",marker.display())).unwrap();
        std::fs::set_permissions(&script,std::fs::Permissions::from_mode(0o700)).unwrap();
        git(&dir,&["config","log.showSignature","true"]);
        git(&dir,&["config","gpg.program",script.to_str().unwrap()]);
        assert_eq!(status_resource(&root).unwrap()["head"]["subject"],"fixture");
        assert!(!marker.exists(),"status launched repository gpg.program");
        let output=run_git(&dir,&["log","-1","--format=%s"],None).unwrap();
        assert!(output.status.success());assert!(!marker.exists(),"shared command guard must suppress signature display too");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    #[cfg(unix)]
    fn filter_subsections_containing_equals_are_disabled_in_local_worktree_and_included_config() {
        for scope in ["local","worktree","include"] {
            let (dir,root)=temp_repo(scope);
            std::fs::write(dir.join("a.txt"),"before\n").unwrap();
            git(&dir,&["add","a.txt"]);git(&dir,&["commit","-q","-m","fixture"]);
            let marker=dir.join("filter-executed");let command=format!("touch '{}'; cat",marker.display());
            if scope=="include" {
                let include=dir.join("included.cfg");
                std::fs::write(&include,format!("[filter \"a=b\"]\nclean = {command}\nrequired = true\n")).unwrap();
                git(&dir,&["config","include.path",include.to_str().unwrap()]);
            } else {
                if scope=="worktree" {git(&dir,&["config","extensions.worktreeConfig","true"]);}
                let flag=if scope=="worktree" {"--worktree"}else{"--local"};
                git(&dir,&["config",flag,"filter.a=b.clean",&command]);
                git(&dir,&["config",flag,"filter.a=b.required","true"]);
            }
            std::fs::write(dir.join(".gitattributes"),"*.txt filter=a=b\n").unwrap();
            std::fs::write(dir.join("a.txt"),"after\n").unwrap();
            assert!(status_resource(&root).unwrap()["files"].as_array().unwrap().iter().any(|file|file["path"]=="a.txt"));
            assert!(diff_resource(&root,&HashMap::new()).unwrap()["diff"].as_str().unwrap().contains("+after"));
            assert!(!marker.exists(),"{scope} filter with '=' in its name ran in the daemon");
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    #[cfg(unix)]
    fn owner_global_filters_are_preserved() {
        let home=crate::profiles::lifecycle::tests::TestHome::new();
        let (dir,root)=temp_repo("global-filter");
        std::fs::write(dir.join("a.txt"),"before\n").unwrap();
        git(&dir,&["add","a.txt"]);git(&dir,&["commit","-q","-m","fixture"]);
        let marker=dir.join("owner-filter-executed");
        std::fs::write(home.root().join(".gitconfig"),format!("[filter \"owner-audit\"]\nclean = touch '{}'; cat\nrequired = true\n",marker.display())).unwrap();
        std::fs::write(dir.join(".gitattributes"),"*.txt filter=owner-audit\n").unwrap();
        std::fs::write(dir.join("a.txt"),"after\n").unwrap();
        assert!(status_resource(&root).unwrap()["isRepo"].as_bool().unwrap());
        assert!(marker.exists(),"the owner's global filter must remain usable");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    #[cfg(unix)]
    fn workspace_reads_do_not_execute_repository_commands() {
        let (dir, root) = temp_repo("security");
        std::fs::write(dir.join("a.txt"), "before\n").unwrap();
        git(&dir, &["add", "a.txt"]);
        git(&dir, &["commit", "-q", "-m", "fixture"]);
        std::fs::write(dir.join("a.txt"), "after\n").unwrap();
        // A shell fragment is a valid Git fsmonitor/filter/textconv command.
        // It only creates a marker in this private fixture.
        let marker = dir.join("executed");
        let command = format!("touch '{}'; cat", marker.display());
        git(&dir, &["config", "core.fsmonitor", &command]);
        git(&dir, &["config", "filter.audit.clean", &command]);
        git(&dir, &["config", "filter.audit.process", &command]);
        git(&dir, &["config", "filter.audit.required", "true"]);
        git(&dir, &["config", "diff.audit.textconv", &command]);
        std::fs::write(dir.join(".gitattributes"), "*.txt filter=audit diff=audit\n").unwrap();
        let status = status_resource(&root).unwrap();
        assert!(status["files"].as_array().unwrap().iter().any(|v| v["path"] == "a.txt"));
        assert!(!marker.exists(), "status ran a repository command outside the sandbox");
        let diff = diff_resource(&root, &HashMap::from([("path".into(), "a.txt".into())])).unwrap();
        assert!(diff["diff"].as_str().unwrap().contains("+after"));
        assert!(!marker.exists(), "diff ran a repository command outside the sandbox");
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn git_available() -> bool {
        Command::new("git").arg("--version").output().is_ok()
    }

    fn git(dir: &Path, args: &[&str]) {
        let output = run_git(dir, args, None).unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn temp_repo(name: &str) -> (PathBuf, ResolvedRoot) {
        let dir = std::env::temp_dir().join(format!(
            "cutex-git-{name}-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        git(&dir, &["init", "-q", "-b", "main"]);
        git(&dir, &["config", "user.email", "t@example.invalid"]);
        git(&dir, &["config", "user.name", "T"]);
        git(&dir, &["config", "core.autocrlf", "false"]);
        let root = ResolvedRoot::from_dir(
            Scope {
                kind: ScopeKind::Session,
                id: "s".into(),
            },
            &dir,
        )
        .unwrap();
        (dir, root)
    }

    #[test]
    fn untracked_status_budget_does_not_depend_on_body_size() {
        // Isolate process I/O counters from concurrent lib tests.
        #[cfg(any(windows, target_os = "linux"))]
        if crate::config::env::var_os("CUTEX_TEST_GIT_STATUS_IO_CHILD").is_none() {
            let module = module_path!().split_once("::").unwrap().1;
            let name = format!("{module}::untracked_status_budget_does_not_depend_on_body_size");
            let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
            #[cfg(windows)]
            {
                use std::os::windows::process::CommandExt;
                cmd.creation_flags(0x08000000);
            }
            let child = cmd
                .args(["--exact", &name, "--nocapture", "--test-threads=1"])
                .env_remove("TETHYS_UNE_TEST_GIT_STATUS_IO_CHILD")
                .env("CUTEX_TEST_GIT_STATUS_IO_CHILD", "1")
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&child.stdout);
            assert!(
                child.status.success() && stdout.contains("untracked-io"),
                "{stdout}\n{}",
                String::from_utf8_lossy(&child.stderr)
            );
            println!("{stdout}");
            return;
        }
        #[cfg(windows)]
        use crate::asks::overview_cost::io_bytes as reads;
        #[cfg(target_os = "linux")]
        fn reads() -> u64 {
            std::fs::read_to_string("/proc/self/io")
                .unwrap()
                .lines()
                .find_map(|line| line.strip_prefix("rchar: "))
                .unwrap()
                .parse()
                .unwrap()
        }
        #[cfg(not(any(windows, target_os = "linux")))]
        fn reads() -> u64 {
            0
        }
        use crate::asks::overview_cost::cpu_us;
        let (dir, root) = temp_repo("status-budget");
        let contents = b"x\n".repeat(512 * 1024);
        for index in 0..16 {
            std::fs::write(dir.join(format!("{index}.txt")), &contents).unwrap();
        }
        // Same uncached Git commands in both passes. Reproduce r339's
        // additional file probe only on the private fixture.
        let scan = |baseline: bool| {
            let _credentials = super::super::host_files::credential_request();
            let start = cpu_us();
            let prior = reads();
            let status = status_uncached(&root).unwrap();
            let files = status["files"].as_array().unwrap();
            assert_eq!(files.len(), 16);
            let mut bytes = 0usize;
            for row in files {
                assert_eq!(row["status"], "untracked");
                assert!(row["added"].is_null());
                assert_eq!(row["deleted"], 0);
                if baseline {
                    let path = dir.join(row["path"].as_str().unwrap());
                    super::super::host_files::refuse_root_credential_file(&path).unwrap();
                    assert_eq!(path.metadata().unwrap().len(), 1024 * 1024);
                    let body = std::fs::read(path).unwrap();
                    bytes += body.len();
                    assert!(!body.contains(&0));
                    assert_eq!(body.iter().filter(|b| **b == b'\n').count(), 512 * 1024);
                }
            }
            (cpu_us() - start, reads() - prior, bytes)
        };
        let old = scan(true);
        let new = scan(false);
        assert_eq!(old.2, 16 * 1024 * 1024);
        assert_eq!(new.2, 0);
        #[cfg(any(windows, target_os = "linux"))]
        {
            assert!(old.1 >= 16 * 1024 * 1024);
            assert!(new.1 < 1024 * 1024, "status read too much: {new:?}");
        }
        // Average over multiple passes to resolve sub-tick thread CPU.
        let total = new.0 + (1..12).map(|_| scan(false).0).sum::<u64>();
        println!("untracked-io (thread-us, process-read-bytes, payload-bytes) r339={old:?} status={new:?} new_mean_us={}",total/12);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn parses_porcelain_v2_with_prefix() {
        let raw = b"# branch.oid abc\0# branch.head main\0# branch.upstream origin/main\0# branch.ab +2 -1\0\
1 .M N... 100644 100644 100644 h1 h2 sub/a.txt\0\
1 M. N... 100644 100644 100644 h1 h2 other/b.txt\0\
2 R. N... 100644 100644 100644 h1 h2 R100 sub/new.txt\0sub/old.txt\0\
? sub/u.txt\0u UU N... 100644 100644 100644 100644 h1 h2 h3 sub/c.txt\0";
        let parsed = parse_porcelain_v2(raw, "sub/");
        assert_eq!(parsed.branch.as_deref(), Some("main"));
        assert_eq!(parsed.upstream.as_deref(), Some("origin/main"));
        assert_eq!((parsed.ahead, parsed.behind), (Some(2), Some(1)));
        assert_eq!(
            parsed.files,
            vec![
                StatusFile {
                    path: "a.txt".into(),
                    orig_path: None,
                    status: "modified",
                    staged: false
                },
                StatusFile {
                    path: "new.txt".into(),
                    orig_path: Some("old.txt".into()),
                    status: "renamed",
                    staged: true
                },
                StatusFile {
                    path: "u.txt".into(),
                    orig_path: None,
                    status: "untracked",
                    staged: false
                },
                StatusFile {
                    path: "c.txt".into(),
                    orig_path: None,
                    status: "conflicted",
                    staged: false
                },
            ]
        );
    }

    #[test]
    fn narrowed_diffs_read_normal_files_under_a_canonical_workspace_root() {
        use crate::management::{client_tokens::{DeviceScope, VerifiedClientToken}, listeners};
        if !git_available() { return; }
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        std::fs::write(home.root().join(crate::config::paths::PRIVATE_HOME_MARKER), b"").unwrap();
        struct TokenGuard(Option<VerifiedClientToken>);
        impl Drop for TokenGuard { fn drop(&mut self) { listeners::set_current_client_token(self.0.take()); } }
        let _token = TokenGuard(listeners::current_client_token());
        let (dir, mut root) = temp_repo("canonical-narrowed-diff");
        // Preserve the OS result: on Windows this deliberately includes the
        // local-drive verbatim prefix which raw client input may not supply.
        root.canonical = std::fs::canonicalize(&dir).unwrap();
        std::fs::write(dir.join("tracked.txt"), "before\n").unwrap();
        git(&dir, &["add", "tracked.txt"]);
        git(&dir, &["commit", "-q", "-m", "fixture"]);
        std::fs::write(dir.join("tracked.txt"), "ordinary tracked change\n").unwrap();
        std::fs::write(dir.join("untracked.txt"), "ordinary new file\n").unwrap();
        for scope in [DeviceScope::Read, DeviceScope::Chat] {
            let mut token = VerifiedClientToken::test_token("canonical-narrowed-diff");
            token.scope = scope;
            listeners::set_current_client_token(Some(token));
            for path in [None, Some("tracked.txt"), Some("untracked.txt")] {
                let params = path.map(|path| HashMap::from([("path".into(), path.into())])).unwrap_or_default();
                let diff = diff_resource(&root, &params).unwrap();
                assert!(diff["diff"].as_str().unwrap().contains("ordinary"), "{path:?}: {diff}");
            }
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn narrowed_git_diffs_refuse_credential_hardlinks_and_full_tokens_keep_access() {
        use crate::management::{client_tokens::{DeviceScope,VerifiedClientToken},listeners};
        if !git_available() {return;}
        let home=crate::profiles::lifecycle::tests::TestHome::new();
        std::fs::write(home.root().join(crate::config::paths::PRIVATE_HOME_MARKER),b"").unwrap();
        let old= listeners::current_client_token();
        struct TokenGuard(Option<VerifiedClientToken>);
        impl Drop for TokenGuard {fn drop(&mut self){listeners::set_current_client_token(self.0.take());}}
        let _guard=TokenGuard(old);
        let secret=home.root().join(".ssh/id_ed25519");
        std::fs::create_dir_all(secret.parent().unwrap()).unwrap();
        std::fs::write(&secret,"synthetic-ssh-credential\n").unwrap();
        let (dir,root)=temp_repo("credential-link");
        std::fs::write(dir.join("tracked.txt"),"before\n").unwrap();
        git(&dir,&["add","tracked.txt"]);git(&dir,&["commit","-q","-m","fixture"]);
        std::fs::remove_file(dir.join("tracked.txt")).unwrap();
        for name in ["tracked.txt","untracked.txt"] {std::fs::hard_link(&secret,dir.join(name)).unwrap();}
        for scope in [DeviceScope::Read,DeviceScope::Chat] {
            let mut token=VerifiedClientToken::test_token("narrowed-diff");token.scope=scope;
            listeners::set_current_client_token(Some(token));
            for path in [None,Some("tracked.txt"),Some("untracked.txt")] {
                let params=path.map(|path|HashMap::from([("path".into(),path.into())])).unwrap_or_default();
                assert_eq!(diff_resource(&root,&params).unwrap_err().code,"credential_read_denied","{path:?}");
            }
        }
        listeners::set_current_client_token(Some(VerifiedClientToken::test_token("full-diff")));
        assert!(diff_resource(&root,&HashMap::new()).unwrap()["diff"].as_str().unwrap().contains("synthetic-ssh-credential"));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn status_and_diff_on_real_repo() {
        if !git_available() {
            return;
        }
        let (dir, root) = temp_repo("status");
        std::fs::write(dir.join("a.txt"), "one\ntwo\n").unwrap();
        git(&dir, &["add", "a.txt"]);
        git(&dir, &["commit", "-q", "-m", "first commit"]);
        std::fs::write(dir.join("a.txt"), "one\nTWO\nthree\n").unwrap();
        std::fs::write(dir.join("new.txt"), "x\ny\n").unwrap();
        std::fs::write(dir.join("staged.txt"), "s\n").unwrap();
        git(&dir, &["add", "staged.txt"]);

        let status = status_resource(&root).unwrap();
        assert_eq!(status["isRepo"], true);
        assert_eq!(status["branch"], "main");
        assert_eq!(status["head"]["subject"], "first commit");
        let files = status["files"].as_array().unwrap();
        let find = |path: &str| {
            files
                .iter()
                .find(|file| file["path"] == path)
                .unwrap()
                .clone()
        };
        assert_eq!(find("a.txt")["status"], "modified");
        assert_eq!(find("a.txt")["staged"], false);
        assert_eq!(find("a.txt")["added"], 2);
        assert_eq!(find("a.txt")["deleted"], 1);
        assert_eq!(find("new.txt")["status"], "untracked");
        assert!(find("new.txt")["added"].is_null());
        assert_eq!(find("new.txt")["deleted"], 0);
        assert_eq!(find("staged.txt")["staged"], true);
        assert_eq!(find("staged.txt")["status"], "added");
        assert_eq!(find("staged.txt")["added"], 1);

        let params = |pairs: &[(&str, &str)]| -> HashMap<String, String> {
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        };
        let diff = diff_resource(&root, &params(&[("path", "a.txt")])).unwrap();
        assert!(diff["diff"].as_str().unwrap().contains("+TWO"));
        let untracked = diff_resource(&root, &params(&[("path", "new.txt")])).unwrap();
        let text = untracked["diff"].as_str().unwrap();
        assert!(text.contains("/dev/null") && text.contains("+x"), "{text}");
        let staged = diff_resource(
            &root,
            &params(&[("path", "staged.txt"), ("staged", "true")]),
        )
        .unwrap();
        assert!(staged["diff"].as_str().unwrap().contains("+s"));
        let all = diff_resource(&root, &params(&[])).unwrap();
        assert!(all["diff"].as_str().unwrap().contains("a.txt"));
        assert_eq!(
            diff_resource(&root, &params(&[("path", "../x")]))
                .unwrap_err()
                .code,
            "path_outside_root"
        );

        // Subdirectory root: paths are relative to it.
        std::fs::create_dir_all(dir.join("sub")).unwrap();
        std::fs::write(dir.join("sub/inner.txt"), "i\n").unwrap();
        let sub_root = ResolvedRoot::from_dir(root.scope.clone(), &dir.join("sub")).unwrap();
        let sub_status = status_resource(&sub_root).unwrap();
        let sub_files = sub_status["files"].as_array().unwrap();
        assert_eq!(sub_files.len(), 1);
        assert_eq!(sub_files[0]["path"], "inner.txt");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn non_repo_status() {
        let dir =
            std::env::temp_dir().join(format!("cutex-nogit-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        // Guard against a parent repository on the temp path.
        if repo_prefix(&dir).is_none() {
            let root = ResolvedRoot::from_dir(
                Scope {
                    kind: ScopeKind::Project,
                    id: "p".into(),
                },
                &dir,
            )
            .unwrap();
            let status = status_resource(&root).unwrap();
            assert_eq!(status["isRepo"], false);
            assert_eq!(status["files"], json!([]));
            assert!(list_files(&dir).is_none());
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn git_diffs_cannot_bypass_secret_file_guards_through_paths_or_hard_links() {
        use crate::management::{client_tokens::{DeviceScope,IssuedVia,VerifiedClientToken},listeners};
        let _lock = crate::config::paths::test_home_env_lock();
        let previous = crate::config::instance::selected().unwrap();
        let (dir, root) = temp_repo("secret-read");
        let config_home = dir.join("control");
        crate::config::instance::set_test_selection(crate::config::instance::Selection::Custom(config_home.clone()));
        std::fs::create_dir_all(&config_home).unwrap();
        let config = config_home.join("config.json");
        std::fs::write(&config,"before\n").unwrap();
        git(&dir,&["add","control/config.json"]);
        git(&dir,&["commit","-q","-m","fixture"]);
        std::fs::write(&config,"synthetic-control-secret-diff\n").unwrap();
        let mut token = VerifiedClientToken::test_token("synthetic-paired-owner");
        token.issued_via = IssuedVia::Pairing;
        token.scope = DeviceScope::Full;
        listeners::set_current_client_token(Some(token));
        assert_eq!(diff_resource(&root,&HashMap::new()).unwrap_err().status,403,
            "aggregate diff must refuse a tree containing config even without relay credentials");
        // The protected home itself is outside this second repository; an
        // ordinary file name can still alias a secret inode.
        let (alias_dir, alias_root) = temp_repo("secret-link");
        std::fs::write(alias_dir.join("tracked.txt"),"before\n").unwrap();
        git(&alias_dir,&["add","tracked.txt"]);
        git(&alias_dir,&["commit","-q","-m","fixture"]);
        std::fs::remove_file(alias_dir.join("tracked.txt")).unwrap();
        std::fs::hard_link(&config,alias_dir.join("tracked.txt")).unwrap();
        std::fs::hard_link(&config,alias_dir.join("untracked.txt")).unwrap();
        for path in [None,Some("tracked.txt"),Some("untracked.txt")] {
            let params = path.map(|path| HashMap::from([("path".into(),path.into())])).unwrap_or_default();
            assert_eq!(diff_resource(&alias_root,&params).unwrap_err().status,403,"path {path:?}");
        }
        // The full local owner retains the same access.
        listeners::set_current_client_token(None);
        assert!(diff_resource(&root,&HashMap::new()).unwrap()["diff"].as_str().unwrap().contains("synthetic-control-secret-diff"));
        crate::config::instance::set_test_selection(previous);
        std::fs::remove_dir_all(alias_dir).unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[cfg(test)]
#[path = "git_status_churn_scale_tests.rs"]
mod churn_scale;

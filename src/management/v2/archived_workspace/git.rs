//! Bounded, local Git observations. Tracking refs may be stale; never fetch.
use super::{fs::Directory, scan::Budget};
use crate::platform::lock_accounting::checked_operation;
use serde::{Deserialize, Serialize};
use std::{
    io::Read,
    path::Path,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

const MAX_OUTPUT: u64 = 16 * 1024 * 1024;

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Repository {
    pub path: String,
    #[serde(default)]
    pub bare: bool,
    pub uncommitted_changes: Option<u64>,
    pub untracked_count: Option<u64>,
    pub unpushed_commits: Option<u64>,
    pub branches_without_upstream: Option<Vec<String>>,
    pub stash_count: Option<u64>,
    pub external_worktrees: Option<Vec<String>>,
    pub incomplete: bool,
}

fn run(
    dir: &Directory,
    budget: &Budget,
    bare: bool,
    config: &[String],
    args: &[&str],
) -> Option<Vec<u8>> {
    if budget.stop().is_some() {
        return None;
    }
    let mut cmd = Command::new("git");
    cmd.env_clear();
    for name in [
        "PATH",
        "SystemRoot",
        "SYSTEMROOT",
        "WINDIR",
        "PATHEXT",
        "TMP",
        "TEMP",
    ] {
        if let Some(value) = std::env::var_os(name) {
            cmd.env(name, value);
        }
    }
    cmd.envs([
        ("LC_ALL", "C"),
        (
            "GIT_CONFIG_GLOBAL",
            if cfg!(windows) { "NUL" } else { "/dev/null" },
        ),
        ("GIT_CONFIG_NOSYSTEM", "1"),
        ("GIT_TERMINAL_PROMPT", "0"),
        ("GIT_OPTIONAL_LOCKS", "0"),
        ("GIT_NO_LAZY_FETCH", "1"),
        ("GIT_ALLOW_PROTOCOL", ""),
        ("GIT_NO_REPLACE_OBJECTS", "1"),
    ]);
    cmd.args([
        "--no-optional-locks",
        "--no-lazy-fetch",
        "-c",
        "core.fsmonitor=false",
        "-c",
        "core.untrackedCache=false",
        "-c",
        "core.preloadIndex=false",
        "-c",
        "status.submoduleSummary=false",
        "-c",
        "core.hooksPath=/dev/null",
        "-c",
        "protocol.allow=never",
    ]);
    cmd.arg(if bare { "--bare" } else { "--work-tree=." });
    for option in config {
        cmd.arg("-c").arg(option);
    }
    dir.command_cwd(&mut cmd).ok()?;
    let mut child = checked_operation!(
        ProcessStart,
        cmd.args(args)
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .stdout(Stdio::piped())
            .spawn()
    )
    .ok()?;
    let stdout = child.stdout.take().expect("Git stdout is piped");
    let output = std::thread::spawn(move || {
        let mut output = Vec::new();
        stdout.take(MAX_OUTPUT + 1).read_to_end(&mut output).ok()?;
        (output.len() as u64 <= MAX_OUTPUT).then_some(output)
    });
    let deadline = Instant::now() + Duration::from_secs(8);
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break Some(status),
            Ok(None) if Instant::now() < deadline && budget.stop().is_none() => {
                std::thread::sleep(Duration::from_millis(20));
            }
            _ => {
                let _ = checked_operation!(ProcessStop, child.kill());
                let _ = checked_operation!(ProcessWait, child.wait());
                break None;
            }
        }
    };
    // The commands above have no approved execution or transport hooks.
    let bytes = output.join().ok()??;
    status.filter(|value| value.success()).map(|_| bytes)
}

fn status_counts(output: &[u8]) -> Option<(u64, u64)> {
    if output.is_empty() {
        return Some((0, 0));
    }
    let mut rows = output.strip_suffix(&[0])?.split(|b| *b == 0);
    let (mut changed, mut untracked) = (0, 0);
    while let Some(row) = rows.next() {
        let prefix = row.get(..3)?;
        if prefix[2] != b' ' {
            return None;
        }
        if prefix == b"?? " {
            untracked += 1;
        } else {
            changed += 1;
            if prefix[..2].iter().any(|&code| matches!(code, b'R' | b'C')) {
                rows.next()?;
            }
        }
    }
    Some((changed, untracked))
}

fn branch_counts(bytes: &[u8]) -> Option<(Vec<String>, Option<u64>)> {
    let text = std::str::from_utf8(bytes).ok()?;
    let mut no_upstream = Vec::new();
    let mut ahead = 0u64;
    let mut missing = false;
    for line in text.lines() {
        let mut fields = line.split('\0');
        let name = fields.next()?.strip_prefix("refs/heads/")?;
        let upstream = fields.next()?;
        let track = fields.next()?;
        if upstream.is_empty() {
            no_upstream.push(name.to_owned());
        } else if track == "[gone]" {
            missing = true;
        } else if let Some(rest) = track.strip_prefix("[ahead ") {
            ahead = ahead.checked_add(rest.split([',', ']']).next()?.parse::<u64>().ok()?)?;
        } else if !track.is_empty() && !track.starts_with("[behind ") {
            return None;
        }
        if no_upstream.len() > 4096 {
            return None;
        }
    }
    Some((no_upstream, (!missing).then_some(ahead)))
}

fn disable_filters(dir: &Directory, budget: &Budget) -> Option<Vec<String>> {
    let output = run(
        dir,
        budget,
        false,
        &[],
        &["config", "--includes", "--null", "--list"],
    )?;
    let text = std::str::from_utf8(&output).ok()?;
    let mut filters = std::collections::BTreeSet::new();
    for row in text.split('\0') {
        let name = row.split('\n').next().unwrap_or("");
        if let Some((driver, _)) = name
            .strip_prefix("filter.")
            .and_then(|rest| rest.rsplit_once('.'))
        {
            if driver.is_empty()
                || !driver
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
            {
                return None;
            }
            filters.insert(driver);
        }
    }
    // Fail closed on odd filter configuration. Overrides affect this process only.
    if filters.len() > 64 {
        return None;
    }
    Some(
        filters
            .into_iter()
            .flat_map(|driver| {
                [
                    format!("filter.{driver}.clean="),
                    format!("filter.{driver}.process="),
                    format!("filter.{driver}.required=false"),
                ]
            })
            .collect(),
    )
}

pub(super) fn inspect(
    dir: &Directory,
    root: &Path,
    path: &Path,
    budget: &Budget,
    bare: bool,
) -> Repository {
    let mut repo = Repository {
        path: path.to_string_lossy().into_owned(),
        bare,
        ..Default::default()
    };
    if bare {
        repo.uncommitted_changes = Some(0);
        repo.untracked_count = Some(0);
    } else if let Some((changed, untracked)) = disable_filters(dir, budget).and_then(|filters| {
        run(
            dir,
            budget,
            false,
            &filters,
            &[
                "status",
                "--porcelain=v1",
                "-z",
                "--untracked-files=all",
                "--ignore-submodules=all",
                "--no-renames",
            ],
        )
        .and_then(|bytes| status_counts(&bytes))
    }) {
        repo.uncommitted_changes = Some(changed);
        repo.untracked_count = Some(untracked);
    }
    if let Some((branches, count)) = run(
        dir,
        budget,
        bare,
        &[],
        &[
            "for-each-ref",
            "--format=%(refname)%00%(upstream)%00%(upstream:track)",
            "refs/heads",
        ],
    )
    .and_then(|bytes| branch_counts(&bytes))
    {
        repo.branches_without_upstream = Some(branches);
        repo.unpushed_commits = count;
    }
    let stash_ref = run(
        dir,
        budget,
        bare,
        &[],
        &["for-each-ref", "--format=%(refname)", "refs/stash"],
    );
    repo.stash_count = stash_ref.and_then(|refs| {
        if refs.is_empty() {
            return Some(0);
        }
        run(
            dir,
            budget,
            bare,
            &[],
            &["reflog", "show", "--format=%H", "refs/stash"],
        )
        .map(|bytes| {
            bytes
                .split(|b| *b == b'\n')
                .filter(|line| !line.is_empty())
                .count() as u64
        })
    });
    repo.external_worktrees = run(
        dir,
        budget,
        bare,
        &[],
        &["worktree", "list", "--porcelain", "-z"],
    )
    .and_then(|bytes| {
        let text = std::str::from_utf8(&bytes).ok()?;
        let external = text
            .split('\0')
            .filter_map(|line| line.strip_prefix("worktree "))
            .filter(|value| !super::scan::within(Path::new(value), root))
            .map(str::to_owned)
            .collect::<Vec<_>>();
        (external.len() <= 4096).then_some(external)
    });
    if run(
        dir,
        budget,
        bare,
        &[],
        &["rev-parse", "--is-shallow-repository"],
    )
    .as_deref()
        != Some(b"false\n")
    {
        repo.unpushed_commits = None;
    }
    repo.incomplete = repo.uncommitted_changes.is_none()
        || repo.unpushed_commits.is_none()
        || repo.stash_count.is_none()
        || repo.external_worktrees.is_none();
    repo
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nul_status_and_tracking_refs() {
        assert_eq!(
            status_counts(b"M  staged\0 M unstaged\0?? name with\nnewline\0"),
            Some((2, 1))
        );
        assert_eq!(branch_counts(b"refs/heads/main\0refs/remotes/x/main\0[ahead 2, behind 1]\nrefs/heads/local\0\0\n"),
                   Some((vec!["local".into()], Some(2))));
        assert_eq!(
            branch_counts(b"refs/heads/gone\0refs/remotes/x/gone\0[gone]\n"),
            Some((Vec::new(), None))
        );
    }
}

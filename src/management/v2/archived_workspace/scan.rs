use super::{
    fs::{Directory, Kind},
    git::{self, Repository},
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::{
    ffi::OsStr,
    io,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

const MAX_DEPTH: usize = 128;
const MAX_LINKS: usize = 4096;
const MAX_REPOS: usize = 128;

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Progress {
    pub phase: &'static str,
    pub entries: u64,
    pub bytes: u64,
    pub repositories_checked: usize,
}

pub(super) struct Budget {
    pub cancelled: Arc<AtomicBool>,
    pub deadline: Instant,
    pub entries: u64,
    pub report_every: Duration,
}
impl Budget {
    pub fn new(cancelled: Arc<AtomicBool>) -> Self {
        Self {
            cancelled,
            deadline: Instant::now() + Duration::from_secs(180),
            entries: 350_000,
            report_every: Duration::from_millis(200),
        }
    }
    pub fn stop(&self) -> Option<&'static str> {
        if self.cancelled.load(Ordering::Relaxed) {
            Some("cancelled")
        } else if Instant::now() >= self.deadline {
            Some("timeBudget")
        } else {
            None
        }
    }
}

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Count {
    pub files: u64,
    pub bytes: u64,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Breakdown {
    git: Count,
    dependencies: Count,
    build_caches: Count,
    other: Count,
}

#[derive(Clone, Copy)]
enum Group {
    Git,
    Dependencies,
    BuildCaches,
    Other,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Link {
    pub path: String,
    pub target: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Snapshot {
    pub started_at: DateTime<Utc>,
    pub finished_at: DateTime<Utc>,
    pub outcome: String,
    #[serde(default)]
    pub reason: Option<String>,
    pub limits: Vec<String>,
    pub stat_errors: u64,
    pub entries_visited: u64,
    pub total: Count,
    pub breakdown: Breakdown,
    pub last_modified_at: Option<DateTime<Utc>>,
    pub link_count: u64,
    pub links: Vec<Link>,
    pub repositories: Vec<Repository>,
    pub warnings: Vec<String>,
}

impl Snapshot {
    fn limit(&mut self, reason: &str) {
        if !self.limits.iter().any(|value| value == reason) {
            self.limits.push(reason.to_owned());
        }
    }
}

pub(super) fn within(path: &Path, root: &Path) -> bool {
    #[cfg(windows)]
    {
        fn comparable(path: &Path) -> PathBuf {
            let text = path.to_string_lossy().replace('/', "\\").to_lowercase();
            if let Some(rest) = text.strip_prefix(r"\\?\unc\") {
                return PathBuf::from(format!(r"\\{rest}"));
            }
            PathBuf::from(text.strip_prefix(r"\\?\").unwrap_or(&text))
        }
        comparable(path).starts_with(comparable(root))
    }
    #[cfg(not(windows))]
    path.starts_with(root)
}

fn group(name: &OsStr, inherited: Group, repo: bool) -> Group {
    match name.to_string_lossy().as_ref() {
        "node_modules" | ".pnpm-store" | ".venv" | "venv" | "vendor" | "Pods" | ".gradle" => {
            Group::Dependencies
        }
        "target" | ".cache" | "dist" | "build" | ".next" | ".turbo" | "__pycache__" => {
            Group::BuildCaches
        }
        _ if repo && !matches!(inherited, Group::Dependencies | Group::BuildCaches) => Group::Git,
        _ => inherited,
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RepoKind {
    Worktree,
    Bare,
}

fn repository(dir: &Directory, path: &Path) -> Option<RepoKind> {
    let is = |name: &str, check: fn(Kind) -> bool| {
        dir.meta(OsStr::new(name))
            .is_ok_and(|meta| check(meta.kind))
    };
    if is(".git", |kind| matches!(kind, Kind::Dir | Kind::File)) {
        Some(RepoKind::Worktree)
    } else if path.file_name() != Some(OsStr::new(".git"))
        && is("HEAD", |kind| matches!(kind, Kind::File))
        && is("config", |kind| matches!(kind, Kind::File))
        && is("objects", |kind| matches!(kind, Kind::Dir))
        && is("refs", |kind| matches!(kind, Kind::Dir))
    {
        Some(RepoKind::Bare)
    } else {
        None
    }
}

struct Walker<'a, F> {
    budget: &'a Budget,
    progress: F,
    reported: Instant,
    snapshot: Snapshot,
    repos: Vec<(PathBuf, (u64, u64), RepoKind)>,
    root_device: u64,
}

impl<F: FnMut(Progress)> Walker<'_, F> {
    fn report(&mut self, phase: &'static str, force: bool) {
        if force || self.reported.elapsed() >= self.budget.report_every {
            (self.progress)(Progress {
                phase,
                entries: self.snapshot.entries_visited,
                bytes: self.snapshot.total.bytes,
                repositories_checked: self.snapshot.repositories.len(),
            });
            self.reported = Instant::now();
        }
    }

    fn stop(&mut self) -> bool {
        if let Some(reason) = self.budget.stop() {
            self.snapshot.limit(reason);
            return true;
        }
        if self.snapshot.entries_visited >= self.budget.entries {
            self.snapshot.limit("entryBudget");
            return true;
        }
        false
    }

    fn walk(&mut self, dir: &Directory, path: &Path, parent_group: Group, depth: usize) {
        if self.stop() {
            return;
        }
        if depth >= MAX_DEPTH {
            self.snapshot.limit("directoryDepth");
            return;
        }
        let repo = repository(dir, path);
        if let Some(kind) = repo {
            if self.repos.len() < MAX_REPOS {
                if let Ok(identity) = dir.identity() {
                    self.repos.push((path.to_owned(), identity, kind));
                } else {
                    self.snapshot.limit("gitIncomplete");
                }
            } else {
                self.snapshot.limit("repositoryDetails");
            }
        }
        let group = group(
            path.file_name().unwrap_or_default(),
            parent_group,
            repo.is_some(),
        );
        let entries = match dir.entries() {
            Ok(entries) => entries,
            Err(_) => {
                self.snapshot.stat_errors += 1;
                return;
            }
        };
        for entry in entries {
            if self.stop() {
                return;
            }
            self.snapshot.entries_visited += 1;
            self.report("walking", false);
            let Ok(name) = entry else {
                self.snapshot.stat_errors += 1;
                continue;
            };
            let Ok(meta) = dir.meta(&name) else {
                self.snapshot.stat_errors += 1;
                continue;
            };
            let path = path.join(&name);
            if !matches!(meta.kind, Kind::Link) {
                self.snapshot.last_modified_at = self.snapshot.last_modified_at.max(meta.modified);
            }
            match meta.kind {
                Kind::Dir => match dir
                    .child(&name)
                    .and_then(|child| Ok((child.identity()?, child)))
                {
                    Ok(((device, _), child)) if device == self.root_device => {
                        self.walk(&child, &path, group, depth + 1)
                    }
                    Ok(_) => self.snapshot.limit("differentVolume"),
                    Err(error) if error.kind() == io::ErrorKind::CrossesDevices => {
                        self.snapshot.limit("differentVolume")
                    }
                    Err(_) => self.snapshot.stat_errors += 1,
                },
                Kind::File => {
                    let bucket = match group {
                        Group::Git => &mut self.snapshot.breakdown.git,
                        Group::Dependencies => &mut self.snapshot.breakdown.dependencies,
                        Group::BuildCaches => &mut self.snapshot.breakdown.build_caches,
                        Group::Other => &mut self.snapshot.breakdown.other,
                    };
                    for counter in [&mut self.snapshot.total, bucket] {
                        counter.files += 1;
                        counter.bytes = counter.bytes.saturating_add(meta.len);
                    }
                }
                Kind::Link => {
                    self.snapshot.link_count += 1;
                    if self.snapshot.links.len() < MAX_LINKS {
                        self.snapshot.links.push(Link {
                            path: path.to_string_lossy().into_owned(),
                            target: dir
                                .link(&name)
                                .ok()
                                .map(|target| target.to_string_lossy().into_owned()),
                        });
                    } else {
                        self.snapshot.limit("linkDetails");
                    }
                }
                Kind::Other => (),
            }
        }
    }
}

pub(super) fn scan(root: &Path, budget: &Budget, progress: impl FnMut(Progress)) -> Snapshot {
    let now = Utc::now();
    let mut walker = Walker {
        budget,
        progress,
        reported: Instant::now(),
        repos: Vec::new(),
        root_device: 0,
        snapshot: Snapshot {
            started_at: now,
            finished_at: now,
            outcome: "complete".into(),
            reason: None,
            limits: Vec::new(),
            stat_errors: 0,
            entries_visited: 0,
            total: Count::default(),
            breakdown: Breakdown::default(),
            last_modified_at: None,
            link_count: 0,
            links: Vec::new(),
            repositories: Vec::new(),
            warnings: Vec::new(),
        },
    };
    walker.report("walking", true);
    let opened = Directory::open(root).and_then(|dir| Ok((dir.identity()?, dir)));
    match opened {
        Ok((identity, dir)) => {
            walker.root_device = identity.0;
            walker.snapshot.last_modified_at = dir.modified();
            walker.walk(&dir, root, Group::Other, 0);
            walker.report("git", true);
            for (repo, repo_identity, kind) in std::mem::take(&mut walker.repos) {
                if let Some(reason) = budget.stop() {
                    walker.snapshot.limit(reason);
                    break;
                }
                match Directory::open(&repo) {
                    Ok(dir)
                        if dir.identity().ok() == Some(repo_identity)
                            && repository(&dir, &repo) == Some(kind) =>
                    {
                        let inspected =
                            git::inspect(&dir, root, &repo, budget, kind == RepoKind::Bare);
                        if inspected.incomplete {
                            walker.snapshot.limit("gitIncomplete");
                        }
                        walker.snapshot.repositories.push(inspected);
                        walker.report("git", false);
                    }
                    _ => walker.snapshot.limit("gitIncomplete"),
                }
            }
            if Directory::open(root).and_then(|dir| dir.identity()).ok() != Some(identity) {
                walker.snapshot.limit("rootChanged");
            }
        }
        Err(error) => {
            let (outcome, reason) = if let Some(link) = super::fs::is_link_error(&error) {
                (
                    "unavailableRoot",
                    if link.parent {
                        "parentLink"
                    } else {
                        "rootLink"
                    },
                )
            } else {
                match error.kind() {
                    io::ErrorKind::NotFound => ("missingRoot", "notFound"),
                    io::ErrorKind::NotADirectory => ("unavailableRoot", "notDirectory"),
                    io::ErrorKind::PermissionDenied => ("unavailableRoot", "permissionDenied"),
                    io::ErrorKind::InvalidInput => ("unavailableRoot", "invalidPath"),
                    _ => ("unavailableRoot", "ioError"),
                }
            };
            walker.snapshot.outcome = outcome.into();
            walker.snapshot.reason = Some(reason.into());
        }
    }
    if let Some(reason) = budget.stop() {
        walker.snapshot.limit(reason);
    }
    for (warning, matches) in [
        (
            "gitUncommitted",
            walker.snapshot.repositories.iter().any(|r| {
                r.uncommitted_changes.unwrap_or(0) != 0 || r.untracked_count.unwrap_or(0) != 0
            }),
        ),
        (
            "gitUnpushed",
            walker
                .snapshot
                .repositories
                .iter()
                .any(|r| r.unpushed_commits.unwrap_or(0) != 0),
        ),
        (
            "gitStash",
            walker
                .snapshot
                .repositories
                .iter()
                .any(|r| r.stash_count.unwrap_or(0) != 0),
        ),
        (
            "gitExternalWorktree",
            walker
                .snapshot
                .repositories
                .iter()
                .any(|r| r.external_worktrees.as_ref().is_some_and(|w| !w.is_empty())),
        ),
    ] {
        if matches {
            walker.snapshot.warnings.push(warning.into());
        }
    }
    if budget.cancelled.load(Ordering::Relaxed) {
        walker.snapshot.outcome = "cancelled".into();
        walker.snapshot.reason = None;
    } else if walker.snapshot.outcome == "complete"
        && (!walker.snapshot.limits.is_empty() || walker.snapshot.stat_errors > 0)
    {
        walker.snapshot.outcome = "partial".into();
    }
    walker.snapshot.finished_at = Utc::now();
    walker.report("finished", true);
    walker.snapshot
}

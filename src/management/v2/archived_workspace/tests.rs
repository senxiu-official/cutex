use super::*;
use crate::agent_management::ProjectStateRecord;
use std::{collections::HashMap, io::Read, net::TcpListener, thread};
struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("cx-archive-{}", Uuid::new_v4().simple()));
        crate::management::client_tokens::ensure_private_dir(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn timestamp(text: &str) -> Rfc3339 {
    Rfc3339::new(text.to_owned()).unwrap()
}

fn service_fixture() -> (TempDir, Arc<Service>, Target) {
    let temp = TempDir::new();
    let home = temp.path().canonicalize().unwrap();
    let root = home.join("workspace");
    std::fs::create_dir(&root).unwrap();
    let store = AgentManagementStore::open(home.join("roster")).unwrap();
    let id = ProjectId::new("archived-example").unwrap();
    let archived_at = timestamp("2026-12-01T01:00:00Z");
    store
        .with_state(true, |mut state| {
            state.project_states.insert(
                id.clone(),
                ProjectStateRecord {
                    project_id: id.clone(),
                    lifecycle: ProjectLifecycle::Archived,
                    revision: 1,
                    created_at: archived_at.clone(),
                    updated_at: archived_at.clone(),
                    archived_at: Some(archived_at.clone()),
                    workspace_root: Some(root.to_string_lossy().into_owned()),
                    last_director_epoch: None,
                    allow_director_ultrafast: false,
                },
            );
            Ok((state, (), true))
        })
        .unwrap();
    let cache = home.join("cache");
    crate::management::client_tokens::ensure_private_dir(&cache).unwrap();
    let (wake, _) = crossbeam_channel::bounded(1);
    let service = Arc::new(Service {
        store,
        home,
        cache,
        entries: Mutex::default(),
        wake,
        cache_dirty: AtomicBool::new(true),
    });
    let mut current = targets(&service.store).unwrap();
    service.reconcile(&current, false);
    (temp, service, current.pop().unwrap())
}

fn request(method: &str, path: &str) -> SimpleHttpRequest {
    SimpleHttpRequest {
        method: method.into(),
        path: path.into(),
        headers: HashMap::new(),
        body: Vec::new(),
    }
}

fn response(run: impl FnOnce(&mut TcpStream)) -> (u16, Value) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    client
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let (mut server, _) = listener.accept().unwrap();
    run(&mut server);
    drop(server);
    let mut text = String::new();
    client.read_to_string(&mut text).unwrap();
    let (header, body) = text.split_once("\r\n\r\n").unwrap();
    (
        header.split_whitespace().nth(1).unwrap().parse().unwrap(),
        serde_json::from_str(body).unwrap(),
    )
}

#[test]
fn archived_workspace_slow_walk_does_not_block_management() {
    if crate::test_support::test_runs_in_private_home(
        "management::v2::archived_workspace::tests::archived_workspace_slow_walk_does_not_block_management",
    ) {
        return;
    }
    let (_temp, service, target) = service_fixture();
    let (key, job) = service.next().unwrap(); // scheduled without an HTTP request
    let (parked, blocked) = crossbeam_channel::bounded(1);
    let (resume, resume_rx) = crossbeam_channel::bounded(1);
    let worker = service.clone();
    let join = thread::spawn(move || {
        let mut first = true;
        worker.run_with(key, job, |_| {
            if std::mem::take(&mut first) {
                parked.send(()).unwrap();
                resume_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            }
        });
    });
    blocked.recv_timeout(Duration::from_secs(2)).unwrap();
    let _home = crate::profiles::lifecycle::tests::TestHome::new();
    let mut management = request("GET", "/v2/capabilities");
    management
        .headers
        .insert("authorization".into(), "Bearer owner-test".into());
    let (status, capabilities) = response(|stream| {
        super::super::server::handle_v2_request(
            stream,
            &management,
            Some("owner-test"),
            Some("owner-test"),
            super::super::server::personal_assistant_fixture_context(),
        )
        .unwrap();
    });
    assert_eq!(status, 200);
    assert!(capabilities
        .to_string()
        .contains("archived-workspace-stats"));
    let (status, _) = response(|stream| {
        super::super::server::handle_v2_request(
            stream,
            &request("GET", PATH),
            None,
            Some("owner-test"),
            super::super::server::personal_assistant_fixture_context(),
        )
        .unwrap();
    });
    assert_eq!(status, 403);
    let (status, page) = response(|stream| {
        handle_for_service(stream, &request("GET", PATH), PATH, &service).unwrap();
    });
    assert_eq!(status, 200);
    assert_eq!(page["projects"][0]["state"], "scanning");
    assert_eq!(page["projects"][0]["summary"], Value::Null);
    assert_eq!(page["projects"][0]["scan"]["status"], "running");
    assert_eq!(
        page["projects"][0]["scan"]["blocksWorkspaceDeletion"],
        cfg!(windows)
    );
    let scan_id = page["projects"][0]["scan"]["id"].as_str().unwrap();
    let path = format!("{PATH}/{}/scan/{scan_id}", target.key.project_id.as_str());
    let (status, cancelled) = response(|stream| {
        handle_for_service(stream, &request("DELETE", &path), &path, &service).unwrap();
    });
    assert_eq!(status, 202);
    assert_eq!(cancelled["scan"]["cancelRequested"], true);
    assert_eq!(cancelled["scan"]["status"], "cancelling");
    assert_eq!(cancelled["scan"]["blocksWorkspaceDeletion"], cfg!(windows));
    resume.send(()).unwrap();
    join.join().unwrap();
    assert_eq!(
        service.load(&target.key).unwrap().snapshot.outcome,
        "cancelled"
    );
}

#[test]
fn archived_workspace_old_generation_is_not_published_after_restore() {
    let (_temp, service, target) = service_fixture();
    let (key, job) = service.next().unwrap();
    service.run_with(key, job, |state| {
        if state.phase == "walking" && state.entries == 0 {
            service
                .store
                .with_state(true, |mut state| {
                    let row = state
                        .project_states
                        .get_mut(&target.key.project_id)
                        .unwrap();
                    row.lifecycle = ProjectLifecycle::Active;
                    row.archived_at = None;
                    Ok((state, (), true))
                })
                .unwrap();
        }
    });
    assert!(targets(&service.store).unwrap().is_empty());
    assert!(!service.cache_path(&target.key).exists());
}

#[test]
fn archived_workspace_large_tree_cancel_is_cooperative() {
    let temp = TempDir::new();
    let root = temp.path().canonicalize().unwrap();
    for directory in 0..64 {
        let part = root.join(directory.to_string());
        std::fs::create_dir(&part).unwrap();
        for file in 0..256 {
            std::fs::write(part.join(file.to_string()), b"fixture").unwrap();
        }
    }
    let mut budget = Budget::new(Arc::default());
    budget.report_every = Duration::ZERO;
    let snapshot = scan::scan(&root, &budget, |progress| {
        if progress.entries == 1024 {
            budget.cancelled.store(true, Ordering::Relaxed);
        }
    });
    assert_eq!(snapshot.outcome, "cancelled");
    assert_eq!(snapshot.entries_visited, 1024);
    assert!((900..=1024).contains(&snapshot.total.files));
}

#[test]
fn archived_workspace_breakdown_and_no_follow() {
    let temp = TempDir::new();
    let temp = temp.path().canonicalize().unwrap();
    let root = temp.join("root");
    std::fs::create_dir_all(root.join("node_modules")).unwrap();
    std::fs::create_dir_all(root.join("target")).unwrap();
    std::fs::write(root.join("node_modules/dependency"), b"12345").unwrap();
    std::fs::write(root.join("target/build"), b"123").unwrap();
    std::fs::write(root.join("notes"), b"1234").unwrap();
    let outside = temp.join("outside");
    std::fs::create_dir(&outside).unwrap();
    std::fs::write(outside.join("evidence"), b"do not count this").unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(&outside, root.join("link")).unwrap();
    #[cfg(windows)]
    crate::platform::shared_assets::link_directory(&outside, &root.join("link")).unwrap();
    let budget = Budget::new(Arc::default());
    let snapshot = serde_json::to_value(scan::scan(&root, &budget, |_| {})).unwrap();
    assert_eq!(snapshot["total"], json!({"files":3,"bytes":12}));
    assert_eq!(snapshot["breakdown"]["dependencies"]["bytes"], 5);
    assert_eq!(snapshot["breakdown"]["buildCaches"]["bytes"], 3);
    assert_eq!(snapshot["breakdown"]["other"]["bytes"], 4);
    assert_eq!(snapshot["linkCount"], 1);
    assert!(snapshot["links"][0]["target"]
        .as_str()
        .unwrap()
        .contains("outside"));
    let linked = scan::scan(&root.join("link"), &budget, |_| {});
    assert_eq!(linked.outcome, "unavailableRoot");
    assert_eq!(linked.reason.as_deref(), Some("rootLink"));
    let nested = scan::scan(&root.join("link/absent"), &budget, |_| {});
    assert_eq!(nested.outcome, "unavailableRoot");
    assert_eq!(nested.reason.as_deref(), Some("parentLink"));
}

fn git(root: &Path, args: &[&str]) {
    let output = std::process::Command::new("git")
        .current_dir(root)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env(
            "GIT_CONFIG_GLOBAL",
            if cfg!(windows) { "NUL" } else { "/dev/null" },
        )
        .args([
            "-c",
            "user.email=fixture@localhost",
            "-c",
            "user.name=fixture",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn archived_workspace_real_git_status_and_warnings() {
    let temp = TempDir::new();
    let temp = temp.path().canonicalize().unwrap();
    let repo = temp.join("repo");
    std::fs::create_dir(&repo).unwrap();
    git(&repo, &["init", "-b", "main"]);
    std::fs::write(repo.join("file"), b"base").unwrap();
    git(&repo, &["add", "file"]);
    git(&repo, &["commit", "-m", "base"]);
    git(&repo, &["remote", "add", "origin", "unused.invalid"]);
    git(&repo, &["update-ref", "refs/remotes/origin/main", "HEAD"]);
    git(&repo, &["branch", "--set-upstream-to=origin/main", "main"]);
    std::fs::write(repo.join("file"), b"ahead").unwrap();
    git(&repo, &["commit", "-am", "ahead"]);
    std::fs::write(repo.join("file"), b"stash").unwrap();
    git(&repo, &["stash", "push", "-m", "stash fixture"]);
    git(&repo, &["worktree", "add", "-b", "local-only", "../linked"]);
    std::fs::write(repo.join("file"), b"dirty").unwrap();
    std::fs::write(repo.join("untracked"), b"new").unwrap();
    let snapshot = scan::scan(&repo, &Budget::new(Arc::default()), |_| {});
    let checked = &snapshot.repositories[0];
    assert_eq!(checked.uncommitted_changes, Some(1));
    assert_eq!(checked.untracked_count, Some(1));
    assert_eq!(checked.unpushed_commits, Some(1));
    assert_eq!(checked.stash_count, Some(1));
    assert_eq!(
        checked.branches_without_upstream.as_deref().unwrap(),
        ["local-only"]
    );
    assert_eq!(checked.external_worktrees.as_ref().unwrap().len(), 1);
    assert_eq!(
        snapshot.warnings,
        [
            "gitUncommitted",
            "gitUnpushed",
            "gitStash",
            "gitExternalWorktree"
        ]
    );
}

#[test]
fn archived_workspace_bare_repo_has_no_working_tree_changes() {
    let temp = TempDir::new();
    let root = temp.path().canonicalize().unwrap();
    git(&root, &["init", "--bare"]);
    let snapshot = scan::scan(&root, &Budget::new(Arc::default()), |_| {});
    assert_eq!(snapshot.repositories.len(), 1);
    let git = &snapshot.repositories[0];
    assert!(git.bare);
    assert_eq!(git.uncommitted_changes, Some(0));
    assert_eq!(git.stash_count, Some(0));
    assert_eq!(git.external_worktrees.as_deref(), Some(&[][..]));
}

#[test]
fn archived_workspace_bootstrap_leaves_uncached_roots_lazy() {
    let (_temp, service, target) = service_fixture();
    service.entries.lock().unwrap().clear();
    service.reconcile(&targets(&service.store).unwrap(), true);
    assert!(service.next().is_none());
    assert_eq!(service.view(&target)["state"], "notScanned");
    assert!(service.view(&target)["scan"].is_null());
    let job = service.queue(&target);
    assert_eq!(job["status"], "queued");
    let (key, job) = service.next().unwrap();
    service.run(key, job);
    assert_eq!(service.view(&target)["state"], "ready");
}

#[test]
fn archived_workspace_prunes_only_retired_cache_records() {
    for removed in [false, true] {
        let (_temp, service, target) = service_fixture();
        let (key, job) = service.next().unwrap();
        service.run(key, job);
        let snapshot = service.cache_path(&target.key);
        assert!(snapshot.is_file());
        let workspace_file = target.key.workspace_root.join("retained.txt");
        std::fs::write(&workspace_file, "retained").unwrap();
        let unrelated = service.cache.join("unrelated.json");
        std::fs::write(&unrelated, "retained").unwrap();
        service
            .store
            .with_state(true, |mut state| {
                if removed {
                    state.project_states.remove(&target.key.project_id);
                } else {
                    let project = state
                        .project_states
                        .get_mut(&target.key.project_id)
                        .unwrap();
                    project.lifecycle = ProjectLifecycle::Active;
                    project.archived_at = None;
                }
                Ok((state, (), true))
            })
            .unwrap();
        service.reconcile(&targets(&service.store).unwrap(), false);
        assert!(!snapshot.exists());
        assert!(unrelated.exists());
        assert!(workspace_file.exists());
    }

    let (_temp, service, _) = service_fixture();
    let orphan = service.cache.join(format!("{}.json", "a".repeat(64)));
    std::fs::write(&orphan, "obsolete").unwrap();
    service.cache_dirty.store(true, Ordering::Relaxed);
    service.reconcile(&targets(&service.store).unwrap(), true);
    assert!(!orphan.exists());
}

#[test]
fn archived_workspace_git_scan_never_writes_index_or_runs_hooks() {
    let fixture = TempDir::new();
    let root = fixture.path().canonicalize().unwrap();
    git(&root, &["init", "-b", "main"]);
    std::fs::write(root.join(".gitattributes"), "tracked filter=scanprobe\n").unwrap();
    std::fs::write(root.join("tracked"), "original").unwrap();
    git(&root, &["add", ".gitattributes", "tracked"]);
    git(&root, &["commit", "-m", "fixture"]);
    for (name, data) in [
        (
            "fsmonitor",
            "#!/bin/sh\necho used > .git/scan-fsmonitor-sentinel\nprintf 'fixture-token\\000'\n",
        ),
        (
            "clean",
            "#!/bin/sh\necho used > .git/scan-filter-sentinel\ncat\n",
        ),
    ] {
        let path = root.join(".git/hooks").join(name);
        std::fs::write(&path, data).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
    }
    git(&root, &["config", "core.fsmonitor", ".git/hooks/fsmonitor"]);
    git(
        &root,
        &["config", "filter.scanprobe.clean", "sh .git/hooks/clean"],
    );
    git(&root, &["config", "filter.scanprobe.required", "true"]);
    std::fs::write(root.join("tracked"), "a different working tree file").unwrap();
    let index = root.join(".git/index");
    let before = std::fs::metadata(&index).unwrap().modified().unwrap();
    let bytes = std::fs::read(&index).unwrap();
    let snapshot = scan::scan(&root, &Budget::new(Arc::default()), |_| {});
    assert_eq!(snapshot.repositories[0].uncommitted_changes, Some(1));
    assert_eq!(
        std::fs::metadata(&index).unwrap().modified().unwrap(),
        before
    );
    assert_eq!(std::fs::read(&index).unwrap(), bytes);
    assert!(!root.join(".git/index.lock").exists());
    assert!(!root.join(".git/scan-fsmonitor-sentinel").exists());
    assert!(!root.join(".git/scan-filter-sentinel").exists());
    // Positive controls: the configured probes are executable in a normal
    // Git process. Running them here is deliberately outside the scan.
    git(&root, &["status", "--porcelain"]);
    git(&root, &["hash-object", "--path=tracked", "tracked"]);
    assert!(root.join(".git/scan-fsmonitor-sentinel").exists());
    assert!(root.join(".git/scan-filter-sentinel").exists());
}

//! Synthetic bindings only. No sockets, child adapters or session files.
use super::*;
use std::sync::mpsc;
use std::time::Duration;

const WATCHDOG: Duration = Duration::from_secs(3);

// Windows holds real directory handles while resolving the managed binding.
// Keep the tree alive until every scoped reader has finished.
struct RuntimeRoot(PathBuf);

impl RuntimeRoot {
    fn new() -> Self {
        let _home = crate::config::paths::test_home_env_lock();
        let root = crate::config::paths::home_dir().unwrap().join(format!("acp-{}", Uuid::new_v4().simple()));
        let parent = root.join(APP_SERVER_RUNTIME_DIR_NAME);
        for dir in [&root, &parent, &parent.join("fixture")] {
            crate::management::client_tokens::ensure_private_dir(dir).unwrap();
        }
        Self(root)
    }
}

impl Drop for RuntimeRoot {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn binding(root: &Path, pid: u32) -> CutexAppServerRuntimeBinding {
    let url = format!("ws://127.0.0.1:1/{}", Uuid::new_v4());
    AppServerRuntimeLayout {
        runtime_dir: root.join(APP_SERVER_RUNTIME_DIR_NAME).join("fixture"),
        endpoint: AppServerEndpoint::LoopbackWebSocket {
            url: url.clone(),
            bearer_token: None,
        },
        listen_url: url,
        auth_token_path: None,
        auth_token: None,
        diagnostic_journal_path: PathBuf::new(),
    }
    .binding(pid, "fixture".into())
}

fn register(
    binding: &CutexAppServerRuntimeBinding,
    commit: impl FnOnce() -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let writer = test_lease()?;
    register_acp_daemon_transport(&binding.endpoint, binding, "fixture".into(), writer, commit)
}

fn resolves(root: &Path, binding: &CutexAppServerRuntimeBinding) -> bool {
    matches!(
        endpoint_from_runtime_binding_under(binding, root),
        Ok(AppServerEndpoint::LoopbackWebSocket { bearer_token: Some(token), .. }) if token == "fixture"
    )
}

#[test]
fn acp_unrelated_transport_progresses_during_binding_commit() {
    let runtime = RuntimeRoot::new();
    let root = runtime.0.as_path();
    let a = binding(root, 101);
    let b = binding(root, 102);
    register(&b, || Ok(())).unwrap();
    std::thread::scope(|scope| {
        let (entered, waiting) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let (done, progress) = mpsc::channel();
        let pending = &a;
        let publisher = scope.spawn(move || {
            register(pending, || {
                entered.send(()).unwrap();
                resume.recv_timeout(WATCHDOG * 3)?;
                Ok(())
            })
        });
        waiting.recv_timeout(WATCHDOG).unwrap();
        scope.spawn(move || {
            let owned = owns_acp_daemon_transport(&b) && resolves(root, &b);
            forget_acp_daemon_transport(&b.endpoint, b.pid);
            let gone = !owns_acp_daemon_transport(&b) && !resolves(root, &b);
            let hidden = !owns_acp_daemon_transport(pending)
                && !resolves(root, pending)
                && !owned_acp_daemon_sessions().unwrap().contains(&pending.endpoint);
            done.send((owned, gone, hidden)).unwrap();
        });
        // Release even on the failing implementation so the test never
        // leaves a publisher holding the registry while reporting failure.
        let observed = progress.recv_timeout(WATCHDOG);
        release.send(()).unwrap();
        publisher.join().unwrap().unwrap();
        let published = owns_acp_daemon_transport(&a) && resolves(root, &a);
        forget_acp_daemon_transport(&a.endpoint, a.pid);
        assert_eq!(
            observed.expect("unrelated ACP endpoint blocked on the commit callback"),
            (true, true, true)
        );
        assert!(published);
    });
}

#[test]
fn acp_failed_replacement_and_late_forget_preserve_the_right_pid() {
    let runtime = RuntimeRoot::new();
    let root = runtime.0.as_path();
    let old = binding(root, 201);
    let new = CutexAppServerRuntimeBinding { pid: 202, ..old.clone() };
    register(&old, || Ok(())).unwrap();
    assert!(register(&new, || anyhow::bail!("synthetic commit failed")).is_err());
    assert!(owns_acp_daemon_transport(&old) && resolves(root, &old));
    assert!(!owns_acp_daemon_transport(&new) && !resolves(root, &new));
    register(&new, || Ok(())).unwrap();
    forget_acp_daemon_transport(&old.endpoint, old.pid);
    assert!(!owns_acp_daemon_transport(&old) && !resolves(root, &old));
    assert!(owns_acp_daemon_transport(&new) && resolves(root, &new));
    forget_acp_daemon_transport(&new.endpoint, new.pid);
}

fn transport(session: &str, pid: u32) -> AcpDaemonTransport {
    AcpDaemonTransport {
        session_id: session.into(),
        pid,
        token: "fixture".into(),
        _lease: test_lease().unwrap(),
    }
}

#[test]
fn acp_pending_forget_is_pid_scoped_and_cannot_resurrect_a_transport() {
    let registry = acp_transports::Registry::new();
    let runtime = RuntimeRoot::new();
    let root = runtime.0.as_path();
    let b = binding(root, 302);
    let endpoint = &b.endpoint;
    registry.register(endpoint, transport("old", 301), || Ok(())).unwrap();
    let result = registry.register(endpoint, transport("pending", b.pid), || {
        assert!(registry.require_unclaimed(&b).is_err());
        assert!(!registry.owns(&b) && registry.token(&b).is_err());
        assert!(registry.register(endpoint, transport("conflict", 303), || {
            panic!("a conflicting publisher reached the store")
        }).is_err());
        registry.forget(endpoint, b.pid);
        Ok(())
    });
    assert!(result.unwrap_err().to_string().contains("revoked"));
    assert!(registry.require_unclaimed(&b).is_ok());
    assert!(!registry.owns(&b) && registry.token(&b).is_err());
    assert!(registry.sessions().unwrap().contains("old"));

    registry.register(endpoint, transport("new", b.pid), || {
        registry.forget(endpoint, 301);
        Ok(())
    }).unwrap();
    registry.forget(endpoint, 301);
    assert!(registry.owns(&b) && registry.token(&b).is_ok());
    assert!(registry.require_unclaimed(&b).is_err());
}

#[test]
fn acp_shutdown_cleans_ready_sessions_before_pending_publications_settle() {
    for succeeds in [true, false] {
        let registry = acp_transports::Registry::new();
        registry.register("ready", transport("B", 401), || Ok(())).unwrap();
        std::thread::scope(|scope| {
            let registry = &registry;
            let (entered, waiting) = mpsc::channel();
            let (release, resume) = mpsc::channel();
            let (cleaned, receive) = mpsc::channel();
            let publisher = scope.spawn(move || {
                registry.register("pending", transport("A", 402), || {
                    entered.send(()).unwrap();
                    resume.recv_timeout(WATCHDOG * 3)?;
                    anyhow::ensure!(succeeds, "synthetic commit failed");
                    Ok(())
                })
            });
            waiting.recv_timeout(WATCHDOG).unwrap();
            registry.begin_shutdown();
            assert!(registry.register("late", transport("C", 403), || {
                panic!("shutdown admitted another commit")
            }).is_err());
            let shutdown = scope.spawn(move || {
                registry.shutdown_sessions(|id| {
                    if id == "B" {
                        registry.forget("ready", 401);
                    } else {
                        registry.forget("pending", 402);
                    }
                    cleaned.send(id).unwrap();
                })
            });
            let first = receive.recv_timeout(WATCHDOG);
            let before_commit = receive.try_recv();
            release.send(()).unwrap();
            assert_eq!(publisher.join().unwrap().is_ok(), succeeds);
            shutdown.join().unwrap().unwrap();
            assert_eq!(first.unwrap(), "B");
            assert_eq!(before_commit, Err(mpsc::TryRecvError::Empty));
            let remaining: Vec<_> = receive.into_iter().collect();
            if succeeds {
                assert_eq!(remaining, ["A"]);
            } else {
                assert!(remaining.is_empty());
            }
            assert!(registry.sessions().unwrap().is_empty());
        });
    }
}

#[test]
fn acp_unwinding_commit_releases_only_its_reservation() {
    let registry = acp_transports::Registry::new();
    let failed = std::panic::catch_unwind(|| {
        let _ = registry.register("a", transport("A", 501), || panic!("synthetic unwind"));
    });
    assert!(failed.is_err());
    registry.register("a", transport("new", 502), || Ok(())).unwrap();
    assert!(registry.sessions().unwrap().contains("new"));
}

fn test_lease() -> io::Result<AcpDaemonLease> {
    #[cfg(not(windows))]
    { Ok(io::pipe()?.1) }
    #[cfg(windows)]
    { fs::OpenOptions::new().write(true).open("NUL") }
}

#[path = "acp_publication_tests.rs"]
mod publication;

use super::*;
use crate::asks::continuation::AttemptIdentity;
use std::{
    fs,
    io::{Read, Write},
    net::TcpListener,
    thread,
    time::Instant,
};

fn context(ms: i64) -> Context {
    Context {
        attempt: AttemptIdentity {
            delegation_id: "test".into(),
            attempt_id: "test#1".into(),
            owner_session_id: format!("cutex.{}", uuid::Uuid::new_v4()),
            runtime_generation: 3,
            parent_turn_id: "turn".into(),
        },
        operation_id: "op-1".into(),
        timeout_seconds: 10,
        deadline_at: Utc::now() + chrono::Duration::milliseconds(ms),
    }
}

fn target_copy(target: &Target) -> Check<Target> {
    match target {
        Target::File { root, relative } => Ok(Target::File {
            root: root.clone(),
            relative: relative.clone(),
        }),
        Target::Process { pid, started } => Ok(Target::Process {
            pid: *pid,
            started: *started,
        }),
        _ => unreachable!(),
    }
}

struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("cutex-watch-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn file(&self, mode: FileMode) -> (Spec, Target) {
        (
            Spec::File {
                path: "result".into(),
                mode,
            },
            Target::File {
                root: self.0.clone(),
                relative: "result".into(),
            },
        )
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn file_register_recheck_restart_modify_and_remove() {
    let root = Temp::new();
    let ctx = context(5000);
    let (exists, target) = root.file(FileMode::Exists);
    let cancel = Cancel::new();
    let baseline = capture(&ctx, &exists, &target).unwrap();
    fs::write(root.0.join("result"), b"old").unwrap();
    assert_eq!(
        observe(&ctx, &exists, &baseline, &cancel, || target_copy(&target)),
        Ok(Outcome::Satisfied)
    );
    let (changed, target) = root.file(FileMode::Changed);
    let baseline = capture(&ctx, &changed, &target).unwrap();
    let restored = serde_json::from_str(&baseline.to_string()).unwrap();
    let p = root.0.join("result");
    let writer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(120));
        fs::write(p, b"new data").unwrap();
    });
    assert_eq!(
        observe(&ctx, &changed, &restored, &cancel, || target_copy(&target)),
        Ok(Outcome::Satisfied)
    );
    writer.join().unwrap();
    let baseline = capture(&ctx, &changed, &target).unwrap();
    fs::remove_file(root.0.join("result")).unwrap();
    assert_eq!(
        observe(&ctx, &changed, &baseline, &cancel, || target_copy(&target)),
        Ok(Outcome::Satisfied)
    );
    let mut other = ctx.clone();
    other.operation_id = "op-2".into();
    assert_eq!(
        observe(&other, &changed, &baseline, &cancel, || target_copy(
            &target
        )),
        Err(STALE)
    );
}

#[test]
fn file_cancel_timeout_malformed_and_unknown_identity() {
    let root = Temp::new();
    let ctx = context(120);
    let (spec, target) = root.file(FileMode::Changed);
    let baseline = capture(&ctx, &spec, &target).unwrap();
    let cancel = Cancel::new();
    assert_eq!(
        observe(&ctx, &spec, &baseline, &cancel, || target_copy(&target)),
        Ok(Outcome::Timeout)
    );
    let ctx = context(5000);
    assert_eq!(
        observe(&ctx, &spec, &baseline, &cancel, || target_copy(&target)),
        Err(STALE)
    );
    let baseline = capture(&ctx, &spec, &target).unwrap();
    assert_eq!(prepare(&ctx, &spec), Err(DENIED));
    assert_eq!(
        run(&ctx, &spec, &baseline, &cancel),
        Outcome::Failed(DENIED)
    );
    assert_eq!(
        observe(&ctx, &spec, &json!({}), &cancel, || target_copy(&target)),
        Err(STALE)
    );
    let signal = cancel.clone();
    let stop = thread::spawn(move || {
        thread::sleep(Duration::from_millis(80));
        signal.cancel();
    });
    let start = Instant::now();
    assert_eq!(
        observe(&ctx, &spec, &baseline, &cancel, || target_copy(&target)),
        Ok(Outcome::Cancelled)
    );
    assert!(start.elapsed() < Duration::from_secs(3));
    stop.join().unwrap();
    assert_eq!(run(&ctx, &spec, &baseline, &cancel), Outcome::Cancelled);
}

#[test]
fn file_rejects_escapes_links_and_non_regular_files() {
    let root = Temp::new();
    let other = Temp::new();
    for bad in [
        "",
        "/a/../b",
        "../result",
        "\\\\host\\share",
        "file\n",
        "sub/./file",
        "d/",
    ] {
        assert!(access::absolute(&root.0, bad).is_err(), "{bad:?}");
    }
    fs::write(other.0.join("private"), b"outside").unwrap();
    let (spec, target) = root.file(FileMode::Exists);
    let ctx = context(2000);
    fs::hard_link(other.0.join("private"), root.0.join("result")).unwrap();
    assert_eq!(capture(&ctx, &spec, &target), Err(DENIED));
    fs::remove_file(root.0.join("result")).unwrap();
    fs::create_dir(root.0.join("result")).unwrap();
    assert_eq!(capture(&ctx, &spec, &target), Err(DENIED));
    fs::remove_dir(root.0.join("result")).unwrap();
    #[cfg(target_os = "linux")]
    {
        std::os::unix::fs::symlink(other.0.join("private"), root.0.join("result")).unwrap();
        assert_eq!(capture(&ctx, &spec, &target), Err(DENIED));
        std::os::unix::fs::symlink(&other.0, root.0.join("sub")).unwrap();
        assert!(os::Parent::open(&root.0, std::path::Path::new("sub/private")).is_err());
    }
    #[cfg(windows)]
    {
        for bad in ["NUL", "result:stream", "result.", "result ", "COM1.txt"] {
            assert!(
                os::Parent::open(&root.0, std::path::Path::new(bad)).is_err(),
                "{bad}"
            );
        }
        if std::os::windows::fs::symlink_dir(&other.0, root.0.join("sub")).is_ok() {
            assert!(os::Parent::open(&root.0, std::path::Path::new("sub/private")).is_err());
        } else {
            eprintln!("Windows symlink fixture unavailable without developer mode");
        }
    }
}

#[test]
fn synthetic_process() {
    if crate::config::env::var_os("CUTEX_WATCH_TEST_HELPER").is_some() {
        let _ = std::io::stdin().read(&mut [0_u8; 1]);
    }
}

#[test]
fn process_identity_exit_reuse_and_recovery() {
    use std::process::{Command, Stdio};
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "asks::continuation::external_watch::tests::synthetic_process",
        ])
        .env_remove("TETHYS_UNE_WATCH_TEST_HELPER")
        .env("CUTEX_WATCH_TEST_HELPER", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let pid = child.id();
    let started = os::process(pid).unwrap().unwrap().started;
    let ctx = context(5000);
    let spec = Spec::ProcessExit {
        pid,
        started_at: started.to_string(),
    };
    let target = access::process(pid, &started.to_string()).unwrap();
    let baseline = capture(&ctx, &spec, &target).unwrap();
    let wrong = Target::Process {
        pid,
        started: started + 1,
    };
    assert_eq!(capture(&ctx, &spec, &wrong), Err(PROCESS));
    let stop = Cancel::new();
    let signal = stop.clone();
    let closer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(60));
        signal.cancel();
    });
    assert_eq!(
        observe(&ctx, &spec, &baseline, &stop, || target_copy(&target)),
        Ok(Outcome::Cancelled)
    );
    closer.join().unwrap();
    assert!(child.try_wait().unwrap().is_none());
    let timeout = context(90);
    let timeout_base = capture(&timeout, &spec, &target).unwrap();
    assert_eq!(
        observe(&timeout, &spec, &timeout_base, &Cancel::new(), || {
            target_copy(&target)
        }),
        Ok(Outcome::Timeout)
    );
    assert!(child.try_wait().unwrap().is_none());
    let stdin = child.stdin.take().unwrap();
    let closer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(80));
        drop(stdin);
    });
    assert_eq!(
        observe(&ctx, &spec, &baseline, &Cancel::new(), || target_copy(
            &target
        )),
        Ok(Outcome::Satisfied)
    );
    closer.join().unwrap();
    assert!(child.wait().unwrap().success());
    assert_eq!(
        observe(&ctx, &spec, &baseline, &Cancel::new(), || target_copy(
            &target
        )),
        Ok(Outcome::Satisfied)
    );
    for invalid in [
        "0",
        "-1",
        "0001",
        "+2",
        "18446744073709551616",
        "2026-01-01T00:00:00Z",
    ] {
        assert!(access::process(pid, invalid).is_err());
    }
    assert!(access::process(0, "1").is_err());
}

#[test]
fn http_rejects_aliases_credentials_and_ambiguous_targets() {
    for url in [
        "https://127.0.0.1",
        "http://localhost",
        "http://127.1",
        "http://2130706433",
        "http://127.0.0.1.evil",
        "http://127.0.0.1@other",
        "http://u:p@127.0.0.1",
        "http://[::ffff:127.0.0.1]",
        "http://[::1]:0",
        "http://127.0.0.1:080",
        "http://127.0.0.1:65536",
        "http://127.0.0.1/#hidden",
        "http://[::1]//remote",
        "http://127.0.0.1/\r\nX: injected",
        "http://127.0.0.1\\host",
        "http://127.0.0.1/%00#",
    ] {
        assert!(http::parse(url).is_err(), "{url:?}");
    }
    assert!(http::parse(&format!("http://127.0.0.1/{}", "a".repeat(4096))).is_err());
    assert_eq!(
        http::parse("http://[::1]:8080/ready").unwrap().addr,
        "[::1]:8080".parse().unwrap()
    );
}

#[test]
fn http_get_reports_redirect_without_following_or_waiting_for_body() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let target = http::parse(&format!("http://{addr}/ready?test=1")).unwrap();
    let worker = thread::spawn(move || {
        let (mut conn, _) = listener.accept().unwrap();
        conn.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        let mut req = Vec::new();
        while !req.ends_with(b"\r\n\r\n") {
            let mut b = [0];
            conn.read_exact(&mut b).unwrap();
            req.push(b[0]);
        }
        assert_eq!(
            String::from_utf8(req).unwrap(),
            format!("GET /ready?test=1 HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n")
        );
        conn.write_all(b"HTTP/1.1 302 Found\r\nLocation: /loop\r\nContent-Length: 1024\r\n\r\n")
            .unwrap();
        let _ = conn.read(&mut [0u8; 1]);
        listener.set_nonblocking(true).unwrap();
        assert!(listener.accept().is_err());
    });
    assert_eq!(
        http::watch(&context(2500), &Cancel::new(), &target, &|| Ok(())).unwrap(),
        Outcome::Http { status: 302 }
    );
    worker.join().unwrap();
}

#[test]
fn http_revocation_timeout_and_cancel_stop_backoff() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = http::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    assert_eq!(
        http::watch(&context(2000), &Cancel::new(), &target, &|| Err(DENIED)),
        Err(DENIED)
    );
    listener.set_nonblocking(true).unwrap();
    assert!(listener.accept().is_err());
    drop(listener);
    assert_eq!(
        http::watch(&context(120), &Cancel::new(), &target, &|| Ok(())).unwrap(),
        Outcome::Timeout
    );
    let cancel = Cancel::new();
    let signal = cancel.clone();
    let stop = thread::spawn(move || {
        thread::sleep(Duration::from_millis(60));
        signal.cancel();
    });
    assert_eq!(
        http::watch(&context(3000), &cancel, &target, &|| Ok(())).unwrap(),
        Outcome::Cancelled
    );
    stop.join().unwrap();
}

// Exercise the production session and service gates with an isolated synthetic
// roster. Keep HTTP_PROXY and the temporary HOME out of other parallel tests.
#[test]
fn private_session_workspace_service_and_revocation() {
    use crate::{
        services::store::{Caller, RegisterRequest, ServiceStore},
        session::{
            model::CutexSessionRecord,
            store::{load_cutex_session_store, save_cutex_session_store},
        },
    };
    if crate::config::env::var_os("CUTEX_WATCH_GATE_CHILD").is_none() {
        let home = Temp::new();
        fs::write(home.0.join(".cutex-test-private-home"), b"").unwrap();
        let proxy = TcpListener::bind("127.0.0.1:0").unwrap();
        let proxy_url = format!("http://{}", proxy.local_addr().unwrap());
        let run=std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact","asks::continuation::external_watch::tests::private_session_workspace_service_and_revocation","--nocapture"])
            .env_remove("TETHYS_UNE_HOME").env_remove("CUTEX_HOME").env("HOME",&home.0).env_remove("TETHYS_UNE_TEST_PRIVATE_HOME").env("CUTEX_TEST_PRIVATE_HOME",&home.0)
            .env_remove("TETHYS_UNE_TEST_FORBID_REAL_HOME")
            .env("CUTEX_TEST_FORBID_REAL_HOME","1").env_remove("TETHYS_UNE_WATCH_GATE_CHILD").env("CUTEX_WATCH_GATE_CHILD","1")
            .env("HTTP_PROXY",&proxy_url).env("http_proxy",&proxy_url).env("no_proxy","").env("NO_PROXY","")
            .output().unwrap();
        assert!(
            run.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&run.stdout),
            String::from_utf8_lossy(&run.stderr)
        );
        assert!(String::from_utf8_lossy(&run.stdout).contains("1 passed"));
        proxy.set_nonblocking(true).unwrap();
        assert!(proxy.accept().is_err());
        return;
    }
    assert!(crate::config::paths::home_dir()
        .unwrap()
        .join(".cutex-test-private-home")
        .is_file());
    let root = Temp::new();
    let ctx = context(10_000);
    // These are independent authorization probes. Start each watch's
    // deadline after fixture setup while keeping the prepared identity.
    let check_watch = |ctx: &Context, spec: &Spec, baseline: &Value| {
        let mut watch = ctx.clone();
        watch.deadline_at = Utc::now() + chrono::Duration::seconds(i64::from(watch.timeout_seconds));
        run(&watch, spec, baseline, &Cancel::new())
    };
    let session = ctx.attempt.owner_session_id.clone();
    let mut record = CutexSessionRecord::new(
        session.clone(),
        None,
        crate::platform::host::current_host_name(),
        root.0.to_str().unwrap().to_owned(),
        None,
    )
    .unwrap();
    record.runtime_generation = ctx.attempt.runtime_generation;
    record.agent_enabled = true;
    record.sandbox_mode = Some("danger-full-access".into());
    record.approval_policy = Some("never".into());
    let save = |record: &CutexSessionRecord| {
        let mut store = load_cutex_session_store().unwrap();
        store.sessions.insert(session.clone(), record.clone());
        save_cutex_session_store(&store).unwrap();
    };
    save(&record);
    let (spec, _) = root.file(FileMode::Exists);
    let file = prepare(&ctx, &spec).unwrap();
    assert!(!file.to_string().contains("result"));
    fs::write(root.0.join("result"), b"complete").unwrap();
    assert_eq!(check_watch(&ctx, &spec, &file), Outcome::Satisfied);
    for path in [
        root.0.parent().unwrap().join("not-ours"),
        root.0.join(".env"),
        root.0.join(".git/index"),
    ] {
        assert_eq!(
            prepare(
                &ctx,
                &Spec::File {
                    path: path.to_string_lossy().into_owned(),
                    mode: FileMode::Exists
                }
            ),
            Err(DENIED)
        );
    }
    let mut generation = ctx.clone();
    generation.attempt.runtime_generation += 1;
    assert_eq!(
        check_watch(&generation, &spec, &file),
        Outcome::Failed(DENIED)
    );
    let pid = std::process::id();
    let process = Spec::ProcessExit {
        pid,
        started_at: os::process(pid).unwrap().unwrap().started.to_string(),
    };
    let live = prepare(&ctx, &process).unwrap();
    let services = ServiceStore::open_default().unwrap();
    let caller = Caller::Agent {
        cutex_session_id: session.clone(),
        project_id: None,
    };
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let http = Spec::Http {
        url: format!("http://127.0.0.1:{port}/ready"),
    };
    assert_eq!(prepare(&ctx, &http), Err(DENIED));
    assert_eq!(
        prepare(
            &ctx,
            &Spec::Http {
                url: "http://127.0.0.1:24270/".into()
            }
        ),
        Err(DENIED)
    );
    services
        .register(
            RegisterRequest {
                slug: "watch-private".into(),
                runtime: Some("external".into()),
                port: Some(port),
                ..Default::default()
            },
            &caller,
        )
        .unwrap();
    let registered = prepare(&ctx, &http).unwrap();
    let worker = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut data = [0; 512];
        assert!(stream.read(&mut data).unwrap() > 0);
        stream.write_all(b"HTTP/1.1 503 Not Ready\r\n\r\n").unwrap();
    });
    assert_eq!(
        check_watch(&ctx, &http, &registered),
        Outcome::Http { status: 503 }
    );
    worker.join().unwrap();
    record.sandbox_mode = Some("read-only".into());
    save(&record);
    assert_eq!(
        check_watch(&ctx, &http, &registered),
        Outcome::Failed(DENIED)
    );
    assert_eq!(
        check_watch(&ctx, &process, &live),
        Outcome::Failed(DENIED)
    );
    assert_eq!(check_watch(&ctx, &spec, &file), Outcome::Satisfied);
}

#[test]
fn ipv6_literal_get_and_malformed_status() {
    let listener = TcpListener::bind("[::1]:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let endpoint = http::parse(&format!("http://{addr}")).unwrap();
    let worker = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            let mut b = [0];
            stream.read_exact(&mut b).unwrap();
            request.push(b[0]);
        }
        assert!(String::from_utf8(request)
            .unwrap()
            .contains(&format!("Host: {addr}\r\n")));
        stream.write_all(b"HTTP/1.0 404 No\r\n\r\n").unwrap();
    });
    assert_eq!(
        http::watch(&context(2000), &Cancel::new(), &endpoint, &|| Ok(())).unwrap(),
        Outcome::Http { status: 404 }
    );
    worker.join().unwrap();
    for line in [
        "HTTP/1.1 000 No\r\n",
        "HTTP/1.1 600 No\r\n",
        "HTTP/1.1 20x OK\r\n",
        "HTTP/9 200 OK\r\n",
        "HTTP/1.1 200 bad\n",
        "HTTP/1.1 200 bad\0\r\n",
    ] {
        assert!(http::status(line.as_bytes()).is_none());
    }
}

#[test]
fn live_profile_or_sandbox_can_reduce_but_not_raise_capabilities() {
    use crate::agent_management::envelope::{ApprovalStrictness, PermissionEnvelope, SandboxLevel};
    let full = PermissionEnvelope {
        sandbox: SandboxLevel::FullAccess,
        approval: ApprovalStrictness::Never,
        network_access: true,
        writable_roots: vec![],
    };
    for settings in [
        json!({"sandboxPolicy":{"type":"readOnly"}}),
        json!({"activePermissionProfile":{"id":":workspace"}}),
    ] {
        let mut current = full.clone();
        access::constrain(&mut current, Some(&settings)).unwrap();
        assert!(!current.runs_unsandboxed_without_approval());
        assert!(!current.network_access);
        access::constrain(
            &mut current,
            Some(&json!({"sandboxPolicy":{"type":"dangerFullAccess"}})),
        )
        .unwrap();
        assert!(!current.network_access);
    }
    assert!(access::constrain(
        &mut full.clone(),
        Some(&json!({"sandboxPolicy":{"type":"unknown"}}))
    )
    .is_err());
}

use super::super::AttemptIdentity;
use super::*;
use std::io::Write;

fn execute(dir: &Path, launch: policy::Launch, ctx: &Context, cancel: &Cancel) -> Outcome {
    let mut waited = Duration::ZERO;
    execute_inner(dir, launch, ctx, cancel, &mut waited).unwrap_or_else(Outcome::Failed)
}

pub(super) fn context() -> Context {
    Context {
        attempt: AttemptIdentity {
            delegation_id: "d".into(),
            attempt_id: "d#1".into(),
            owner_session_id: "handler".into(),
            runtime_generation: 7,
            parent_turn_id: "turn".into(),
        },
        operation_id: uuid::Uuid::new_v4().to_string(),
        deadline_at: Utc::now() + chrono::Duration::seconds(30),
        timeout_seconds: 30,
    }
}

#[test]
fn argument_boundary_never_searches_path() {
    let exe = std::env::current_exe()
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let valid = |argv| policy::argv(&Spec::Command { argv }).is_ok();
    assert!(!valid(vec![]));
    assert!(!valid(vec!["relative".into()]));
    assert!(!valid(vec![exe.clone(), "x\0a".into()]));
    assert!(!valid(vec![exe.clone(); 129]));
    assert!(valid(vec![exe.clone(), "x".repeat(24576 - exe.len())]));
    assert!(!valid(vec![exe.clone(), "x".repeat(24577 - exe.len())]));
    assert!(valid(vec![exe, "; | * $HOME".into()]));
    #[cfg(windows)]
    for name in [
        r"C:\work\x.cmd",
        r"C:\work\x.bat",
        r"C:\work\x:part.exe",
        r"\\server\share\x.exe",
    ] {
        assert!(!valid(vec![name.into()]));
    }
}

struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("cmd-private-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

const FIXTURE: &str = concat!(module_path!(), "::synthetic_process");
fn fixture_name() -> &'static str {
    FIXTURE.split_once("::").unwrap().1
}

#[test]
#[ignore = "synthetic subprocess only"]
fn synthetic_process() {
    let Ok(task) = fs::read_to_string("cutex-command-test-only.mode") else {
        return;
    };
    #[cfg(any(windows, target_os = "linux"))]
    if task == "daemon" {
        let root = std::env::current_dir().unwrap();
        let ctx = context();
        let dir = root.join(digest(ctx.operation_id.as_bytes()));
        let (_, launch) = sample(&root, "parent");
        claim(&dir, "fixture").unwrap();
        fs::write("op", dir.file_name().unwrap().to_str().unwrap()).unwrap();
        panic!(
            "unexpected completion: {:?}",
            execute(&dir, launch, &ctx, &Cancel::new())
        );
    }
    assert!(crate::config::env::var_os("CUTEX_TEST_PRIVATE_HOME").is_none());
    assert!(std::env::var_os("HOME").is_none());
    assert!(crate::config::env::var_os("CUTEX_HOME").is_none());
    #[cfg(target_os = "linux")]
    assert_eq!(std::env::var("PATH").unwrap(), "/usr/bin:/bin");
    #[cfg(not(target_os = "linux"))]
    assert!(std::env::var_os("PATH").is_none());
    assert!(crate::config::env::var_os("CUTEX_COMMAND_TEST_SECRET").is_none());
    #[cfg(windows)]
    {
        for name in ["SystemRoot", "windir", "TEMP", "TMP"] {
            assert!(PathBuf::from(crate::config::env::var_os(name).unwrap()).is_dir());
        }
        assert_eq!(std::env::var_os("SystemRoot"), std::env::var_os("windir"));
        assert_eq!(std::env::var_os("TEMP"), std::env::var_os("TMP"));
        for name in [
            "USERPROFILE",
            "APPDATA",
            "CUTEX_TEST_FORBID_REAL_HOME",
            "CUTEX_COMMAND_TEST_SECRET",
        ] {
            assert!(crate::config::env::var_os(name).is_none());
        }
    }
    #[cfg(target_os = "linux")]
    assert!(fs::read_to_string("/proc/self/cgroup")
        .unwrap()
        .contains("/cutex-command-"));
    match task.as_str() {
        "parent" => {
            fs::write("cutex-command-test-only.mode", "child").unwrap();
            let mut cmd = Command::new(std::env::current_exe().unwrap());
            cmd.args([
                "--ignored",
                "--exact",
                fixture_name(),
                "--nocapture",
                "--test-threads=2",
            ]);
            let _child = checked_operation!(ProcessStart, cmd.spawn()).unwrap();
            std::thread::sleep(Duration::from_secs(60));
        }
        "child" => {
            fs::write("child-ready", std::process::id().to_string()).unwrap();
            std::thread::sleep(Duration::from_secs(60));
        }
        "print" => {
            std::io::stdout()
                .write_all(&vec![b'X'; 1024 * 1024])
                .unwrap();
            std::io::stdout().write_all(b"\xfe\xff\n").unwrap();
            eprintln!("STDERR-FINAL");
            println!("STDOUT-FINAL");
            std::process::exit(17);
        }
        _ => panic!("unknown synthetic command fixture"),
    }
}

#[cfg(any(target_os = "linux", windows))]
fn sample(root: &Path, mode: &str) -> (Spec, policy::Launch) {
    fs::write(root.join("cutex-command-test-only.mode"), mode).unwrap();
    let argv = vec![
        std::env::current_exe()
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned(),
        "--exact".into(),
        "--ignored".into(),
        fixture_name().into(),
        "--nocapture".into(),
        "--test-threads=2".into(),
    ];
    let launch = policy::pin(&argv, root).unwrap();
    (Spec::Command { argv }, launch)
}

#[cfg(any(target_os = "linux", windows))]
#[test]
#[ignore = "requires a private runner with delegated cgroup v2 or Windows jobs"]
fn synthetic_command_drains_and_recovers_without_replay() {
    let root = Scratch::new();
    let ctx = context();
    let dir = root.0.join(digest(ctx.operation_id.as_bytes()));
    let (spec, launch) = sample(&root.0, "print");
    let proof = launch.proof.clone();
    platform::available().unwrap();
    platform::same_identity(std::process::id()).unwrap();
    let binding = binding(&ctx, &spec, &proof).unwrap();
    claim(&dir, &binding).unwrap();
    assert!(claim(&dir, &binding).is_err());
    let result = execute(&dir, launch, &ctx, &Cancel::new());
    let Outcome::Command {
        exit_code: Some(17),
        tail,
    } = &result
    else {
        panic!("{result:?}")
    };
    assert!(tail.len() <= 8192 && tail.contains("STDERR-FINAL") && tail.contains("STDOUT-FINAL"));
    assert!(tail.contains('\u{fffd}'));
    assert_eq!(recover_in(&dir, &ctx, &spec, &proof), Outcome::Interrupted);
    let mut receipt = Receipt {
        finished_at: Utc::now(),
        exit_code: Some(17),
        tail: tail.clone(),
        binding: binding.clone(),
    };
    crate::config::atomic::write_private_pretty_json_atomic(
        &dir.join("result.json"),
        &receipt,
        "fixture",
    )
    .unwrap();
    assert_eq!(recover_in(&dir, &ctx, &spec, &proof), result);
    assert_eq!(
        recover_in(&dir, &context(), &spec, &proof),
        Outcome::Interrupted
    );
    receipt.finished_at = ctx.deadline_at;
    crate::config::atomic::write_private_pretty_json_atomic(
        &dir.join("result.json"),
        &receipt,
        "fixture",
    )
    .unwrap();
    assert_eq!(recover_in(&dir, &ctx, &spec, &proof), Outcome::Interrupted);
    assert!(claim(&dir, &binding).is_err());
}

#[cfg(any(target_os = "linux", windows))]
#[test]
#[ignore = "requires a private runner with delegated cgroup v2 or Windows jobs"]
fn synthetic_cancel_and_timeout_stop_descendants() {
    for timeout in [false, true] {
        let root = Scratch::new();
        let mut ctx = context();
        let dir = root.0.join(digest(ctx.operation_id.as_bytes()));
        claim(&dir, "fixture").unwrap();
        let (_, launch) = sample(&root.0, "parent");
        let cancel = Cancel::new();
        if timeout {
            ctx.deadline_at = Utc::now() + chrono::Duration::seconds(3)
        }
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| {
                let mut waited = Duration::ZERO;
                let result = execute_inner(&dir, launch, &ctx, &cancel, &mut waited).unwrap();
                (result, waited)
            });
            let ready = root.0.join("child-ready");
            let stop = Instant::now() + Duration::from_secs(5);
            while !ready.exists() && !worker.is_finished() && Instant::now() < stop {
                std::thread::sleep(Duration::from_millis(10));
            }
            if !timeout || !ready.exists() {
                cancel.cancel();
            }
            let (outcome, waited) = worker.join().unwrap();
            assert!(ready.exists(), "{outcome:?}");
            assert!(!waited.is_zero());
            if timeout {
                assert!(waited <= Duration::from_secs(3));
            }
            assert_eq!(
                outcome,
                if timeout {
                    Outcome::Timeout
                } else {
                    Outcome::Cancelled
                }
            );
            platform::recover(&dir).unwrap();
            #[cfg(target_os = "linux")]
            {
                let record: Value =
                    serde_json::from_slice(&fs::read(dir.join("tree.json")).unwrap()).unwrap();
                assert!(!Path::new(record["path"].as_str().unwrap()).exists());
            }
        });
    }
}

#[test]
fn cancellation_and_interrupted_recovery_never_launch() {
    let ctx = context();
    let dir = Scratch::new();
    let spec = Spec::Command {
        argv: vec!["never-run".into()],
    };
    assert_eq!(
        recover_in(&dir.0, &ctx, &spec, &Value::Null),
        Outcome::Interrupted
    );
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 0);
    let cancel = Cancel::new();
    cancel.cancel();
    assert!(matches!(
        slots::acquire(&ctx, &cancel),
        Err(Outcome::Cancelled)
    ));
    assert_eq!(run(&ctx, &spec, &Value::Null, &cancel), Outcome::Cancelled);
    assert_eq!(
        run_measured(&ctx, &spec, &Value::Null, &cancel),
        (Outcome::Cancelled, Duration::ZERO)
    );
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires a private runner with delegated cgroup v2"]
fn malformed_native_fixture_fails_at_spawn() {
    use std::os::unix::fs::PermissionsExt;
    let root = Scratch::new();
    let ctx = context();
    let dir = root.0.join(digest(ctx.operation_id.as_bytes()));
    let invalid = root.0.join("invalid-elf");
    fs::write(&invalid, b"\x7fELF\n").unwrap();
    fs::set_permissions(&invalid, fs::Permissions::from_mode(0o700)).unwrap();
    claim(&dir, "fixture").unwrap();
    let launch = policy::pin(&[invalid.to_str().unwrap().to_owned()], &root.0).unwrap();
    let mut waited = Duration::ZERO;
    assert_eq!(
        execute_inner(&dir, launch, &ctx, &Cancel::new(), &mut waited),
        Err("commandStartFailed")
    );
    assert!(waited.is_zero());
    platform::recover(&dir).unwrap();
}

#[cfg(any(target_os = "linux", windows))]
#[test]
#[ignore = "requires a private runner with delegated cgroup v2 or Windows jobs"]
fn independent_tree_survives_cancellation_and_isolation_conflict() {
    let first = Scratch::new();
    let second = Scratch::new();
    let a = context();
    let b = context();
    let adir = first.0.join(digest(a.operation_id.as_bytes()));
    let bdir = second.0.join(digest(b.operation_id.as_bytes()));
    claim(&adir, "a").unwrap();
    claim(&bdir, "b").unwrap();
    let (_, la) = sample(&first.0, "child");
    let (_, lb) = sample(&second.0, "child");
    let ca = Cancel::new();
    let cb = Cancel::new();
    std::thread::scope(|scope| {
        let one = scope.spawn(|| execute(&adir, la, &a, &ca));
        let two = scope.spawn(|| execute(&bdir, lb, &b, &cb));
        let until = Instant::now() + Duration::from_secs(6);
        let alive =
            || first.0.join("child-ready").exists() && second.0.join("child-ready").exists();
        while !alive() && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(10));
        }
        #[cfg(target_os = "linux")]
        let conflict = matches!(platform::Tree::create(&bdir), Err(ISOLATION));
        #[cfg(windows)]
        let conflict = platform::job_collision_refused();
        ca.cancel();
        let result = one.join().unwrap();
        let independent = !two.is_finished();
        cb.cancel();
        let other = two.join().unwrap();
        assert!(alive() && independent && conflict);
        assert_eq!(result, Outcome::Cancelled);
        assert_eq!(other, Outcome::Cancelled);
    });
}

#[cfg(any(target_os = "linux", windows))]
#[test]
#[ignore = "requires a private runner with delegated cgroup v2 or Windows jobs"]
fn abrupt_owner_death_stops_the_entire_tree_without_restart() {
    let root = Scratch::new();
    let (Spec::Command { argv }, _) = sample(&root.0, "daemon") else {
        unreachable!()
    };
    let mut cmd = Command::new(&argv[0]);
    cmd.env("CUTEX_COMMAND_TEST_SECRET", "synthetic-sentinel");
    cmd.current_dir(&root.0).args(&argv[1..]);
    let mut daemon = checked_operation!(ProcessStart, cmd.spawn()).unwrap();
    // Exercise a real process boundary. Comparing the test process to
    // itself alone cannot prove that an ordinary handler can be authorized.
    let identity = platform::same_identity(daemon.id());
    let ready = root.0.join("child-ready");
    let until = Instant::now() + Duration::from_secs(8);
    while !ready.exists() && Instant::now() < until && daemon.try_wait().unwrap().is_none() {
        std::thread::sleep(Duration::from_millis(10));
    }
    let _ = daemon.kill();
    let _ = checked_operation!(ProcessWait, daemon.wait()).unwrap();
    assert!(ready.exists());
    #[cfg(target_os = "linux")]
    {
        let dir = root.0.join(fs::read_to_string(root.0.join("op")).unwrap());
        let record: Value = read_json(&dir.join("tree.json")).unwrap();
        let path = Path::new(record["path"].as_str().unwrap());
        let until = Instant::now() + Duration::from_secs(5);
        while path.exists() && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(!path.exists(), "guardian failed to reap descendants");
        platform::recover(&dir).unwrap();
    }
    #[cfg(windows)]
    {
        use windows_sys::Win32::{
            Foundation::{CloseHandle, WAIT_OBJECT_0},
            System::Threading::*,
        };
        let pid = fs::read_to_string(ready).unwrap().parse().unwrap();
        // SAFETY: only wait on this synthetic child's handle, never signal it.
        unsafe {
            let handle = OpenProcess(PROCESS_SYNCHRONIZE, 0, pid);
            if !handle.is_null() {
                let status = checked_operation!(ProcessWait, WaitForSingleObject(handle, 5000));
                CloseHandle(handle);
                assert_eq!(status, WAIT_OBJECT_0);
            }
        }
    }
    identity.expect("the private synthetic handler must have the launching account's authority");
}

#[test]
fn receipt_read_rejects_oversized_valid_json_prefix() {
    let root = Scratch::new();
    let path = root.0.join("bounded.json");
    let mut data = br#""ok""#.to_vec();
    data.resize(65535, b' ');
    fs::write(&path, &data).unwrap();
    assert_eq!(read_json::<String>(&path).as_deref(), Some("ok"));
    data.push(b' ');
    fs::write(&path, data).unwrap();
    assert!(read_json::<String>(&path).is_none());
}

#[test]
fn completed_command_compacts_receipts_without_reopening_the_claim() {
    let root = Scratch::new();
    let dir = root.0.join(digest(b"retired"));
    claim(&dir, "expected").unwrap();
    assert!(retire::retire_in(&dir, "expected").is_err());
    let receipt = Receipt {
        binding: "expected".into(),
        finished_at: Utc::now(),
        exit_code: Some(7),
        tail: "private output".into(),
    };
    fs::write(dir.join("result.json"), serde_json::to_vec(&receipt).unwrap()).unwrap();
    assert!(retire::retire_in(&dir, "wrong").is_err());
    fs::write(dir.join("unrelated"), b"keep").unwrap();
    assert!(retire::retire_in(&dir, "expected").is_err());
    assert!(dir.join("result.json").is_file());
    fs::remove_file(dir.join("unrelated")).unwrap();
    retire::retire_in(&dir, "expected").unwrap();
    assert!(!dir.exists());
    assert_eq!(fs::metadata(dir.with_extension("done")).unwrap().len(), 0);
    assert!(claim(&dir, "expected").is_err());
    assert!(!dir.exists());
}

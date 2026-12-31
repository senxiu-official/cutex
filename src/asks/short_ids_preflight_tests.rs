//! Actual asks OS-lock contention, using the production preflight resolver.
use super::*;
use std::time::{Duration, Instant};
use std::sync::mpsc;
use fs2::FileExt;
use crate::asks::store::tests::TARGET;

#[test]
fn complete_ids_pin_and_conflict_without_either_name_fence() {
    super::tests::context("full-name-id", |ctx| {
        crate::config::store::update_codez_config(|config| {
            config.agent_security.cross_project =
                crate::config::agent_security::CrossProjectAccess::Host;
            Ok(())
        })
        .unwrap();
        let authority = crate::agent_management::AgentManagementStore::open_default().unwrap();
        drop(authority.try_lock_delivery_mutations().unwrap().unwrap());
        let session_path = crate::session::store::cutex_sessions_path().unwrap();
        crate::session::store::with_locked_session_rows(&session_path, |rows| {
            for (id, name) in [(ctx.caller, "Caller"), (TARGET, "Kimi")] {
                let mut row = crate::session::model::CutexSessionRecord::new(
                    id.into(),
                    None,
                    "host".into(),
                    "/workspace".into(),
                    None,
                )?;
                row.formal_agent_name = Some(name.into());
                row.agent_enabled = true;
                rows.insert_session(id, row);
            }
            rows.commit()
        })
        .unwrap();
        let world = crate::asks::scheduler::HostWorld::load();
        let ctx = ToolContext {
            world: &world,
            facade: super::super::tools::FACADE_AGENT_NAMES,
            ..*ctx
        };
        let (release_a, hold_a) = locked(
            authority.root().join("agent-management-mutation-v1.lock"),
            None,
        );
        let (release_s, hold_s) = locked(
            session_path.parent().unwrap().join("cutex-sessions.lock"),
            None,
        );
        let done = [
            ("agent_tell", json!({"to": TARGET,"text":"pin once","action_id":"exact-tell"}), "to"),
            ("agent_delegate", json!({"target": TARGET,"text":"pin once","action_id":"exact-ask"}), "target"),
            ("alarm_set", json!({"to":TARGET,"message":"pin once","alarm_id":"exact-alarm","delay_seconds":30}), "to"),
        ].map(|(tool, args, field)| {
            let invoke = |arguments: Value| handle(&ctx, json!({"tool":tool,"arguments":arguments}).to_string().as_bytes());
            let first = invoke(args.clone());
            let again = invoke(args.clone());
            let mut changed = args;
            changed[field] = json!("Kimi");
            (first, again, invoke(changed), field)
        });
        release_s.send(()).unwrap();
        release_a.send(()).unwrap();
        hold_s.join().unwrap();
        hold_a.join().unwrap();
        for (first, again, conflict, field) in done {
            assert_eq!(first["arguments"][field], TARGET, "{first}");
            assert_eq!(again, first);
            assert_eq!(conflict["code"], "idempotency_conflict", "{conflict}");
        }
    });
}

#[derive(Clone, Copy)]
enum DuringFolder {
    Wait,
    Rename,
    RemoveSeat,
    Archive,
    Timeout,
    ChangePage,
}

fn loopback_folder_case(during: DuringFolder) {
    use crate::personal_assistants::project_contacts::preflight_fixture as fixture;
    use std::{
        io::{BufRead, BufReader, Read, Write},
        net::TcpListener,
    };
    super::tests::context("remote-folder-preflight", |ctx| {
        let ctx = ToolContext {
            facade: super::super::tools::FACADE_AGENT_NAMES,
            ..*ctx
        };
        let root = crate::config::paths::config_dir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let mut peer = crate::peers::tests::peer();
        peer.urls = vec![format!("http://{}", listener.local_addr().unwrap())];
        peer.owner_pair_epoch = Some("name-fence-test".into());
        peer.owner_pair_confirmed = true;
        peer.negotiated_features
            .push(crate::peers::pa_scope::FEATURE.into());
        let _ = crate::config::store::update_codez_config(|config| {
            config.peers.enabled = true;
            config.peers.connect_timeout_secs = 1;
            config.peers.read_timeout_secs = if matches!(during, DuringFolder::Timeout) {
                1
            } else {
                7
            };
            Ok(())
        })
        .unwrap();
        crate::peers::store::Store::open()
            .unwrap()
            .insert(peer.clone(), &crate::peers::token::generate())
            .unwrap();
        let (assistant, target) = fixture::install(ctx.caller, &peer.peer_id);
        let receiver = std::thread::spawn(move || {
            let _instance = crate::config::instance::scoped_test_selection(
                crate::config::instance::Selection::Custom(root.clone()),
            );
            let count = if matches!(during, DuringFolder::ChangePage) {
                2
            } else {
                1
            };
            for page in 0..count {
                let until = Instant::now() + Duration::from_secs(10);
                let mut socket = loop {
                    match listener.accept() {
                        Ok((socket, _)) => break socket,
                        Err(e)
                            if e.kind() == std::io::ErrorKind::WouldBlock
                                && Instant::now() < until =>
                        {
                            std::thread::sleep(Duration::from_millis(5))
                        }
                        Err(e) => panic!("no loopback folder request: {e}"),
                    }
                };
                socket.set_nonblocking(false).unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(4)))
                    .unwrap();
                let request = {
                    let mut reader = BufReader::new(&mut socket);
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    assert!(line.starts_with("POST /peer/v1/pa/folder "), "{line}");
                    let mut length = 0;
                    loop {
                        line.clear();
                        assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                        if line == "\r\n" {
                            break;
                        }
                        if let Some(n) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                            length = n.trim().parse::<usize>().unwrap();
                        }
                    }
                    assert!((1..=2048).contains(&length));
                    let mut body = vec![0u8; length];
                    reader.read_exact(&mut body).unwrap();
                    serde_json::from_slice::<Value>(&body).unwrap()
                };
                // The real network read is already in flight. Prove both
                // global fences are free and another named preflight succeeds.
                let authority =
                    crate::agent_management::AgentManagementStore::open_default().unwrap();
                let fence = authority
                    .try_lock_delivery_mutations()
                    .unwrap()
                    .expect("RPC held name authority");
                let session_path = crate::session::store::cutex_sessions_path().unwrap();
                assert!(
                    crate::session::store::try_with_session_store_lock(&session_path, || Ok(()))
                        .unwrap()
                        .is_some(),
                    "RPC held the session writer fence"
                );
                drop(fence);
                if matches!(during, DuringFolder::Wait) {
                    super::tests::context("independent-name-preflight", |base| {
                        let _instance = crate::config::instance::scoped_test_selection(
                            crate::config::instance::Selection::Custom(root.clone()),
                        );
                        let other = ToolContext {
                            facade: super::super::tools::FACADE_AGENT_NAMES,
                            ..*base
                        };
                        let result = handle(&other, json!({"tool":"agent_tell",
                            "arguments":{"to":"Kimi","text":"independent", "action_id":"other-name"}}).to_string().as_bytes());
                        assert_eq!(result["ok"], true, "{result}");
                    });
                    std::thread::sleep(Duration::from_millis(2250));
                }
                match during {
                    DuringFolder::Rename => fixture::rename(&assistant),
                    DuringFolder::RemoveSeat => fixture::remove_seat(),
                    DuringFolder::Archive => fixture::archive_project(),
                    DuringFolder::Timeout => {
                        std::thread::sleep(Duration::from_millis(1225));
                        return;
                    }
                    _ => {}
                }
                let next = (count == 2 && page == 0).then_some(fixture::PROJECT);
                let projects = if page == 0 {
                    vec![fixture::PROJECT]
                } else {
                    vec![]
                };
                let body = json!({"catalogInstanceId":request["catalogInstanceId"],
                    "groupId":request["groupId"], "memberInstanceId":request["memberInstanceId"],
                    "epoch":request["epoch"],"exists":true,"revision":page+1,"projects":projects,"next":next}).to_string();
                write!(
                    socket,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                )
                .unwrap();
            }
        });
        let raw = json!({"to":fixture::NAME,"text":"do not bind stale scope"});
        let args = json!({"tool":"agent_tell","arguments":{"to":fixture::NAME,"text":raw["text"],"action_id":"folder-preflight"}});
        let actual = handle(&ctx, args.to_string().as_bytes());
        assert!(
            receiver.join().is_ok(),
            "loopback peer failed; preflight result: {actual}"
        );
        let digest = crate::approvals::request_digest(&raw);
        let key = crate::name_target_pins::Key {
            caller: ctx.caller,
            tool: "agent_tell",
            action: "folder-preflight",
            digest: &digest,
        };
        if matches!(during, DuringFolder::Wait) {
            assert_eq!(actual["arguments"]["to"], target, "{actual}");
            assert_eq!(
                crate::name_target_pins::lookup(&key)
                    .unwrap()
                    .unwrap()
                    .cutex_session_id,
                target
            );
            // No peer server is left to answer a second lookup.
            assert_eq!(handle(&ctx, args.to_string().as_bytes()), actual);
        } else {
            assert_eq!(actual["status"], "no_write", "{actual}");
            assert_ne!(actual["code"], "admission_busy", "{actual}");
            if matches!(
                during,
                DuringFolder::Rename | DuringFolder::RemoveSeat | DuringFolder::Archive
            ) {
                assert_eq!(actual["code"], "name_index_changed", "{actual}");
            }
            assert!(crate::name_target_pins::lookup(&key).unwrap().is_none());
        }
    });
}

#[test]
fn slow_loopback_pa_folder_query_leaves_unrelated_name_admission_available() {
    loopback_folder_case(DuringFolder::Wait);
}

#[test]
fn pa_rename_or_seat_loss_during_peer_read_refuses_without_pinning() {
    if crate::asks::store::tests::run_with_private_hot_cache() {
        return;
    }
    loopback_folder_case(DuringFolder::Rename);
    loopback_folder_case(DuringFolder::RemoveSeat);
    loopback_folder_case(DuringFolder::Archive);
}

#[test]
fn folder_timeout_or_changed_page_refuses_without_pinning() {
    if crate::asks::store::tests::run_with_private_hot_cache() {
        return;
    }
    loopback_folder_case(DuringFolder::Timeout);
    loopback_folder_case(DuringFolder::ChangePage);
}

#[test]
fn named_tell_waits_for_authority_then_pins_once_or_refuses_without_pin() {
    if crate::asks::store::tests::run_with_private_hot_cache() {
        return;
    }
    super::tests::context("name-fence-wait", |ctx| {
        let ctx=ToolContext {facade:super::super::tools::FACADE_AGENT_NAMES,..*ctx};
        let authority=crate::agent_management::AgentManagementStore::open_default().unwrap();
        drop(authority.try_lock_delivery_mutations().unwrap().unwrap());
        let path=authority.root().join("agent-management-mutation-v1.lock");
        let args=json!({"to":"Kimi","text":"private fence regression","action_id":"name-fence-wait"});
        let (_release,worker)=locked(path.clone(),Some(Duration::from_millis(150)));
        let at=Instant::now();
        let first=normalize(&ctx,"agent_tell",args.clone()).unwrap();
        worker.join().unwrap();
        assert!(at.elapsed()>=Duration::from_millis(100));
        // An already durable pin can replay even while the fence is held.
        let (release,worker)=locked(path,None);
        assert_eq!(normalize(&ctx,"agent_tell",args.clone()).unwrap(),first);
        let mut next=args.clone(); next["action_id"]=json!("name-fence-timeout");
        let at=Instant::now();
        assert_eq!(normalize(&ctx,"agent_tell",next.clone()).unwrap_err().code,"admission_busy");
        assert!(at.elapsed()>=PREFLIGHT_LOOKUP_LOCK_TIMEOUT && at.elapsed()<Duration::from_secs(4));
        let digest=crate::approvals::request_digest(&{
            let mut raw=next.clone(); raw.as_object_mut().unwrap().remove("action_id"); raw
        });
        let key=crate::name_target_pins::Key {caller:ctx.caller,tool:"agent_tell",action:"name-fence-timeout",digest:&digest};
        assert!(crate::name_target_pins::lookup(&key).unwrap().is_none());
        release.send(()).unwrap();worker.join().unwrap();
        assert_eq!(normalize(&ctx,"agent_tell",next).unwrap()["to"],first["to"]);
    });
}

fn locked(path: std::path::PathBuf, delay: Option<Duration>) -> (mpsc::Sender<()>, std::thread::JoinHandle<()>) {
    let (ready, entered) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let worker = std::thread::spawn(move || {
        let file = std::fs::OpenOptions::new().read(true).write(true).open(path).unwrap();
        file.lock_exclusive().unwrap();
        ready.send(()).unwrap();
        if let Some(delay) = delay { std::thread::sleep(delay); }
        else { wait.recv_timeout(Duration::from_secs(20)).unwrap(); }
        // File drop releases the real platform lock.
    });
    entered.recv_timeout(Duration::from_secs(5)).unwrap();
    (release, worker)
}

#[test]
fn held_asks_lock_before_after_preflight_and_exact_retry() {
    super::tests::context("preflight-os-lock", |ctx| {
        let before = serde_json::to_value(ctx.store.snapshot().unwrap()).unwrap();
        let copies = crate::asks::store::whole_state_copies_on_this_thread();
        assert!(ctx.store.lookup_snapshot_with_timeout(&[], Duration::ZERO).unwrap().is_some());
        assert_eq!(crate::asks::store::whole_state_copies_on_this_thread(), copies + 1);
        let lock = ctx.store.dir().join("asks-v1.lock");
        let args = json!({"target":"Kimi","text":"private preflight regression","action_id":"prelock-once"});
        // This is the original preflight implementation path, still used by
        // the business handler. It must wait for the held writer lock.
        let (_release, worker) = locked(lock.clone(), Some(Duration::from_millis(1500)));
        let at = Instant::now();
        let old = normalize(ctx, "agent_delegate", args.clone()).unwrap();
        let baseline = at.elapsed();
        worker.join().unwrap();
        assert!(baseline >= Duration::from_millis(1200), "{baseline:?}");
        println!("original blocking resolver under 1500ms OS lock: {baseline:?}");

        for tool in ["agent_delegate", "agent_create"] {
            let expected = normalize(ctx, tool, args.clone()).unwrap();
            let (_release, worker) = locked(lock.clone(), Some(Duration::from_millis(1500)));
            let at = Instant::now();
            let result = handle(ctx, json!({"tool":tool,"arguments":args}).to_string().as_bytes());
            let elapsed = at.elapsed();
            worker.join().unwrap();
            assert_eq!(result["ok"], true, "{result}");
            assert_eq!(result["arguments"], expected, "canonical digest inputs unchanged");
            assert!(elapsed >= Duration::from_millis(1200) && elapsed < Duration::from_secs(4), "{elapsed:?}");
        }

        let (release, worker) = locked(lock, None);
        for tool in ["agent_delegate", "agent_create"] {
            // Cover hot-only and resource-bearing cold-aware lookup paths.
            for resource in [false, true] {
                let mut arguments = args.clone();
                if resource { arguments["follow_up"] = json!("delegation-abcdef"); }
                let at = Instant::now();
                let result = handle(ctx, json!({"tool":tool,"arguments":arguments}).to_string().as_bytes());
                let elapsed = at.elapsed();
                assert_eq!(result["code"], "id_resolution_busy", "{result}");
                assert_eq!(result["status"], "no_write");
                assert_eq!(result["retryable"], true);
                assert_eq!(result["action_id"], "prelock-once");
                assert!(result["detail"].as_str().unwrap().contains("Earlier calls"));
                assert!(elapsed >= PREFLIGHT_LOOKUP_LOCK_TIMEOUT && elapsed < Duration::from_secs(4), "{elapsed:?}");
                println!("{tool} preflight resource={resource} no_write while OS lock held: {elapsed:?}");
            }
        }
        release.send(()).unwrap(); worker.join().unwrap();
        assert_eq!(serde_json::to_value(ctx.store.snapshot().unwrap()).unwrap(), before);
        let resolved = handle(ctx, json!({"tool":"agent_delegate","arguments":args}).to_string().as_bytes());
        assert_eq!(resolved["ok"], true, "{resolved}");
        assert_eq!(resolved["arguments"], old, "canonical identity/digest inputs unchanged");
        let body = json!({"tool":"agent_delegate","action_id":"prelock-once","arguments":resolved["arguments"]});
        let first = super::super::tools::handle(ctx, body.to_string().as_bytes());
        assert_eq!(first["ok"], true, "{first}");
        // A busy retry is no-write for THIS invocation, not evidence that the
        // already committed action has no effects. Keep its original key.
        let committed = serde_json::to_value(ctx.store.snapshot().unwrap()).unwrap();
        let (release, worker) = locked(ctx.store.dir().join("asks-v1.lock"), None);
        let busy_retry = handle(ctx, json!({"tool":"agent_delegate","arguments":resolved["arguments"]}).to_string().as_bytes());
        assert_eq!(busy_retry["status"], "no_write");
        assert_eq!(busy_retry["action_id"], "prelock-once");
        release.send(()).unwrap(); worker.join().unwrap();
        assert_eq!(serde_json::to_value(ctx.store.snapshot().unwrap()).unwrap(), committed);
        let second = super::super::tools::handle(ctx, body.to_string().as_bytes());
        assert_eq!(second["delegation"], first["delegation"]);
        let mut conflict = body;
        conflict["arguments"]["text"] = json!("changed payload");
        assert_eq!(super::super::tools::handle(ctx, conflict.to_string().as_bytes())["code"], "idempotency_conflict");
        // Delegation idempotency lives on requester-scoped AskRecord, not
        // the generic action map used by other tools. Include archived rows.
        let after = ctx.store.history_snapshot().unwrap();
        assert_eq!(after.asks.len(), 1);
        assert_eq!(after.asks.values().filter(|ask|
            ask.requester.session() == Some(ctx.caller) && ask.action_id == "prelock-once"
        ).count(), 1);
    });
}

// This guard owns only the process returned by this test's spawn. In particular,
// failure/unwind never searches process names or accepts an external PID.
struct PreflightLockChild {
    child: std::process::Child,
    reaped: bool,
}

impl PreflightLockChild {
    fn terminate_and_reap(&mut self) {
        assert!(self.child.try_wait().unwrap().is_none(), "lock holder exited before termination");
        self.child.kill().expect("terminate our own lock holder");
        let status = self.child.wait().expect("reap our own lock holder");
        self.reaped = true;
        assert!(!status.success(), "holder must not exit normally");
    }
}

impl Drop for PreflightLockChild {
    fn drop(&mut self) {
        if !self.reaped {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

const CRASH_PIN_ACTION: &str = "pin-before-business";

fn crash_pin_payload() -> Value {
    json!({"tool":"agent_tell","arguments":{"to":"Kimi","text":"test crash replay","action_id":CRASH_PIN_ACTION}})
}

#[test]
#[ignore = "private subprocess fixture for committed_name_pin_survives_preflight_process_death"]
fn committed_name_pin_child() {
    let root = std::path::PathBuf::from(
        crate::config::env::var_os("CUTEX_NAME_PIN_TEST_ROOT").expect("private test root"),
    );
    assert!(root.join("private-name-pin-test").is_file());
    super::tests::context("child-name-pin", |base| {
        let _instance = crate::config::instance::scoped_test_selection(
            crate::config::instance::Selection::Custom(root.clone()),
        );
        let ctx = ToolContext {
            facade: super::super::tools::FACADE_AGENT_NAMES,
            ..*base
        };
        let first = handle(&ctx, crash_pin_payload().to_string().as_bytes());
        assert_eq!(first["arguments"]["to"], TARGET, "{first}");
        std::fs::write(
            root.join("pin-committed"),
            b"preflight complete; no business dispatched",
        )
        .unwrap();
        std::thread::sleep(Duration::from_secs(30));
        panic!("test parent did not terminate the child");
    });
}

#[test]
fn committed_name_pin_survives_preflight_process_death() {
    // Keep the parent's marked HOME stable while it spawns and reaps the pin writer.
    if crate::asks::store::tests::run_with_private_hot_cache() {
        return;
    }
    let private_home =
        crate::config::env::var_os("CUTEX_TEST_PRIVATE_HOME").expect("marked private test home");
    assert_eq!(std::env::var_os("HOME").as_ref(), Some(&private_home));
    super::tests::context("parent-name-pin", |base| {
        let root = crate::config::paths::config_dir().unwrap();
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(
            root.join("private-name-pin-test"),
            b"private subprocess fixture",
        )
        .unwrap();
        let mut child = PreflightLockChild {
            child: std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "asks::short_ids::preflight_tests::committed_name_pin_child",
                    "--exact",
                    "--ignored",
                    "--test-threads=1",
                ])
                .env_remove("TETHYS_UNE_NAME_PIN_TEST_ROOT")
                .env("CUTEX_NAME_PIN_TEST_ROOT", &root)
                .env("HOME", &private_home)
                .env_remove("TETHYS_UNE_TEST_PRIVATE_HOME").env("CUTEX_TEST_PRIVATE_HOME", &private_home)
                .env_remove("TETHYS_UNE_TEST_FORBID_REAL_HOME")
                .env("CUTEX_TEST_FORBID_REAL_HOME", "1")
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .spawn()
                .unwrap(),
            reaped: false,
        };
        let deadline = Instant::now() + Duration::from_secs(12);
        while !root.join("pin-committed").is_file() {
            assert!(
                child.child.try_wait().unwrap().is_none() && Instant::now() < deadline,
                "child did not commit the target pin"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        child.terminate_and_reap();
        let (mut world, _directory) = crate::asks::scheduler::tests::world("name-restart");
        let replacement = format!("cutex.{}", uuid::Uuid::new_v4());
        world.directory = crate::asks::directory::tests::directory(&[
            (base.caller, "Eva", Some("alpha")),
            (TARGET, "Renamed Kimi", Some("alpha")),
            (&replacement, "Kimi", Some("alpha")),
        ]);
        let ctx = ToolContext {
            world: &world,
            facade: super::super::tools::FACADE_AGENT_NAMES,
            ..*base
        };
        let raw = crash_pin_payload();
        let replay = handle(&ctx, raw.to_string().as_bytes());
        assert_eq!(replay["arguments"]["to"], TARGET, "{replay}");
        let mut fresh = raw;
        fresh["arguments"]["action_id"] = json!("new-action-after-restart");
        let resolved = handle(&ctx, fresh.to_string().as_bytes());
        assert_eq!(resolved["arguments"]["to"], replacement, "{resolved}");
    });
}

#[test]
#[ignore = "child-only OS lock fixture; run through preflight_recovers_after_lock_holder_process_exit"]
fn preflight_lock_holder_child() {
    let root = std::path::PathBuf::from(
        crate::config::env::var_os("CUTEX_PREFLIGHT_LOCK_CHILD_ROOT").expect("private parent required"),
    );
    assert!(root.join("private-preflight-process").is_file());
    let file = std::fs::OpenOptions::new().read(true).write(true)
        .open(root.join("asks-v1.lock")).unwrap();
    file.lock_exclusive().unwrap();
    // Ready means the exclusive OS lock is held, not merely that spawn ran.
    std::fs::write(root.join("lock-holder-ready"), b"locked").unwrap();
    // No release command or normal exit. The parent must terminate this process
    // while it owns the lock. Watchdog only bounds a broken parent/test runner.
    std::thread::sleep(Duration::from_secs(30));
    panic!("parent did not terminate its lock holder within the watchdog");
}

#[test]
fn preflight_recovers_after_lock_holder_process_exit() {
    // Require the same explicit marked private HOME used by the integration
    // runner; do not mutate process-global environment while tests may run.
    let private_home = std::path::PathBuf::from(
        crate::config::env::var_os("CUTEX_TEST_PRIVATE_HOME").expect("marked private test HOME required"),
    );
    assert!(private_home.join(".cutex-test-private-home").is_file());
    assert_eq!(std::env::var_os("HOME"), Some(private_home.clone().into_os_string()));
    super::tests::context("preflight-process-exit", |ctx| {
        let before = serde_json::to_value(ctx.store.snapshot().unwrap()).unwrap();
        let args = json!({"target":"Kimi","text":"private process-exit regression","action_id":"prelock-process-once"});
        let canonical = normalize(ctx, "agent_delegate", args.clone()).unwrap();
        let root = ctx.store.dir();
        std::fs::write(root.join("private-preflight-process"), b"test-owned fixture").unwrap();
        let ready = root.join("lock-holder-ready");
        assert!(!ready.exists(), "fixture must be fresh");
        let mut holder = PreflightLockChild {
            child: std::process::Command::new(std::env::current_exe().unwrap())
                .args(["asks::short_ids::preflight_tests::preflight_lock_holder_child",
                    "--exact", "--ignored", "--test-threads=1", "--nocapture"])
                .env_remove("TETHYS_UNE_PREFLIGHT_LOCK_CHILD_ROOT")
                .env("CUTEX_PREFLIGHT_LOCK_CHILD_ROOT", root)
                .env("HOME", &private_home)
                .env_remove("TETHYS_UNE_TEST_PRIVATE_HOME").env("CUTEX_TEST_PRIVATE_HOME", &private_home)
                .env_remove("TETHYS_UNE_TEST_FORBID_REAL_HOME")
                .env("CUTEX_TEST_FORBID_REAL_HOME", "1")
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .spawn().expect("spawn our own OS lock holder"),
            reaped: false,
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        while !ready.exists() {
            assert!(holder.child.try_wait().unwrap().is_none(), "holder failed before ready");
            assert!(Instant::now() < deadline, "holder readiness timed out");
            std::thread::sleep(Duration::from_millis(5));
        }
        for tool in ["agent_delegate", "agent_create"] {
            assert!(holder.child.try_wait().unwrap().is_none());
            let at = Instant::now();
            let result = handle(ctx, json!({"tool":tool,"arguments":args}).to_string().as_bytes());
            assert_eq!(result["status"], "no_write", "{result}");
            assert_eq!(result["code"], "id_resolution_busy", "{result}");
            assert_eq!(result["action_id"], "prelock-process-once");
            assert_eq!(result["retryable"], true);
            assert!(at.elapsed() >= PREFLIGHT_LOOKUP_LOCK_TIMEOUT && at.elapsed() < Duration::from_secs(4), "preflight exceeded bounded wait");
            assert!(holder.child.try_wait().unwrap().is_none(), "refusal must precede child exit");
        }
        holder.terminate_and_reap();
        // Prove OS release using a nonblocking acquisition before any blocking
        // snapshot/business path. No test unlocks the child's file descriptor.
        let recovered = ctx.store.lookup_snapshot_with_timeout(&[], Duration::ZERO).unwrap().expect("exited child left asks lock held");
        assert_eq!(serde_json::to_value(recovered).unwrap(), before);
        let resolved = handle(ctx, json!({"tool":"agent_delegate","arguments":args}).to_string().as_bytes());
        assert_eq!(resolved["ok"], true, "{resolved}");
        assert_eq!(resolved["arguments"], canonical);
        let body = json!({"tool":"agent_delegate","action_id":"prelock-process-once","arguments":resolved["arguments"]});
        let first = super::super::tools::handle(ctx, body.to_string().as_bytes());
        assert_eq!(first["ok"], true, "{first}");
        let replay = super::super::tools::handle(ctx, body.to_string().as_bytes());
        assert_eq!(replay["ok"], true, "{replay}");
        assert_eq!(replay["delegation"], first["delegation"]);
        let mut conflict = body;
        conflict["arguments"]["text"] = json!("changed payload");
        assert_eq!(super::super::tools::handle(ctx, conflict.to_string().as_bytes())["code"], "idempotency_conflict");
        let after = ctx.store.history_snapshot().unwrap();
        assert_eq!(after.asks.len(), 1);
        assert_eq!(after.asks.values().filter(|ask|
            ask.requester.session() == Some(ctx.caller) && ask.action_id == "prelock-process-once"
        ).count(), 1);
    });
}

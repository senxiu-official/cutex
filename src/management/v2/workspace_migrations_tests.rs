use super::*;
use std::collections::HashMap;

#[derive(Default)]
struct Observation {
    busy: bool,
    online: bool,
    stops: usize,
    fail_new: bool,
    fail_rollback: bool,
    rollback_calls: usize,
    owner_offline: bool,
    startup_online: bool,
    launches: Vec<(String, String, Option<String>)>,
}

static RUNTIMES: Mutex<Option<HashMap<String, Observation>>> = Mutex::new(None);

fn runtime<T>(id: &str, f: impl FnOnce(&mut Observation) -> T) -> T {
    f(RUNTIMES
        .lock()
        .unwrap()
        .get_or_insert_with(HashMap::new)
        .entry(id.into())
        .or_default())
}

fn mock_runtime() -> Runtime {
    Runtime {
        idle: |row| {
            Ok(runtime(&row.cutex_session_id, |runtime| {
                (!runtime.busy).then_some(runtime.online)
            }))
        },
        stop: |row| {
            runtime(&row.cutex_session_id, |runtime| {
                ensure!(!runtime.busy, "attempted stop of active turn");
                runtime.stops += 1;
                runtime.online = false;
                Ok(())
            })
        },
        owner_allows_restore: |id| Ok(runtime(id, |runtime| !runtime.owner_offline)),
        startup_wants_online: |row| Ok(runtime(&row.cutex_session_id, |runtime| runtime.startup_online)),
        restart: |row, action, _owner| {
            runtime(&row.cutex_session_id, |runtime| {
                if action.starts_with("workspace-rollback:") {
                    runtime.rollback_calls += 1;
                    ensure!(!runtime.fail_rollback, "synthetic rollback restart failure");
                } else if runtime.fail_new {
                    anyhow::bail!("synthetic restart failure");
                }
                runtime.online = true;
                runtime.launches.push((
                    row.app_server_thread_id().unwrap().into(),
                    row.cwd.clone(),
                    row.runtime_temp_root_id.clone(),
                ));
                Ok(())
            })
        },
        release: |_| {},
    }
}

fn private_case() -> (Case, PathBuf, impl Drop) {
    let case = Case(std::env::temp_dir().join(format!("workspace-review-{}", Uuid::new_v4())));
    files::create_archive_directory(&case.0).unwrap();
    let home = case.0.join(".cutex");
    files::create_archive_directory(&home).unwrap();
    let selection = crate::config::instance::scoped_test_selection(
        crate::config::instance::Selection::Custom(home.clone()),
    );
    configure(&home);
    (case, home, selection)
}

struct Case(PathBuf);

impl Drop for Case {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn change_session(change: impl FnOnce(&mut store::SessionRows<'_>)) {
    store::with_locked_session_rows(&store::cutex_sessions_path().unwrap(), |rows| {
        change(rows);
        rows.commit()
    })
    .unwrap();
}

fn drain_times(home: &Path, runtime: &Runtime, times: usize) {
    for _ in 0..times {
        worker::drain(home, runtime).unwrap();
    }
}

fn revert_over_http(id: &str, method: &str, params: Value) -> Value {
    use crate::http::server::SimpleHttpRequest;
    use crate::management::server::handle_parsed_management_request;
    use crate::management::v2::server::personal_assistant_fixture_context;
    use std::{io::Read, net::{TcpListener, TcpStream}};

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let reader = std::thread::spawn(move || {
        let mut stream = TcpStream::connect(address).unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        response
    });
    let (mut stream, peer) = listener.accept().unwrap();
    let token = "workspace-migration-review-fixture";
    let request = SimpleHttpRequest {
        method: "POST".into(),
        path: format!("/v2/sessions/{id}/cutex/requests"),
        headers: [("authorization".into(), format!("Bearer {token}"))].into(),
        body: serde_json::to_vec(&json!({
            "requestId":Uuid::new_v4(), "method":method, "params":params,
        })).unwrap(),
    };
    handle_parsed_management_request(
        &mut stream, request, Some(token), Some(token), personal_assistant_fixture_context(), Some(peer),
    ).unwrap();
    drop(stream);
    let response = reader.join().unwrap();
    assert!(response.starts_with("HTTP/1.1 409 "), "{response}");
    serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap()
}

#[test]
fn workspace_migrations_refuse_http_reverts_during_verification() {
    let _home_guard = crate::config::paths::test_home_env_lock();
    let (_case, home, _selection) = private_case();
    super::super::repository::management_v2_repository().unwrap()
        .materialize_recovery_reset(&[], true).unwrap();
    let (row, original) = seeded(&home, "20261210-abcdef01");
    let id = row.cutex_session_id.clone();
    let input = confirm(&home, &[&id]);
    let path = job_path(&home, input.request_id);
    let runtime = mock_runtime();
    start(&home, input).unwrap();
    drain_times(&home, &runtime, 2);
    worker::BEFORE_VERIFY.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(move |_| {
            assert!(!super::super::session_coordination::thread_holds_lane());
            for (method, params) in [
                ("cutex/session/files/revert", json!({
                    "turnId": "fixture", "dryRun": false, "expectedPlanDigest": "sha256:fixture"
                })),
                ("cutex/session/history/revert", json!({"beforeTurnId":"fixture"})),
            ] {
                let response = revert_over_http(&id, method, params);
                assert_eq!(response["error"]["code"], "workspace_migration_in_progress");
            }
        }));
    });
    drain_times(&home, &runtime, 2);
    let job: Job = records::read(&path).unwrap().unwrap();
    assert_eq!(job.items[0].stage, Stage::Complete);
    let current = store::shared_session_row(&row.cutex_session_id).unwrap().unwrap();
    let new = Path::new(&current.cwd).join("content");
    assert_eq!(std::fs::read(new).unwrap(), std::fs::read(original.join("content")).unwrap());
}

#[test]
fn workspace_migrations_check_source_snapshot_after_full_verification() {
    let _home_guard = crate::config::paths::test_home_env_lock();
    let (_case, home, _selection) = private_case();
    let (row, original) = seeded(&home, "20261210-abcdef02");
    let input = confirm(&home, &[&row.cutex_session_id]);
    let path = job_path(&home, input.request_id);
    let runtime = mock_runtime();
    start(&home, input).unwrap();
    drain_times(&home, &runtime, 2);
    worker::AFTER_VERIFY.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(|source| {
            std::fs::write(source.join("content"), b"edited after verification").unwrap();
        }));
    });
    drain_times(&home, &runtime, 2);
    let job: Job = records::read(&path).unwrap().unwrap();
    assert_eq!(job.items[0].stage, Stage::Failed);
    assert_eq!(job.items[0].reason_code.as_deref(), Some("workspace_copy_or_commit_failed"));
    let current = store::shared_session_row(&row.cutex_session_id).unwrap().unwrap();
    assert_eq!(Path::new(&current.cwd), original);
    assert_eq!(std::fs::read(original.join("content")).unwrap(), b"edited after verification");
}

#[test]
fn workspace_migrations_verify_first_copy_outside_lane_before_switching() {
    let _home_guard = crate::config::paths::test_home_env_lock();
    let (_case, home, _selection) = private_case();
    let (row, source) = seeded(&home, "20261210-11111111");
    let input = confirm(&home, &[&row.cutex_session_id]);
    let job_path = job_path(&home, input.request_id);
    start(&home, input).unwrap();
    let runtime = mock_runtime();
    drain_times(&home, &runtime, 2);
    assert!(blocks_admission(&row.cutex_session_id).unwrap());
    let old = source.clone();
    worker::BEFORE_VERIFY.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move |path| {
            assert!(!super::super::session_coordination::thread_holds_lane());
            assert_eq!(path, old);
            std::fs::write(path.join("content"), b"source changed after copy").unwrap();
        }));
    });
    drain_times(&home, &runtime, 2);
    let job: Job = records::read(&job_path).unwrap().unwrap();
    assert_eq!(job.items[0].stage, Stage::Failed);
    assert_eq!(
        job.items[0].reason_code.as_deref(),
        Some("workspace_copy_or_commit_failed")
    );
    let current = store::shared_session_row(&row.cutex_session_id)
        .unwrap()
        .unwrap();
    assert_eq!(current.cwd, row.cwd);
    assert!(current.workspace_migration_id.is_none());
    assert_eq!(
        std::fs::read(source.join("content")).unwrap(),
        b"source changed after copy"
    );
}

#[test]
fn workspace_migration_resumes_startup_intent_after_offline_observation() {
    let _home_guard = crate::config::paths::test_home_env_lock();
    let (_case, home, _selection) = private_case();
    let (row, source) = seeded(&home, "20261210-01010101");
    let id = &row.cutex_session_id;
    let input = confirm(&home, &[id]);
    let job_id = input.request_id;
    start(&home, input).unwrap();
    let rt = mock_runtime();
    drain_times(&home, &rt, 1);
    let job: Job = records::read(&job_path(&home, job_id)).unwrap().unwrap();
    assert_eq!(job.items[0].stage, Stage::Stopping);
    assert!(!job.items[0].restore_online);
    assert!(blocks_admission(id).unwrap());

    // On daemon startup the job is read again from disk, with no connected
    // runtime. The startup plan can still call for the same session online.
    runtime(id, |state| state.startup_online = true);
    drain_times(&home, &rt, 5);
    let job: Job = records::read(&job_path(&home, job_id)).unwrap().unwrap();
    assert_eq!(job.items[0].stage, Stage::Complete);
    assert!(!blocks_admission(id).unwrap());
    runtime(id, |state| {
        assert_eq!(state.stops, 0);
        let [(thread, cwd, _)] = state.launches.as_slice() else { panic!("expected one restart") };
        assert_eq!(thread, row.app_server_thread_id().unwrap());
        assert_ne!(Path::new(cwd), source);
    });
}

#[test]
fn workspace_migrations_bound_and_cancel_rollback_restart_retries() {
    let _home_guard = crate::config::paths::test_home_env_lock();
    let (_case, home, _selection) = private_case();
    let rt = mock_runtime();
    for (name, cancel) in [("20261210-22222222", false), ("20261210-33333333", true)] {
        let (row, _) = seeded(&home, name);
        let id = &row.cutex_session_id;
        runtime(id, |state| {
            state.online = true;
            state.fail_new = true;
            state.fail_rollback = true;
        });
        let input = confirm(&home, &[id]);
        let job_id = input.request_id;
        let path = job_path(&home, job_id);
        start(&home, input).unwrap();
        drain_times(&home, &rt, 5);
        let mut job: Job = records::read(&path).unwrap().unwrap();
        assert_eq!(job.items[0].stage, Stage::RollingBack);
        assert_eq!(job.items[0].rollback_attempts, 1);
        assert!(job.items[0].retry_at.unwrap() > chrono::Utc::now());
        assert_eq!(progress(&job)["items"][0]["reasonCode"], "workspace_rollback_restart_retry");
        drain_times(&home, &rt, 1);
        assert_eq!(runtime(id, |state| state.rollback_calls), 1);
        if cancel {
            records::write(&cancel_path(&home, job_id), &true).unwrap();
        } else {
            for _ in 1..6 {
                job = records::read(&path).unwrap().unwrap();
                job.items[0].retry_at = Some(chrono::Utc::now() - chrono::TimeDelta::seconds(1));
                save(&home, &job).unwrap();
                drain_times(&home, &rt, 1);
            }
        }
        drain_times(&home, &rt, 1);
        let job: Job = records::read(&path).unwrap().unwrap();
        assert_eq!(job.items[0].stage, Stage::Failed);
        let reason = if cancel {
            "workspace_migration_cancelled"
        } else {
            "workspace_rollback_restart_failed"
        };
        assert_eq!(job.items[0].reason_code.as_deref(), Some(reason));
        assert_eq!(
            runtime(id, |state| state.rollback_calls),
            if cancel { 1 } else { 6 }
        );
        let current = store::shared_session_row(id).unwrap().unwrap();
        assert_eq!(current.cwd, row.cwd);
        assert!(current.workspace_migration_id.is_none());
    }
}

#[test]
fn workspace_migrations_release_lost_receipts_and_changed_sessions() {
    let _home_guard = crate::config::paths::test_home_env_lock();
    let (_case, home, _selection) = private_case();
    let rt = mock_runtime();
    for (name, event) in [
        ("20261210-44444444", "lost"),
        ("20261210-55555555", "corrupt"),
        ("20261210-66666666", "archived"),
        ("20261210-77777777", "deleted"),
        ("20261210-88888888", "replaced"),
    ] {
        let (row, _) = seeded(&home, name);
        let id = &row.cutex_session_id;
        let input = confirm(&home, &[id]);
        let path = job_path(&home, input.request_id);
        start(&home, input).unwrap();
        drain_times(&home, &rt, 2);
        assert!(blocks_admission(id).unwrap());
        match event {
            "lost" => std::fs::remove_file(&path).unwrap(),
            "corrupt" => std::fs::write(&path, b"{").unwrap(),
            "archived" => change_session(|rows| {
                rows.session_mut(id).unwrap().archive_state =
                    crate::session::model::CutexSessionArchiveState::Retired;
            }),
            "deleted" => change_session(|rows| {
                rows.remove_session(id);
            }),
            "replaced" => change_session(|rows| {
                rows.session_mut(id).unwrap().created_at = "2025-01-01T00:00:00Z".into();
            }),
            _ => unreachable!(),
        }
        drain_times(&home, &rt, 1);
        assert!(!blocks_admission(id).unwrap());
        if !matches!(event, "lost" | "corrupt") {
            let job: Job = records::read(&path).unwrap().unwrap();
            assert_eq!(job.items[0].stage, Stage::Failed);
            assert_eq!(
                job.items[0].reason_code.as_deref(),
                Some("workspace_session_changed")
            );
        }
    }
}

#[test]
fn workspace_migrations_idle_deadline_allows_delivery_and_never_stops_busy_agent() {
    let _home_guard = crate::config::paths::test_home_env_lock();
    let (_case, home, _selection) = private_case();
    let (row, _) = seeded(&home, "20261210-99999999");
    let id = &row.cutex_session_id;
    runtime(id, |state| {
        state.online = true;
    });
    let rt = mock_runtime();
    let input = confirm(&home, &[id]);
    let path = job_path(&home, input.request_id);
    start(&home, input).unwrap();
    drain_times(&home, &rt, 1);
    assert!(blocks_admission(id).unwrap());
    // A lease can be admitted between the idle observation and the hold.
    runtime(id, |state| state.busy = true);
    drain_times(&home, &rt, 1);
    assert!(!blocks_admission(id).unwrap());
    let asks = crate::asks::store::AskStore::open_default().unwrap();
    let gate = crate::asks::pause_admission::delivery_gate(&asks, id, false).unwrap();
    assert!(matches!(gate, crate::asks::pause_admission::Gate::Open));
    let mut job: Job = records::read(&path).unwrap().unwrap();
    *job.items[0].idle_since.as_mut().unwrap() -= chrono::TimeDelta::minutes(16);
    save(&home, &job).unwrap();
    drain_times(&home, &rt, 1);
    let job: Job = records::read(&path).unwrap().unwrap();
    assert_eq!(job.items[0].stage, Stage::Failed);
    assert_eq!(
        job.items[0].reason_code.as_deref(),
        Some("workspace_idle_timeout")
    );
    assert!(!blocks_admission(id).unwrap());
    assert_eq!(runtime(id, |state| state.stops), 0);
}

#[test]
fn workspace_migrations_preserve_creator_path_approval() {
    let _home_guard = crate::config::paths::test_home_env_lock();
    let (_case, home, _selection) = private_case();
    let (mut row, _) = seeded(&home, "20261210-aaaaaaaa");
    row.creator_path_snapshot =
        Some(crate::agent_management::creator_paths::Snapshot::capture(&row, false).unwrap());
    let mut new = Binding::of(&row);
    new.cwd = home.to_string_lossy().into_owned();
    new.apply(&mut row).unwrap();
    let snapshot = row.creator_path_snapshot.unwrap();
    assert!(!snapshot.owner_approved);
    assert_eq!(
        snapshot.cwd,
        crate::session::metadata::session_cwd_identity(&new.cwd)
    );
}

fn seeded(home: &Path, name: &str) -> (CutexSessionRecord, PathBuf) {
    let path = home.join("agents-scratch").join(name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    files::create_archive_directory(&path).unwrap();
    std::fs::write(path.join("content"), b"workspace fixture").unwrap();
    let id = format!("cutex.{}", Uuid::new_v4());
    let row = CutexSessionRecord::new(
        id.clone(),
        Some(Uuid::new_v4().to_string()),
        crate::platform::host::current_host_name(),
        path.to_str().unwrap().into(),
        None,
    )
    .unwrap();
    store::with_locked_session_rows(&store::cutex_sessions_path().unwrap(), |rows| {
        rows.insert_session(id, row.clone());
        rows.commit()?;
        Ok(())
    })
    .unwrap();
    (row, path)
}

fn configure(home: &Path) {
    let parent = home.parent().unwrap();
    directories::set_for_workspace_test(
        home,
        parent.join(format!("moved-{}", Uuid::new_v4())),
        parent.join(format!("temp-{}", Uuid::new_v4())),
    )
    .unwrap();
}

fn confirm(home: &Path, ids: &[&str]) -> Start {
    let payload = preview(
        home,
        Preview {
            session_ids: ids.iter().map(|s| s.to_string()).collect(),
        },
    )
    .unwrap();
    let sessions = payload["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| {
            assert_eq!(value["eligible"], true, "{value}");
            Selection {
                session_id: value["sessionId"].as_str().unwrap().into(),
                confirmation: value["confirmation"].as_str().unwrap().into(),
            }
        })
        .collect();
    Start {
        request_id: Uuid::new_v4(),
        sessions,
    }
}

#[test]
fn workspace_migrations_batch_waits_without_interrupting_and_rolls_back_a_failed_restart() {
    let _home = crate::config::paths::test_home_env_lock();
    let parent = std::env::temp_dir().join(format!("wm-{}", Uuid::new_v4()));
    files::create_archive_directory(&parent).unwrap();
    let home = parent.join(".cutex");
    let selection = crate::config::instance::scoped_test_selection(
        crate::config::instance::Selection::Custom(home.clone()),
    );
    files::create_archive_directory(&home).unwrap();
    std::fs::write(home.join(crate::config::paths::PRIVATE_HOME_MARKER), b"").unwrap();
    let (busy, old_busy) = seeded(&home, "20261210-00000001");
    let (fails, old_fails) = seeded(&home, "20261210-00000002");
    let (offline, old_offline) = seeded(&home, "20261210-00000003");
    let (stopped, old_stopped) = seeded(&home, "20261210-00000004");
    configure(&home);
    runtime(&busy.cutex_session_id, |r| {
        r.busy = true;
        r.online = true;
    });
    runtime(&fails.cutex_session_id, |r| {
        r.fail_new = true;
        r.online = true;
    });
    runtime(&stopped.cutex_session_id, |r| r.online = true);
    let input = confirm(
        &home,
        &[
            &busy.cutex_session_id,
            &fails.cutex_session_id,
            &offline.cutex_session_id,
            &stopped.cutex_session_id,
        ],
    );
    let job_id = input.request_id;
    start(&home, input.clone()).unwrap();
    assert!(defers_automatic_queue(&busy.cutex_session_id).unwrap());
    assert!(!defers_automatic_queue(&fails.cutex_session_id).unwrap());
    assert!(!defers_automatic_queue(&offline.cutex_session_id).unwrap());
    let rt = mock_runtime();
    worker::drain(&home, &rt).unwrap();
    assert!(!defers_automatic_queue(&busy.cutex_session_id).unwrap());
    assert!(!defers_automatic_queue(&offline.cutex_session_id).unwrap());
    assert!(store::shared_session_row(&offline.cutex_session_id).unwrap().unwrap()
        .workspace_migration_id.is_none());
    runtime(&stopped.cutex_session_id, |r| r.owner_offline = true);
    for _ in 0..20 {
        worker::drain(&home, &rt).unwrap();
    }
    let load = || {
        records::read::<Job>(&job_path(&home, job_id))
            .unwrap()
            .unwrap()
    };
    let current = |id: &str| store::shared_session_row(id).unwrap().unwrap();
    let job = load();
    assert_eq!(job.items[0].stage, Stage::WaitingForIdle);
    assert_eq!(runtime(&busy.cutex_session_id, |r| r.stops), 0);
    assert_eq!(job.items[1].stage, Stage::Failed);
    assert_eq!(job.items[2].stage, Stage::Complete);
    assert_eq!(job.items[3].stage, Stage::Complete);
    assert!(!job.items[3].restore_online);
    runtime(&stopped.cutex_session_id, |r| {
        assert!(r.stops == 1 && !r.online && r.launches.is_empty())
    });
    assert_eq!(current(&fails.cutex_session_id).cwd, fails.cwd);
    assert!(current(&fails.cutex_session_id)
        .workspace_migration_id
        .is_none());
    runtime(&fails.cutex_session_id, |r| {
        assert!(r.online);
        assert_eq!(
            r.launches.as_slice(),
            &[(
                fails.app_server_thread_id().unwrap().into(),
                fails.cwd.clone(),
                None
            )]
        );
    });
    runtime(&offline.cutex_session_id, |r| {
        assert!(!r.online && r.launches.is_empty())
    });
    assert_ne!(current(&offline.cutex_session_id).cwd, offline.cwd);

    runtime(&busy.cutex_session_id, |r| r.busy = false);
    for _ in 0..12 {
        if !worker::drain(&home, &rt).unwrap() {
            break;
        }
    }
    let done = load();
    assert_eq!(done.items[0].stage, Stage::Complete);
    let moved = current(&busy.cutex_session_id);
    assert_ne!(moved.cwd, busy.cwd);
    assert_eq!(moved.app_server_thread_id(), busy.app_server_thread_id());
    assert!(moved.runtime_temp_root_id.is_some());
    assert!(moved.workspace_migration_id.is_none());
    assert!(directories::workspace_source(&home, Path::new(&moved.cwd)).is_ok());
    let with_separator = format!("{}{}", moved.cwd, std::path::MAIN_SEPARATOR);
    assert!(directories::workspace_source(&home, Path::new(&with_separator)).is_ok());
    runtime(&busy.cutex_session_id, |r| {
        assert_eq!(r.stops, 1);
        assert_eq!(
            r.launches.as_slice(),
            &[(
                busy.app_server_thread_id().unwrap().into(),
                moved.cwd.clone(),
                moved.runtime_temp_root_id.clone()
            )]
        );
    });
    for original in [old_busy, old_fails, old_offline, old_stopped] {
        assert_eq!(
            std::fs::read(original.join("content")).unwrap(),
            b"workspace fixture"
        );
    }
    assert_eq!(
        std::fs::read(Path::new(&moved.cwd).join("content")).unwrap(),
        b"workspace fixture"
    );
    assert_eq!(start(&home, input).unwrap(), progress(&done));
    let (cancelled, old_cancelled) = seeded(&home, "20261210-00000005");
    let input = confirm(&home, &[&cancelled.cutex_session_id]);
    let job_id = input.request_id;
    start(&home, input).unwrap();
    records::write(&cancel_path(&home, job_id), &true).unwrap();
    worker::drain(&home, &rt).unwrap();
    let job: Job = records::read(&job_path(&home, job_id)).unwrap().unwrap();
    assert_eq!(
        job.items[0].reason_code.as_deref(),
        Some("workspace_migration_cancelled")
    );
    assert!(old_cancelled.join("content").is_file());
    assert!(current(&cancelled.cutex_session_id)
        .workspace_migration_id
        .is_none());
    drop(selection);
    let _ = std::fs::remove_dir_all(parent);
}

#[test]
fn workspace_migrations_stream_large_files_and_refuse_linked_entries() {
    let root = std::env::temp_dir().join(format!("workspace-copy-{}", Uuid::new_v4()));
    std::fs::create_dir(&root).unwrap();
    struct Temp(PathBuf);
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _temp = Temp(root.clone());
    let source = root.join("source");
    let target = root.join("target");
    files::create_archive_directory(&source).unwrap();
    files::create_archive_directory(&target).unwrap();
    let large = std::fs::File::create(source.join("large")).unwrap();
    large.set_len(64 * 1024 * 1024).unwrap();
    drop(large);
    let from = files::pin_archive_directory(&source).unwrap().identity;
    let to = files::pin_archive_directory(&target).unwrap().identity;
    let size = workspace_copy::measure(&source, from).unwrap();
    assert_eq!((size.files, size.bytes), (1, 64 * 1024 * 1024));
    workspace_copy::copy_verified(&source, from, &target, to, &mut || Ok(())).unwrap();
    assert_eq!(
        std::fs::metadata(target.join("large")).unwrap().len(),
        size.bytes
    );
    workspace_copy::verify_copy(&source, from, &target, to, &mut || Ok(())).unwrap();
    std::fs::write(target.join("large"), b"changed after a staged copy").unwrap();
    assert!(workspace_copy::verify_copy(&source, from, &target, to, &mut || Ok(())).is_err());
    let interrupted = root.join("interrupted");
    files::create_archive_directory(&interrupted).unwrap();
    let identity = files::pin_archive_directory(&interrupted).unwrap().identity;
    let mut checks = 0;
    let result = workspace_copy::copy_verified(&source, from, &interrupted, identity, &mut || {
        checks += 1;
        ensure!(checks < 4, "fixture copy cancelled");
        Ok(())
    });
    assert_eq!(result.unwrap_err().to_string(), "fixture copy cancelled");
    let bytes = std::fs::metadata(interrupted.join("large")).unwrap().len();
    assert!(bytes > 0 && bytes < size.bytes);
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&target, source.join("external")).unwrap();
        assert!(workspace_copy::measure(&source, from).is_err());
        let second = root.join("empty");
        files::create_archive_directory(&second).unwrap();
        assert!(workspace_copy::copy_verified(
            &source,
            from,
            &second,
            files::pin_archive_directory(&second).unwrap().identity,
            &mut || Ok(()),
        )
        .is_err());
        assert!(target.join("large").is_file());
    }
}

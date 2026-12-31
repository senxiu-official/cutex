use super::*;
use crate::role_revision::sha256_bytes;
use std::fs;

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        // Another fixture may temporarily point TMPDIR inside its own disposable HOME.
        let _guard = crate::config::paths::test_home_env_lock();
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        fs::create_dir(&root).unwrap();
        Self(root.canonicalize().unwrap())
    }

    fn record(&self, name: &str) -> CutexSessionRecord {
        CutexSessionRecord::new(
            name.into(),
            Some("saved-thread".into()),
            "local".into(),
            self.0.display().to_string(),
            Some("profile".into()),
        )
        .unwrap()
    }

    fn file(&self, name: &str) -> VerifiedFile {
        let path = self.0.join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, name).unwrap();
        VerifiedFile {
            path,
            sha256: sha256_bytes(name.as_bytes()),
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn order_and_restart_are_immaterial_but_permissions_and_threads_are_bound() {
    let f = Fixture::new();
    let (mut a, b) = (f.record("a"), f.record("b"));
    let original = fingerprint(&[a.clone(), b.clone()], None).unwrap();
    assert_eq!(original.len(), 64);
    a.runtime_pid = Some(123);
    a.revision += 1;
    let compare = |a: &CutexSessionRecord| fingerprint(&[b.clone(), a.clone()], None).unwrap();
    assert_eq!(original, compare(&a));
    a.approval_policy = Some("never".into());
    assert_ne!(original, compare(&a));
    a.approval_policy = None;
    a.codex_session_id = Some("different-thread".into());
    assert_ne!(original, compare(&a));
    assert!(fingerprint(&[a.clone(), a], None).is_err());
}

#[test]
fn job_checks_binaries_without_connecting_or_opening_secrets() {
    let f = Fixture::new();
    let mut job = JobMcpDescriptor {
        version: 1,
        adapter: f.file("adapter"),
        launcher: f.file("launcher"),
        endpoint: f.0.join("socket"),
        api_token_file: f.0.join("unreadable"),
        grant_key_file: f.0.join("absent"),
        daemon_pid: 1,
        daemon_start_ticks: 90,
    };
    let earlier = fingerprint(&[], Some(&job)).unwrap();
    job.daemon_pid += 1;
    job.daemon_start_ticks += 2;
    assert_eq!(earlier, fingerprint(&[], Some(&job)).unwrap());
    fs::rename(&job.adapter.path, f.0.join("original")).unwrap();
    fs::write(&job.adapter.path, b"adapter").unwrap();
    assert_ne!(earlier, fingerprint(&[], Some(&job)).unwrap());
    fs::write(&job.launcher.path, b"replaced").unwrap();
    assert!(fingerprint(&[], Some(&job)).is_err());
}

#[test]
fn frozen_bundle_rejects_changed_facade_and_missing_home_without_loading_defaults() {
    let f = Fixture::new();
    let bundle = StockBundle {
        version: 4,
        upstream_commit: "fixture".into(),
        native_patch_commit: None,
        executable: f.file("server"),
        cli: Some(f.file("cli")),
        code_mode_host: f.file("host"),
        facade: f.file("facade"),
        schema: f.file("schema"),
        shared_config: f.file("mutable"),
        launch_config_sha256: None,
    };
    fs::remove_file(&bundle.shared_config.path).unwrap();
    let bytes = serde_json::to_vec(&bundle).unwrap();
    let path = f.0.join("manifest");
    fs::write(&path, &bytes).unwrap();
    let mut row = f.record("native");
    let home = f.0.join("private");
    fs::create_dir(&home).unwrap();
    row.explicit_launch = Some(crate::agent_management::ExplicitLaunchContract {
        version: 4,
        migration_action_id: None,
        native_id: uuid::Uuid::new_v4().to_string(),
        native_home: home.clone(),
        bundle_manifest: path,
        bundle_sha256: sha256_bytes(&bytes),
    });
    let check = || fingerprint(std::slice::from_ref(&row), None);
    let initial = check().unwrap();
    f.file("new-default");
    assert_eq!(initial, check().unwrap());
    fs::write(bundle.facade.path, "forged").unwrap();
    assert!(check().is_err());
    f.file("facade");
    fs::remove_dir(home).unwrap();
    assert!(check().is_err());
}

#[cfg(unix)]
#[test]
fn alias_retarget_and_same_length_content_changes_are_detected() {
    let f = Fixture::new();
    let alias = f.0.join("python");
    let first = f.file("one");
    let second = f.file("two");
    fs::write(&second.path, "one").unwrap();
    std::os::unix::fs::symlink(&first.path, &alias).unwrap();
    let sample = || {
        let mut inventory = Inventory::default();
        serde_json::to_vec(inventory.capture(&alias, false).unwrap()).unwrap()
    };
    let before = sample();
    fs::remove_file(&alias).unwrap();
    std::os::unix::fs::symlink(&second.path, &alias).unwrap();
    let after = sample();
    assert_ne!(before, after);
    fs::write(second.path, "two").unwrap();
    assert_ne!(after, sample());
}

#[test]
fn isolated_home_never_initializes_or_follows_missing_or_corrupt_stores() {
    let f = Fixture::new();
    assert_eq!(
        fingerprint_for_home(&f.0).unwrap(),
        fingerprint(&[], None).unwrap()
    );
    assert_eq!(fs::read_dir(&f.0).unwrap().count(), 0);
    let legacy = f.0.join("cutex-sessions.json");
    let record = f.record("existing");
    let json = serde_json::json!({"sessions":{"existing":&record}});
    fs::write(&legacy, json.to_string()).unwrap();
    let expected = fingerprint(&[record], None).unwrap();
    assert_eq!(fingerprint_for_home(&f.0).unwrap(), expected);
    preflight_for_home(&f.0).unwrap();
    let defaults = f.0.join("runtime/light");
    fs::create_dir_all(&defaults).unwrap();
    fs::write(defaults.join("deployment.json"), "unrelated").unwrap();
    assert_eq!(fingerprint_for_home(&f.0).unwrap(), expected);
    fs::write(&legacy, "private-fixture").unwrap();
    let error = fingerprint_for_home(&f.0).unwrap_err();
    assert!(!format!("{error:#}").contains("private-fixture"));
    fs::write(
        &legacy,
        r#"{"cutexSessionStore":"migrated-to-sqlite","sessions":"missing"}"#,
    )
    .unwrap();
    assert!(fingerprint_for_home(&f.0).is_err());
    fs::remove_file(&legacy).unwrap();
    fs::write(f.0.join("cutex-sessions.sqlite3-wal"), "incomplete").unwrap();
    assert!(fingerprint_for_home(&f.0).is_err());
    #[cfg(unix)]
    {
        let other = Fixture::new();
        std::os::unix::fs::symlink(&other.0, f.0.join("other")).unwrap();
        assert!(fingerprint_for_home(&f.0.join("other")).is_err());
    }
}

#[test]
fn sqlite_pages_preserve_all_bindings_and_validate_the_last_page() {
    let f = Fixture::new();
    let mut db = rusqlite::Connection::open(f.0.join("cutex-sessions.sqlite3")).unwrap();
    db.execute_batch(
        "PRAGMA user_version=1;
         CREATE TABLE sessions(key TEXT PRIMARY KEY, cutex_session_id TEXT, record_json TEXT);
         CREATE TABLE receipts(map TEXT, key TEXT, json TEXT);",
    )
    .unwrap();
    let budget = crate::store::PageBudget::LIST_DEFAULT;
    let tx = db.transaction().unwrap();
    let mut records = Vec::new();
    for i in 0..=budget.max_rows {
        let id = format!("saved-{i}");
        let mut record = f.record(&id);
        let rowid = if i == 0 {
            record.codex_session_id = Some("x".repeat(budget.max_bytes + 1));
            i64::MIN
        } else if i == budget.max_rows {
            i64::MAX
        } else {
            i as i64
        };
        let key = if i == 0 { "" } else { &id };
        tx.execute(
            "INSERT INTO sessions(rowid,key,cutex_session_id,record_json) VALUES (?1,?2,?3,?4)",
            (rowid, key, &id, serde_json::to_string(&record).unwrap()),
        )
        .unwrap();
        records.push(record);
    }
    tx.commit().unwrap();
    drop(db);
    assert_eq!(
        fingerprint_for_home(&f.0).unwrap(),
        fingerprint(&records, None).unwrap()
    );
    let path = f.0.join("cutex-sessions.sqlite3");
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute(
            "UPDATE sessions SET cutex_session_id='bad' WHERE rowid=?1",
            [i64::MAX],
        )
        .unwrap();
    assert!(fingerprint_for_home(&f.0).is_err());
    assert!(preflight_for_home(&f.0)
        .unwrap_err()
        .to_string()
        .contains("session bad"));
    rusqlite::Connection::open(path)
        .unwrap()
        .execute(
            "UPDATE sessions SET cutex_session_id='saved-0', record_json=?1 WHERE rowid=?2",
            (serde_json::to_string(&records[0]).unwrap(), i64::MAX),
        )
        .unwrap();
    assert!(fingerprint_for_home(&f.0).is_err());
}

#[test]
fn sqlite_includes_committed_wal_and_preserves_closed_store() {
    let f = Fixture::new();
    let record = f.record("saved");
    let path = f.0.join("cutex-sessions.sqlite3");
    let wal = f.0.join("cutex-sessions.sqlite3-wal");
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch(
        "PRAGMA journal_mode=WAL; PRAGMA user_version=1;
        CREATE TABLE sessions(cutex_session_id TEXT, record_json TEXT);
        CREATE TABLE receipts(map TEXT, key TEXT, json TEXT);
        PRAGMA wal_checkpoint(TRUNCATE);",
    )
    .unwrap();
    db.execute(
        "INSERT INTO sessions VALUES ('saved', ?1)",
        [serde_json::to_string(&record).unwrap()],
    )
    .unwrap();
    let expected = fingerprint(&[record], None).unwrap();
    let before = fs::read(&wal).unwrap();
    preflight_for_home(&f.0).unwrap();
    assert_eq!(fingerprint_for_home(&f.0).unwrap(), expected);
    assert_eq!(fs::read(&wal).unwrap(), before);
    drop(db);
    assert!(!wal.exists());
    let before = fs::read(&path).unwrap();
    assert_eq!(fingerprint_for_home(&f.0).unwrap(), expected);
    assert_eq!(fs::read(&path).unwrap(), before);
    assert!(!wal.exists());
    fs::write(&path, b"bad database").unwrap();
    assert!(fingerprint_for_home(&f.0).is_err());
}

#[test]
fn claude_binds_home_and_pending_adapter_but_never_reads_login_files() {
    use crate::runtime::claude::ClaudeDeployment;
    use crate::runtime::claude_pin::{PendingPin, PENDING_FILE};
    let f = Fixture::new();
    let mut record = f.record("claude");
    let deployment = ClaudeDeployment {
        python: f.file("python").path,
        claude_cli: f.file("claude").path,
        tui_binary: f.file("tui").path,
        claude_home: f.0.join("account"),
        adapter_source: f.0.clone(),
    };
    fs::create_dir(&deployment.claude_home).unwrap();
    f.file("src/cute_claude/__main__.py");
    f.file("scripts/connect_tui.py");
    record.claude_session = Some(
        serde_json::from_value(serde_json::json!({
            "thread_id":"a", "state_dir":f.0, "model":"model", "deployment":&deployment,
        }))
        .unwrap(),
    );
    let snapshot = || fingerprint(std::slice::from_ref(&record), None);
    let other = Fixture::new();
    let store = serde_json::json!({"sessions":{"claude": &record}});
    fs::write(other.0.join("cutex-sessions.json"), store.to_string()).unwrap();
    assert!(fingerprint_for_home(&other.0).is_err());
    fs::write(f.0.join("cutex-sessions.json"), store.to_string()).unwrap();
    assert_eq!(fingerprint_for_home(&f.0).unwrap(), snapshot().unwrap());
    let current = snapshot().unwrap();
    fs::write(deployment.claude_home.join("mutable"), b"account data").unwrap();
    assert_eq!(snapshot().unwrap(), current);
    let pending = PendingPin {
        previous: deployment.clone(),
        deployment: ClaudeDeployment {
            python: f.file("next").path,
            ..deployment.clone()
        },
        requested_at: "test".into(),
    };
    fs::write(
        f.0.join(PENDING_FILE),
        serde_json::to_vec(&pending).unwrap(),
    )
    .unwrap();
    let deferred = snapshot().unwrap();
    assert_ne!(current, deferred);
    fs::write(&pending.deployment.python, "diff").unwrap();
    assert_ne!(deferred, snapshot().unwrap());
    fs::rename(&deployment.claude_home, f.0.join("offline")).unwrap();
    assert!(snapshot().is_err());
}

#[test]
fn acp_flavor_version_and_interpreter_are_frozen_separately_from_the_patch() {
    use crate::runtime::dsh::AcpFlavor;
    let f = Fixture::new();
    let mut row = f.record("acp");
    row.dsh_session = Some(
        serde_json::from_value(serde_json::json!({
            "thread_id":"saved", "state_dir": f.0, "node":f.file("node").path,
            "adapter":f.file("adapter.mjs").path, "dsh_cli": f.file("bin").path,
            "patch":f.0.join("absent-config"), "install_root": f.0,
            "deployment_version":"dsh-r1", "spike": false
        }))
        .unwrap(),
    );
    let snapshot = |r: &CutexSessionRecord| fingerprint(std::slice::from_ref(r), None);
    let dsh = snapshot(&row).unwrap();
    row.dsh_session.as_mut().unwrap().deployment_version = "r2".into();
    let r2 = snapshot(&row).unwrap();
    assert_ne!(r2, dsh);
    row.dsh_session.as_mut().unwrap().flavor = AcpFlavor::Kimi;
    let kimi = snapshot(&row).unwrap();
    assert_ne!(kimi, r2);
    row.dsh_session.as_mut().unwrap().flavor = AcpFlavor::Antigravity;
    let agy = snapshot(&row).unwrap();
    assert_ne!(agy, kimi);
    fs::write(f.0.join("node"), b"swap").unwrap();
    assert_ne!(agy, snapshot(&row).unwrap());
}

fn live_dsh_adapter(
    f: &Fixture,
    pid: u32,
    started_at: chrono::DateTime<chrono::Utc>,
    node: PathBuf,
) -> CutexSessionRecord {
    use crate::session::model::CutexSessionRuntimeBackend as Backend;
    let state = f.0.join("runtime/dsh/adapter");
    let endpoint = f.0.join("runtime/app-server/adapter");
    fs::create_dir_all(state.join("home")).unwrap();
    fs::create_dir_all(&endpoint).unwrap();
    let mut row = f.record("adapter");
    row.runtime_pid = Some(pid);
    row.runtime_backend = Backend::Dsh;
    row.dsh_session = Some(
        serde_json::from_value(serde_json::json!({
            "thread_id":"saved", "state_dir": state, "node":node,
            "adapter":f.file("adapter.mjs").path, "dsh_cli": f.file("bin").path,
            "patch":state.join("patch"), "install_root": f.0, "spike": false
        }))
        .unwrap(),
    );
    row.app_server_runtime = Some(
        serde_json::from_value(serde_json::json!({
            "transport":"loopback_web_socket", "endpoint":"unused", "pid":pid,
            "runtime_dir":endpoint, "diagnostic_journal_path":state.join("diagnostics.jsonl"),
            "schema_version":"dsh-acp-v1","schema_sha256":"fixture",
            "started_at":started_at.to_rfc3339(),
        }))
        .unwrap(),
    );
    row
}

#[cfg(any(target_os = "linux", target_os = "macos", windows))]
#[test]
fn managed_spawn_stamp_allows_preflight_but_not_a_live_writer_after_stop() {
    use crate::session::model::CutexSessionRuntimeBackend as Backend;
    let f = Fixture::new();
    let pid = std::process::id();
    let created = crate::platform::process::process_started_at(pid).unwrap();
    // A deterministic post-spawn stamp, independent of test runner uptime.
    let mut row = live_dsh_adapter(
        &f,
        pid,
        created + chrono::Duration::milliseconds(559),
        std::env::current_exe().unwrap(),
    );
    row.runtime_backend = Backend::Kimi;
    row.dsh_session.as_mut().unwrap().flavor = crate::runtime::dsh::AcpFlavor::Kimi;
    fs::write(
        f.0.join("cutex-sessions.json"),
        serde_json::json!({"sessions":{"adapter":row}}).to_string(),
    )
    .unwrap();
    preflight_for_home(&f.0).unwrap();
    let error = require_stopped_writers(&f.0).unwrap_err();
    assert!(error.to_string().contains("runtime writer still active or unverified"));
    let error = writers::inspect_with(
        Some(&[]),
        &row,
        |_| Some(true),
        |_| Ok(created),
        |_| panic!("a live managed writer must be rejected before reading its image"),
    )
    .unwrap_err();
    assert_eq!(error.to_string(), "runtime may write managed state");

    #[cfg(target_os = "linux")]
    {
        row.app_server_runtime.as_mut().unwrap().started_at =
            (created + chrono::Duration::seconds(300)).to_rfc3339();
        let error = writers::preflight(&[row]).unwrap_err().to_string();
        assert!(error.contains("possible system clock adjustment or PID reuse"));
    }
}

#[test]
fn managed_spawn_window_includes_both_edges_and_still_checks_the_image() {
    use crate::session::boot_fence::{SPAWN_WINDOW_SECS, START_TOLERANCE_SECS};
    let f = Fixture::new();
    let stamp = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();
    let row = live_dsh_adapter(&f, 55, stamp, f.file("node").path);
    for seconds in [-SPAWN_WINDOW_SECS, -1, 1, START_TOLERANCE_SECS] {
        let actual = stamp + chrono::Duration::seconds(seconds);
        let mut read = false;
        let result = writers::inspect_with(
            Some(&[]),
            &row,
            |_| Some(true),
            |_| Ok(actual),
            |_| {
                read = true;
                anyhow::bail!("image unavailable")
            },
        );
        assert!(read && result.is_err());
    }
}

#[test]
fn clock_step_before_or_during_image_check_is_not_proof_of_exit_on_linux() {
    let f = Fixture::new();
    let node = f.file("node").path;
    let started = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();
    let row = live_dsh_adapter(&f, 55, started, node.clone());
    use crate::session::boot_fence::{SPAWN_WINDOW_SECS, START_TOLERANCE_SECS};
    for seconds in [-SPAWN_WINDOW_SECS - 1, START_TOLERANCE_SECS + 1] {
        let shifted = started + chrono::Duration::seconds(seconds);
        for (first, second) in [(shifted, None), (started, Some(shifted))] {
            let mut samples = [Some(first), second].into_iter().flatten();
            let mut image_read = false;
            let result = writers::inspect_with(
                Some(&[]),
                &row,
                |_| Some(true),
                |_| Ok(samples.next().expect("unexpected process identity read")),
                |_| {
                    image_read = true;
                    Ok(node.clone())
                },
            );
            assert_eq!(image_read, second.is_some());
            assert!(samples.next().is_none());
            assert_eq!(result.is_err(), cfg!(target_os = "linux"));
        }
    }
}

#[test]
fn unavailable_start_time_or_image_cannot_prove_writer_exit() {
    let f = Fixture::new();
    let started = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();
    let node = f.file("node").path;
    let row = live_dsh_adapter(&f, 55, started, node.clone());
    for failed_sample in [Some(1), Some(2), None] {
        let mut reads = 0;
        let result = writers::inspect_with(
            Some(&[]),
            &row,
            |_| Some(true),
            |_| {
                reads += 1;
                ensure!(Some(reads) != failed_sample, "start time unavailable");
                Ok(started)
            },
            |_| {
                ensure!(failed_sample.is_some(), "image unavailable");
                Ok(node.clone())
            },
        );
        assert!(result.is_err());
        assert_eq!(reads, failed_sample.unwrap_or(2));
    }
}

#[cfg(any(target_os = "linux", target_os = "macos", windows))]
#[test]
fn offline_gate_requires_identity_and_output_separation_for_live_adapters() {
    use crate::session::model::CutexSessionRuntimeBackend as Backend;
    let f = Fixture::new();
    let path = f.0.join("cutex-sessions.json");
    let endpoint = f.0.join("runtime/app-server/adapter");
    let pid = std::process::id();
    let mut row = live_dsh_adapter(
        &f,
        pid,
        crate::platform::process::process_started_at(pid).unwrap(),
        std::env::current_exe().unwrap(),
    );
    let check = |row: &CutexSessionRecord| {
        fs::write(
            &path,
            serde_json::json!({"sessions":{"adapter":row}}).to_string(),
        )
        .unwrap();
        require_stopped_writers(&f.0)
    };
    assert!(check(&row).is_ok());
    row.app_server_launch_claim_id = Some("not-ready".into());
    assert!(check(&row).is_err());
    assert!(preflight_for_home(&f.0)
        .unwrap_err()
        .to_string()
        .contains("adapter"));
    row.app_server_launch_claim_id = None;
    #[cfg(unix)]
    {
        let state = &row.dsh_session.as_ref().unwrap().state_dir;
        let alias = f.0.join("profiles");
        std::os::unix::fs::symlink(state, &alias).unwrap();
        assert!(check(&row).is_err());
        fs::remove_file(alias).unwrap();
    }
    row.runtime_backend = Backend::Kimi;
    row.dsh_session.as_mut().unwrap().flavor = crate::runtime::dsh::AcpFlavor::Kimi;
    assert!(check(&row).is_err());
    assert!(
        preflight_for_home(&f.0).is_ok(),
        "a managed adapter can still be running before stop"
    );
    row.runtime_backend = Backend::Dsh;
    row.dsh_session.as_mut().unwrap().flavor = crate::runtime::dsh::AcpFlavor::Dsh;
    let managed = f.0.join("runtime/claude");
    fs::create_dir_all(&managed).unwrap();
    row.app_server_runtime.as_mut().unwrap().runtime_dir = managed.display().to_string();
    assert!(check(&row).is_err());
    row.app_server_runtime.as_mut().unwrap().runtime_dir = endpoint.display().to_string();
    row.app_server_runtime.as_mut().unwrap().started_at = "unknown".into();
    assert!(check(&row).is_err());
    assert!(preflight_for_home(&f.0).is_err());
    row.app_server_runtime.as_mut().unwrap().started_at = "2000-01-01T00:00:00Z".into();
    row.runtime_backend = Backend::Kimi;
    row.dsh_session.as_mut().unwrap().flavor = crate::runtime::dsh::AcpFlavor::Kimi;
    // A different wall time alone proves reuse only on fixed-start platforms.
    assert_eq!(check(&row).is_err(), cfg!(target_os = "linux"));
    assert_eq!(preflight_for_home(&f.0).is_err(), cfg!(target_os = "linux"));
    row.app_server_launch_claim_id = Some("unpublished".into());
    assert!(
        check(&row).is_err(),
        "reuse cannot discharge a separate claim"
    );
}

#[test]
fn deleted_worktrees_are_bound_as_missing_for_current_and_retired_sessions() {
    use crate::session::model::CutexSessionArchiveState;
    let f = Fixture::new();
    let external = Fixture::new();
    let cwd = external.0.join("gone");
    let managed = external.0.join("managed");
    let mut live = f.record("current");
    live.cwd = cwd.display().to_string();
    let mut retired = f.record("retired");
    retired.archive_state = CutexSessionArchiveState::Retired;
    retired.cwd = cwd.display().to_string();
    retired.managed_cwd = Some(managed.display().to_string());
    let bytes = serde_json::to_vec(&serde_json::json!({
        "sessions": {"current": live, "retired": retired}
    }))
    .unwrap();
    let store = f.0.join("cutex-sessions.json");
    fs::write(&store, &bytes).unwrap();
    let missing = fingerprint_for_home(&f.0).unwrap();
    preflight_for_home(&f.0).unwrap();
    require_stopped_writers(&f.0).unwrap();
    assert!(!cwd.exists() && !managed.exists());
    assert_eq!(fs::read(store).unwrap(), bytes);
    fs::create_dir(&managed).unwrap();
    let partial = fingerprint_for_home(&f.0).unwrap();
    assert_ne!(partial, missing);
    fs::create_dir(&cwd).unwrap();
    assert_ne!(fingerprint_for_home(&f.0).unwrap(), partial);
    fs::remove_dir(&cwd).unwrap();
    fs::remove_dir(&managed).unwrap();
    assert_eq!(fingerprint_for_home(&f.0).unwrap(), missing);
    fs::write(&managed, "not a directory").unwrap();
    let error = preflight_for_home(&f.0).unwrap_err();
    assert!(error.to_string().contains("retired"));
    assert!(!format!("{error:#}").contains(external.0.to_str().unwrap()));
}

#[test]
fn absent_directory_must_remain_absent_during_inventory() {
    let f = Fixture::new();
    let mut inventory = Inventory::default();
    inventory.session = "owner".into();
    let path = f.0.join("worktree");
    assert!(!inventory.optional_directory(&path).unwrap());
    fs::create_dir(&path).unwrap();
    assert!(inventory
        .recheck()
        .unwrap_err()
        .to_string()
        .contains("owner"));
}

#[test]
fn missing_offline_state_cannot_hide_foreign_state_or_required_pins() {
    let f = Fixture::new();
    let foreign = Fixture::new();
    let mut row = f.record("acp-old");
    let state = f.0.join("runtime/dsh/gone");
    let adapter = f.file("adapter.mjs").path;
    row.dsh_session = Some(
        serde_json::from_value(serde_json::json!({
            "thread_id":"saved", "state_dir": state, "node":f.file("node").path,
            "adapter":adapter, "dsh_cli": f.file("bin").path,
            "patch":f.0.join("absent-config"), "install_root": f.0,
            "deployment_version":"dsh-r1", "spike": false
        }))
        .unwrap(),
    );
    let write = |row: &CutexSessionRecord| {
        fs::write(
            f.0.join("cutex-sessions.json"),
            serde_json::json!({"sessions":{"acp-old":row}}).to_string(),
        )
        .unwrap();
    };
    write(&row);
    let absent = fingerprint_for_home(&f.0).unwrap();
    preflight_for_home(&f.0).unwrap();
    assert!(!state.exists());
    row.app_server_launch_claim_id = Some("claim".into());
    write(&row);
    assert!(require_stopped_writers(&f.0).is_err());
    assert!(fingerprint_for_home(&f.0).is_err());
    row.app_server_launch_claim_id = None;
    row.dsh_session.as_mut().unwrap().state_dir = foreign.0.join("absent");
    write(&row);
    assert!(fingerprint_for_home(&f.0)
        .unwrap_err()
        .to_string()
        .contains("acp-old"));
    #[cfg(unix)]
    {
        let alias = f.0.join("redirect");
        std::os::unix::fs::symlink(&foreign.0, &alias).unwrap();
        row.dsh_session.as_mut().unwrap().state_dir = alias.join("missing");
        write(&row);
        assert!(preflight_for_home(&f.0).is_err());
    }
    row.dsh_session.as_mut().unwrap().state_dir = state.clone();
    write(&row);
    fs::create_dir_all(&state).unwrap();
    assert_ne!(fingerprint_for_home(&f.0).unwrap(), absent);
    fs::remove_dir(&state).unwrap();
    fs::remove_file(adapter).unwrap();
    let error = preflight_for_home(&f.0).unwrap_err();
    assert!(error.to_string().contains("acp-old"));
    assert!(!format!("{error:#}").contains("adapter.mjs"));
}

#[test]
fn preflight_reports_the_bad_row_without_exposing_the_record() {
    let f = Fixture::new();
    let path = f.0.join("cutex-sessions.json");
    fs::write(
        &path,
        r#"{"sessions":{"cutex.test":{"bad":"sensitive-path"}}}"#,
    )
    .unwrap();
    let error = preflight_for_home(&f.0).unwrap_err();
    assert!(error.to_string().contains("cutex.test"));
    assert!(!format!("{error:#}").contains("sensitive-path"));
    fs::write(&path, r#"{"sessions":{"/private/path":{}}}"#).unwrap();
    let error = fingerprint_for_home(&f.0).unwrap_err();
    assert!(!format!("{error:#}").contains("/private/path"));
}

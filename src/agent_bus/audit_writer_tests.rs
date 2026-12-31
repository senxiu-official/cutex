use super::tests::{small, temp_dir};
use super::*;
use std::os::unix::fs::{symlink, PermissionsExt};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn wait_for_preopen(path: &Path) {
    let end = Instant::now() + Duration::from_secs(10);
    while !path.exists() && Instant::now() < end {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(path.metadata().unwrap().len(), 0);
}

#[test]
fn process_rotation_during_preopen_never_redirects_acknowledged_records() {
    const CHILD: &str = "CUTEX_TEST_AUDIT_PREOPEN_CHILD";
    if let Some(root) = crate::config::env::var_os(CHILD) {
        let dir = PathBuf::from(root);
        assert!(dir.starts_with(std::env::temp_dir()));
        let dispatcher = Dispatcher::start(AuditLog::new(dir, small(2, false))).unwrap();
        for n in 0..64 {
            submit(&dispatcher, move |log| {
                log.append(&serde_json::json!({"n":n}))
            })
            .unwrap();
        }
        return;
    }
    let dir = temp_dir("preopen");
    let seed = AuditLog::new(dir.clone(), small(2, false));
    let live = seed.live_path();
    let old = dir.join("previous");
    let lock = seed.open_rotation_lock().unwrap();
    FileExt::lock_exclusive(&lock).unwrap();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("::process_rotation_during_preopen_never_redirects_acknowledged_records")
        .env_remove(crate::config::env::current_name(CHILD).as_ref())
        .env(CHILD, &dir)
        .spawn()
        .unwrap();
    wait_for_preopen(&live);
    fs::rename(&live, &old).unwrap();
    seed.open_live().unwrap().write_all(b"{}\n").unwrap();
    drop(lock);
    assert!(child.wait().unwrap().success());
    assert!(fs::read(&old).unwrap().is_empty());
    let mut expected = String::from("{}\n");
    for n in 0..64 {
        expected.push_str(&format!("{{\"n\":{n}}}\n"));
    }
    assert_eq!(fs::read_to_string(&live).unwrap(), expected);
    for path in [live, dir.join(AUDIT_LOCK_NAME)] {
        assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    }
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn blocked_writer_releases_dispatch_mutex_and_rejects_changed_lock() {
    let dir = temp_dir("changed-lock");
    let log = AuditLog::new(dir.clone(), small(2, false));
    let lock = log.open_rotation_lock().unwrap();
    let live = log.live_path();
    FileExt::lock_exclusive(&lock).unwrap();
    let dispatcher = Arc::new(Dispatcher::start(log).unwrap());
    let sender = dispatcher.clone();
    let child = std::thread::spawn(move || submit(&sender, |log| log.append(&Value::Null)));
    wait_for_preopen(&live);
    // The caller waits for completion without excluding configuration.
    dispatcher.try_lock().unwrap().settings = small(4, false);
    assert!(!child.is_finished());
    fs::rename(dir.join(AUDIT_LOCK_NAME), dir.join("old-lock")).unwrap();
    drop(lock);
    assert!(child.join().unwrap().is_err());
    assert_eq!(live.metadata().unwrap().len(), 0);
    submit(&dispatcher, |log| {
        assert_eq!(log.settings.keep_files, 4);
        log.append(&Value::Null)
    })
    .unwrap();
    assert_eq!(fs::read(&live).unwrap(), b"null\n");
    drop(dispatcher);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn rejected_live_file_preserves_poll_retry_and_cached_lock_is_revalidated() {
    let dir = temp_dir("bad-live");
    let log = AuditLog::new(dir.clone(), small(2, false));
    let live = log.live_path();
    let other = dir.join("other");
    let lock = dir.join(AUDIT_LOCK_NAME);
    let dispatcher = Dispatcher::start(log).unwrap();
    let poll = || {
        submit(&dispatcher, |log| {
            log.record_poll("id", "test", false, &["m".into()], 10)
        })
    };
    fs::write(&other, b"private").unwrap();
    fs::set_permissions(&other, fs::Permissions::from_mode(0o600)).unwrap();
    symlink(&other, &live).unwrap();
    assert!(poll().is_err());
    fs::remove_file(&live).unwrap();
    fs::hard_link(&other, &live).unwrap();
    assert!(poll().is_err());
    fs::remove_file(&live).unwrap();
    assert_eq!(fs::read(&other).unwrap(), b"private");
    fs::write(&live, b"").unwrap();
    fs::set_permissions(&live, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(poll().is_err());
    fs::set_permissions(&live, fs::Permissions::from_mode(0o600)).unwrap();
    assert!(poll().unwrap());
    assert!(!poll().unwrap());
    fs::rename(&lock, dir.join("old-lock")).unwrap();
    symlink(&other, &lock).unwrap();
    assert!(submit(&dispatcher, |log| log.append(&Value::Null)).is_err());
    assert_eq!(fs::read_to_string(live).unwrap().lines().count(), 1);
    drop(dispatcher);
    fs::remove_dir_all(dir).unwrap();
}

// Use a child process so the one-shot trace never changes another test's
// accounting. A complete trace must include the dispatcher, both append
// acquisitions (before and after rotation), and the exclusive rename.
#[test]
fn audit_writer_accounts_for_rotation_and_both_append_attempts() {
    const CHILD: &str = "CUTEX_TEST_AUDIT_TRACE_CHILD";
    if crate::config::env::var_os(CHILD).is_some() {
        let dir = PathBuf::from(crate::config::env::var_os("CUTEX_TEST_LOCK_TRACE_DIR").unwrap());
        crate::platform::lock_accounting::runtime::start().unwrap();
        let log = AuditLog::new(dir.clone(), small(2, false));
        log.open_live().unwrap().set_len(1 << 20).unwrap();
        let dispatcher = Dispatcher::start(log).unwrap();
        submit(&dispatcher, |log| log.append(&Value::Null)).unwrap();
        let pid = std::process::id();
        File::create_new(dir.join(format!("stop-{pid}"))).unwrap();
        let until = Instant::now() + Duration::from_secs(10);
        loop {
            let text = fs::read_to_string(dir.join(format!("{pid}.jsonl"))).unwrap();
            if text.contains("\"event\":\"end\"") && text.ends_with('\n') {
                return;
            }
            assert!(Instant::now() < until);
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    let dir = temp_dir("writer-trace");
    File::create_new(dir.join(crate::config::paths::PRIVATE_HOME_MARKER)).unwrap();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("::audit_writer_accounts_for_rotation_and_both_append_attempts")
        .env_remove(crate::config::env::current_name(CHILD).as_ref())
        .env(CHILD, "1")
        .env("HOME", &dir)
        .env_remove("TETHYS_UNE_TEST_PRIVATE_HOME").env("CUTEX_TEST_PRIVATE_HOME", &dir)
        .env_remove("TETHYS_UNE_TEST_LOCK_TRACE_DIR").env("CUTEX_TEST_LOCK_TRACE_DIR", &dir)
        .env_remove("TETHYS_UNE_TEST_LOCK_TRACE_PID").env_remove("CUTEX_TEST_LOCK_TRACE_PID")
        .spawn()
        .unwrap();
    let path = dir.join(format!("{}.jsonl", child.id()));
    assert!(child.wait().unwrap().success());
    let rows: Vec<Value> = fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let mut holds = rows
        .iter()
        .filter_map(|row| row["lock"].as_str())
        .collect::<Vec<_>>();
    holds.sort_unstable();
    assert_eq!(
        holds,
        [
            "audit_append",
            "audit_append",
            "audit_process",
            "audit_rotation"
        ]
    );
    let end = rows.last().unwrap();
    assert_eq!(end["acquired"], 4);
    assert_eq!(end["released"], 4);
    assert_eq!(end["dropped"], 0);
    fs::remove_dir_all(dir).unwrap();
}

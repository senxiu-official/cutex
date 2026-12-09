//! Test fixtures; all file operations stay in test-private roots.
pub(crate) mod waste_runtime_scale;
pub(crate) mod waste_scale;
// B-area owns this module; it is added when that companion commit integrates.

/// Run a test that uses daemon singletons in its own process and marked home.
/// The parent returns true to tell the caller that the child ran the test.
pub(crate) fn test_runs_in_private_home(name: &str) -> bool {
    use std::{path::PathBuf, process::Command};

    const CHILD: &str = "CUTEX_PRIVATE_TEST_CHILD";
    if std::env::var(CHILD).ok().as_deref() == Some(name) {
        return false;
    }
    let parent = std::env::var_os("CUTEX_TEST_PRIVATE_HOME")
        .map(PathBuf::from)
        .expect("isolated tests require a private test home");
    let root = parent.join(format!("isolated-test-{}", uuid::Uuid::new_v4()));
    crate::management::client_tokens::ensure_private_dir(&root).unwrap();
    std::fs::write(
        root.join(crate::config::paths::PRIVATE_HOME_MARKER),
        b"isolated test\n",
    )
    .unwrap();
    let executable = std::env::current_exe().unwrap();
    let listing = Command::new(&executable)
        .args(["--exact", name, "--list"])
        .output()
        .unwrap();
    assert!(
        listing.status.success()
            && String::from_utf8_lossy(&listing.stdout)
                .lines()
                .any(|line| line == format!("{name}: test")),
        "isolated test was not found: {name}"
    );
    let status = Command::new(executable)
        .args(["--exact", name, "--test-threads=1", "--nocapture"])
        .env("HOME", &root)
        .env("CUTEX_TEST_PRIVATE_HOME", &root)
        .env(CHILD, name)
        .env_remove("CUTEX_HOME")
        .status()
        .unwrap();
    std::fs::remove_dir_all(root).unwrap();
    assert!(status.success(), "isolated test failed: {name}");
    true
}

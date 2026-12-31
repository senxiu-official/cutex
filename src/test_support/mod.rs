//! Test fixtures; all file operations stay in test-private roots.
mod sqlite_fd_guard;
pub(crate) mod waste_runtime_scale;
pub(crate) mod waste_scale;
// B-area owns this module; it is added when that companion commit integrates.

/// Run a test that uses daemon singletons in its own process and marked home.
/// The parent returns true to tell the caller that the child ran the test.
pub(crate) fn test_runs_in_private_home(name: &str) -> bool {
    use std::{path::PathBuf, process::Command};

    const CHILD: &str = "CUTEX_PRIVATE_TEST_CHILD";
    if crate::config::env::var(CHILD).ok().as_deref() == Some(name) {
        return false;
    }
    // Other fixtures temporarily replace both private-home variables under
    // this lock. Release it before listing tests or waiting for the child.
    let root = {
        let _home = crate::config::paths::test_home_env_lock();
        let parent = crate::config::env::var_os("CUTEX_TEST_PRIVATE_HOME")
            .map(PathBuf::from)
            .expect("isolated tests require a private test home");
        let root = parent.join(format!("isolated-test-{}", uuid::Uuid::new_v4()));
        crate::management::client_tokens::ensure_private_dir(&root).unwrap();
        std::fs::write(
            root.join(crate::config::paths::PRIVATE_HOME_MARKER),
            b"isolated test\n",
        )
        .unwrap();
        root
    };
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
        .args(["--exact", name, "--nocapture"])
        .env("HOME", &root)
        .env_remove("TETHYS_UNE_TEST_PRIVATE_HOME").env("CUTEX_TEST_PRIVATE_HOME", &root)
        .env_remove(crate::config::env::current_name(CHILD).as_ref())
        .env(CHILD, name)
        .env_remove("TETHYS_UNE_HOME").env_remove("CUTEX_HOME")
        .status()
        .unwrap();
    std::fs::remove_dir_all(root).unwrap();
    assert!(status.success(), "isolated test failed: {name}");
    true
}

/// While the caller holds the shared test HOME lock, let pre-bridge
/// fixtures override the old marker without an inherited alias winning.
pub(crate) struct PrivateMarkerAlias(Option<std::ffi::OsString>);

impl PrivateMarkerAlias {
    pub(crate) fn suspend() -> Self {
        let key = "TETHYS_UNE_TEST_PRIVATE_HOME";
        let previous = Self(std::env::var_os(key));
        unsafe { std::env::remove_var(key) };
        previous
    }
}

impl Drop for PrivateMarkerAlias {
    fn drop(&mut self) {
        if let Some(value) = self.0.take() {
            unsafe { std::env::set_var("TETHYS_UNE_TEST_PRIVATE_HOME", value) };
        }
    }
}

/// Unix socket addresses include the entire directory prefix. TMPDIR can
/// already exceed sun_path, so create a short private root without changing
/// the process environment. The caller owns cleanup, including any journals.
#[cfg(unix)]
pub(crate) fn short_socket_test_directory() -> std::path::PathBuf {
    use std::os::unix::fs::DirBuilderExt;

    loop {
        let name = format!("cx-{}", uuid::Uuid::new_v4().simple());
        let path = std::path::Path::new("/tmp").join(name);
        // Exclusive mkdir applies permissions before any socket or file exists.
        match std::fs::DirBuilder::new().mode(0o700).create(&path) {
            Ok(()) => return path,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => panic!("create private socket test directory: {error}"),
        }
    }
}

#[cfg(unix)]
#[test]
fn socket_fixture_is_private_and_fits_the_job_service_endpoint() {
    use std::os::unix::fs::PermissionsExt;

    let first = short_socket_test_directory();
    let second = short_socket_test_directory();
    assert_ne!(first, second);
    for home in [first, second] {
        let metadata = std::fs::symlink_metadata(&home).unwrap();
        assert!(metadata.is_dir());
        assert_eq!(metadata.permissions().mode() & 0o777, 0o700);
        let endpoint = crate::components::job_service::Paths::under(&home.join(".cutex/runtime")).socket;
        assert!(endpoint.as_os_str().len() < 104);
        std::fs::create_dir_all(endpoint.parent().unwrap()).unwrap();
        let listener = std::os::unix::net::UnixListener::bind(&endpoint).unwrap();
        drop(listener);
        std::fs::remove_dir_all(home).unwrap();
    }
}

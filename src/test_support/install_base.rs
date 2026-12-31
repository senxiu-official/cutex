//! Shared by the CLI and library test binaries. A test-owned Layout must
//! not see another operation's pending identity record in the shard's HOME.
use std::{env, fs, path::PathBuf, process::Command};

/// Return true only after the same test passed in a fresh, marked home.
/// Never mutate the environment of parallel tests.
pub(crate) fn ran_without_override(name: &str) -> bool {
    const CHILD: &str = "CUTEX_TEST_INSTALL_BASE_CHILD";
    const MARKER: &str = ".cutex-test-private-home";
    const KEYS: [&str; 6] = [
        "TETHYS_UNE_INSTALL_BASE",
        "CUTEX_INSTALL_BASE",
        "TETHYS_UNE_HOME",
        "CUTEX_HOME",
        "TETHYS_UNE_TEST_PRIVATE_HOME",
        "TETHYS_UNE_TEST_FORBID_REAL_HOME",
    ];
    if env::var(CHILD).as_deref() == Ok(name) {
        assert!(KEYS.iter().all(|key| env::var_os(key).is_none()));
        let home = PathBuf::from(env::var_os("HOME").unwrap());
        assert_eq!(
            env::var_os("CUTEX_TEST_PRIVATE_HOME").as_deref(),
            Some(home.as_os_str())
        );
        assert!(home.is_absolute() && home.join(MARKER).is_file());
        return false;
    }
    let home = env::temp_dir().join(format!("upgrade-home-{}", uuid::Uuid::new_v4().simple()));
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        fs::DirBuilder::new().mode(0o700).create(&home).unwrap();
    }
    #[cfg(not(unix))]
    fs::create_dir(&home).unwrap();
    fs::write(home.join(MARKER), b"upgrade test").unwrap();
    let mut child = Command::new(env::current_exe().unwrap());
    for key in KEYS {
        child.env_remove(key);
    }
    let output = child
        .args(["--exact", name, "--color=never"])
        .env(CHILD, name)
        .env("HOME", &home)
        .env("CUTEX_TEST_PRIVATE_HOME", &home)
        .env("CUTEX_TEST_FORBID_REAL_HOME", "1")
        .output();
    fs::remove_dir_all(&home).unwrap();
    let output = output.unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success()
            && stdout
                .lines()
                .any(|line| line.starts_with("test result: ok. 1 passed; 0 failed; 0 ignored;")),
        "isolated test did not pass exactly once: {name}\n{output:?}",
    );
    true
}

use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, OnceLock};

use uuid::Uuid;

static TEST_ENVIRONMENT_MUTEX: OnceLock<Mutex<()>> = OnceLock::new();
static TEST_ENVIRONMENT_LOCK: TestEnvironmentLock = TestEnvironmentLock;

pub(crate) struct TestEnvironmentLock;

pub(crate) struct TestEnvironmentGuard {
    previous_home: Option<OsString>,
    previous_private_test_home: Option<OsString>,
    previous_instance_home: [Option<OsString>; 2],
    previous_private_alias: Option<OsString>,
    _mutex_guard: MutexGuard<'static, ()>,
}

impl TestEnvironmentLock {
    pub(crate) fn lock(&self) -> Result<TestEnvironmentGuard, &'static str> {
        let mutex_guard = TEST_ENVIRONMENT_MUTEX
            .get_or_init(|| Mutex::new(()))
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // Tests never run inside an independent instance (docs/INSTANCES.md).
        let previous_instance_home = cutex::config::env::pair_os("CUTEX_HOME");
        let [previous_private_alias, previous_private_test_home] =
            cutex::config::env::pair_os("CUTEX_TEST_PRIVATE_HOME");
        // Under the shared lock, expose one effective marker to older fixture
        // code that temporarily overrides only CUTEX_TEST_PRIVATE_HOME.
        unsafe {
            for key in cutex::config::env::names("CUTEX_HOME") {
                std::env::remove_var(key);
            }
            if let Some(value) = &previous_private_alias {
                std::env::set_var("CUTEX_TEST_PRIVATE_HOME", value);
                std::env::remove_var("TETHYS_UNE_TEST_PRIVATE_HOME");
            }
        }
        Ok(TestEnvironmentGuard {
            previous_home: std::env::var_os("HOME"),
            previous_private_test_home,
            previous_private_alias,
            previous_instance_home,
            _mutex_guard: mutex_guard,
        })
    }
}

impl Drop for TestEnvironmentGuard {
    fn drop(&mut self) {
        unsafe {
            match self.previous_home.take() {
                Some(value) => std::env::set_var("HOME", value),
                None => std::env::remove_var("HOME"),
            }
            match self.previous_private_test_home.take() {
                Some(value) => std::env::set_var("CUTEX_TEST_PRIVATE_HOME", value),
                None => std::env::remove_var("CUTEX_TEST_PRIVATE_HOME"),
            }
            match self.previous_private_alias.take() {
                Some(value) => std::env::set_var("TETHYS_UNE_TEST_PRIVATE_HOME", value),
                None => std::env::remove_var("TETHYS_UNE_TEST_PRIVATE_HOME"),
            }
            for (key, previous) in cutex::config::env::names("CUTEX_HOME")
                .into_iter().zip(&self.previous_instance_home)
            {
                match previous {
                    Some(value) => std::env::set_var(key, value),
                    None => std::env::remove_var(key),
                }
            }
        }
    }
}

/// Isolate fixtures that switch HOME or need stable process-wide stores.
/// The environment mutex alone cannot protect concurrent default-store readers.
pub(crate) fn runs_in_private_process(name: &str) -> bool {
    let root = std::env::temp_dir().join(format!("cli-home-{}", uuid::Uuid::new_v4()));
    const CHILD: &str = "CUTEX_CLI_FIXTURE_CHILD";
    if cutex::config::env::var(CHILD).ok().as_deref() != Some(name) {
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join(".cutex-test-private-home"), b"CLI test").unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", name])
            .env("HOME", &root)
            .env_remove("TETHYS_UNE_TEST_PRIVATE_HOME")
            .env("CUTEX_TEST_PRIVATE_HOME", &root)
            .env_remove("TETHYS_UNE_HOME")
            .env_remove("CUTEX_HOME")
            .env_remove("TETHYS_UNE_CLI_FIXTURE_CHILD")
            .env(CHILD, name)
            .output().unwrap();
        let _ = std::fs::remove_dir_all(root);
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.lines().any(|line|
                line.starts_with("test result: ok. 1 passed; 0 failed; 0 ignored;")),
            "isolated CLI test did not pass exactly once: {name}\n{output:?}",
        );
        return true;
    }
    false
}

pub(crate) fn environment_lock() -> &'static TestEnvironmentLock {
    &TEST_ENVIRONMENT_LOCK
}

pub(crate) struct IsolatedTestHome {
    root: PathBuf,
    remove_root_on_drop: bool,
    _environment_guard: TestEnvironmentGuard,
}

impl IsolatedTestHome {
    pub(crate) fn new(prefix: &str) -> std::io::Result<Self> {
        Self::new_in(prefix, |_| std::env::temp_dir())
    }

    /// Like [`Self::new`], but rooted under the outer marked private test home
    /// (`CUTEX_TEST_PRIVATE_HOME`) instead of the system temp dir. Use this for
    /// tests that pass the Linux auth custody review, which refuses any
    /// group/other-writable ancestor (a sticky `/tmp` included).
    pub(crate) fn new_private(prefix: &str) -> std::io::Result<Self> {
        Self::new_in(prefix, |outer| {
            outer
                .map(PathBuf::from)
                .filter(|dir| dir.join(".cutex-test-private-home").is_file())
                .expect("a marked CUTEX_TEST_PRIVATE_HOME is required for this test")
        })
    }

    fn new_in(
        prefix: &str,
        parent: impl FnOnce(Option<OsString>) -> PathBuf,
    ) -> std::io::Result<Self> {
        let environment_guard = environment_lock()
            .lock()
            .expect("shared test environment lock is infallible");
        let root = parent(std::env::var_os("CUTEX_TEST_PRIVATE_HOME")).join(format!(
            "{prefix}-{}",
            &Uuid::new_v4().simple().to_string()[..8]
        ));

        create_owner_only_dir(&root)?;
        fs::write(root.join(".cutex-test-private-home"), b"")?;
        unsafe {
            std::env::set_var("HOME", &root);
            std::env::set_var("CUTEX_TEST_PRIVATE_HOME", &root);
        }

        Ok(Self {
            root,
            remove_root_on_drop: true,
            _environment_guard: environment_guard,
        })
    }

    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    /// Native-event fixtures need the same durable active identity as a real
    /// runtime. The library's unknown-session cache refusal also applies when
    /// it is linked into this separate binary test crate.
    pub(crate) fn register_active_session(
        &self,
        id: &str,
        backend: cutex::session::model::CutexSessionRuntimeBackend,
        generation: u64,
    ) {
        use cutex::session::model::{CutexSessionRecord, CutexSessionStore};
        let mut record = CutexSessionRecord::new(
            id.into(), None, cutex::platform::host::current_host_name(),
            self.root.to_string_lossy().into_owned(), None,
        ).unwrap();
        record.runtime_backend = backend;
        record.runtime_generation = generation;
        let mut store = CutexSessionStore::default();
        store.sessions.insert(id.into(), record);
        cutex::session::store::save_cutex_session_store(&store).unwrap();
    }

    pub(crate) fn retain_root(&mut self) {
        self.remove_root_on_drop = false;
    }
}

impl Drop for IsolatedTestHome {
    fn drop(&mut self) {
        if self.remove_root_on_drop {
            let _ = fs::remove_dir_all(&self.root);
        }
    }
}

#[cfg(unix)]
fn create_owner_only_dir(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::DirBuilderExt;

    let mut builder = fs::DirBuilder::new();
    builder.mode(0o700).create(path)
}

#[cfg(not(unix))]
fn create_owner_only_dir(path: &Path) -> std::io::Result<()> {
    fs::create_dir(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn private_guard_restores_both_spellings() {
        use cutex::config::env::pair_os;
        const CHILD: &str = "TETHYS_UNE_TEST_GUARD_PROBE";
        if std::env::var_os(CHILD).is_some() {
            let markers = pair_os("CUTEX_TEST_PRIVATE_HOME");
            let roots = pair_os("CUTEX_HOME");
            {
                let _guard = environment_lock().lock().unwrap();
                assert_eq!(pair_os("CUTEX_HOME"), [None, None]);
                assert_eq!(pair_os("CUTEX_TEST_PRIVATE_HOME"), [None, markers[0].clone()]);
            }
            assert_eq!(pair_os("CUTEX_HOME"), roots);
            assert_eq!(pair_os("CUTEX_TEST_PRIVATE_HOME"), markers);
            return;
        }
        let private = IsolatedTestHome::new("alias-guard").unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "cli_app::test_home::tests::private_guard_restores_both_spellings"])
            .env(CHILD, "1")
            .env("CUTEX_HOME", private.root().join("old"))
            .env("TETHYS_UNE_HOME", "")
            .env("TETHYS_UNE_TEST_PRIVATE_HOME", private.root())
            .env_remove("CUTEX_TEST_PRIVATE_HOME")
            .output().unwrap();
        assert!(output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed;"));
    }

    #[test]
    fn isolated_home_restores_environment_and_removes_root() {
        let (previous_home, previous_private_test_home, root) = {
            let home = IsolatedTestHome::new("cth").expect("create isolated HOME");
            let previous_home = home._environment_guard.previous_home.clone();
            let previous_private_test_home =
                home._environment_guard.previous_private_alias.clone()
                    .or_else(|| home._environment_guard.previous_private_test_home.clone());
            assert_eq!(
                std::env::var_os("HOME").as_deref(),
                Some(home.root().as_os_str())
            );
            assert_eq!(
                std::env::var_os("CUTEX_TEST_PRIVATE_HOME").as_deref(),
                Some(home.root().as_os_str())
            );
            assert_eq!(
                cutex::config::paths::home_dir().as_deref(),
                Some(home.root())
            );
            assert!(home.root().is_dir());
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;

                assert_eq!(
                    fs::metadata(home.root())
                        .expect("isolated HOME metadata")
                        .permissions()
                        .mode()
                        & 0o777,
                    0o700
                );
            }
            (
                previous_home,
                previous_private_test_home,
                home.root().to_path_buf(),
            )
        };

        let _check_guard = environment_lock()
            .lock()
            .expect("shared test environment lock is infallible");
        assert_eq!(std::env::var_os("HOME"), previous_home);
        assert_eq!(
            std::env::var_os("CUTEX_TEST_PRIVATE_HOME"),
            previous_private_test_home
        );
        assert!(!root.exists());
    }

    #[test]
    fn isolated_home_restores_environment_and_removes_root_after_panic() {
        let mut previous_home = None;
        let mut previous_private_test_home = None;
        let mut root = None;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let home = IsolatedTestHome::new("ctp").expect("create isolated HOME");
            previous_home = Some(home._environment_guard.previous_home.clone());
            previous_private_test_home =
                Some(home._environment_guard.previous_private_alias.clone()
                    .or_else(|| home._environment_guard.previous_private_test_home.clone()));
            root = Some(home.root().to_path_buf());
            panic!("exercise isolated HOME unwind");
        }));

        assert!(result.is_err());
        let _check_guard = environment_lock()
            .lock()
            .expect("shared test environment lock is infallible");
        assert_eq!(std::env::var_os("HOME"), previous_home.flatten());
        assert_eq!(
            std::env::var_os("CUTEX_TEST_PRIVATE_HOME"),
            previous_private_test_home.flatten()
        );
        assert!(!root.expect("panic fixture root was recorded").exists());
    }

    #[test]
    fn private_test_home_without_marker_fails_closed() {
        let environment_guard = environment_lock()
            .lock()
            .expect("shared test environment lock is infallible");
        let root = std::env::temp_dir().join(format!(
            "cutex-unmarked-test-home-{}",
            &Uuid::new_v4().simple().to_string()[..8]
        ));
        create_owner_only_dir(&root).expect("create unmarked test HOME");
        unsafe {
            std::env::set_var("HOME", &root);
            std::env::set_var("CUTEX_TEST_PRIVATE_HOME", &root);
        }

        assert_eq!(cutex::config::paths::home_dir(), None);

        drop(environment_guard);
        fs::remove_dir(root).expect("remove unmarked test HOME");
    }

    #[test]
    fn bin_tests_never_resolve_the_real_home() {
        // The lib is not `cfg(test)` here: the harness guard must catch it.
        let _environment_guard = environment_lock()
            .lock()
            .expect("shared test environment lock is infallible");
        let real = cutex::config::paths::real_user_home().expect("real user home");
        assert!(cutex::config::paths::in_test_harness());
        for home in [None, Some(real.clone())] {
            unsafe {
                std::env::remove_var("CUTEX_TEST_PRIVATE_HOME");
                match &home {
                    Some(value) => std::env::set_var("HOME", value),
                    None => std::env::remove_var("HOME"),
                }
            }
            let resolved = cutex::config::paths::home_dir().expect("tests always resolve a home");
            assert!(
                !cutex::config::paths::is_real_user_home(&resolved),
                "{}",
                resolved.display()
            );
            assert!(resolved.join(".cutex-test-private-home").is_file());
            let config = cutex::config::paths::config_dir().expect("config dir");
            assert!(!config.starts_with(real.join(".cutex")));
        }
    }

    #[test]
    fn private_boundary_wins_over_a_real_profile_home() {
        let home = IsolatedTestHome::new("cth-real").expect("create isolated HOME");
        let real = cutex::config::paths::real_user_home().expect("real user home");
        unsafe { std::env::set_var("HOME", &real) };
        assert_eq!(
            cutex::config::paths::home_dir().as_deref(),
            Some(home.root())
        );
    }
}

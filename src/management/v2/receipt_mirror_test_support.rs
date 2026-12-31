// The default ledger, event repository and mirror sender live for the process.
// Re-run just this test with a fresh process and an isolated, marked home.
fn isolated_mirror_test(name: &str, run: impl FnOnce()) {
    use crate::management::v2::{input_ledger, owner_ingress};
    let module = module_path!().split_once("::").unwrap().1;
    let test = format!("{module}::{name}");
    const CHILD: &str = "CUTEX_RECEIPT_MIRROR_TEST";
    if crate::config::env::var(CHILD).ok().as_deref() == Some(test.as_str()) {
        let home = std::path::PathBuf::from(crate::config::env::var_os("CUTEX_TEST_PRIVATE_HOME").unwrap());
        assert!(home.join(crate::config::paths::PRIVATE_HOME_MARKER).is_file());
        assert!(crate::config::paths::runtime_dir().unwrap().starts_with(&home));
        let _enabled = input_ledger::pin_enabled(Some(true));
        owner_ingress::reset_for_test();
        run();
        return;
    }
    // Never publish the child's home to the parent. Its disposal worker
    // resolves HOME on each drain and does not share the child's worker lock.
    struct MirrorHome(std::path::PathBuf);
    impl Drop for MirrorHome {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let root = std::env::temp_dir().join(format!(
        "cutex-mirror-{}", &uuid::Uuid::new_v4().simple().to_string()[..16]
    ));
    std::fs::create_dir(&root).unwrap();
    let home = MirrorHome(root);
    crate::management::client_tokens::ensure_private_dir(&home.0).unwrap();
    std::fs::create_dir(home.0.join(".cutex")).unwrap();
    std::fs::write(home.0.join(crate::config::paths::PRIVATE_HOME_MARKER), b"").unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &test, "--test-threads=1"])
        .env_remove(crate::config::env::current_name(CHILD).as_ref())
        .env(CHILD, &test)
        .env("HOME", &home.0)
        .env_remove("TETHYS_UNE_TEST_PRIVATE_HOME").env("CUTEX_TEST_PRIVATE_HOME", &home.0)
        .env_remove("TETHYS_UNE_HOME").env_remove("CUTEX_HOME")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{test}\n{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

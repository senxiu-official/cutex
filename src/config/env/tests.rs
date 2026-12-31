use super::*;

const OLD: &str = "CUTEX_TEST_ALIAS_MATRIX";
const NEW: &str = "TETHYS_UNE_TEST_ALIAS_MATRIX";

#[test]
fn names_and_filters_preserve_unrelated_namespaces() {
    for key in [OLD, NEW] {
        assert_eq!(names(key), [NEW, OLD]);
        assert_eq!(legacy_name(key), OLD);
        assert_eq!(current_name(key), NEW);
        assert!(is_product_key(key));
    }
    for key in ["DSH_CUTEX_FOO", "CODEX_HOME", "HOME", "TCUTEX_FOO", "TETHYS_UNE"] {
        assert_eq!(legacy_name(key), key);
        assert!(!is_product_key(key));
    }
    assert!(is_product_key("Tethys_Une_Desktop_DYNAMIC"));
    assert!(is_product_key("Cutex_Test_DYNAMIC"));
    const CHECK: Option<&str> = crate::option_env_compat!("TEST_ALIAS_MATRIX");
    assert_eq!(CHECK, option_env!("TETHYS_UNE_TEST_ALIAS_MATRIX").or(option_env!("CUTEX_TEST_ALIAS_MATRIX")));
}

#[test]
fn child_exports_only_the_requested_spelling() {
    for key in [OLD, NEW] {
        let mut cmd = Command::new("never-spawned");
        cmd.env(OLD, "old").env(NEW, "new").env("HOME", "unchanged");
        set_child_env(&mut cmd, key, "value");
        let get = |name: &str| cmd.get_envs().find(|(k, _)| *k == name).map(|(_, v)| v);
        assert_eq!(get(key), Some(Some(OsStr::new("value"))));
        assert_eq!(get(if key == OLD { NEW } else { OLD }), Some(None));
        assert_eq!(get("HOME"), Some(Some(OsStr::new("unchanged"))));
        remove_child_env(&mut cmd, key);
        assert!(cmd.get_envs().filter(|(k, _)| is_product_key(k)).all(|(_, v)| v.is_none()));
    }
}

// Run each combination in a fresh test process. Mutating the environment of
// the shared test harness would race unrelated tests.
#[test]
fn process_aliases() {
    let cases: &[(Option<&str>, Option<&str>)] = &[
        (None, None), (None, Some("1")), (Some("0"), None), (Some("1"), Some("1")),
        (Some("0"), Some("1")), (Some(""), Some("1")), (None, Some("")),
    ];
    const CASE: &str = "TETHYS_UNE_TEST_ALIAS_CASE";
    if let Some(case) = std::env::var_os(CASE) {
        let (new, old) = cases[case.to_str().unwrap().parse::<usize>().unwrap()];
        for key in [OLD, NEW] {
            assert_eq!(pair_os(key), [new.map(OsString::from), old.map(OsString::from)]);
            let mut protected: Vec<_> = new.into_iter().chain(old).map(OsString::from).collect();
            protected.dedup();
            assert_eq!(protected_values(key).collect::<Vec<_>>(), protected);
            assert_eq!(var(key).ok().as_deref(), new.or(old));
            assert_eq!(env_var_first(&[key]).as_deref(), new.or(old));
            assert_eq!(env_bool_override(key), parse_bool_env(new.or(old)));
        }
        return;
    }
    for (i, (new, old)) in cases.iter().enumerate() {
        let mut cmd = Command::new(std::env::current_exe().unwrap());
        cmd.args(["--exact", "config::env::tests::process_aliases"]).env(CASE, i.to_string());
        remove_child_env(&mut cmd, OLD);
        if let Some(value) = new { cmd.env(NEW, value); }
        if let Some(value) = old { cmd.env(OLD, value); }
        let output = cmd.output().unwrap();
        assert!(output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed;"), "case {i}");
    }
}

#[cfg(unix)]
#[test]
fn non_unicode_selected_before_decoding() {
    use std::os::unix::ffi::OsStrExt;
    let opaque = OsStr::from_bytes(b"opaque\xff");
    let mut opaque_key = CURRENT.as_bytes().to_vec();
    opaque_key.push(0xff);
    assert!(is_product_key(OsStr::from_bytes(&opaque_key)));
    if std::env::var_os(NEW).as_deref() == Some(opaque) {
        assert_eq!(var_os(OLD).as_deref(), Some(opaque));
        let error = var(OLD).unwrap_err();
        assert!(matches!(error, VarError::NotUnicode(_)));
        assert!(!format!("{error:?} {error}").contains("opaque"));
        return;
    }
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "config::env::tests::non_unicode_selected_before_decoding"])
        .env(NEW, opaque).env(OLD, "1").output().unwrap();
    assert!(output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed;"));
}

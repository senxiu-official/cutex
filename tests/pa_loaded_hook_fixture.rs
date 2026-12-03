//! Explicit private Native69 process evidence; never reads an owner's runtime.
#[test]
#[ignore = "requires the marked personal_assistant_runtime_probe fixture"]
fn shipping_validator_accepts_trusted_and_refuses_untrusted_actual_native_hooks() {
    let root=std::path::PathBuf::from(std::env::var_os("CUTEX_PA_NATIVE_FIXTURE_ROOT").expect("explicit private fixture root"));
    assert!(root.is_absolute() && root.join("home/.cutex-test-private-home").is_file());
    let options:Vec<(String,toml::Value)>=serde_json::from_slice(&std::fs::read(root.join("hook-options.json")).unwrap()).unwrap();
    let trusted:serde_json::Value=serde_json::from_slice(&std::fs::read(root.join("loaded-hooks.json")).unwrap()).unwrap();
    cutex::personal_assistants::write_check::validate_loaded_hook(&trusted,&options).unwrap();
    let untrusted:serde_json::Value=serde_json::from_slice(&std::fs::read(root.join("untrusted-loaded-hooks.json")).unwrap()).unwrap();
    let error=cutex::personal_assistants::write_check::validate_loaded_hook(&untrusted,&options).unwrap_err();
    assert!(cutex::personal_assistants::write_check::is_verification_failure(&error));
}

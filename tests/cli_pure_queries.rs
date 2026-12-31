#![cfg(target_os = "linux")]

use cutex::management::v2::schema_export::SCHEMAS;
use std::fs;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::PathBuf;
use std::process::{Command, Output};

struct Sandbox(PathBuf);

impl Sandbox {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!("cutex-query-{}", uuid::Uuid::new_v4()));
        fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
        let sandbox = Self(root.canonicalize().unwrap());
        for dir in ["home", "bin", "run"] {
            fs::DirBuilder::new()
                .mode(0o700)
                .create(sandbox.0.join(dir))
                .unwrap();
        }
        sandbox
    }

    fn trap_systemctl(&self) {
        let path = self.0.join("bin/systemctl");
        fs::write(
            &path,
            "#!/bin/sh\n: > \"$HOME/systemctl-called\"\nexit 125\n",
        )
        .unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
    }

    fn run(&self, args: &[&str]) -> Output {
        // CUTEX_TEST_PRIVATE_HOME would suppress the real admission path.
        // Isolate the child through HOME and an otherwise empty PATH instead.
        Command::new(env!("CARGO_BIN_EXE_cutex"))
            .current_dir(&self.0)
            .env_clear()
            .env("HOME", self.0.join("home"))
            .env("CUTEX_TEST_FORBID_REAL_HOME", "1")
            .env("PATH", self.0.join("bin"))
            .env("XDG_RUNTIME_DIR", self.0.join("run"))
            .env("DBUS_SESSION_BUS_ADDRESS", "unix:path=/dev/null")
            .args(args)
            .output()
            .unwrap()
    }

    fn assert_pure(&self, args: &[&str]) {
        let output = self.run(args);
        assert!(output.status.success(), "{args:?}: {output:?}");
        let mut entries = fs::read_dir(self.0.join("home")).unwrap();
        assert!(entries.next().is_none(), "{args:?} changed HOME");
    }
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn schema_export_needs_neither_an_instance_nor_systemd() {
    for human in [false, true] {
        let sandbox = Sandbox::new();
        let mut args = vec!["management", "schema", "export", "--out", "schemas"];
        if human {
            args.insert(0, "human");
        }
        sandbox.assert_pure(&args);
        let out = sandbox.0.join("schemas");
        let index: serde_json::Value =
            serde_json::from_slice(&fs::read(out.join("index.json")).unwrap()).unwrap();
        assert_eq!(index["schema"], "cutex/management-schema-index/v1");
        assert_eq!(index["files"].as_array().unwrap().len(), SCHEMAS.len());
        for schema in SCHEMAS {
            let path = out.join(format!("{}.json", schema.name));
            assert_eq!(fs::read_to_string(path).unwrap(), schema.text);
        }
        // Also catch any future best-effort manager probe that swallows errors.
        sandbox.trap_systemctl();
        sandbox.assert_pure(&args);

        // A builder's own daemon settings must not change the client contract.
        let data = sandbox.0.join("home/.tethys-une");
        fs::DirBuilder::new().mode(0o700).create(&data).unwrap();
        fs::write(
            data.join("config.json"),
            r#"{"management":{"inputLedger":{"enabled":true}}}"#,
        )
        .unwrap();
        *args.last_mut().unwrap() = "configured";
        let output = sandbox.run(&args);
        assert!(output.status.success(), "{args:?}: {output:?}");
        let configured = fs::read(sandbox.0.join("configured/index.json")).unwrap();
        assert_eq!(configured, fs::read(out.join("index.json")).unwrap());
        assert_eq!(fs::read_dir(data).unwrap().count(), 1);
        assert_eq!(fs::read_dir(sandbox.0.join("home")).unwrap().count(), 1);
    }
}

#[test]
fn local_queries_do_not_claim_a_home_or_probe_the_service_manager() {
    let sandbox = Sandbox::new();
    sandbox.trap_systemctl();
    fs::write(
        sandbox.0.join("animation.json"),
        r#"{"width":4,"frames":[{"duration_ms":100,"spans":[{"text":"ok"}]}]}"#,
    )
    .unwrap();
    for args in [
        &["global", "show"][..],
        &["proxy", "show"],
        &["alarm", "list"],
        &["agent", "log"],
        &["im", "list"],
        &["human", "hosts", "list"],
        &["human", "status-animation", "animation.json"],
        &["management", "client-token", "list"],
        &["human", "management", "client-token", "list"],
    ] {
        sandbox.assert_pure(args);
    }
}

#[test]
fn commands_that_can_migrate_still_require_service_evidence() {
    for args in [
        &["list"][..],
        &["proxy", "show", "demo"],
        &["human", "management", "users", "list"],
    ] {
        let sandbox = Sandbox::new();
        sandbox.trap_systemctl();
        let output = sandbox.run(args);
        assert!(!output.status.success(), "{args:?}: {output:?}");
        assert!(
            sandbox.0.join("home/systemctl-called").exists(),
            "{args:?}: {output:?}"
        );
    }
}

#[test]
fn local_and_service_queries_still_validate_instance_selection() {
    let sandbox = Sandbox::new();
    sandbox.trap_systemctl();
    let data = sandbox.0.join("home/.tethys-une");
    fs::DirBuilder::new().mode(0o700).create(&data).unwrap();
    fs::write(data.join("instance-id"), "invalid").unwrap();
    for args in [
        &["global", "show"][..],
        &["human", "management", "client-token", "list"],
        &["service", "status"],
    ] {
        let output = sandbox.run(args);
        assert!(!output.status.success(), "{args:?}: {output:?}");
        assert!(!sandbox.0.join("home/systemctl-called").exists());
    }
    assert_eq!(fs::read(data.join("instance-id")).unwrap(), b"invalid");
}

#![cfg(unix)]

use std::fs;
use std::net::TcpListener;
use std::time::Duration;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

struct LaunchFixture {
    home: PathBuf,
    child: PathBuf,
}

impl LaunchFixture {
    fn new() -> Self {
        Self::with_config(r#"{"desktop_notify_enabled":false,"agent_bus_enabled":false}"#)
    }

    fn with_config(config_json: &str) -> Self {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock should be after epoch")
            .as_nanos();
        let home = std::env::temp_dir().join(format!(
            "cutex-native-jsonl-launch-{}-{unique}",
            std::process::id()
        ));
        // A Codex profile: since 8aa47c3 a Claude profile launches through the
        // Claude adapter runtime (`claude_profile::run`) and refuses CLI args,
        // so the generic child wrapper under test is only reached by Codex.
        let profile = home.join(".cutex/profiles/jsonl-profile");
        fs::create_dir_all(&profile).expect("create isolated profile");
        fs::set_permissions(&home, fs::Permissions::from_mode(0o700)).unwrap();
        fs::write(home.join(".cutex-test-private-home"), b"").unwrap();
        fs::write(home.join(".cutex/instance-id"), b"ci-jsonl-fixture-1234\n").unwrap();
        fs::write(profile.join("auth.json"), "{}\n").expect("write fixture auth");
        fs::write(profile.join("config.toml"), "").expect("write fixture config");
        fs::write(
            home.join(".cutex/accounts.json"),
            r#"{
  "version": 3,
  "accounts": [{
    "id": "jsonl-profile",
    "name": "jsonl",
    "email": null,
    "plan_type": null,
    "source": "fixture",
    "runtime": {"kind": "host"},
    "proxy": null,
    "session": {"enabled": true},
    "cli_kind": "codex",
    "default_cli_args": [],
    "agent_name": null,
    "last_used_at": null
  }],
  "active_account_id": "jsonl-profile"
}
"#,
        )
        .expect("write fixture account store");
        fs::write(
            home.join(".cutex/config.json"),
            config_json,
        )
        .expect("write fixture global config");

        let child = home.join("cute-codex-jsonl-fixture");
        fs::write(
            &child,
            r#"#!/bin/sh
case "${JSONL_FIXTURE_CASE:-json_ok}" in
  json_ok)
    printf '%s\n' '{"type":"thread.started","thread_id":"018e0000-0000-7000-8000-0000b0009ae4"}'
    printf '%s\n' '{"type":"turn.completed","usage":{"input_tokens":1}}'
    printf '%s\n' 'fixture warning on stderr' >&2
    ;;
  nonzero)
    printf '%s\n' '{"type":"thread.started","thread_id":"018e0000-0000-7000-8000-0000b0009ae4"}'
    printf '%s\n' 'fixture nonzero warning' >&2
    exit 7
    ;;
  non_json)
    printf '%s\n' 'Running profile child-owned non-JSON line'
    ;;
  non_utf8)
    printf '\377\n'
    ;;
  human)
    printf '%s\n' 'child human output'
    ;;
esac
"#,
        )
        .expect("write fake child");
        let mut permissions = fs::metadata(&child)
            .expect("fake child metadata")
            .permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(&child, permissions).expect("make fake child executable");
        Self { home, child }
    }

    fn command(&self, scenario: &str) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_cutex"));
        command
            .env("HOME", &self.home)
            .env("CUTEX_TEST_PRIVATE_HOME", &self.home)
            .env("CUTEX_TEST_FORBID_REAL_HOME", "1")
            .env_remove("TETHYS_UNE_TEST_PRIVATE_HOME")
            .env_remove("TETHYS_UNE_HOME")
            .env_remove("CUTEX_HOME")
            .env_remove("TETHYS_UNE_INSTALL_BASE")
            .env_remove("CUTEX_INSTALL_BASE")
            .env_remove("TETHYS_UNE_CODEX_BIN")
            .env("XDG_CONFIG_HOME", self.home.join("config"))
            .env("XDG_DATA_HOME", self.home.join("data"))
            .env("XDG_STATE_HOME", self.home.join("state"))
            .env("CUTEX_CODEX_BIN", &self.child)
            // The launch boundary strips both product prefixes before exec.
            .env("JSONL_FIXTURE_CASE", scenario)
            .env_remove("CODEX_HOME")
            .env_remove("OPENAI_API_KEY")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command
    }

    fn machine_output(&self, scenario: &str) -> Output {
        self.command(scenario)
            .args([
                "run", "jsonl", "--host", "--agent", "--group", "fixture", "--", "exec", "--json",
                "Hi.",
            ])
            .output()
            .expect("execute actual Cutex run wrapper")
    }
}

impl LaunchFixture {
    fn stored_config(&self) -> serde_json::Value {
        let text = fs::read_to_string(self.home.join(".cutex/config.json")).expect("read config");
        serde_json::from_str(&text).expect("config is JSON")
    }
}

/// Default-instance ports (management, bus, their tunnels, desktop notify).
const DEFAULT_PORTS: [u64; 5] = [24270, 24260, 24670, 24660, 24250];

/// Use the production proof exchange. A generic HTTP 200 is not a Bus.
/// The child only probes this endpoint, so no application handler may run.
fn serve_probe(listener: TcpListener, fixture: &LaunchFixture) -> std::thread::JoinHandle<()> {
    use cutex::agent_bus::server::{handle_agent_bus_request, AgentBusRequestHandlers};
    use cutex::agent_bus::service_identity::{ServiceIdentity, SERVICE_ROOT};
    let root = fixture.home.join(".cutex/runtime").join(SERVICE_ROOT);
    fs::create_dir_all(&root).unwrap();
    let identity = ServiceIdentity::of_directory(&root).unwrap();
    let handlers = AgentBusRequestHandlers {
        personal_assistant_project_activity: |_| unreachable!(),
        pa_read_image_capability: |_, _, _| unreachable!(),
        personal_assistant_runtime_status: |_| unreachable!(),
        pa_management_context: || unreachable!("unused PA settings fixture"),
        personal_assistant_director_runtime: |_, _| unreachable!(),
        plan_pa_project_director: |_, _, _, _| unreachable!(),
        personal_assistant_standalone_archive: |_, _| unreachable!(),
        personal_assistant_project_helper: |_, _, _| unreachable!(),
        reconcile_registration_agent: |_, _, _| unreachable!(),
        reconcile_agent: |_| unreachable!(),
        redrive_ordinary_messages: |_| unreachable!(),
        send_payload_response: |_, _| unreachable!(),
        agent_management: |_, _, _| unreachable!(),
        member_settings: |_, _| unreachable!(),
        automatic_managed_online: |_, _| unreachable!(),
        managed_archive: |_, _| unreachable!(),
        job_service_completion: |_, _, _| unreachable!(),
        job_service_completion_query: |_, _| unreachable!(),
        management_start_acked: |_, _| unreachable!(),
    };
    std::thread::spawn(move || {
        listener.set_nonblocking(true).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let mut stream = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(std::time::Instant::now() < deadline, "missing health probe");
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(error) => panic!("accept fixture probe: {error}"),
            }
        };
        stream.set_nonblocking(false).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        handle_agent_bus_request(
            &mut stream, &Default::default(), Some("fixture-bus-token-0123456789"),
            None, handlers, Some(identity),
        ).unwrap();
    })
}

impl Drop for LaunchFixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.home);
    }
}

fn utf8(bytes: &[u8]) -> &str {
    std::str::from_utf8(bytes).expect("fixture output should be UTF-8")
}

fn assert_every_nonempty_line_is_json(bytes: &[u8]) {
    for line in utf8(bytes).lines().filter(|line| !line.trim().is_empty()) {
        let value: serde_json::Value = serde_json::from_str(line).expect("stdout line is JSON");
        assert!(value.is_object(), "stdout JSONL event must be an object");
    }
}

#[test]
fn actual_run_json_wrapper_leaves_stdout_owned_by_child_in_agent_host_mode() {
    let fixture = LaunchFixture::new();
    let output = fixture.machine_output("json_ok");

    assert!(output.status.success());
    assert_every_nonempty_line_is_json(&output.stdout);
    let stdout = utf8(&output.stdout);
    assert!(stdout.starts_with("{\"type\":\"thread.started\""));
    assert!(!stdout.contains("cutex build:"));
    assert!(!stdout.contains("TethysUNE Core build:"));
    assert!(!stdout.contains("Running profile"));
    assert!(!stdout.contains("Launch: cli="));
    assert!(!output.stdout.contains(&0x1b));

    let stderr = utf8(&output.stderr);
    assert!(stderr.contains("cutex build:"));
    assert!(stderr.contains("Running"));
    assert!(stderr.contains("Launch: cli=codex"));
    assert!(stderr.contains("agent=collab"), "{stderr}");
    assert!(stderr.contains("fixture"), "{stderr}");
    assert!(stderr.contains("fixture warning on stderr"));
    assert!(
        output.stderr.contains(&0x1b),
        "presentation keeps its ANSI styling on stderr"
    );
}

#[test]
fn json_wrapper_preserves_child_nonzero_status_and_exact_structured_stdout() {
    let fixture = LaunchFixture::new();
    let output = fixture.machine_output("nonzero");

    assert_eq!(output.status.code(), Some(7));
    assert_every_nonempty_line_is_json(&output.stdout);
    assert_eq!(
        utf8(&output.stdout),
        "{\"type\":\"thread.started\",\"thread_id\":\"018e0000-0000-7000-8000-0000b0009ae4\"}\n"
    );
    assert!(utf8(&output.stderr).contains("fixture nonzero warning"));
}

#[test]
fn machine_boundary_does_not_filter_or_rewrite_invalid_child_protocol_bytes() {
    let fixture = LaunchFixture::new();

    let non_json = fixture.machine_output("non_json");
    assert!(non_json.status.success());
    assert_eq!(
        utf8(&non_json.stdout),
        "Running profile child-owned non-JSON line\n"
    );
    assert!(utf8(&non_json.stderr).contains("cutex build:"));

    let non_utf8 = fixture.machine_output("non_utf8");
    assert!(non_utf8.status.success());
    assert_eq!(non_utf8.stdout, [0xff, b'\n']);
}

#[test]
fn ordinary_interactive_launch_keeps_compatible_stdout_presentation() {
    let fixture = LaunchFixture::new();
    let output = fixture
        .command("human")
        .args(["run", "jsonl", "--host", "--", "--version"])
        .output()
        .expect("execute ordinary launch");

    assert!(output.status.success());
    let stdout = utf8(&output.stdout);
    assert!(stdout.contains("TethysUNE Core build:"));
    assert!(stdout.contains("Running"));
    assert!(stdout.contains("Launch: cli=codex"));
    assert!(stdout.ends_with("child human output\n"));
}

#[test]
fn agent_launch_keeps_a_disabled_bus_off_and_never_takes_a_default_port() {
    // Regression (2026-10-18): the launch forced the bus on and normalized
    // the fixture to 24260, then probed / handed off the machine's live bus
    // or spawned a detached `agent serve --port 24260`.
    let fixture = LaunchFixture::new();
    let output = fixture.machine_output("json_ok");
    assert!(output.status.success(), "{}", utf8(&output.stderr));

    let config = fixture.stored_config();
    assert_eq!(config["agent_bus_enabled"], false, "{config}");
    let port = config["agent_bus_port"].as_u64().expect("a bus port of its own");
    assert!(!DEFAULT_PORTS.contains(&port), "{config}");
    assert!(config.get("management_port").is_none_or(|value| !DEFAULT_PORTS.contains(&value.as_u64().unwrap_or(0))));
}

#[test]
fn agent_launch_with_an_enabled_bus_targets_only_the_homes_own_port() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    let fixture = LaunchFixture::with_config(&format!(
        r#"{{"desktop_notify_enabled":false,"agent_bus_enabled":true,"agent_bus_port":{port},"agent_bus_token":"fixture-bus-token-0123456789"}}"#
    ));
    let probe = serve_probe(listener, &fixture);
    let output = fixture.machine_output("json_ok");
    assert!(output.status.success(), "{}", utf8(&output.stderr));

    // The health probe reached this home's bus (so nothing was spawned), and
    // the stored port was kept rather than normalized to the default bus.
    probe.join().expect("the child must verify the fixture Bus");
    let config = fixture.stored_config();
    assert_eq!(config["agent_bus_port"].as_u64(), Some(u64::from(port)), "{config}");
}

#[test]
fn agent_launch_replaces_a_stored_default_bus_port_and_never_probes_it() {
    // An old fixture that stores the default port: the guard swaps in a free
    // port of its own (nothing listens there, the launch stays offline).
    let fixture = LaunchFixture::with_config(
        r#"{"desktop_notify_enabled":false,"agent_bus_enabled":false,"agent_bus_port":24260,"management_port":24270}"#,
    );
    let output = fixture.machine_output("json_ok");
    assert!(output.status.success(), "{}", utf8(&output.stderr));
    let config = fixture.stored_config();
    let port = config["agent_bus_port"].as_u64().expect("bus port");
    assert!(!DEFAULT_PORTS.contains(&port), "{config}");
    // The management probe refuses the stored default port with a warning.
    assert!(utf8(&output.stderr).contains("management"), "{}", utf8(&output.stderr));
}

#[test]
fn cli_aliases_share_help_version_error_and_target_without_startup() {
    use std::os::unix::fs::symlink;
    let fixture = LaunchFixture::new();
    let cwd = fixture.home.join("旧 安装");
    fs::create_dir(&cwd).unwrap();
    let target = fs::canonicalize(env!("CARGO_BIN_EXE_cutex")).unwrap();
    let mut reference = None;
    for name in ["cutex", "tethys-une-core", cutex::upgrade::aliases::SHORT_COMMAND] {
        let alias = cwd.join(name);
        symlink(&target, &alias).unwrap();
        assert_eq!(fs::canonicalize(&alias).unwrap(), target);
        let run = |args: &[&str]| {
            Command::new(&alias)
                .env_clear()
                .env("HOME", &fixture.home)
                .env("CUTEX_TEST_PRIVATE_HOME", &fixture.home)
                .env("CUTEX_TEST_FORBID_REAL_HOME", "1")
                .current_dir(&cwd)
                .args(args)
                .output()
                .unwrap()
        };
        let help = run(&["--help"]);
        let version = run(&["--version"]);
        let invalid = run(&["session", "show", "--unknown-option"]);
        assert!(help.status.success() && help.stderr.is_empty(), "{help:?}");
        assert!(version.status.success() && version.stderr.is_empty(), "{version:?}");
        assert!(utf8(&help.stdout).contains("Usage: tethys-une-core "));
        assert!(utf8(&help.stdout).contains("TethysUNE Core"));
        assert_eq!(utf8(&version.stdout).trim(),
            format!("tethys-une-core {}", cutex::build_info::version_line()));
        assert_eq!(invalid.status.code(), Some(2));
        assert!(invalid.stdout.is_empty());
        assert!(utf8(&invalid.stderr).contains("Usage: tethys-une-core session show"));
        let observed = (help.stdout, version.stdout, invalid.stderr);
        if let Some(expected) = &reference {
            assert_eq!(&observed, expected);
        } else {
            reference = Some(observed);
        }
    }
    assert!(!fixture.home.join(".tethys-une").exists());
}

fn read_json(path: PathBuf) -> serde_json::Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

#[test]
fn first_use_probes_and_failed_apply_do_not_create_a_home() {
    let fixture = LaunchFixture::new();
    fs::remove_dir_all(fixture.home.join(".cutex")).unwrap();
    for (args, expected) in [
        (&["instance", "show", "--json"][..], true),
        (&["upgrade", "apply"][..], false),
        (&["service", "run"][..], false),
    ] {
        let out = fixture.command("unused").args(args).output().unwrap();
        assert_eq!(out.status.success(), expected, "{args:?}: {}", utf8(&out.stderr));
        if args == ["service", "run"] {
            assert!(utf8(&out.stderr).contains("system service manager"));
        }
        for root in [".cutex", ".tethys-une", ".tethys-une-registry"] {
            assert!(!fixture.home.join(root).exists(), "{args:?} created {root}");
        }
    }
}

#[test]
fn first_use_list_records_fresh_permissions_before_later_runtime_evidence() {
    let fixture = LaunchFixture::new();
    fs::remove_dir_all(fixture.home.join(".cutex")).unwrap();
    let data = fixture.home.join(".tethys-une");
    let record = data.join("archive/fresh-agent-permissions/migration.json");
    let mut id = None;
    for _ in 0..2 {
        let out = fixture.command("unused").arg("list").output().unwrap();
        assert!(out.status.success(), "{}", utf8(&out.stderr));
        // A fresh root must keep legacy writers on the same physical data.
        let legacy = fixture.home.join(".cutex");
        assert!(fs::symlink_metadata(&data).unwrap().is_dir());
        assert!(fs::symlink_metadata(&legacy).unwrap().is_symlink());
        assert_eq!(fs::read_link(&legacy).unwrap(), PathBuf::from(".tethys-une"));
        assert!(cutex::config::identity::same_root(&legacy, &data).unwrap());
        let current = fs::read_to_string(data.join("instance-id")).unwrap();
        assert!(!current.trim().is_empty());
        assert_eq!(id.get_or_insert_with(|| current.clone()), &current);
        assert_eq!(read_json(record.clone())["home"], "fresh");
        let config = read_json(data.join("config.json"));
        assert!(config["new_thread_defaults"]["agent"]["sandbox"].is_null());
        assert!(config["new_thread_defaults"]["agent"]["approval"].is_null());
        fs::create_dir_all(data.join("runtime")).unwrap();
    }
}

#[test]
fn first_use_preserves_legacy_permissions_and_identity() {
    let fixture = LaunchFixture::new();
    let data = fixture.home.join(".cutex");
    let record = data.join("archive/fresh-agent-permissions/migration.json");
    for _ in 0..2 {
        let out = fixture.command("unused").arg("list").output().unwrap();
        assert!(out.status.success(), "{}", utf8(&out.stderr));
        assert_eq!(read_json(record.clone())["home"], "existing");
        let config = fixture.stored_config();
        assert_eq!(config["new_thread_defaults"]["agent"]["sandbox"], "danger-full-access");
        assert_eq!(config["new_thread_defaults"]["agent"]["approval"], "never");
        assert_eq!(fs::read_to_string(data.join("instance-id")).unwrap().trim(), "ci-jsonl-fixture-1234");
        assert!(!fixture.home.join(".tethys-une").exists());
    }
}

#[test]
fn first_use_missing_legacy_id_blocks_migrations_and_lock_creation() {
    let fixture = LaunchFixture::new();
    let data = fixture.home.join(".cutex");
    fs::remove_file(data.join("instance-id")).unwrap();
    let before = fs::read(data.join("config.json")).unwrap();
    for args in [&["list"][..], &["upgrade", "apply"]] {
        let out = fixture.command("unused").args(args).output().unwrap();
        assert!(!out.status.success(), "{args:?}");
        assert_eq!(fs::read(data.join("config.json")).unwrap(), before);
        for name in ["runtime", "archive", "instance-id"] {
            assert!(!data.join(name).exists(), "{args:?} created {name}");
        }
    }
}

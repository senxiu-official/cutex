//! Every session / agent creation entry point × runtime kind (Codex profile,
//! Claude subscription profile). Each cell is either supported (it reaches
//! that kind's creator) or an explicit, documented refusal. A new entry point
//! or a path that silently lacks Claude support must show up here.
//!
//! The test home has a fake Claude deployment (creation only writes records;
//! nothing is spawned) and no native Codex runtime, so a Codex cell that
//! reaches the Codex creator stops at the native runtime / native thread step.
//! Not covered here (no testable entry without a terminal or daemon):
//! the TUI New-agent wizard (`light_new::wizard_form`, explicit Claude branch),
//! `cutex human claude new` (Claude only by design), direct profile launch
//! (`launch_process`: Codex profiles → owned session, Claude profiles →
//! `claude_profile::run`), and owner Director rotation (uses
//! `create_human_agent`, the first row).

use crate::cli_app::test_home::IsolatedTestHome;
use cutex::http::server::SimpleHttpRequest;
use serde_json::{json, Value};
use std::io::Read;

const CODEX: &str = "Codex main";
const CLAUDE: &str = "Claude main";
const CLAUDE_UNSET: &str = "Claude unset";

/// The documented message `create_human_agent` / `create_human_session`
/// refuse Native-only launch options for Claude profiles.
const CODEX_ONLY: &str = "Claude does not support approvalsReviewer, networkAccess or writableRoots";
/// The refusal Claude profiles got from `light_new::human_configuration`
/// before `human-agent-claude`; no owner path may answer it any more.
const OLD_CLAUDE_REFUSAL: &str = "Claude subscription profiles are not supported";

#[derive(Debug)]
enum Expect {
    /// Created a Claude record (ClaudeSubscription backend).
    Claude,
    /// Reached the Codex native creator (fails here only for want of a
    /// native runtime in the test home).
    CodexCreator,
    /// Reached that kind's creator, which failed only for want of a
    /// running runtime; the error contains the text.
    RoutedTo(&'static str),
    /// Explicit refusal whose message contains the text.
    Refused(&'static str),
}

struct Fixture {
    home: IsolatedTestHome,
}

impl Fixture {
    fn new() -> Self {
        let home = IsolatedTestHome::new("creation-matrix").unwrap();
        let root = home.root().to_path_buf();
        let adapter = root.join("adapter");
        std::fs::create_dir_all(adapter.join("src/cute_claude")).unwrap();
        std::fs::create_dir_all(adapter.join("scripts")).unwrap();
        for file in ["src/cute_claude/__main__.py", "scripts/connect_tui.py"] {
            std::fs::write(adapter.join(file), "").unwrap();
        }
        std::fs::write(adapter.join("src/cute_claude/features.json"),
            r#"{"version":1,"features":{"claudePermissionModes":["default","plan","bypassPermissions"]}}"#,
        ).unwrap();
        let binary = root.join("binary");
        std::fs::write(&binary, "").unwrap();
        let login = root.join("shared-login");
        std::fs::create_dir(&login).unwrap();
        cutex::runtime::claude::ClaudeDeployment {
            python: binary.clone(),
            adapter_source: adapter,
            claude_cli: binary.clone(),
            claude_home: login,
            tui_binary: binary,
        }
        .install()
        .unwrap();
        super::claude_profile::add(CLAUDE).unwrap();
        // The profile's own Claude rules: writes allowed, commands not.
        let mut store = super::account_store::load_store().unwrap();
        let claude = store.accounts.iter_mut().find(|a| a.name == CLAUDE).unwrap();
        claude.options.claude.allow_write = Some(true);
        claude.options.claude.allow_exec = Some(false);
        cutex::profiles::store::save_store(&store).unwrap();
        // Rules never set: the default (on).
        super::claude_profile::add(CLAUDE_UNSET).unwrap();
        cutex::profiles::lifecycle::create_profile(&cutex::profiles::lifecycle::NewProfile {
            name: CODEX.into(),
            kind: cutex::profiles::lifecycle::NewProfileKind::ApiKey,
            preset: None,
            base_url: Some("http://127.0.0.1:9/v1".into()),
            model: Some("test-model".into()),
            api_key: None,
        })
        .unwrap();
        std::fs::create_dir_all(root.join("work")).unwrap();
        Self { home }
    }

    fn work(&self) -> String {
        self.home.root().join("work").to_string_lossy().into_owned()
    }

    fn set_default_profile(&self, profile: &str) {
        let mut config = cutex::config::store::load_codez_config_checked().unwrap();
        config.default_profile = Some(profile.into());
        cutex::config::store::save_codez_config(&config).unwrap();
    }
}

/// One root-authenticated Management request; returns (status, body).
fn root_request(method: &str, path: &str, body: Value) -> (u16, Value) {
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let address = listener.local_addr().unwrap();
    let client = std::thread::spawn(move || {
        let mut socket = std::net::TcpStream::connect(address).unwrap();
        let mut response = String::new();
        socket.read_to_string(&mut response).unwrap();
        response
    });
    let (mut socket, _) = listener.accept().unwrap();
    let request = SimpleHttpRequest {
        method: method.into(),
        path: path.into(),
        headers: [("authorization".to_string(), "Bearer root-test".to_string())]
            .into_iter()
            .collect(),
        body: serde_json::to_vec(&body).unwrap(),
    };
    cutex::management::v2::server::handle_v2_request(
        &mut socket,
        &request,
        Some("bridge-test"),
        Some("root-test"),
        super::management_context::management_request_context(),
    )
    .unwrap();
    drop(socket);
    let response = client.join().unwrap();
    let status = response[9..12].parse().unwrap();
    let body = serde_json::from_str(response.split("\r\n\r\n").nth(1).unwrap_or("null"))
        .unwrap_or(Value::Null);
    (status, body)
}

fn session_record(id: &str) -> cutex::session::model::CutexSessionRecord {
    cutex::session::store::load_cutex_session_store()
        .unwrap()
        .sessions
        .get(id)
        .cloned()
        .unwrap_or_else(|| panic!("record {id} missing"))
}

fn in_roster(id: &str) -> bool {
    let snapshot = super::management_context::management_agent_provider()
        .unwrap()
        .store()
        .snapshot()
        .unwrap();
    snapshot
        .agents
        .keys()
        .any(|agent| agent.as_str() == id)
}

#[test]
fn claude_fork_adopts_only_bound_completed_receipts_and_replays_without_an_adapter() {
    use cutex::management::v2::request_idempotency::{
        claude_fork_jobs::Intent, request_idempotency_repository, BeginRequest,
    };
    use cutex::management::v2::session_fork::{recover_pending_claude_forks, SessionForkRequest};
    let fixture = Fixture::new();
    let work = fixture.work();
    fixture.set_default_profile(CLAUDE);
    let (status, body) = root_request(
        "POST",
        "/v2/human/agents",
        json!({
            "requestId":"claude-recovery-source", "name":"Source", "cwd":work,
            "profile":CLAUDE,"launch":{"model":"opus","reasoningEffort":"high"}
        }),
    );
    let source = created_id(status, &body).unwrap();
    let original = session_record(&source);
    let binding = original.claude_session.as_ref().unwrap();
    let ops = binding.state_dir.join("session-operations");
    std::fs::create_dir_all(&ops).unwrap();
    let new_id = || uuid::Uuid::new_v4().to_string();
    let conn = rusqlite::Connection::open(binding.state_dir.join("state.sqlite3")).unwrap();
    conn.execute_batch(
        "CREATE TABLE session_operations(id TEXT PRIMARY KEY,thread_id TEXT,kind TEXT,state TEXT,data TEXT)",
    )
    .unwrap();
    let create = |target: &str, thread: &str, action: &str| {
        let path = binding.state_dir.parent().unwrap().join(target);
        std::fs::create_dir(&path).unwrap();
        let native = new_id();
        let facts = json!({"actionId":action,"state":"completed","sourceThreadId":binding.thread_id,
            "stateDir":path,"threadId":thread,"nativeSessionId":native,"cwd":work,
            "forkedThroughTurnId":null,"fileCheckpointsCopied":false});
        let child = rusqlite::Connection::open(path.join("state.sqlite3")).unwrap();
        child
            .execute_batch(
                "CREATE TABLE threads(id TEXT PRIMARY KEY,cwd TEXT,model TEXT);
            CREATE TABLE thread_properties(thread_id TEXT PRIMARY KEY,data TEXT);
            CREATE TABLE sdk_sessions(thread_id TEXT PRIMARY KEY,session_id TEXT);
            CREATE TABLE thread_efforts(thread_id TEXT PRIMARY KEY,effort TEXT)",
            )
            .unwrap();
        child
            .execute(
                "INSERT INTO threads VALUES(?,?,'sonnet')",
                rusqlite::params![thread, work],
            )
            .unwrap();
        child
            .execute(
                "INSERT INTO thread_properties VALUES(?,?)",
                rusqlite::params![thread, json!({"forkedFromId":binding.thread_id}).to_string()],
            )
            .unwrap();
        child
            .execute(
                "INSERT INTO sdk_sessions VALUES(?,?)",
                rusqlite::params![thread, native],
            )
            .unwrap();
        child
            .execute("INSERT INTO thread_efforts VALUES(?,'medium')", [thread])
            .unwrap();
        conn.execute(
            "INSERT INTO session_operations VALUES(?,?,'fork','completed',?)",
            rusqlite::params![action, binding.thread_id, facts.to_string()],
        )
        .unwrap();
        std::fs::write(ops.join(format!("{action}.json")), facts.to_string()).unwrap();
    };
    let route = format!("/v2/sessions/{source}/cutex/requests");
    let call = |key: &str, params: Value| {
        root_request(
            "POST",
            &route,
            json!({"requestId":key,"method":"cutex/session/fork","params":params}),
        )
    };
    let action = new_id();
    let target = format!("cutex.{}", new_id());
    let thread = new_id();
    let params = json!({"recoverClaudeReceipt":action,"name":"Archive"});
    assert_ne!(call("absent", params.clone()).0, 200);
    create(&target, &thread, &action);
    let file = ops.join(format!("{action}.json"));
    let original_receipt: Value = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
    for (key, value) in [
        ("state", json!("failed")),
        ("sourceThreadId", json!(new_id())),
        ("nativeSessionId", json!(new_id())),
        ("threadId", json!(new_id())),
        ("stateDir", json!(binding.state_dir)),
        ("forkedThroughTurnId", json!("wrong")),
    ] {
        let mut changed = original_receipt.clone();
        changed[key] = value;
        std::fs::write(&file, changed.to_string()).unwrap();
        assert_ne!(call(&format!("wrong-{key}"), params.clone()).0, 200, "{key}");
        assert!(cutex::session::store::shared_session_row(&target)
            .unwrap()
            .is_none());
    }
    std::fs::write(&file, original_receipt.to_string()).unwrap();
    assert!(request_idempotency_repository()
        .unwrap()
        .claude_fork_job(&source)
        .unwrap()
        .is_none());
    let (status, body) = call("recover", params.clone());
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["cutex"]["result"]["newCutexSessionId"], target);
    assert_eq!(session_record(&target).model_defaults.as_deref(), Some("sonnet"));
    assert_eq!(
        session_record(&target).reasoning_defaults.as_deref(),
        Some("medium")
    );
    assert!(in_roster(&target));
    assert_eq!(call("recover", params.clone()).1, body);
    assert_eq!(
        call("duplicate-click", params).1["cutex"]["result"]["newCutexSessionId"],
        target
    );
    assert_ne!(
        call(
            "rename-occupied",
            json!({"recoverClaudeReceipt":action,"name":"Other"})
        )
        .0,
        200
    );
    let pending = format!("cutex.{}", new_id());
    let pending_thread = new_id();
    let repo = request_idempotency_repository().unwrap();
    let ctx = super::management_context::management_request_context();
    // Simulate PID reuse without starting or stopping any real adapter.
    let exited = cutex::management::v2::request_idempotency::claude_fork_jobs::AdapterIdentity {
        pid: std::process::id(),
        started_at: Some(chrono::DateTime::<chrono::Utc>::UNIX_EPOCH),
    };
    assert!(exited.exited());
    let intent = Intent {
        source: source.clone(),
        source_cwd: Some(original.cwd.clone()),
        adapter: Some(exited),
        source_thread: binding.thread_id.clone(),
        source_home: binding.deployment.claude_home.clone(),
        source_profile: original.profile.clone(),
        target: pending.clone(),
        thread: pending_thread.clone(),
        target_home: binding.deployment.claude_home.clone(),
        cwd: work.clone(),
        name: "Pending".into(),
        model: "sonnet".into(),
        effort: Some("medium".into()),
        project: None,
        request: SessionForkRequest {
            request_id: "lost".into(),
            ..Default::default()
        },
    };
    let lost = |i: &Intent| {
        let key = &i.request.request_id;
        let body = json!({"requestId":key,"method":"cutex/session/fork","params":{}});
        let BeginRequest::Forward(claim) = repo.begin(&i.source, key, &body).unwrap() else {
            panic!("new request")
        };
        repo.reserve_claude_fork(i).unwrap();
        repo.mark_outcome_unknown(&claim).unwrap();
    };
    let mut orphan = intent.clone();
    orphan.request.request_id = "orphan".into();
    orphan.target = format!("cutex.{}", new_id());
    let incomplete = binding.state_dir.parent().unwrap().join(&orphan.target);
    std::fs::create_dir(&incomplete).unwrap();
    let sentinel = incomplete.join("unfinished");
    std::fs::write(&sentinel, b"preserve").unwrap();
    lost(&orphan);
    recover_pending_claude_forks(ctx).unwrap();
    assert!(repo.claude_fork_job(&source).unwrap().is_none());
    assert_eq!(std::fs::read(&sentinel).unwrap(), b"preserve");
    let mut removed = orphan.clone();
    removed.source = format!("cutex.{}", new_id());
    removed.request.request_id = "removed-source".into();
    lost(&removed);
    recover_pending_claude_forks(ctx).unwrap();
    assert!(repo.claude_fork_job(&removed.source).unwrap().is_none());
    let mut changed = orphan.clone();
    changed.source_cwd = Some("other-workspace".into());
    changed.request.request_id = "changed-workspace".into();
    lost(&changed);
    recover_pending_claude_forks(ctx).unwrap();
    assert!(repo.claude_fork_job(&source).unwrap().is_none());
    let mut archived = original.clone();
    archived.archive_state = cutex::session::model::CutexSessionArchiveState::Retired;
    assert!(!intent.source_matches(Some(&archived)));
    // Same dead PID, but a completed receipt wins. This second reservation
    // also proves that the abandoned attempt no longer blocks this source.
    lost(&intent);
    assert_ne!(call("second-click", json!({})).0, 200);
    create(&pending, &pending_thread, &new_id());
    recover_pending_claude_forks(ctx).unwrap();
    recover_pending_claude_forks(ctx).unwrap();
    assert!(
        in_roster(&pending),
        "late receipt must restore the original target"
    );
    assert_eq!(
        call("lost", json!({})).1["cutex"]["result"]["newCutexSessionId"],
        pending
    );
    assert_eq!(
        call("third-click", json!({})).1["cutex"]["result"]["newCutexSessionId"],
        pending
    );
    assert_eq!(
        session_record(&source).claude_session.as_ref().unwrap().thread_id,
        binding.thread_id
    );
    let path = cutex::session::store::cutex_sessions_path().unwrap();
    cutex::session::store::with_locked_session_rows(&path, |rows| {
        assert!(rows.remove_session(&pending).is_some());
        rows.commit().map(drop)
    }).unwrap();
    let (status, result) = call("post-delete", json!({}));
    // No working adapter exists in this fixture. The request must reach
    // adapter preparation rather than returning a stale child or cache error.
    assert_ne!(status, 200, "{result}");
    assert_eq!(result["error"]["code"], "session_fork_failed", "{result}");
    assert!(!result.to_string().contains("previous fork"), "{result}");
    assert_eq!(std::fs::read(&sentinel).unwrap(), b"preserve");
}

#[test]
fn managed_worktree_claude_creation_binds_the_private_worktree() {
    let fixture = Fixture::new();
    let work = fixture.work();
    let git = |args: &[&str]| {
        let mut git = std::process::Command::new("git");
        git.current_dir(&work).args(args);
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            git.creation_flags(0x08000000);
        }
        let result = git.output().unwrap();
        assert!(result.status.success(), "{:?}", result);
        String::from_utf8(result.stdout).unwrap().trim().to_string()
    };
    git(&["init", "-q"]);
    std::fs::write(std::path::Path::new(&work).join("tracked.txt"), "committed").unwrap();
    git(&["add", "tracked.txt"]);
    git(&["-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit", "-qm", "first"]);
    let sha = git(&["rev-parse", "HEAD"]);
    let request = |label| json!({
        "requestId": format!("worktree-{label}"),
        "name": format!("Worktree {label}"),
        "cwd": work,
        "profile": CLAUDE,
        "worktree": { "baseSha": sha },
    });
    let (status, body) = root_request("POST", "/v2/human/agents", request("A"));
    let a = created_id(status, &body).unwrap();
    let (status, body) = root_request("POST", "/v2/human/agents", request("B"));
    let b = created_id(status, &body).unwrap();
    let (status, body) = root_request("POST", "/v2/human/agents", request("A"));
    assert_eq!(created_id(status, &body).unwrap(), a);
    assert_eq!(git(&["worktree", "list", "--porcelain"]).lines()
        .filter(|line| line.starts_with("worktree ")).count(), 3);
    let a = session_record(&a);
    let b = session_record(&b);
    assert_ne!(a.cwd, b.cwd);
    assert_ne!(a.app_server_thread_id(), b.app_server_thread_id());
    assert_eq!(a.creation_action, Some(cutex::management::v2::managed_worktrees::creation_action(
        cutex::management::v2::human_agents::HUMAN_AGENT_IDEMPOTENCY_SCOPE, "worktree-A")));
    let paths = [a.cwd.as_str(), b.cwd.as_str(), &work].map(|cwd| std::path::Path::new(cwd).join("tracked.txt"));
    std::fs::write(&paths[0], "A").unwrap();
    assert_eq!(std::fs::read_to_string(&paths[1]).unwrap(), "committed");
    std::fs::write(&paths[1], "B").unwrap();
    assert_eq!(std::fs::read_to_string(&paths[0]).unwrap(), "A");
    assert_eq!(std::fs::read_to_string(&paths[2]).unwrap(), "committed");
}

/// A `(status, body)` create response as an outcome: the new session ID or
/// the error message.
fn created_id(status: u16, body: &Value) -> Result<String, String> {
    if status == 200 || status == 201 {
        return Ok(body["cutexSessionId"].as_str().unwrap_or_default().to_string());
    }
    Err(format!(
        "{status} {} {}",
        body["error"]["code"].as_str().unwrap_or_default(),
        body["error"]["message"].as_str().unwrap_or_default()
    ))
}

fn check(cell: &str, outcome: Result<String, String>, expect: &Expect) {
    match (expect, &outcome) {
        (Expect::Claude, Ok(id)) => {
            let record = session_record(id);
            assert!(record.claude_session.is_some(), "{cell}: not a Claude record");
            assert_eq!(
                record.runtime_backend,
                cutex::session::model::CutexSessionRuntimeBackend::ClaudeSubscription,
                "{cell}"
            );
            assert!(matches!(record.profile.as_deref(), Some(CLAUDE | CLAUDE_UNSET)), "{cell}");
        }
        (Expect::CodexCreator, Err(message)) => {
            assert!(!message.contains(OLD_CLAUDE_REFUSAL), "{cell}: {message}");
            assert!(
                ["local runtime", "native", "Native", "bundle", "runtime installed"]
                    .iter()
                    .any(|needle| message.contains(needle)),
                "{cell}: did not reach the Codex native creator: {message}"
            );
        }
        (Expect::CodexCreator, Ok(id)) => {
            assert!(session_record(id).claude_session.is_none(), "{cell}");
        }
        (Expect::Refused(text) | Expect::RoutedTo(text), Err(message)) => {
            assert!(message.contains(text), "{cell}: expected refusal {text:?}, got {message}");
        }
        _ => panic!("{cell}: expected {expect:?}, got {outcome:?}"),
    }
}

/// Launch flags a start of `id` would get, and that the rules follow the
/// profile (nothing set for the session).
fn assert_tools(id: &str, expected: (bool, bool), cell: &str) {
    let record = session_record(id);
    let session = record.claude_session.as_ref().unwrap();
    assert!(!session.write_explicit && !session.exec_explicit, "{cell}: follows the profile");
    assert_eq!(cutex::runtime::claude::effective_tools(&record, session).unwrap(), expected, "{cell}");
}

fn set_profile_rules(profile: &str, write: Option<bool>, exec: Option<bool>) {
    let mut store = super::account_store::load_store().unwrap();
    let account = store.accounts.iter_mut().find(|a| a.name == profile).unwrap();
    account.options.claude.allow_write = write;
    account.options.claude.allow_exec = exec;
    cutex::profiles::store::save_store(&store).unwrap();
}

/// Sessions follow their profile's current write / exec rules at every
/// start; a rule set for the session (Management session settings) stays.
#[test]
fn claude_sessions_follow_the_profile_rules_at_the_next_start() {
    let fixture = Fixture::new();
    let (status, body) = root_request(
        "POST",
        "/v2/human/sessions",
        json!({"requestId": "follow", "profile": CLAUDE_UNSET, "cwd": fixture.work()}),
    );
    let id = created_id(status, &body).unwrap();
    let args = || {
        let record = session_record(&id);
        cutex::runtime::claude::tool_args(&record, record.claude_session.as_ref().unwrap()).unwrap()
    };
    assert_eq!(args(), ["--allow-write", "--allow-exec"], "default on");
    set_profile_rules(CLAUDE_UNSET, Some(false), Some(false));
    assert!(args().is_empty(), "profile turned both off");
    set_profile_rules(CLAUDE_UNSET, None, Some(true));
    assert_eq!(args(), ["--allow-write", "--allow-exec"]);
    // A session override (cutex/session/defaults/update) wins.
    let mut store = cutex::session::store::load_cutex_session_store().unwrap();
    let claude = store.sessions.get_mut(&id).unwrap().claude_session.as_mut().unwrap();
    claude.allow_write = false;
    claude.write_explicit = true;
    cutex::session::store::save_cutex_session_store(&store).unwrap();
    assert_eq!(args(), ["--allow-exec"]);
    set_profile_rules(CLAUDE_UNSET, Some(true), Some(false));
    assert!(args().is_empty(), "explicit write off stays; exec follows the profile");
    // Records written before r225 carry neither flag: they follow the profile.
    let legacy: cutex::runtime::claude::ClaudeSession = serde_json::from_value(json!({
        "deployment": {"python": "p", "adapter_source": "a", "claude_cli": "c", "claude_home": "h", "tui_binary": "t"},
        "thread_id": "t", "state_dir": "s", "model": "sonnet", "allow_write": false, "allow_exec": false,
    }))
    .unwrap();
    assert!(!legacy.write_explicit && !legacy.exec_explicit);
}

#[test]
fn default_profile_browser_tools_survive_owner_creation_without_project() {
    let fixture=Fixture::new();
    fixture.set_default_profile(CLAUDE);
    let mut profiles=super::account_store::load_store().unwrap();
    profiles.accounts.iter_mut().find(|a|a.name==CLAUDE).unwrap().browser_tools=true;
    profiles.accounts.iter_mut().find(|a|a.name==CLAUDE_UNSET).unwrap().browser_tools=false;
    cutex::profiles::store::save_store(&profiles).unwrap();
    for (route,body) in [
        ("/v2/human/sessions",json!({"requestId":"default-browser-chat","cwd":fixture.work()})),
        ("/v2/human/agents",json!({"requestId":"default-browser-agent","name":"Default Browser Agent","cwd":fixture.work()})),
    ] {
        let (status,body)=root_request("POST",route,body);
        let id=created_id(status,&body).unwrap();
        let record=session_record(&id);
        assert_eq!(record.profile.as_deref(),Some(CLAUDE),"omitted request profile is materialized at creation");
        assert!(cutex::agent_bus::tool_policy::browser_tools_for_record(&record));
        assert!(cutex::agent_bus::tool_policy::cutex_mcp_enabled(&record));
        let listed=cutex::agent_bus::tool_policy::tools_list_for_session(&id);
        assert!(listed["tools"].as_array().unwrap().iter().any(|tool|tool["name"]=="browser_read"));
    }
    let (status,body)=root_request("POST","/v2/human/sessions",json!({"requestId":"explicit-browser-off","profile":CLAUDE_UNSET,"cwd":fixture.work()}));
    let id=created_id(status,&body).unwrap();let record=session_record(&id);
    assert!(!cutex::agent_bus::tool_policy::browser_tools_for_record(&record));
    assert!(!cutex::agent_bus::tool_policy::cutex_mcp_enabled(&record));
    let listed=cutex::agent_bus::tool_policy::tools_list_for_session(&id);
    assert!(!listed["tools"].as_array().unwrap().iter().any(|tool|tool["name"].as_str().is_some_and(cutex::agent_bus::mcp_browser::is_tool)));
}

#[test]
fn every_creation_path_supports_or_explicitly_refuses_each_runtime_kind() {
    let fixture = Fixture::new();
    let work = fixture.work();
    fixture.set_default_profile(CODEX);
    let mut cells = Vec::new();
    let mut run = |cell: &str, expect: Expect, outcome: Result<String, String>| {
        check(cell, outcome.clone(), &expect);
        cells.push(format!("{cell}: {expect:?} <- {}", match &outcome { Ok(id) => format!("created {id}"), Err(e) => e.chars().take(160).collect() }));
        outcome.ok()
    };

    // 1. Owner New agent: POST /v2/human/agents (create_human_agent; also
    //    owner Director rotation).
    let agent = |name: &str, profile: Option<&str>, launch: Value| {
        let mut body = json!({"requestId": format!("agent-{name}"), "name": name, "cwd": work});
        if let Some(profile) = profile {
            body["profile"] = json!(profile);
        }
        if !launch.is_null() {
            body["launch"] = launch;
        }
        let (status, body) = root_request("POST", "/v2/human/agents", body);
        created_id(status, &body)
    };
    run("human agent × Codex", Expect::CodexCreator, agent("codex-agent", Some(CODEX), Value::Null));
    let id = run(
        "human agent × Claude",
        Expect::Claude,
        agent("claude-agent", Some(CLAUDE), json!({"model": "opus", "reasoningEffort": "high"})),
    )
    .unwrap();
    let record = session_record(&id);
    assert!(record.agent_enabled && !record.is_owned_session());
    assert_eq!(record.created_by, Some(cutex::session::model::SessionCreatedBy::Owner));
    assert_eq!(record.formal_agent_name.as_deref(), Some("claude-agent"));
    assert!(record.exposed_to_backend);
    let claude = record.claude_session.as_ref().unwrap();
    assert_eq!(claude.model, "opus");
    assert_eq!(claude.effort.map(|e| e.as_str()), Some("high"));
    assert!(claude.allow_write && !claude.allow_exec, "the profile's Claude rules");
    assert!(!claude.write_explicit && !claude.exec_explicit, "follows the profile");
    assert!(in_roster(&id), "imported into the Agent Management roster");
    run(
        "human agent × Claude + Codex-only launch fields",
        Expect::Refused(CODEX_ONLY),
        agent("claude-sandbox", Some(CLAUDE), json!({"networkAccess": false})),
    );
    let unset = run("human agent × Claude (rules unset)", Expect::Claude, agent("claude-unset", Some(CLAUDE_UNSET), Value::Null)).unwrap();
    assert_tools(&unset, (true, true), "human agent × Claude (rules unset)");
    fixture.set_default_profile(CLAUDE);
    run("human agent × default Claude profile", Expect::Claude, agent("claude-default", None, Value::Null));
    fixture.set_default_profile(CODEX);

    // 2. Owner quick chat / 新工作: POST /v2/human/sessions.
    let session = |request: &str, profile: &str, launch: Value| {
        let mut body = json!({"requestId": request, "profile": profile, "cwd": work});
        if !launch.is_null() {
            body["launch"] = launch;
        }
        let (status, body) = root_request("POST", "/v2/human/sessions", body);
        created_id(status, &body)
    };
    run("human session × Codex", Expect::CodexCreator, session("chat-codex", CODEX, Value::Null));
    let chat = run("human session × Claude", Expect::Claude, session("chat-claude", CLAUDE, Value::Null)).unwrap();
    assert!(session_record(&chat).is_owned_session());
    assert_eq!(session_record(&chat).created_by, Some(cutex::session::model::SessionCreatedBy::Owner));
    assert_tools(&chat, (true, false), "human session × Claude");
    let chat_unset = run("human session × Claude (rules unset)", Expect::Claude, session("chat-unset", CLAUDE_UNSET, Value::Null)).unwrap();
    assert_tools(&chat_unset, (true, true), "human session × Claude (rules unset)");
    run(
        "human session × Claude + Codex-only launch fields",
        Expect::Refused(CODEX_ONLY),
        session("chat-claude-sandbox", CLAUDE, json!({"writableRoots": [work.clone()]})),
    );
    let (status, _) = root_request("PATCH", "/v2/settings", json!({
        "newThreadDefaults": {"quickChat": {"sandbox": "read-only", "approvalPolicy": "never"}}
    }));
    assert_eq!(status, 200);
    let inherited = run("Claude quick chat inherits its saved permissions", Expect::Claude,
        session("chat-claude-inherited", CLAUDE, Value::Null)).unwrap();
    let inherited_record = session_record(&inherited);
    assert_eq!(inherited_record.sandbox_mode.as_deref(), Some("read-only"));
    assert_eq!(inherited_record.approval_policy.as_deref(), Some("on-request"));
    let inherited_claude = inherited_record.claude_session.as_ref().unwrap();
    assert_eq!(inherited_claude.initial_permission_mode.as_deref(), Some("default"));
    assert!(inherited_claude.write_explicit && inherited_claude.exec_explicit);
    assert_eq!(cutex::runtime::claude::effective_tools(&inherited_record, inherited_claude).unwrap(), (false, false));

    for (path, request_id) in [
        ("/v2/human/agents", "agent-fallback-response"),
        ("/v2/human/sessions", "chat-fallback-response"),
    ] {
        let mut request = json!({
            "requestId": request_id, "profile": CLAUDE, "cwd": work,
            "launch": {"sandbox": "read-only", "approvalPolicy": "never"}
        });
        if path.ends_with("/agents") {
            request["name"] = json!("fallback-response-agent");
        }
        let (status, body) = root_request("POST", path, request.clone());
        assert_eq!(status, 200, "{body}");
        assert!(body["permissionFallback"].as_str().is_some_and(|note| note.contains("write and exec disabled")), "{body}");
        let (retry_status, retry_body) = root_request("POST", path, request);
        assert_eq!(retry_status, status);
        assert_eq!(retry_body["permissionFallback"], body["permissionFallback"]);
        assert_eq!(retry_body["cutexSessionId"], body["cutexSessionId"]);
    }

    // 3. Agent-initiated agent_create (configuration check + bootstrap_native).
    let spec = |name: &str, profile: &str| cutex::agent_management::ManagedAgentSpec {
        memory_injection: true,
        name: name.into(),
        cwd: work.clone(),
        profile: Some(profile.into()),
        runtime_backend: "host".into(),
        model: if profile == CLAUDE { "sonnet" } else { "test-model" }.into(),
        reasoning: "default".into(),
        permissions: "danger-full-access".into(),
        approval_policy: "never".into(),
        sandbox_mode: "danger-full-access".into(),
        groups: vec!["cutex".into()],
        expose_to_im: false,
        pin: false,
    };
    let bootstrap = |spec: &cutex::agent_management::ManagedAgentSpec| {
        super::agent_management::bootstrap_for_test(spec).map_err(|failure| format!("{} {}", failure.code, failure.detail))
    };
    run("agent_create × Codex", Expect::CodexCreator, bootstrap(&spec("codex-created", CODEX)));
    let thread = bootstrap(&spec("claude-created", CLAUDE));
    let created = thread.map(|thread| {
        cutex::session::store::load_cutex_session_store()
            .unwrap()
            .sessions
            .values()
            .find(|r| r.app_server_thread_id() == Some(thread.as_str()))
            .map(|r| r.cutex_session_id.clone())
            .expect("Claude bootstrap record")
    });
    let created = run("agent_create × Claude", Expect::Claude, created).unwrap();
    // agent_create follows the profile's rules too (it used to force both on).
    assert_tools(&created, (true, false), "agent_create × Claude");
    assert_eq!(session_record(&created).created_by, None, "generic compatibility hook never guesses");
    let actor = cutex::session::model::SessionCreatedBy::Agent {
        cutex_session_id: cutex::role_revision::CutexSessionId::new("cutex.actual-director").unwrap(),
        role: Some(cutex::session::model::SessionCreatorRole::Director),
    };
    let stamped_thread = super::agent_management::bootstrap_with_creator_for_test(&spec("claude-stamped", CLAUDE), Some(&actor)).unwrap();
    let first_store = cutex::session::store::load_cutex_session_store().unwrap();
    let stamped = first_store.sessions.values().find(|r|r.app_server_thread_id()==Some(stamped_thread.as_str())).unwrap();
    assert_eq!(stamped.created_by.as_ref(), Some(&actor), "Claude bootstrap first save has actual actor");
    for (name, profile) in [("owner-cli-plain", None), ("owner-cli-profile", Some(CLAUDE.to_string()))] {
        super::human::run_command(cutex::cli::args::HumanCommand::Claude {
            command: cutex::cli::args::ClaudeCommand::New {
                name: name.into(), cwd: Some(std::path::PathBuf::from(&work)), model: "sonnet".into(),
                allow_write: false, allow_exec: false, profile,
            },
        }).unwrap();
        let saved = cutex::session::store::load_cutex_session_store().unwrap();
        let record = saved.sessions.values().find(|r|r.formal_agent_name.as_deref()==Some(name)).unwrap();
        assert_eq!(record.created_by, Some(cutex::session::model::SessionCreatedBy::Owner), "{name}: first CLI save");
    }
    let mut narrowed = spec("claude-narrow", CLAUDE);
    narrowed.sandbox_mode = "workspace-write".into();
    run(
        "agent_create × Claude + narrowed launch permissions",
        Expect::Refused("unsupported_claude_launch_permissions"),
        bootstrap(&narrowed),
    );

    // 4. Fork: the new session's runtime follows the source session. A Claude
    //    source routes to the Claude adapter's fork (no adapter runs in the
    //    test home), a Codex source to the native fork.
    let fork = |source: &str| {
        let (status, body) = root_request(
            "POST",
            &format!("/v2/sessions/{source}/cutex/requests"),
            json!({"requestId": format!("fork-{source}"), "method": "cutex/session/fork", "params": {}}),
        );
        created_id(status, &body)
    };
    // The Claude fork asks the (not running) adapter: session_fork_failed from
    // claude_structure::fork, i.e. routed to the Claude creator.
    run("fork × Claude source", Expect::RoutedTo("session_fork_failed"), fork(&chat));
    let mut codex_source = cutex::session::model::CutexSessionRecord::new(
        "cutex.codex-source".into(),
        Some("018a0000-0000-7000-8000-0000000000c1".into()),
        cutex::platform::host::current_host_name(),
        work.clone(),
        Some(CODEX.into()),
    )
    .unwrap();
    codex_source.exposed_to_backend = true;
    let mut store = cutex::session::store::load_cutex_session_store().unwrap();
    store.sessions.insert(codex_source.cutex_session_id.clone(), codex_source);
    cutex::session::store::save_cutex_session_store(&store).unwrap();
    let message = fork("cutex.codex-source").unwrap_err();
    assert!(!message.contains("session_fork_failed") || !message.contains("claude"), "{message}");
    run("fork × Codex source", Expect::CodexCreator, Err(message));

    // 5. `cutex human new` (no profile argument: the default profile).
    run(
        "cutex human new × default Codex",
        Expect::CodexCreator,
        super::light_new::create("cli-codex", &work).map(|r| r.adopted.record.cutex_session_id).map_err(|e| format!("{e:#}")),
    );
    fixture.set_default_profile(CLAUDE);
    run(
        "cutex human new × default Claude",
        Expect::Refused("is a Claude subscription profile"),
        super::light_new::create("cli-claude", &work).map(|r| r.adopted.record.cutex_session_id).map_err(|e| format!("{e:#}")),
    );
    eprintln!("creation matrix:\n  {}", cells.join("\n  "));
}

/// `human-agent-scratch-cwd`: POST /v2/human/agents without cwd and
/// projectId creates the agent in a fresh owner-private
/// `<config dir>/agents-scratch/<id>`; a retry of the same requestId replays
/// the answer without a second directory; refusals and failed creations leave
/// no directory; an explicit cwd is used as before.
#[test]
fn human_agent_without_cwd_or_project_gets_a_private_scratch_workspace() {
    let fixture = Fixture::new();
    fixture.set_default_profile(CODEX);
    let area = cutex::config::paths::config_dir()
        .unwrap()
        .join(cutex::management::v2::human_agents::AGENT_SCRATCH_DIR_NAME);
    let entries = || -> Vec<std::path::PathBuf> {
        match std::fs::read_dir(&area) {
            Ok(dir) => dir.map(|entry| entry.unwrap().path()).collect(),
            Err(_) => Vec::new(),
        }
    };
    let create = |body: Value| {
        let (status, body) = root_request("POST", "/v2/human/agents", body);
        created_id(status, &body)
    };

    let body = json!({"requestId": "scratch-claude", "name": "scratch-claude", "profile": CLAUDE});
    let id = create(body.clone()).expect("created without cwd");
    let record = session_record(&id);
    let cwd = std::path::PathBuf::from(&record.cwd);
    assert!(cwd.is_dir(), "scratch cwd exists: {}", cwd.display());
    let canonical_area = area.canonicalize().unwrap();
    // The stored cwd is plain (no `\\?\` on Windows); compare canonical forms.
    assert_eq!(cwd.parent().unwrap().canonicalize().unwrap(), canonical_area, "under agents-scratch");
    assert_eq!(entries().len(), 1);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for path in [cwd.as_path(), area.as_path()] {
            assert_eq!(std::fs::metadata(path).unwrap().permissions().mode() & 0o777, 0o700, "{}", path.display());
        }
    }
    #[cfg(windows)]
    cutex::platform::private_fs::open_validated_directory(&cwd).expect("owner-only DACL");
    assert!(record.agent_enabled && record.exposed_to_backend);
    assert_eq!(record.formal_agent_name.as_deref(), Some("scratch-claude"));

    // Same requestId: the stored answer, same agent and directory.
    assert_eq!(create(body).expect("retry"), id);
    assert_eq!(entries().len(), 1, "a retry allocates no second directory");

    // A validation refusal happens before allocation.
    let refused = create(json!({"requestId": "scratch-sandbox", "name": "scratch-sandbox",
        "profile": CLAUDE, "launch": {"networkAccess": false}}));
    assert!(refused.unwrap_err().contains(CODEX_ONLY));
    // A creation that fails (no native runtime in the test home) removes its
    // untouched scratch directory.
    let failed = create(json!({"requestId": "scratch-codex", "name": "scratch-codex", "profile": CODEX}));
    check("scratch × Codex", failed, &Expect::CodexCreator);
    assert_eq!(entries().len(), 1, "no orphan directory");

    // An explicit cwd is used exactly as before.
    let explicit = create(json!({"requestId": "explicit", "name": "explicit-cwd", "profile": CLAUDE, "cwd": fixture.work()}))
        .expect("explicit cwd");
    // The stored cwd is plain (no `\\?\` on Windows); compare canonical forms.
    assert_eq!(
        std::path::PathBuf::from(session_record(&explicit).cwd).canonicalize().unwrap(),
        std::path::Path::new(&fixture.work()).canonicalize().unwrap()
    );
    assert_eq!(entries().len(), 1);
}

#[test]
fn storage_directories_manage_creation_and_preserve_promoted_quick_chat_cwd() {
    use std::path::Path;

    let fixture = Fixture::new();
    let home = fixture.home.root();
    let (status, settings) = root_request(
        "PATCH",
        "/v2/storage/default-directories",
        json!({"expectedRevision": 0, "changes": {
            "runtimeTempRoot": home.join("stock-temp"),
            "quickChatRoot": home.join("quick-chat"),
            "temporaryProjectRoot": home.join("scratch"),
        }}),
    );
    assert_eq!(status, 200, "{settings}");
    let temp_id = settings["directories"]["runtimeTempRoot"]["rootId"].as_str().unwrap();
    let create = |route, body| {
        let (status, value) = root_request("POST", route, body);
        session_record(&created_id(status, &value).unwrap())
    };
    let chat = create("/v2/human/sessions", json!({"requestId":"external-quick-chat","profile":CLAUDE}));
    let scratch = create("/v2/human/agents", json!({"requestId":"external-scratch","name":"external-scratch","profile":CLAUDE}));
    for (session, folder) in [(&chat, "quick-chat"), (&scratch, "scratch")] {
        assert_eq!(Path::new(&session.cwd).parent().unwrap().canonicalize().unwrap(),
                   home.join(folder).canonicalize().unwrap());
        assert_eq!(session.runtime_temp_root_id.as_deref(), Some(temp_id));
    }

    let (status, next) = root_request(
        "PATCH",
        "/v2/storage/default-directories",
        json!({"expectedRevision": 1, "changes": {"quickChatRoot": home.join("next-chat"), "runtimeTempRoot": null}}),
    );
    assert_eq!(status, 200, "{next}");
    let newer = create("/v2/human/sessions", json!({"requestId":"next-quick-chat","profile":CLAUDE}));
    assert_eq!(Path::new(&newer.cwd).parent().unwrap().canonicalize().unwrap(),
               home.join("next-chat").canonicalize().unwrap());
    assert!(newer.runtime_temp_root_id.is_none());
    let (status, promoted) = root_request("POST", &format!("/v2/human/sessions/{}/promote", chat.cutex_session_id),
        json!({"requestId":"promote-external-chat","expectedRevision":chat.revision,"name":"promoted-chat"}));
    assert_eq!(status, 200, "{promoted}");
    let promoted = session_record(&chat.cutex_session_id);
    assert_eq!(promoted.cwd, chat.cwd);
    assert_eq!(promoted.runtime_temp_root_id.as_deref(), Some(temp_id));

    std::fs::rename(home.join("scratch"), home.join("scratch-offline")).unwrap();
    let (status, error) = root_request("POST", "/v2/human/agents",
        json!({"requestId":"scratch-offline","name":"scratch-offline","profile":CLAUDE}));
    assert_eq!(status, 503, "{error}");
    assert_eq!(error["error"]["details"]["reasonCode"], "directory_unavailable");
    let explicit = create("/v2/human/agents", json!({
        "requestId":"external-explicit","name":"external-explicit","profile":CLAUDE,"cwd":fixture.work()
    }));
    assert_eq!(Path::new(&explicit.cwd).canonicalize().unwrap(), home.join("work").canonicalize().unwrap());
}

#[test]
fn workspace_migrations_http_lists_claude_with_a_stable_refusal() {
    let _fixture = Fixture::new();
    let mut config = cutex::config::store::load_codez_config_checked().unwrap();
    config.agent_bus_enabled = false;
    config.agent_bus_port = Some(1);
    cutex::config::store::save_codez_config(&config).unwrap();
    let (status, created) = root_request("POST","/v2/human/agents",
        json!({"requestId":"offline-to-migrate","name":"offline-to-migrate","profile":CLAUDE}));
    let id = created_id(status,&created).unwrap();
    let before = session_record(&id);
    std::fs::write(std::path::Path::new(&before.cwd).join("keep.txt"),b"original bytes").unwrap();
    let (status, preview) = root_request("POST","/v2/storage/workspace-migrations/preview",json!({"sessionIds":[id]}));
    assert_eq!(status,200,"{preview}");
    assert_eq!(preview["items"], json!([{
        "sessionId":id,"eligible":false,"reasonCode":"runtime_not_supported",
    }]));
    assert_eq!(session_record(&id).cwd, before.cwd);
    assert_eq!(std::fs::read(std::path::Path::new(&before.cwd).join("keep.txt")).unwrap(), b"original bytes");
}

#[test]
fn workspace_migrations_http_refuses_delete_and_fork_while_session_is_held() {
    let _fixture = Fixture::new();
    let (status, created) = root_request("POST", "/v2/human/agents",
        json!({"requestId":"held-lifecycle","name":"held-lifecycle","profile":CLAUDE}));
    let id = created_id(status, &created).unwrap();
    let job = uuid::Uuid::new_v4();
    cutex::session::store::with_locked_session_rows(&cutex::session::store::cutex_sessions_path().unwrap(), |rows| {
        rows.session_mut(&id).unwrap().workspace_migration_id = Some(job);
        rows.commit()
    }).unwrap();
    for (method, params) in [("cutex/session/fork", json!({})), ("cutex/session/delete", json!({"stopFirst":true}))] {
        let (status, result) = root_request("POST", &format!("/v2/sessions/{id}/cutex/requests"),
            json!({"requestId":uuid::Uuid::new_v4(),"method":method,"params":params}));
        assert_eq!(status, 409, "{result}");
        assert_eq!(result["error"]["code"], "workspace_migration_in_progress", "{result}");
    }
    assert_eq!(session_record(&id).workspace_migration_id, Some(job));
}

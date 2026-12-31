//! Explicit Windows r81 protocol fixture. Creates only empty private threads.
use super::client::{AppServerClient, AppServerClientOptions};
use super::commands::ThreadResumeParams;
use super::manager::AppServerRuntimeManager;
use super::runtime::AppServerRuntimeLayout;
use crate::agent_management::{profile_scope, AgentManagementStore, ProjectAuthority, ProjectId};
use crate::role_revision::{CutexSessionId, Rfc3339};
use crate::session::model::CutexSessionRecord;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct FixtureProcess {
    child: Child,
    layout: AppServerRuntimeLayout,
}

impl FixtureProcess {
    fn start(work: &Path, model: &str, session: &str) -> Self {
        let layout = AppServerRuntimeLayout::prepare(session).unwrap();
        let binary = crate::config::env::var_os("CUTEX_ULTRAFAST_FIXTURE_R81").expect("exact r81 test binary");
        assert!(Path::new(&binary).is_absolute());
        let codex = work.join("codex");
        std::fs::create_dir_all(&codex).unwrap();
        let log = std::fs::OpenOptions::new().create(true).append(true)
            .open(work.join("native.log")).unwrap();
        let mut command = Command::new(binary);
        use std::os::windows::process::CommandExt;
        command.creation_flags(0x08000000).env_clear();
        for key in ["SystemRoot", "WINDIR", "PATH", "ComSpec", "PATHEXT"] {
            if let Some(value) = std::env::var_os(key) { command.env(key, value); }
        }
        command.current_dir(work)
            .env("CODEX_HOME", &codex)
            .env("HOME", work).env("USERPROFILE", work)
            .env("APPDATA", work).env("LOCALAPPDATA", work)
            .env("TMP", work).env("TEMP", work)
            .env("HTTP_PROXY", "http://127.0.0.1:1").env("HTTPS_PROXY", "http://127.0.0.1:1")
            .env("NO_PROXY", "localhost,127.0.0.1")
            .args(layout.app_server_args().into_iter().skip(1))
            .stdin(Stdio::null()).stdout(Stdio::null()).stderr(log);
        let catalog = work.join("catalog.json").to_string_lossy().replace('\\', "/");
        for setting in [
            "thread_unload_enabled=false".into(), "features.ultrafast_mode=true".into(),
            "features.fast_mode=true".into(), "analytics.enabled=false".into(),
            "check_for_update_on_startup=false".into(), format!("model_catalog_json={catalog:?}"),
            format!("model={model:?}"), "model_provider=\"fixture\"".into(),
            "model_providers.fixture.name=\"Fixture\"".into(),
            "model_providers.fixture.base_url=\"http://127.0.0.1:1/v1\"".into(),
            "model_providers.fixture.wire_api=\"responses\"".into(),
        ] {
            command.args(["-c", &setting]);
        }
        let mut process = Self { child: command.spawn().unwrap(), layout };
        let deadline = Instant::now() + Duration::from_secs(15);
        while !process.layout.endpoint_ready() {
            assert!(Instant::now() < deadline, "private r81 listener unavailable");
            assert!(process.child.try_wait().unwrap().is_none(), "private r81 exited before readiness");
            std::thread::sleep(Duration::from_millis(50));
        }
        process
    }

    fn client(&self) -> AppServerClient {
        AppServerClient::connect(AppServerClientOptions::new(self.layout.endpoint())).unwrap()
    }
}

impl Drop for FixtureProcess {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = self.layout.cleanup_files();
    }
}

fn r81_always(resident: bool) {
    let fixture_home = PathBuf::from(crate::config::env::var_os("CUTEX_TEST_PRIVATE_HOME").expect("marked private test home"));
    assert!(fixture_home.join(".cutex-test-private-home").is_file());
    assert_eq!(crate::config::env::var("CUTEX_TEST_FORBID_REAL_HOME").as_deref(), Ok("1"));
    let work = fixture_home.join(if resident { "resident" } else { "cold" });
    std::fs::create_dir_all(&work).unwrap();
    let catalog = crate::config::env::var_os("CUTEX_ULTRAFAST_FIXTURE_CATALOG").expect("r81 source catalog");
    let catalog: Value = serde_json::from_slice(&std::fs::read(catalog).unwrap()).unwrap();
    let mut entry = catalog["models"][0].clone();
    entry["service_tiers"].as_array_mut().unwrap().push(json!({"id":"ultrafast","name":"Ultrafast","description":"Fixture"}));
    let model = entry["slug"].as_str().unwrap().to_owned();
    std::fs::write(work.join("catalog.json"), serde_json::to_vec(&json!({"models":[entry]})).unwrap()).unwrap();

    let id = CutexSessionId::new(if resident { "cutex.r81-resident" } else { "cutex.r81-cold" }).unwrap();
    let process = FixtureProcess::start(&work, &model, id.as_str());
    let first = process.client();
    let initial = first.handle().request("thread/start", json!({
        "cwd": work, "model":model, "serviceTier":"default", "historyMode":"paginated",
        "approvalPolicy":"never", "sandbox":"read-only"
    })).unwrap();
    let thread = initial["thread"]["id"].as_str().unwrap().to_owned();
    first.handle().request("thread/read", json!({"threadId":thread,"includeTurns":true})).unwrap();
    assert_eq!(initial["serviceTier"], "default");
    drop(first);
    let process = if resident { process } else { drop(process); FixtureProcess::start(&work, &model, id.as_str()) };

    let profile = "fixture-r81-ultrafast";
    let mut accounts = crate::profiles::model::AccountsStore::default();
    accounts.accounts.push(serde_json::from_value(json!({"id":profile,"name":profile})).unwrap());
    crate::config::atomic::write_private_pretty_json_atomic(
        &crate::config::paths::accounts_path().unwrap(), &accounts, "r81 test fixture",
    ).unwrap();
    let project = ProjectId::new("r81-ultrafast-fixture").unwrap();
    let now = Rfc3339::new("2026-12-21T00:00:00Z").unwrap();
    let roster = AgentManagementStore::open_default().unwrap();
    roster.with_state(true, |mut state| {
        state.projects.insert(project.clone(), ProjectAuthority {
            project_id: project.clone(), authorized_director_session: CutexSessionId::new("cutex.r81-director").unwrap(),
            authority_epoch: 1, updated_at: now.clone(),
        });
        state.current_project_memberships.insert(id.clone(), crate::agent_management::CurrentProjectMembership {
            cutex_session_id: id.clone(), project_id: Some(project.clone()), revision: 1, updated_at: now.clone(),
        });
        Ok((state, (), true))
    }).unwrap();
    let policy = profile_scope::read(&roster.snapshot().unwrap(), &project).unwrap();
    profile_scope::save(&roster, &project, profile_scope::Update {
        expected_revision: policy.revision, allowed_profile_ids: vec![profile.into()],
        default_profile_id: None, ultrafast_policies: Some([(profile.into(), profile_scope::UltrafastPolicy::Always)].into()),
    }).unwrap();
    let mut binding = process.layout.binding(process.child.id(), now.as_str().into());
    binding.launched_profile = Some(profile.into());
    binding.launched_profile_id = Some(profile.into());
    let mut record = CutexSessionRecord::new(
        id.as_str().into(), Some(thread.clone()), crate::platform::host::current_host_name(),
        work.to_string_lossy().into_owned(), Some(profile.into()),
    ).unwrap();
    record.model_defaults = Some(model.clone());
    record.runtime_generation = 1;
    record.app_server_runtime = Some(binding.clone());
    let mut sessions = crate::session::store::load_cutex_session_store().unwrap();
    sessions.sessions.insert(id.as_str().into(), record);
    crate::session::store::save_cutex_session_store(&sessions).unwrap();
    let manager = AppServerRuntimeManager::without_event_sink();
    profile_scope::capture_launch_outcome(|| {
        let result = manager.connect_binding(id.as_str(), &binding, ThreadResumeParams {
            thread_id: thread.clone(), exclude_turns: Some(true),
            model: (!resident).then_some(model.clone()),
            ..Default::default()
        }, 1, "host").unwrap();
        println!("resident={resident} pid={} generation=1 model={} tier={} same_thread={} receipt={}",
            process.child.id(), result.resume_response["model"], result.resume_response["serviceTier"],
            result.resume_response["thread"]["id"] == thread,
            profile_scope::observed_launch(id.as_str(), 1).unwrap_or(Value::Null));
        assert_eq!(result.resume_response["thread"]["id"], thread);
        assert_eq!(result.resume_response["serviceTier"], "ultrafast");
        assert_eq!(profile_scope::observed_launch(id.as_str(), 1).unwrap()["applied"], true);
    });
    manager.disconnect(id.as_str()).unwrap();
}

#[test]
#[ignore = "requires the verified r81 executable and catalog in a private Windows fixture"]
fn project_ultrafast_r81_cold_start_probes_all_feature_pages() {
    r81_always(false);
}

#[test]
#[ignore = "requires the verified r81 executable and catalog in a private Windows fixture"]
fn project_ultrafast_r81_rejoin_preserves_the_resident_thread() {
    r81_always(true);
}

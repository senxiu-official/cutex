// Included only by the library and CLI test modules.
use cutex::agent_management::{AgentManagementSnapshot, ManagedAgentRecord, ProjectAuthority};
use cutex::director_address::management::{ChangeReason, ManagementExtension, NoticeRecord, NoticeState};
use cutex::role_revision::{CutexSessionId, Rfc3339};
use cutex::session::model::{CutexSessionRecord, CutexSessionStore};
use std::{fs, path::PathBuf, process::Command};

pub(super) fn private_child(test: &str) -> bool {
    const CHILD: &str = "CUTEX_DIRECTOR_NOTICE_ROUTE_TEST_CHILD";
    if cutex::config::env::var(CHILD).as_deref() == Ok(test) { return true; }
    let parent = PathBuf::from(cutex::config::env::var_os("CUTEX_TEST_PRIVATE_HOME").expect("marked private home"));
    assert!(parent.join(cutex::config::paths::PRIVATE_HOME_MARKER).is_file());
    let dir = parent.join(format!("director-test-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]));
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(&dir).unwrap();
    fs::write(dir.join(cutex::config::paths::PRIVATE_HOME_MARKER), "director dispatch test").unwrap();
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env("HOME", &dir)
        .env("USERPROFILE", &dir)
        .env_remove("TETHYS_UNE_TEST_PRIVATE_HOME").env("CUTEX_TEST_PRIVATE_HOME", &dir)
        .env_remove("TETHYS_UNE_HOME").env_remove("CUTEX_HOME")
        .env_remove(cutex::config::env::current_name(CHILD).as_ref())
        .env(CHILD, test)
        .output();
    fs::remove_dir_all(dir).unwrap();
    let result = status.unwrap();
    let stdout = String::from_utf8_lossy(&result.stdout);
    assert!(result.status.success() && stdout.contains("1 passed; 0 failed"),
        "isolated Director dispatch test failed:\n{stdout}\n{}", String::from_utf8_lossy(&result.stderr));
    false
}

pub(super) fn thread(index: usize) -> String {
    uuid::Uuid::from_u128(41 + index as u128).to_string()
}

pub(super) fn id(index: usize) -> CutexSessionId {
    CutexSessionId::new(format!("cutex.{}", thread(index))).unwrap()
}

pub(super) fn seed(recipients: usize, retired: Option<usize>) -> ManagementExtension {
    let root = cutex::config::paths::runtime_dir().unwrap().join("agent-management/v1");
    fs::create_dir_all(&root).unwrap();
    fs::File::create(root.join("agent-management-v1.lock")).unwrap();
    let project = cutex::agent_management::ProjectId::new("fixture-notices").unwrap();
    let stamp = Rfc3339::new("2026-12-26T01:00:00Z").unwrap();
    let mut roster: AgentManagementSnapshot = serde_json::from_value(serde_json::json!({
        "schema": "cutex/agent-management-store/v1",
        "store_revision": 1,
        "projects": {},
        "agents": {},
        "actions": {},
        "authority_receipts": {},
        "failure_events": {},
    })).unwrap();
    roster.projects.insert(project.clone(), ProjectAuthority {
        project_id: project.clone(), authorized_director_session: id(0), authority_epoch: 1, updated_at: stamp.clone(),
    });
    let mut sessions = CutexSessionStore::default();
    let mut ext = ManagementExtension::default();
    for index in 0..=recipients {
        let key = id(index);
        let mut record = CutexSessionRecord::new(key.as_str().into(), Some(thread(index)),
            cutex::platform::host::current_host_name(), root.to_string_lossy().into_owned(), None).unwrap();
        record.agent_enabled = true;
        record.registration_class = cutex::agent_bus::model::AgentRegistrationClass::Persistent;
        if index == 0 {
            record.runtime_generation = 1;
            record.current_runtime_agent_id = Some("fixture-director".into());
        }
        sessions.sessions.insert(key.as_str().into(), record);
        if index == 0 { continue; }
        let managed: ManagedAgentRecord = serde_json::from_value(serde_json::json!({
            "project_id": project, "cutex_session_id": key, "native_session_id": thread(index),
            "created_by_director_session": id(0),
            "spec":{"name":format!("Fixture {index}"),"cwd":root,"profile":"fixture","runtime_backend":"host",
                    "model":"fixture","reasoning":"medium","permissions":"read-only","approval_policy":"never",
                    "sandbox_mode":"read-only","groups":[]},
            "created_at":stamp,"retired_at":(retired == Some(index)).then_some(stamp.clone())
        })).unwrap();
        roster.agents.insert(key.clone(), managed);
        let notice_key = format!("notice-{index:04}");
        ext.notices.insert(notice_key.clone(), NoticeRecord {
            key: notice_key, change_id: "fixture-change".into(), project_id: project.clone(), recipient: key,
            old_director: Some(id(recipients + 1)), new_director: id(0), new_epoch: 1,
            reason: ChangeReason::OwnerAssigned, chain: Vec::new(), passive: true, wake: false,
            state: NoticeState::Pending, created_at: stamp.as_str().into(),
        });
    }
    fs::write(root.join("agent-management-v1.json"), serde_json::to_vec(&roster).unwrap()).unwrap();
    cutex::session::store::save_cutex_session_store(&sessions).unwrap();
    ext
}

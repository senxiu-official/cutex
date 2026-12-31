use super::*;
use crate::{
    artifacts::{self, host::tests::TestHost, host::ArtifactHost, tools},
    personal_assistants::{Config, Update},
};
use serde_json::{json, Value};
use std::path::Path;

pub(crate) fn child(case: &str) -> bool {
    if crate::config::env::var("CUTEX_PA_RESOURCES_CASE").as_deref() == Ok(case) {
        return false;
    }
    let _lock = crate::config::paths::test_home_env_lock();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", case, "--test-threads=1"])
        .env_remove("TETHYS_UNE_PA_RESOURCES_CASE")
        .env("CUTEX_PA_RESOURCES_CASE", case)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
    true
}

pub(crate) fn large_raw_fixture() -> (
    crate::profiles::lifecycle::tests::TestHome,
    TestHost,
    String,
    PathBuf,
    String,
) {
    let f = Fixture::new();
    let path = f.root.join("large.bin");
    std::fs::File::create(&path)
        .unwrap()
        .set_len(64 * 1024 * 1024 + 1)
        .unwrap();
    let result = f.call(
        &f.caller(),
        tools::ARTIFACT_PUBLISH,
        json!({"path":"large.bin"}),
    );
    assert_eq!(result["ok"], true, "{result}");
    let id = result["artifact_id"].as_str().unwrap().to_owned();
    (f._home, f.host, id, path, f.session)
}

fn register(store: &Store, name: &str) -> (Assistant, String, PathBuf) {
    let row = store
        .begin(
            "owner",
            &super::super::id("create"),
            Config {
                name: name.into(),
                profile: "fixture".into(),
                home_instance_id: crate::management::instance::instance_id(),
                project_ids: ["covered".into()].into(),
            },
            |_| Ok(()),
        )
        .unwrap();
    let session = format!("cutex.{}", uuid::Uuid::new_v4());
    let row = store.bind(&row.id, &session).unwrap();
    let root = crate::config::paths::config_dir()
        .unwrap()
        .join("personal-assistant-workspaces")
        .join(&row.id);
    crate::management::client_tokens::ensure_private_dir(&root).unwrap();
    let mut record = crate::session::model::CutexSessionRecord::new(
        session.clone(),
        Some("resources-thread".into()),
        crate::platform::host::current_host_name(),
        root.to_string_lossy().into_owned(),
        None,
    )
    .unwrap();
    record.agent_enabled = true;
    record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
    record.creation_action = Some(format!("human-agent:personal-assistant-{}", row.id));
    let mut sessions = crate::session::store::load_cutex_session_store().unwrap();
    sessions.sessions.insert(session.clone(), record);
    crate::session::store::save_cutex_session_store(&sessions).unwrap();
    (row, session, root)
}

struct Fixture {
    _home: crate::profiles::lifecycle::tests::TestHome,
    store: Store,
    row: Assistant,
    session: String,
    root: PathBuf,
    host: TestHost,
}
impl Fixture {
    fn new() -> Self {
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        let store = Store::open_default().unwrap();
        let (row, session, root) = register(&store, "Resource PA");
        let host = TestHost::new("pa-resources");
        host.set_session(&session, &root);
        host.projects
            .borrow_mut()
            .insert(session.clone(), row.coordination_project_id.clone());
        let db = store.connection().unwrap();
        let refs: BTreeSet<_> = ["covered", "uncovered"]
            .into_iter()
            .map(|p| row.config.project_ref(p))
            .collect();
        project_scope::save_state(&db, "projects", &refs).unwrap();
        drop(db);
        Self {
            _home: home,
            store,
            row,
            session,
            root,
            host,
        }
    }
    fn caller(&self) -> tools::Caller {
        tools::tests::caller(&self.session, Some(&self.row.coordination_project_id))
    }
    fn call(&self, caller: &tools::Caller, tool: &str, args: Value) -> Value {
        tools::handle(
            &self.host,
            caller,
            tool,
            args,
            &super::super::id("action"),
            chrono::Utc::now(),
        )
    }
    fn select(&self, projects: &[&str]) {
        let row = self.store.get(&self.row.id).unwrap();
        let revision = row.project_scope.as_ref().map_or(0, |scope| scope.revision);
        let include = projects.iter().map(|p| row.config.project_ref(p)).collect();
        self.store
            .save_project_scope(
                &row.id,
                &super::super::id("scope"),
                revision,
                &[],
                &include,
                &BTreeSet::new(),
            )
            .unwrap();
    }
    fn artifact(&self, scope: artifacts::Scope, name: &str, audience: &str) -> String {
        let root = self.host.workspace("source");
        std::fs::write(
            root.join(name),
            "x".repeat(artifacts::tools::PAGE_BYTES + 100),
        )
        .unwrap();
        artifacts::publish::publish(
            &self.host,
            &artifacts::publish::PublishRequest {
                notify_readers: false,
                scope,
                path: name.into(),
                base: Some(root.clone()),
                roots: vec![root.clone()],
                private_workspaces: Vec::new(),
                name_bases: vec![root],
                name: None,
                kind: None,
                audience: Some(audience.into()),
                purpose: None,
                note: None,
                producer: artifacts::Producer::owner(),
            },
            chrono::Utc::now(),
        )
        .unwrap()
        .version
        .reference
    }
}

#[test]
fn folder_revocation_reads_one_snapshot_then_refreshes_on_the_next_call() {
    if child("personal_assistants::resource_access::tests::folder_revocation_reads_one_snapshot_then_refreshes_on_the_next_call") { return; }
    let f = Fixture::new();
    let folder = |project: &str| project_scope::Folder {
        id: "group".into(),
        name: "Group".into(),
        members: BTreeSet::from([f.row.config.project_ref(project)]),
    };
    f.store
        .save_project_folders("folder-before", 0, &[folder("covered")])
        .unwrap();
    f.store
        .save_project_scope(
            &f.row.id,
            "group-scope",
            0,
            &[project_scope::Rule {
                id: "group".into(),
                scope: project_scope::Scope::Group {
                    group_id: "group".into(),
                    name: None,
                },
                effect: project_scope::Effect::Include,
            }],
            &BTreeSet::new(),
            &BTreeSet::new(),
        )
        .unwrap();
    let (snapshot, row) = assistant(&f.session).unwrap();
    f.store
        .save_project_folders("folder-after", 1, &[folder("uncovered")])
        .unwrap();
    let previous = project_scope::projection(&snapshot, &row).unwrap();
    assert_eq!(
        previous.projects,
        BTreeSet::from([f.row.config.project_ref("covered")])
    );
    drop(snapshot);
    assert_eq!(projects(&f.session), BTreeSet::from(["uncovered".into()]));
}

#[test]
fn artifact_scopes_refresh_on_grant_revoke_and_every_read_page() {
    if child("personal_assistants::resource_access::tests::artifact_scopes_refresh_on_grant_revoke_and_every_read_page") { return; }
    let f = Fixture::new();
    let caller = f.caller();
    f.store
        .save_scope_rules(
            &f.row.id,
            "observe-read",
            0,
            &[super::super::phase1::Rule {
                id: "all".into(),
                scope: super::super::phase1::Scope::All,
                role: super::super::phase1::Role::Observe,
                note: None,
            }],
        )
        .unwrap();
    let covered = f.artifact(artifacts::Scope::project("covered"), "covered.md", "team");
    let outside = f.artifact(
        artifacts::Scope::project("uncovered"),
        "outside.md",
        "owner",
    );
    let own = f.artifact(artifacts::Scope::session(&f.session), "own.md", "team");
    let read = |reference: &str, cursor| {
        f.call(
            &caller,
            tools::ARTIFACT_READ,
            json!({"ref":reference,"cursor":cursor}),
        )
    };
    assert_eq!(read(&covered, 0)["ok"], true);
    assert_eq!(read(&outside, 0)["code"], "artifact_not_found");
    let listing = f.call(&caller, tools::ARTIFACT_LIST, json!({}));
    assert_eq!(listing["items"].as_array().unwrap().len(), 1);
    f.select(&["covered", "uncovered"]);
    assert_eq!(read(&outside, 0)["ok"], true);
    assert_eq!(
        f.call(&caller, tools::ARTIFACT_LIST, json!({}))["items"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    f.select(&["uncovered"]);
    assert_eq!(
        read(&covered, tools::PAGE_BYTES)["code"],
        "artifact_not_found"
    );
    let listing = f.call(&caller, tools::ARTIFACT_LIST, json!({}));
    assert_eq!(listing["items"].as_array().unwrap().len(), 1);
    assert_eq!(listing["items"][0]["name"], "outside.md");
    assert_eq!(read(&own, 0)["ok"], true);
    let ordinary = tools::tests::caller("cutex.ordinary", Some("plain"));
    assert_eq!(
        f.call(&ordinary, tools::ARTIFACT_READ, json!({"ref":outside}))["code"],
        "artifact_not_found"
    );
    let scopes = (0..1200)
        .map(|n| artifacts::Scope::project(format!("scope-{n}")))
        .chain([artifacts::Scope::project("covered")])
        .collect();
    let (large, _) = f
        .host
        .store()
        .unwrap()
        .list(&artifacts::store::ListFilter {
            scopes: Some(scopes),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        large.len(),
        1,
        "large selections stay within SQLite expression and parameter limits"
    );
}

fn directory_link(target: &Path, link: &Path) {
    #[cfg(unix)]
    std::os::unix::fs::symlink(target, link).unwrap();
    #[cfg(windows)]
    crate::platform::shared_assets::link_directory(target, link).unwrap();
}

#[cfg(windows)]
#[test]
fn windows_sandbox_acl_allows_workspace_publication() {
    if child("personal_assistants::resource_access::tests::windows_sandbox_acl_allows_workspace_publication") {
        return;
    }
    let f = Fixture::new();
    assert!(workspace(&f.session, false).is_some());
    std::fs::write(f.root.join("note.md"), "PA note").unwrap();
    use std::os::windows::process::CommandExt;
    // Add a synthetic SID directly: icacls tries to resolve it as an account.
    let result = std::process::Command::new("C:/Windows/System32/WindowsPowerShell/v1.0/powershell.exe")
        .args(["-NoProfile", "-NonInteractive", "-Command", r#"
            $ErrorActionPreference = 'Stop'
            $directory = Get-Item -LiteralPath $env:CUTEX_TEST_PA_ACL_ROOT
            $acl = $directory.GetAccessControl('Access')
            $sid = [System.Security.Principal.SecurityIdentifier]::new('S-1-5-21-1001-1002-1003-1004')
            $rule = [System.Security.AccessControl.FileSystemAccessRule]::new(
                $sid, 'Modify', 'ContainerInherit,ObjectInherit', 'None', 'Allow')
            $acl.AddAccessRule($rule)
            $directory.SetAccessControl($acl)
        "#])
        .env_remove("TETHYS_UNE_TEST_PA_ACL_ROOT")
        .env("CUTEX_TEST_PA_ACL_ROOT", &f.root)
        .creation_flags(0x08000000)
        .output()
        .unwrap();
    assert!(result.status.success(), "{result:?}");
    assert!(matches!(
        crate::platform::private_fs::open_validated_directory(&f.root),
        Err(crate::platform::private_fs::PrivateFsError::DaclNotPrivate)
    ));
    let caller = f.caller();
    f.host.settings.borrow_mut().max_blob_bytes = 1;
    let published = f.call(&caller, tools::ARTIFACT_PUBLISH, json!({"path":"note.md"}));
    assert!(workspace(&f.session, false).is_some(), "{published}");
    assert_eq!(published["ok"], true, "{published}");

    let row = f.store.get(&f.row.id).unwrap();
    f.store
        .configure(
            "owner",
            &row.id,
            "disable",
            row.revision,
            &Update::Enabled { enabled: false },
            |_| Ok(()),
        )
        .unwrap();
    assert!(workspace(&f.session, false).is_none());
    assert!(workspace(&f.session, true).is_some());
    let existing = f.call(&caller, tools::ARTIFACT_READ, json!({"ref":published["ref"]}));
    assert_eq!(existing["ok"], true, "{existing}");
}

#[cfg(windows)]
fn windows_icacls(path: &Path, args: &[&str]) -> std::process::Output {
    use std::os::windows::process::CommandExt;
    std::process::Command::new("C:/Windows/System32/icacls.exe")
        .arg(path)
        .args(args)
        .creation_flags(0x08000000)
        .output()
        .unwrap()
}

#[test]
fn only_the_registered_private_workspace_can_publish_in_the_cutex_home() {
    if child("personal_assistants::resource_access::tests::only_the_registered_private_workspace_can_publish_in_the_cutex_home") { return; }
    let f = Fixture::new();
    let caller = f.caller();
    std::fs::write(f.root.join("note.md"), "PA note").unwrap();
    f.host.settings.borrow_mut().max_blob_bytes = 1;
    let published = f.call(&caller, tools::ARTIFACT_PUBLISH, json!({"path":"note.md"}));
    assert_eq!(published["ok"], true, "{published}");
    let reference = published["ref"].as_str().unwrap();
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        let writer = std::fs::OpenOptions::new()
            .write(true)
            .open(f.root.join("note.md"))
            .unwrap();
        assert_eq!(
            f.call(&caller, tools::ARTIFACT_PUBLISH, json!({"path":"note.md"}))["ok"],
            true,
            "a normal open writer must not be mistaken for a path violation"
        );
        drop(writer);
        let exclusive = std::fs::OpenOptions::new()
            .read(true)
            .share_mode(0)
            .open(f.root.join("note.md"))
            .unwrap();
        let busy = f.call(&caller, tools::ARTIFACT_PUBLISH, json!({"path":"note.md"}));
        assert_eq!(busy["code"], "persistence_unavailable", "{busy}");
        assert!(busy.to_string().contains("retry"));
        drop(exclusive);
    }
    let found = f
        .host
        .store()
        .unwrap()
        .get(published["artifact_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(
        found.scope.id, f.row.coordination_project_id,
        "scope reads never change publication ownership"
    );
    assert_eq!(found.latest.storage, "external");
    assert_eq!(
        f.call(&caller, tools::ARTIFACT_READ, json!({"ref":reference}))["ok"],
        true
    );
    let (_, _, other_root) = register(&f.store, "Other PA");
    std::fs::write(other_root.join("other.md"), "other PA").unwrap();
    let home = crate::config::paths::config_dir().unwrap();
    std::fs::write(home.join("settings.md"), "home state").unwrap();
    let hardlink = f.root.join("hardlink.md");
    std::fs::hard_link(home.join("settings.md"), &hardlink).unwrap();
    for limit in [1, 64 * 1024 * 1024] {
        f.host.settings.borrow_mut().max_blob_bytes = limit;
        assert_eq!(
            f.call(
                &caller,
                tools::ARTIFACT_PUBLISH,
                json!({"path":"hardlink.md"})
            )["code"],
            "artifact_path_forbidden"
        );
    }
    f.host.settings.borrow_mut().max_blob_bytes = 1;
    let workspace_proof = artifacts::paths::PrivateWorkspace::for_session(&f.session).unwrap();
    let handle = std::fs::File::open(f.root.join("note.md")).unwrap();
    let moved = home.join("moved-note.md");
    std::fs::rename(f.root.join("note.md"), &moved).unwrap();
    assert!(
        workspace_proof.validate_file(&handle).is_err(),
        "the held descriptor must still be inside the registered workspace"
    );
    std::fs::rename(moved, f.root.join("note.md")).unwrap();
    drop(handle);
    f.host
        .paths
        .borrow_mut()
        .get_mut(&f.session)
        .unwrap()
        .writable_roots
        .extend([home.clone(), other_root.clone()]);
    for path in [other_root.join("other.md"), home.join("settings.md")] {
        assert_eq!(
            f.call(&caller, tools::ARTIFACT_PUBLISH, json!({"path":path}))["code"],
            "artifact_path_forbidden"
        );
    }
    for name in [".env", ".git/private.md", ".cutex/private.md"] {
        let path = f.root.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, "private fixture").unwrap();
        assert_eq!(
            f.call(&caller, tools::ARTIFACT_PUBLISH, json!({"path":name}))["code"],
            "artifact_path_forbidden"
        );
    }
    for field in ["scope", "projectId", "pa_workspace"] {
        let mut args = json!({"path":"note.md"});
        args[field] = json!("covered");
        assert_eq!(
            f.call(&caller, tools::ARTIFACT_PUBLISH, args)["code"],
            "invalid_arguments"
        );
    }
    directory_link(&other_root, &f.root.join("escape"));
    assert_eq!(
        f.call(
            &caller,
            tools::ARTIFACT_PUBLISH,
            json!({"path":"escape/other.md"})
        )["code"],
        "artifact_path_forbidden"
    );
    let saved = f.root.with_extension("saved");
    std::fs::rename(&f.root, &saved).unwrap();
    directory_link(&other_root, &f.root);
    #[cfg(windows)]
    assert!(matches!(
        crate::platform::private_fs::validate_pa_workspace_directory(&f.root),
        Err(crate::platform::private_fs::PrivateFsError::ReparsePoint)
    ));
    assert_eq!(
        f.call(&caller, tools::ARTIFACT_PUBLISH, json!({"path":"other.md"}))["code"],
        "artifact_path_forbidden"
    );
    #[cfg(windows)]
    std::fs::remove_dir(&f.root).unwrap();
    #[cfg(unix)]
    std::fs::remove_file(&f.root).unwrap();
    std::fs::rename(saved, &f.root).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&f.root, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    #[cfg(windows)]
    {
        let result = windows_icacls(&f.root, &["/inheritance:e"]);
        assert!(result.status.success(), "{result:?}");
    }
    assert_eq!(
        f.call(&caller, tools::ARTIFACT_PUBLISH, json!({"path":"note.md"}))["code"],
        "artifact_path_forbidden"
    );
    assert!(
        workspace(&f.session, false).is_none(),
        "read checks must not repair the ACL"
    );
    crate::management::client_tokens::ensure_private_dir(&f.root).unwrap();
    let ordinary = tools::tests::caller("cutex.ordinary", None);
    f.host.set_session(&ordinary.session, &f.root);
    assert_eq!(
        f.call(
            &ordinary,
            tools::ARTIFACT_PUBLISH,
            json!({"path":"note.md"})
        )["code"],
        "artifact_path_forbidden"
    );
    let plain = f.host.workspace("ordinary");
    std::fs::write(plain.join("ok.md"), "ok").unwrap();
    f.host.set_session(&ordinary.session, &plain);
    assert_eq!(
        f.call(&ordinary, tools::ARTIFACT_PUBLISH, json!({"path":"ok.md"}))["ok"],
        true
    );
    let ancient = plain.join("ancient.md");
    std::fs::write(&ancient, "small ordinary result").unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&ancient)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH - std::time::Duration::from_secs(1))
        .unwrap();
    f.host.settings.borrow_mut().max_blob_bytes = 64 * 1024 * 1024;
    let ancient_result = f.call(
        &ordinary,
        tools::ARTIFACT_PUBLISH,
        json!({"path":"ancient.md"}),
    );
    assert_eq!(
        ancient_result["ok"], true,
        "ordinary small blobs must not require a source stamp: {ancient_result}"
    );
    let row = f.store.get(&f.row.id).unwrap();
    f.store
        .configure(
            "owner",
            &row.id,
            "disable",
            row.revision,
            &Update::Enabled { enabled: false },
            |_| Ok(()),
        )
        .unwrap();
    let old = f.call(&caller, tools::ARTIFACT_READ, json!({"ref":reference}));
    assert_eq!(
        old["ok"], true,
        "a paused PA's existing external artifact remains readable"
    );
    assert_eq!(
        f.call(&caller, tools::ARTIFACT_PUBLISH, json!({"path":"note.md"}))["code"],
        "artifact_path_forbidden"
    );
}

#[test]
fn service_scope_reads_revoke_immediately_without_operations_or_private_fields() {
    if child("personal_assistants::resource_access::tests::service_scope_reads_revoke_immediately_without_operations_or_private_fields") { return; }
    use crate::services::{
        agent_api::{handle_with_policy, AgentServicePolicy},
        store::{Caller, ServiceStore},
    };
    let f = Fixture::new();
    let services = ServiceStore::new(f.host.workspace("services"), "fixture");
    let policy = AgentServicePolicy {
        boundary: Some(crate::agent_bus::boundary::AgentBoundary::default()),
        ..AgentServicePolicy::permissive()
    };
    let caller = Caller::Agent {
        cutex_session_id: f.session.clone(),
        project_id: Some(f.row.coordination_project_id.clone()),
    };
    for (slug, project) in [
        ("covered-service", "covered"),
        ("uncovered-service", "uncovered"),
    ] {
        let owner = Caller::Agent {
            cutex_session_id: format!("cutex.{}", uuid::Uuid::new_v4()),
            project_id: Some(project.into()),
        };
        services.register(serde_json::from_value(json!({"slug":slug,"runtime":"managed","command":"fixture {port}","cwd":f.host.workspace("service-cwd"),"env":{"SECRET":"fixture"}})).unwrap(), &owner).unwrap();
    }
    services
        .register(
            serde_json::from_value(json!({"slug":"mine"})).unwrap(),
            &caller,
        )
        .unwrap();
    let call =
        |args: Value| handle_with_policy(&services, &caller, args.to_string().as_bytes(), &policy);
    let list = call(json!({"op":"list"}));
    assert_eq!(list["services"].as_array().unwrap().len(), 2);
    let covered = list["services"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["slug"] == "covered-service")
        .unwrap();
    assert_eq!(covered["youMayManage"], false);
    for field in ["command", "cwd", "env", "envKeys", "pid"] {
        assert!(covered.get(field).is_none(), "{field}");
    }
    for request in [
        json!({"op":"update","args":{"slug":"covered-service","displayName":"changed"}}),
        json!({"op":"restart","args":{"slug":"covered-service"}}),
        json!({"op":"unregister","args":{"slug":"covered-service"}}),
    ] {
        assert_eq!(call(request)["ok"], false);
        assert!(services.get("covered-service").is_ok());
    }
    assert_eq!(
        call(json!({"op":"list","args":{"mine":true}}))["services"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let roster = crate::agent_management::AgentManagementStore::open_default().unwrap();
    roster.with_state(true, |mut snapshot| {
        let project = crate::agent_management::ProjectId::new("covered").unwrap();
        snapshot.projects.insert(project, serde_json::from_value(json!({
            "project_id":"covered", "authorized_director_session":"cutex.00000000-0000-0000-0000-000000000099",
            "authority_epoch":1,"updated_at":"2026-10-28T00:00:00Z"
        })).unwrap());
        Ok((snapshot, (), true))
    }).unwrap();
    let mut db = f.store.connection().unwrap();
    let tx = db.transaction().unwrap();
    let mut row = Store::by_session(&tx, &f.session).unwrap();
    row.grants.tier = crate::personal_assistants::Tier::ProjectAdmin;
    Store::save(&tx, &row).unwrap();
    tx.commit().unwrap();
    assert_eq!(call(json!({"op":"update","args":{"slug":"covered-service","displayName":"PA update"}}))["ok"], true);
    assert_eq!(call(json!({"op":"touch","args":{"slug":"covered-service"}}))["ok"], true);
    assert_eq!(call(json!({"op":"touch","args":{"slug":"uncovered-service"}}))["ok"], false);
    f.select(&["uncovered"]);
    assert_eq!(call(json!({"op":"touch","args":{"slug":"covered-service"}}))["ok"], false);
    let list = call(json!({"op":"list"}));
    let slugs: Vec<_> = list["services"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["slug"].as_str().unwrap())
        .collect();
    assert_eq!(slugs, ["mine", "uncovered-service"]);
    let ordinary = Caller::Agent {
        cutex_session_id: "cutex.ordinary".into(),
        project_id: Some("plain".into()),
    };
    assert!(
        handle_with_policy(&services, &ordinary, br#"{"op":"list"}"#, &policy)["services"]
            .as_array()
            .unwrap()
            .is_empty()
    );
}

use super::*;
use crate::agent_bus::model::AgentRegistrationClass;
use crate::agent_management::{
    AgentManagementInvocation, AgentManagementStore, ProjectAuthority, ProjectLifecycle,
    ProjectStateRecord,
};
use crate::management::v2::server::personal_assistant_fixture_context;
use crate::personal_assistants::{Config, Update};
use crate::session::store as sessions;

#[test]
fn rename_schema_matches_read_and_write_arguments() {
    let tool = definitions().into_iter().find(|tool| tool["name"] == RENAME).unwrap();
    let schema = jsonschema::validator_for(&tool["inputSchema"]).unwrap();
    let check = |args: Value, expected: bool| {
        assert_eq!(schema.is_valid(&args), expected, "{args}");
        assert_eq!(serde_json::from_value::<RenameArgs>(args.clone()).is_ok(), expected, "{args}");
    };
    let read = json!({"op":"read","projectRef":{"instanceId":"local","projectId":"team"},
        "target":"cutex.member"});
    let mut write = read.clone();
    write["op"] = json!("rename");
    write["actionId"] = json!("change-name");
    write["expectedRevision"] = json!(1);
    write["name"] = json!("Helper");
    check(read.clone(), true);
    check(write.clone(), true);
    for field in ["actionId", "expectedRevision", "name"] {
        let mut extra = read.clone();
        extra[field] = write[field].clone();
        check(extra, false);
        let mut missing = write.clone();
        missing.as_object_mut().unwrap().remove(field);
        check(missing, false);
    }
    for mut args in [read, write] {
        args["caller"] = json!("untrusted");
        check(args, false);
    }
}

#[test]
fn strict_arguments_keep_identity_and_account_out_of_member_writes() {
    let mut settings = json!({
        "actionId":"scope","projectRef":{"instanceId":"local","projectId":"team"},
        "target":"cutex.member","scope":null
    });
    assert_eq!(
        serde_json::from_value::<SettingsArgs>(settings.clone()).unwrap().scope,
        Some(None),
    );
    for field in ["actor", "profile", "account", "permissions", "runtimeAgentId", "model"] {
        settings[field] = Value::Null;
        assert!(
            serde_json::from_value::<SettingsArgs>(settings.clone()).is_err(),
            "accepted {field}",
        );
        settings.as_object_mut().unwrap().remove(field);
    }
    let mut rename = json!({
        "op":"read","projectRef":{"instanceId":"local","projectId":"team"},
        "target":"cutex.member"
    });
    assert!(serde_json::from_value::<RenameArgs>(rename.clone()).is_ok());
    rename["actionId"] = json!("read-with-write-argument");
    assert!(serde_json::from_value::<RenameArgs>(rename).is_err());
}

#[test]
fn paused_revoked_or_out_of_scope_member_writes_fail() {
    const PROBE: &str = "CUTEX_PA_MEMBER_SETTINGS_TEST";
    const CASE: &str = "personal_assistants::paset::tests::paused_revoked_or_out_of_scope_member_writes_fail";
    if crate::config::env::var_os(PROBE).is_none() {
        let _lock = crate::config::paths::test_home_env_lock();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", CASE, "--test-threads=1"])
            .env_remove(crate::config::env::current_name(PROBE).as_ref())
            .env(PROBE, "1")
            .output()
            .unwrap();
        assert!(output.status.success(), "{}\n{}",
            String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
        assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
        return;
    }

    const CALLER: &str = "cutex.paset-pa";
    const MEMBER: &str = "cutex.paset-worker";
    const DIRECTOR: &str = "cutex.paset-director";
    const OUTSIDE: &str = "cutex.paset-outside";
    let home = crate::profiles::lifecycle::tests::TestHome::new();
    let host = crate::platform::host::current_host_name();
    let home_id = crate::management::instance::instance_id();
    let cwd = home.root().display().to_string();
    let project = ProjectId::new("paset-team").unwrap();
    let outside_project = ProjectId::new("paset-outside").unwrap();
    let pa = Store::open_default().unwrap();
    let assistant = pa.begin("owner", "pa-setup", Config {
        name: "Settings fixture PA".into(),
        profile: "fixture".into(),
        home_instance_id: home_id.clone(),
        project_ids: [project.as_str().into()].into(),
    }, |_| Ok(())).unwrap();
    let assistant = pa.bind(&assistant.id, CALLER).unwrap();
    let roster = AgentManagementStore::open_default().unwrap();
    roster.with_state(true, |mut state| {
        let at = crate::agent_management::now();
        for id in [&project, &outside_project] {
            state.project_states.insert(id.clone(), ProjectStateRecord {
                project_id: id.clone(),
                lifecycle: ProjectLifecycle::Active,
                revision: 1,
                created_at: at.clone(),
                updated_at: at.clone(),
                archived_at: None,
                workspace_root: None,
                allow_director_ultrafast: false,
                last_director_epoch: (id == &project).then_some(1),
            });
        }
        state.projects.insert(project.clone(), ProjectAuthority {
            project_id: project.clone(),
            authorized_director_session: CutexSessionId::new(DIRECTOR).unwrap(),
            authority_epoch: 1,
            updated_at: at.clone(),
        });
        for (id, name, project) in [
            (MEMBER, "PA Scope Worker", &project),
            (DIRECTOR, "PA Scope Chief", &project),
            (OUTSIDE, "PA Other Worker", &outside_project),
        ] {
            state.agents.insert(CutexSessionId::new(id).unwrap(), serde_json::from_value(json!({
                "project_id":project,"cutex_session_id":id,"native_session_id":format!("thread-{id}"),
                "created_at":at,"spec":{"name":name,"cwd":cwd,"profile":"fixture",
                    "runtime_backend":"codex","model":"fixture","reasoning":"medium",
                    "permissions":"default","approval_policy":"on-request",
                    "sandbox_mode":"workspace-write","groups":[]}
            })).unwrap());
        }
        Ok((state, (), true))
    }).unwrap();
    let mut records = sessions::load_cutex_session_store().unwrap();
    for (id, name) in [
        (CALLER, "Settings fixture PA"),
        (MEMBER, "PA Scope Worker"),
        (DIRECTOR, "PA Scope Chief"),
        (OUTSIDE, "PA Other Worker"),
    ] {
        let mut row = CutexSessionRecord::new(id.into(), Some(format!("thread-{id}")),
            host.clone(), cwd.clone(), None).unwrap();
        row.formal_agent_name = Some(name.into());
        row.registration_class = AgentRegistrationClass::Persistent;
        row.agent_enabled = true;
        if id == CALLER {
            row.creation_action = Some(format!("human-agent:personal-assistant-{}", assistant.id));
            row.runtime_generation = 1;
            row.current_runtime_agent_id = Some("current-paset".into());
        }
        records.sessions.insert(id.into(), row);
    }
    sessions::save_cutex_session_store(&records).unwrap();
    let caller = VerifiedCaller::verify(AgentManagementInvocation {
        caller_cutex_session: CutexSessionId::new(CALLER).unwrap(),
        caller_runtime_agent_id: "current-paset".into(),
    }, 1, &format!("thread-{CALLER}")).unwrap();

    let project_ref = json!({"instanceId":home_id, "projectId":project});
    let scope_args = json!({"actionId":"set-scope","projectRef":project_ref,"target":MEMBER,"scope":"Verify releases"});
    let read_args = json!({"op":"read","projectRef":project_ref,"target":MEMBER});
    let context = personal_assistant_fixture_context();
    let set = |args: &Value| settings_with_context(&pa, &caller, args, context);
    let rename = |args: &Value| call(&pa, &caller, RENAME, args);
    let code = |error: anyhow::Error| super::super::error_status(&error).1;
    assert_eq!(code(set(&scope_args).unwrap_err()), "assistant_capability_disabled");
    assert_eq!(code(rename(&read_args).unwrap_err()), "assistant_capability_disabled");
    let assistant = pa.configure("owner", &assistant.id, "enable-paset", assistant.revision, &Update::Parity {
        parity: parity::Settings { member_settings:true, member_rename:true, ..Default::default() }
    }, |_| Ok(())).unwrap();

    for id in [DIRECTOR, OUTSIDE, CALLER, "cutex.paset-unknown"] {
        let mut settings = scope_args.clone();
        settings["target"] = json!(id);
        assert!(set(&settings).is_err(), "{id}");
        let mut read = read_args.clone();
        read["target"] = json!(id);
        assert!(rename(&read).is_err(), "{id}");
    }
    let mut wrong_project = read_args.clone();
    wrong_project["projectRef"]["projectId"] = json!(outside_project);
    wrong_project["target"] = json!(OUTSIDE);
    assert!(rename(&wrong_project).is_err());
    let mut wrong_host = scope_args.clone();
    wrong_host["projectRef"]["instanceId"] = json!("paired-host");
    assert_eq!(code(set(&wrong_host).unwrap_err()), "destination_scope_required");

    let first_settings = set(&scope_args).unwrap();
    assert_eq!(first_settings["state"], "applied");
    assert_eq!(set(&scope_args).unwrap(), first_settings);
    {
        use crate::agent_bus::operation_notices::{Actor, Change, Fact};
        let db = rusqlite::Connection::open(roster.root().join("roster.sqlite3")).unwrap();
        let mut query = db.prepare("SELECT fact FROM operation_notice_facts").unwrap();
        let notices: Vec<Fact> = query.query_map([], |r| r.get::<_, String>(0)).unwrap()
            .map(|row| serde_json::from_str::<Fact>(&row.unwrap()).unwrap())
            .filter(|fact| fact.change == Change::PermissionsChanged && fact.subject.as_deref() == Some(MEMBER))
            .collect();
        assert_eq!(notices.len(), 1, "replay must not duplicate a scope notification");
        assert_eq!(notices[0].actor, Actor::PersonalAssistant { session: CALLER.into() });
    }
    let mut conflict = scope_args.clone();
    conflict["scope"] = json!("Conflicting payload");
    assert_eq!(set(&conflict).unwrap()["code"], "action_id_payload_conflict");

    let read = rename(&read_args).unwrap();
    assert_eq!(read["name"], "PA Scope Worker");
    let mut rename_args = json!({
        "op":"rename","projectRef":project_ref,"target":MEMBER,"name":"PA Release Worker",
        "actionId":"rename-worker","expectedRevision":read["revision"]
    });
    let mut stale = rename_args.clone();
    stale["expectedRevision"] = json!(read["revision"].as_u64().unwrap() + 1);
    assert_eq!(code(rename(&stale).unwrap_err()), "stale_session_revision");

    let asks = crate::asks::store::AskStore::open_default().unwrap();
    asks.with_state(|state| {
        state.project_control.projects.insert(project.as_str().into(), crate::asks::project_control::RunControl {
            project_id: project.as_str().into(), epoch: 1,
            pause_id: Some("paused-for-test".into()), requested_by: None, requested_at: None,
            mode: Default::default(), scope: Default::default(), note: None, membership_revision: 0,
            excluded_session_ids: Default::default(), members: Default::default(), interrupt_unknown: Default::default(),
            notice_claimed: Default::default(),
        });
    }).unwrap();
    assert_eq!(rename(&read_args).unwrap(), read);
    assert_eq!(code(rename(&rename_args).unwrap_err()), "member_or_project_paused");
    assert_eq!(code(set(&scope_args).unwrap_err()), "member_or_project_paused");
    asks.with_state(|state| { state.project_control.projects.remove(project.as_str()); }).unwrap();

    let first_rename = rename(&rename_args).unwrap();
    assert_eq!(first_rename["event"]["newName"], "PA Release Worker");
    assert_eq!(first_rename["event"]["actor"], format!("personal-assistant:{}:{CALLER}", assistant.id));
    let replay = rename(&rename_args).unwrap();
    assert_eq!(replay["event"], first_rename["event"]);
    assert_eq!(replay["replayed"], true);
    rename_args["name"] = json!("Conflicting Rename");
    assert_eq!(code(rename(&rename_args).unwrap_err()), "idempotency_conflict");

    pa.configure("owner", &assistant.id, "revoke-paset", assistant.revision, &Update::Parity {
        parity: parity::Settings::default()
    }, |_| Ok(())).unwrap();
    assert_eq!(code(rename(&read_args).unwrap_err()), "assistant_capability_disabled");
    assert_eq!(code(set(&scope_args).unwrap_err()), "assistant_capability_disabled");
    assert_eq!(sessions::shared_session_row(MEMBER).unwrap().unwrap().formal_agent_name.as_deref(),
        Some("PA Release Worker"));
}

use super::*;
use crate::{
    agent_bus::model::AgentRegistrationClass,
    agent_management::{
        AgentManagementInvocation, CurrentProjectMembership, ManagedAgentRecord, ManagedAgentSpec,
        ProjectAuthority,
    },
    personal_assistants::{Config, Update},
    profiles::lifecycle::tests::TestHome,
    role_revision::{CutexSessionId, Rfc3339},
    session::{
        model::CutexSessionRecord,
        store::{load_cutex_session_store, save_cutex_session_store},
    },
};
use chrono::Duration;

thread_local! {
    static BEFORE_SCHEDULE_PUBLISH: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

pub(super) fn before_schedule_publish() {
    if let Some(hook) = BEFORE_SCHEDULE_PUBLISH.with(std::cell::RefCell::take) {
        hook();
    }
}

#[test]
fn pa_schedules_rejects_actor_confirmation_and_owner_source_fields() {
    let valid = json!({"operation":{
        "kind":"create","actionId":"fixture","message":"Check notes.","rule":{"kind":"interval","hours":2}
    }});
    assert!(tool_arguments::parse::<Args>(&valid, "").is_ok());
    for field in ["actor", "projectId", "source", "owner", "confirmed", "approvalId"] {
        let mut root = valid.clone();
        root[field] = json!("injected");
        assert!(tool_arguments::parse::<Args>(&root, "").is_err(), "{field}");
        let mut operation = valid.clone();
        operation["operation"][field] = json!("injected");
        assert!(tool_arguments::parse::<Args>(&operation, "").is_err(), "{field}");
    }
    let mut scoped = valid.clone();
    scoped["targetSessionId"] = json!(format!("cutex.{}", uuid::Uuid::new_v4()));
    assert!(tool_arguments::parse::<Args>(&scoped, "").is_ok());
    let nested_target = scoped["targetSessionId"].clone();
    scoped["operation"]["targetSessionId"] = nested_target;
    assert!(tool_arguments::parse::<Args>(&scoped, "").is_err());
    let mut nested = valid.clone();
    nested["operation"]["rule"]["actor"] = json!("injected");
    assert!(tool_arguments::parse::<Args>(&nested, "").is_err());
    assert!(before_sequence("9007199254740993").is_ok());
    for cursor in ["0", "-1", "+1", "01", "9223372036854775808"] {
        assert!(before_sequence(cursor).is_err());
    }
}

#[test]
fn pa_schedules_respects_current_grants_scope_revisions_and_run_provenance() {
    const CASE: &str =
        "personal_assistants::pasched::tests::pa_schedules_respects_current_grants_scope_revisions_and_run_provenance";
    const CHILD: &str = "CUTEX_PA_PARITY_SCHEDULE_TEST_CHILD";
    if crate::config::env::var_os(CHILD).is_none() {
        let _lock = crate::config::paths::test_home_env_lock();
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", CASE, "--test-threads=1"])
            .env_remove(crate::config::env::current_name(CHILD).as_ref())
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            child.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&child.stdout),
            String::from_utf8_lossy(&child.stderr)
        );
        assert!(String::from_utf8_lossy(&child.stdout).contains("1 passed"));
        return;
    }
    let _home = TestHome::new();
    let store = Store::open_default().unwrap();
    let assistant = store
        .begin(
            "owner",
            "fixture-pa",
            Config {
                name: "Schedule fixture PA".into(),
                profile: "fixture".into(),
                home_instance_id: crate::management::instance::instance_id(),
                project_ids: ["work".into(), "second".into()].into(),
            },
            |_| Ok(()),
        )
        .unwrap();
    let session = CutexSessionId::new(format!("cutex.{}", uuid::Uuid::new_v4())).unwrap();
    store.bind(&assistant.id, session.as_str()).unwrap();
    let mut record = CutexSessionRecord::new(
        session.as_str().into(),
        Some("fixture-thread".into()),
        crate::platform::host::current_host_name(),
        ".".into(),
        None,
    )
    .unwrap();
    record.creation_action = Some(format!("human-agent:personal-assistant-{}", assistant.id));
    record.runtime_generation = 1;
    record.current_runtime_agent_id = Some("fixture-runtime".into());
    record.agent_enabled = true;
    record.registration_class = AgentRegistrationClass::Persistent;
    let mut sessions = load_cutex_session_store().unwrap();
    sessions.sessions.insert(session.as_str().into(), record);
    save_cutex_session_store(&sessions).unwrap();
    let caller = VerifiedCaller::verify(
        AgentManagementInvocation {
            caller_cutex_session: session.clone(),
            caller_runtime_agent_id: "fixture-runtime".into(),
        },
        1,
        "fixture-thread",
    )
    .unwrap();
    let set_grants = |action: &str, schedule_read, schedule_write| {
        let current = store.get(&assistant.id).unwrap();
        store
            .configure(
                "owner",
                &assistant.id,
                action,
                current.revision,
                &Update::Parity {
                    parity: parity::Settings {
                        schedule_read,
                        schedule_write,
                        ..Default::default()
                    },
                },
                |_| Ok(()),
            )
            .unwrap();
    };
    let invoke = |operation| call(&store, &caller, TOOL, &json!({"operation":operation}));
    let list = json!({"kind":"list"});
    let create = json!({
        "kind":"create","actionId":"create","message":"Check notes.","rule":{"kind":"interval","hours":1},
        "enabled":false,
    });
    assert_eq!(invoke(list.clone()).unwrap()["data"], json!([]));
    assert!(invoke(create.clone()).is_err());
    set_grants("write-only", false, true);
    assert!(invoke(list.clone()).is_err());
    let created = invoke(create.clone()).unwrap();
    assert_eq!(created["origin"], "personalAssistant");
    assert_eq!(created["actor"]["assistantId"], assistant.id);
    assert!(created.get("source").is_none());
    assert_eq!(created["result"]["enabled"], false);
    assert_eq!(created["result"]["targetSessionId"], session.as_str());
    assert_eq!(invoke(create.clone()).unwrap(), created);
    let mut conflict = create.clone();
    conflict["message"] = json!("Conflicting payload.");
    assert_eq!(invoke(conflict).unwrap_err().to_string(), "action_conflict");
    let id = created["result"]["id"].as_str().unwrap();

    set_grants("read-write", true, true);
    let schedules = schedules::Store::open_default().unwrap();
    let now = Utc::now();
    let foreign = schedules
        .create(
            schedules::CreateArgs {
                action_id: "foreign-schedule".into(),
                target_session_id: format!("cutex.{}", uuid::Uuid::new_v4()),
                message: "Another agent's task".into(),
                rule: Rule::Interval { hours: 1 },
                enabled: false,
            },
            now,
            &Utc,
            |_| Ok(()),
        )
        .unwrap();
    let template = schedules
        .create_linked(
            schedules::CreateArgs {
                action_id: "template-fixture".into(),
                target_session_id: session.as_str().into(),
                message: "Confirmed project template".into(),
                rule: Rule::Interval { hours: 1 },
                enabled: false,
            },
            Some(crate::personal_assistants::recurring::Template {
                assistant_id: assistant.id.clone(),
                assistant_revision: 1,
                project_ref: crate::personal_assistants::ProjectRef {
                    instance_id: assistant.config.home_instance_id.clone(),
                    project_id: "fixture".into(),
                },
                template_revision: 1,
                confirmed_seat: crate::personal_assistants::Seat {
                    session_id: None,
                    epoch: 0,
                },
                task: crate::personal_assistants::recurring::CoordinationTask::ProjectStatus,
            }),
            now,
            &Utc,
            |_| Ok(()),
        )
        .unwrap();
    assert_eq!(invoke(list.clone()).unwrap()["data"].as_array().unwrap().len(), 1);
    for outside_scope in [foreign, template] {
        for kind in ["read", "history"] {
            let error = invoke(json!({"kind":kind,"id":outside_scope.id})).unwrap_err();
            assert!(matches!(error.downcast_ref::<schedules::Error>(), Some(schedules::Error::NotFound)));
        }
        for kind in ["pause", "delete"] {
            let error = invoke(json!({
                "kind":kind,"id":outside_scope.id,"actionId":"outside-scope","expectedRevision":1,
            }))
            .unwrap_err();
            assert!(matches!(error.downcast_ref::<schedules::Error>(), Some(schedules::Error::NotFound)));
        }
    }

    let update = invoke(json!({
        "kind":"update","id":id,"actionId":"update","expectedRevision":1,
        "message":"Read the updated notes.","rule":{"kind":"interval","hours":2},"enabled":true,
    })).unwrap();
    assert_eq!(update["result"]["revision"], 2);
    let stale = invoke(json!({"kind":"pause","id":id,"actionId":"stale","expectedRevision":1}))
        .unwrap_err();
    assert!(matches!(stale.downcast_ref::<schedules::Error>(), Some(schedules::Error::Conflict(_))));
    let (status, body) = crate::personal_assistants::tools::error_response(&stale);
    assert_eq!(status, 409);
    assert_eq!(body["error"]["code"], "revision_conflict");
    assert_eq!(body["error"]["details"], json!({"currentRevision":2}));
    let pause = invoke(json!({"kind":"pause","id":id,"actionId":"pause","expectedRevision":2})).unwrap();
    assert_eq!(pause["result"]["enabled"], false);
    assert!(pause["result"]["nextRunAt"].is_null());
    assert!(schedules.claim(now + Duration::hours(10), &Utc, 8).unwrap().is_empty());

    let resume_operation = json!({"kind":"resume","id":id,"actionId":"resume","expectedRevision":3});
    let resume = invoke(resume_operation.clone()).unwrap();
    assert_eq!(resume["result"]["message"], "Read the updated notes.");
    assert_eq!(resume["result"]["rule"], json!({"kind":"interval","hours":2}));
    assert_eq!(resume["result"]["revision"], 4);
    assert_eq!(resume["result"]["enabled"], true);
    assert_eq!(resume, invoke(resume_operation).unwrap());
    let run = schedules.claim(now + Duration::hours(11), &Utc, 8).unwrap().remove(0);
    assert_eq!(run.schedule_id, id);
    let alarm = crate::agent_bus::alarms::set_system_notice(
        schedules::SYSTEM_OWNER, &run.id, session.as_str(), &run.message,
    ).unwrap();
    assert!(crate::personal_assistants::recurring_source::for_alarm(
        &alarm, session.as_str(), "fixture-thread",
    ).unwrap().is_none());
    let history = invoke(json!({"kind":"history","id":id})).unwrap();
    assert_eq!(history["data"][0]["id"], run.id);

    let stale_delete = invoke(json!({
        "kind":"delete","id":id,"actionId":"delete-stale","expectedRevision":3,
    })).unwrap_err();
    assert!(matches!(stale_delete.downcast_ref::<schedules::Error>(), Some(schedules::Error::Conflict(_))));
    let (status, body) = crate::personal_assistants::tools::error_response(&stale_delete);
    assert_eq!(status, 409);
    assert_eq!(body["error"]["code"], "revision_conflict");
    assert_eq!(body["error"]["details"], json!({"currentRevision":4}));
    let delete = json!({"kind":"delete","id":id,"actionId":"delete","expectedRevision":4});
    let pending = invoke(delete.clone()).unwrap();
    assert_eq!(pending["status"], "approval_required");
    let approval_id = pending["approval_id"].as_str().unwrap();
    assert!(!approval_id.is_empty());
    assert_eq!(invoke(delete).unwrap()["approval_id"], approval_id);
    assert!(schedules.get(id).unwrap().deleted_at.is_none());
    set_grants("revoke-write", true, false);
    assert!(invoke(create).is_err());
    assert!(invoke(json!({"kind":"pause","id":id,"actionId":"revoked","expectedRevision":4})).is_err());
    assert_eq!(invoke(json!({"kind":"read","id":id})).unwrap()["schedule"]["revision"], 4);
    // Exercise the commit gate after a hypothetical successful admission.
    let late_action = AgentActionId::new("revoked-before-commit").unwrap();
    let late = Operation::Pause {
        id: id.into(),
        action_id: late_action.clone(),
        expected_revision: 4,
    };
    assert!(write(
        &store,
        &caller,
        &Target { session_id: session.clone(), project_id: None },
        &late_action,
        &late,
        ScheduleMutation::Stop { id, expected_revision: 4, delete: false },
    ).is_err());
    assert_eq!(schedules.get(id).unwrap().revision, 4);
    set_grants("enable-again", true, true);
    assert_eq!(
        invoke(serde_json::to_value(late).unwrap()).unwrap()["result"]["revision"],
        5,
    );

    authorized_project_member_schedules(&store, &caller);

    let mut sessions = load_cutex_session_store().unwrap();
    sessions.sessions.get_mut(session.as_str()).unwrap().runtime_generation = 2;
    save_cutex_session_store(&sessions).unwrap();
    assert!(invoke(list).is_err());
}

fn authorized_project_member_schedules(store: &Store, caller: &VerifiedCaller) {
    let roster = AgentManagementStore::open_default().unwrap();
    let work = ProjectId::new("work").unwrap();
    let second = ProjectId::new("second").unwrap();
    let outside = ProjectId::new("outside").unwrap();
    let member = CutexSessionId::new(format!("cutex.{}", uuid::Uuid::new_v4())).unwrap();
    let director = CutexSessionId::new(format!("cutex.{}", uuid::Uuid::new_v4())).unwrap();
    let other = CutexSessionId::new(format!("cutex.{}", uuid::Uuid::new_v4())).unwrap();
    let mut sessions = load_cutex_session_store().unwrap();
    for session in [&member, &director, &other] {
        let record = CutexSessionRecord::new(
            session.as_str().into(),
            Some(format!("fixture-thread-{}", session.as_str())),
            crate::platform::host::current_host_name(),
            ".".into(),
            None,
        )
        .unwrap();
        sessions.sessions.insert(session.as_str().into(), record);
    }
    save_cutex_session_store(&sessions).unwrap();
    let at = Rfc3339::new("2026-11-28T00:00:00Z").unwrap();
    roster.with_state(true, |mut state| {
        for project_id in [&work, &second, &outside] {
            state.projects.insert(project_id.clone(), ProjectAuthority {
                project_id: project_id.clone(),
                authorized_director_session: director.clone(),
                authority_epoch: 1,
                updated_at: at.clone(),
            });
        }
        for (session_id, project_id) in [(&member, &work), (&director, &work), (&other, &outside)] {
            state.agents.insert(session_id.clone(), ManagedAgentRecord {
                project_id: Some(project_id.clone()),
                created_by_director_session: None,
                created_by_operator_session: None,
                cutex_session_id: session_id.clone(),
                native_session_id: format!("fixture-thread-{}", session_id.as_str()),
                spec: ManagedAgentSpec {
                    name: format!("Member {}", &session_id.as_str()[6..14]),
                    cwd: ".".into(),
                    profile: None,
                    runtime_backend: "app_server".into(),
                    model: "fixture".into(),
                    reasoning: "medium".into(),
                    permissions: "default".into(),
                    approval_policy: "never".into(),
                    sandbox_mode: "workspace-write".into(),
                    groups: vec![],
                    expose_to_im: false,
                    pin: false,
                    memory_injection: false,
                },
                created_at: at.clone(),
                retired_at: None,
            });
        }
        Ok((state, (), true))
    }).unwrap();
    let invoke = |session: &CutexSessionId, operation| {
        call(store, caller, TOOL, &json!({"targetSessionId":session,"operation":operation}))
    };
    let list = json!({"kind":"list"});
    assert_eq!(invoke(&member, list.clone()).unwrap()["data"], json!([]));
    assert!(invoke(&director, list.clone()).is_err());
    assert!(invoke(&other, list.clone()).is_err());

    let create = json!({
        "kind":"create","actionId":"project-create","message":"Check project notes.",
        "rule":{"kind":"interval","hours":1},
    });
    let check_roster = AgentManagementStore::open_default().unwrap();
    let check_store = store.clone();
    let check_member = member.clone();
    BEFORE_SCHEDULE_PUBLISH.with(|cell| {
        *cell.borrow_mut() = Some(Box::new(move || {
            let _roster = check_roster.try_lock_delivery_mutations().unwrap()
                .expect("schedule publication still holds the roster fence");
            let mut conn = check_store.connection().unwrap();
            conn.busy_timeout(std::time::Duration::ZERO).unwrap();
            let _writer = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).unwrap();
            let committed = schedules::Store::list_pa_own(check_member.as_str(), None, 10).unwrap();
            assert!(committed.data.iter().any(|row| row.message == "Check project notes."));
        }));
    });
    let created = invoke(&member, create.clone()).unwrap();
    assert!(BEFORE_SCHEDULE_PUBLISH.with(|cell| cell.borrow().is_none()));
    assert_eq!(created["actor"]["cutexSessionId"], caller.session_id().as_str());
    assert_eq!(created["result"]["targetSessionId"], member.as_str());
    assert_eq!(created["projectId"], work.as_str());
    assert_eq!(invoke(&member, create.clone()).unwrap(), created);
    assert!(invoke(caller.session_id(), create.clone()).is_err());
    let id = created["result"]["id"].as_str().unwrap();
    assert_eq!(invoke(&member, list.clone()).unwrap()["data"][0]["id"], id);
    assert!(invoke(caller.session_id(), json!({"kind":"read","id":id})).is_err());
    let schedules = schedules::Store::open_default().unwrap();
    let runs = schedules.claim(Utc::now() + Duration::hours(2), &Utc, 8).unwrap();
    assert!(runs.iter().any(|run| run.schedule_id == id));
    assert_eq!(invoke(&member, json!({"kind":"history","id":id})).unwrap()["data"][0]["targetSessionId"], member.as_str());

    let delete = json!({"kind":"delete","id":id,"actionId":"project-delete","expectedRevision":1});
    let pending = invoke(&member, delete.clone()).unwrap();
    assert_eq!(pending["code"], "approval_required");
    assert!(!pending.to_string().contains("Check project notes."));
    let approval_id = pending["approval_id"].as_str().unwrap();
    let approvals = crate::approvals::ApprovalStore::open_default().unwrap();
    let approved = {
        let _owner = crate::management::users::authenticated_owner_request(true);
        approvals.decide_as(approval_id, true, None, Some(crate::approvals::ApprovalDecider {
            by: "owner".into(),
            connection: None,
            peer: None,
            client: Default::default(),
        }), Utc::now()).unwrap()
    };
    assert_eq!(approved.details["targetSummary"], "Check project notes.");
    assert_eq!(approved.details["projectId"], work.as_str());
    assert_eq!(approved.project_id.as_deref(), Some(work.as_str()));

    let target = resolve_target(store, caller, &member, WRITE).unwrap();
    roster.with_state(true, |mut state| {
        state.current_project_memberships.insert(member.clone(), CurrentProjectMembership {
            cutex_session_id: member.clone(),
            project_id: Some(second.clone()),
            revision: 1,
            updated_at: at,
        });
        Ok((state, (), true))
    }).unwrap();
    assert_eq!(invoke(&member, delete).unwrap_err().to_string(), "action_conflict");
    assert!(schedules.get(id).unwrap().deleted_at.is_none());

    // A receipt already exists at the old scope. Use the resolved target
    // from before the move to exercise final authority, not API preflight.
    let create_operation: Operation = serde_json::from_value(create.clone()).unwrap();
    let create_id = AgentActionId::new("project-create").unwrap();
    let replay = write(
        store,
        caller,
        &target,
        &create_id,
        &create_operation,
        ScheduleMutation::Create {
            message: "Check project notes.",
            rule: &Rule::Interval { hours: 1 },
            enabled: true,
        },
    ).unwrap_err();
    assert_eq!(replay.to_string(), "project_outside_scope");

    let action = AgentActionId::new("late-project-pause").unwrap();
    let pause = Operation::Pause { id: id.into(), action_id: action.clone(), expected_revision: 1 };
    let err = write(
        store, caller, &target, &action, &pause,
        ScheduleMutation::Stop { id, expected_revision: 1, delete: false },
    ).unwrap_err();
    assert_eq!(err.to_string(), "project_outside_scope");
    assert_eq!(schedules.get(id).unwrap().revision, 1);
    let paused = invoke(&member, serde_json::to_value(pause).unwrap()).unwrap();
    assert_eq!(paused["projectId"], second.as_str());
    assert_eq!(paused["result"]["revision"], 2);
    assert!(invoke(&member, create).is_err());

    use crate::personal_assistants::phase1::{Role, Rule as ScopeRule, Scope};
    let assistant = store.get(caller.assistant_id()).unwrap();
    store.save_scope_rules(
        caller.assistant_id(),
        "observe-second",
        0,
        &[ScopeRule {
            id: "observe-second".into(),
            scope: Scope::Project { r#ref: assistant.config.project_ref(second.as_str()) },
            role: Role::Observe,
            note: None,
        }],
    ).unwrap();
    assert_eq!(invoke(&member, list.clone()).unwrap()["data"][0]["id"], id);
    assert!(invoke(&member, json!({
        "kind":"resume","id":id,"actionId":"observe-cannot-resume","expectedRevision":2,
    })).is_err());

    roster.with_state(true, |mut state| {
        let membership = state.current_project_memberships.get_mut(&member).unwrap();
        membership.project_id = Some(outside.clone());
        membership.revision += 1;
        Ok((state, (), true))
    }).unwrap();
    assert!(invoke(&member, list).is_err());
    assert!(invoke(&member, json!({"kind":"history","id":id})).is_err());
}

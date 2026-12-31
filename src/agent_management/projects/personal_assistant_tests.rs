use super::*;
use crate::personal_assistants::{Config, Grants, Tier, Update};
use crate::session::model::CutexSessionRecord;

#[test]
fn project_admin_commits_true_actor_and_replays_after_revoke() {
    const CASE: &str = "agent_management::projects::personal_assistant::tests::project_admin_commits_true_actor_and_replays_after_revoke";
    if crate::config::env::var_os("CUTEX_PA_PROJECT_ADMIN_EXECUTION_PROBE").is_none() {
        let _lock = crate::config::paths::test_home_env_lock();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", CASE, "--test-threads=1"])
            .env_remove("TETHYS_UNE_PA_PROJECT_ADMIN_EXECUTION_PROBE")
            .env("CUTEX_PA_PROJECT_ADMIN_EXECUTION_PROBE", "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
        return;
    }
    let _home = crate::profiles::lifecycle::tests::TestHome::new();
    let store = Store::open_default().unwrap();
    let row = store
        .begin(
            "owner",
            "new",
            Config {
                name: "PA management fixture".into(),
                profile: "fixture".into(),
                home_instance_id: crate::management::instance::instance_id(),
                project_ids: Default::default(),
            },
            |_| Ok(()),
        )
        .unwrap();
    let session = CutexSessionId::new(format!("cutex.{}", uuid::Uuid::new_v4())).unwrap();
    let row = store.bind(&row.id, session.as_str()).unwrap();
    let row = store
        .configure(
            "owner",
            &row.id,
            "grant",
            row.revision,
            &Update::Grants {
                grants: Grants {
                    tier: Tier::ProjectAdmin,
                    ..Default::default()
                },
            },
            |_| Ok(()),
        )
        .unwrap();
    store
        .save_project_scope(
            &row.id,
            "scope",
            0,
            &[crate::personal_assistants::project_scope::Rule {
                id: "all".into(),
                scope: crate::personal_assistants::project_scope::Scope::All,
                effect: crate::personal_assistants::project_scope::Effect::Include,
            }],
            &Default::default(),
            &Default::default(),
        )
        .unwrap();
    let row = store.get(&row.id).unwrap();
    let thread = uuid::Uuid::new_v4().to_string();
    let cwd = std::env::temp_dir().to_string_lossy().into_owned();
    let mut record = CutexSessionRecord::new(
        session.as_str().to_owned(),
        Some(thread.clone()),
        "fixture".into(),
        cwd.clone(),
        None,
    )
    .unwrap();
    record.creation_action = Some(format!("human-agent:personal-assistant-{}", row.id));
    record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
    record.agent_enabled = true;
    record.runtime_generation = 3;
    record.current_runtime_agent_id = Some("runtime-pa-project-test".into());
    let mut sessions = crate::session::store::load_cutex_session_store().unwrap();
    sessions
        .sessions
        .insert(session.as_str().to_owned(), record);
    crate::session::store::save_cutex_session_store(&sessions).unwrap();
    let provider = AgentManagementProvider::open_default().unwrap();
    let coordination = ProjectId::new(row.coordination_project_id.as_str()).unwrap();
    provider
        .store()
        .with_state(true, |mut state| {
            let at = now();
            state.project_states.insert(
                coordination.clone(),
                ProjectStateRecord {
                    project_id: coordination.clone(),
                    lifecycle: ProjectLifecycle::Active,
                    revision: 1,
                    created_at: at.clone(),
                    updated_at: at.clone(),
                    archived_at: None,
                    workspace_root: None,
                    allow_director_ultrafast: false,
                    last_director_epoch: None,
                },
            );
            state.agents.insert(
                session.clone(),
                crate::agent_management::ManagedAgentRecord {
                    project_id: Some(coordination.clone()),
                    created_by_director_session: None,
                    created_by_operator_session: None,
                    cutex_session_id: session.clone(),
                    native_session_id: thread.clone(),
                    created_at: at,
                    retired_at: None,
                    spec: crate::agent_management::ManagedAgentSpec {
                        name: "PA management fixture".into(),
                        cwd,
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
                },
            );
            Ok((state, (), true))
        })
        .unwrap();
    let caller = pa::VerifiedCaller::verify(
        AgentManagementInvocation {
            caller_cutex_session: session.clone(),
            caller_runtime_agent_id: "runtime-pa-project-test".into(),
        },
        3,
        &thread,
    )
    .unwrap();
    let presentation = ProjectPresentationInput {
        display_name: "Created by PA".into(),
        badge_label: "PA".into(),
        color: ProjectPaletteColor::Blue,
        icon: None,
    };
    let mut request = pa::Request {
        action_id: "create-project".into(),
        expected_assistant_revision: row.revision,
        project_ref: crate::personal_assistants::ProjectRef {
            instance_id: row.config.home_instance_id.clone(),
            project_id: "new-managed-project".into(),
        },
        expected_project_revision: 0,
        expected_authority_epoch: 0,
        operation: pa::Operation::CreateProject {
            presentation: presentation.clone(),
            setup: None,
        },
    };
    let revision = provider.store().snapshot().unwrap().store_revision;
    assert_eq!(
        provider
            .execute_personal_assistant_project_action(&store, &caller, &request)
            .unwrap_err().to_string(),
        crate::agent_management::PROJECT_WORKSPACE_ROOT_REQUIRED,
    );
    assert_eq!(
        provider.store().snapshot().unwrap().store_revision,
        revision
    );
    let row = store.configure(
        "owner", &row.id, "auto-confirm-workspace", row.revision,
        &Update::ProjectCreation {
            policy: pa::ProjectCreationPolicyInput { auto_confirm: true, ..Default::default() },
        }, |_| Ok(()),
    ).unwrap();
    request.expected_assistant_revision = row.revision;
    let mut workspace_only = request.clone();
    workspace_only.action_id = "create-workspace-only".into();
    workspace_only.project_ref.project_id = "workspace-only".into();
    workspace_only.operation = pa::Operation::CreateProject {
        presentation: presentation.clone(),
        setup: Some(pa::ProjectSetup {
            workspace: pa::ProjectWorkspace::New { directory_name: "workspace-only".into() },
            director: Default::default(),
            no_director: Some(true),
            first_task: None,
        }),
    };
    let proposed = provider.propose_personal_assistant_project(&store, &caller, &workspace_only,
        |_, _, _, _| panic!("workspace-only creation must not resolve a Director")).unwrap();
    assert_eq!(proposed["state"], "approved");
    pa::creation::advance_approved_creation(&store,
        |_, _| panic!("workspace-only creation must not prepare a Director")).unwrap();
    let completed = provider.personal_assistant_project_action_status(&store, &caller, &workspace_only.action_id).unwrap();
    assert_eq!(completed["state"], "completed", "{completed}");
    assert_eq!(completed["result"]["directorSessionId"], Value::Null);
    assert_eq!(completed["result"]["firstTaskDelivery"], "notRequested");
    let snapshot = provider.store().snapshot().unwrap();
    let project = ProjectId::new("workspace-only").unwrap();
    assert!(std::path::Path::new(snapshot.project_states[&project].workspace_root.as_deref().unwrap()).is_dir());
    assert!(!snapshot.projects.contains_key(&project));
    provider.execute_project_mutation_for_management(
        &crate::management::control_plane::HumanManagementPrincipal::authenticated(),
        &HumanManagementProjectMutationRequest {
            schema: HumanManagementProjectMutationSchema::V1,
            action_id: AgentActionId::new("fixture-create-project").unwrap(),
            project_id: ProjectId::new(&request.project_ref.project_id).unwrap(),
            expected_authority_epoch: Some(0),
            expected_project_revision: Some(0),
            operation: HumanManagementProjectMutationKind::CreateProject {
                presentation: presentation.clone(),
                workspace_root: Some(std::env::temp_dir().to_string_lossy().into_owned()),
                director_cutex_session_id: None,
                create_workspace_root: false,
            },
        },
    ).unwrap();
    request.action_id = "rename-project".into();
    request.expected_project_revision = 1;
    let mut renamed = presentation;
    renamed.display_name = "New project name".into();
    request.operation = pa::Operation::Presentation {
        expected_presentation_revision: 1,
        presentation: renamed,
    };
    let renamed = provider
        .execute_personal_assistant_project_action(&store, &caller, &request)
        .unwrap();
    assert_eq!(renamed["actor"]["cutexSessionId"], session.as_str());
    assert_eq!(
        renamed["result"]["presentation"]["updated_by_human_management"],
        false
    );
    let revision = provider.store().snapshot().unwrap().store_revision;
    assert_eq!(
        provider.execute_personal_assistant_project_action(&store, &caller, &request).unwrap(),
        renamed,
    );
    assert_eq!(provider.store().snapshot().unwrap().store_revision, revision);
    let mut changed = request.clone();
    changed.expected_project_revision = 2;
    assert!(provider.execute_personal_assistant_project_action(&store, &caller, &changed).is_err());
    request.action_id = "archive-project".into();
    request.operation = pa::Operation::Archive;
    let archived = provider
        .execute_personal_assistant_project_action(&store, &caller, &request)
        .unwrap();
    assert_eq!(archived["result"]["project_state"]["lifecycle"], "archived");
    // A previous owner cascade can leave cohort evidence behind. PA restore
    // still uses its scoped structural operation and has no member executor.
    let archive_action = AgentActionId::new(archived["result"]["action_id"].as_str().unwrap()).unwrap();
    provider.store().with_state(true, |mut state| {
        use crate::management::control_plane::{ProjectMemberLifecycleResult, ProjectMemberLifecycleStatus};
        super::super::member_lifecycle::save_members(&mut state, &archive_action, &[ProjectMemberLifecycleResult {
            cutex_session_id: session.clone(),
            action_id: AgentActionId::new("fixture-archive-child").unwrap(),
            archive_action_id: None,
            status: ProjectMemberLifecycleStatus::Archived,
            reason: None,
            error_code: None,
            error_message: None,
        }])?;
        Ok((state, (), true))
    }).unwrap();
    request.action_id = "restore-project".into();
    request.operation = pa::Operation::Restore;
    request.expected_project_revision = 2;
    let restored = provider
        .execute_personal_assistant_project_action(&store, &caller, &request)
        .unwrap();
    assert_eq!(restored["result"]["project_state"]["lifecycle"], "active");
    assert!(restored["result"].get("member_changes").is_none());
    assert!(provider.pending_project_member_lifecycles(None).unwrap().is_empty());
    let row = store
        .configure(
            "owner",
            &row.id,
            "revoke",
            row.revision,
            &Update::Grants {
                grants: Grants::default(),
            },
            |_| Ok(()),
        )
        .unwrap();
    assert_eq!(
        provider
            .execute_personal_assistant_project_action(&store, &caller, &request)
            .unwrap(),
        restored
    );
    assert_eq!(
        provider
            .personal_assistant_project_action_status(&store, &caller, &request.action_id)
            .unwrap(),
        restored
    );
    request.action_id = "after-revoke".into();
    request.expected_assistant_revision = row.revision;
    request.expected_project_revision = 3;
    request.operation = pa::Operation::Archive;
    assert_eq!(
        crate::personal_assistants::error_status(
            &provider
                .execute_personal_assistant_project_action(&store, &caller, &request)
                .unwrap_err()
        )
        .0,
        403
    );
    let first = provider
        .personal_assistant_project_actions(&store, &row.id, "", 2)
        .unwrap();
    assert_eq!(first["items"].as_array().unwrap().len(), 2);
    let second = provider
        .personal_assistant_project_actions(
            &store,
            &row.id,
            first["nextCursor"].as_str().unwrap(),
            2,
        )
        .unwrap();
    assert_eq!(second["items"].as_array().unwrap().len(), 2);
    assert!(second["nextCursor"].is_null());

    // The r301 target retains the existing roster layout. An ordinary owner
    // presentation edit must preserve every namespaced terminal receipt.
    let home = crate::config::paths::config_dir().unwrap();
    crate::upgrade::older_stores::preflight(&home, "r301").unwrap();
    assert!(
        crate::upgrade::older_stores::prepare(&home, &home.join("displaced"), "r301")
            .unwrap()
            .is_empty()
    );
    let before = provider.store().snapshot().unwrap().extra;
    let owner_presentation = ProjectPresentationInput {
        display_name: "Owner edit after PA".into(),
        badge_label: "O".into(),
        color: ProjectPaletteColor::Green,
        icon: None,
    };
    let settings = provider
        .update_project_presentation_for_management(
            &crate::management::control_plane::HumanManagementPrincipal::authenticated(),
            &HumanManagementPresentationUpdateRequest {
                schema: crate::management::control_plane::HumanManagementPresentationSchema::V1,
                project_id: ProjectId::new("new-managed-project").unwrap(),
                expected_authority_epoch: Some(0),
                expected_presentation_revision: Some(2),
                presentation: owner_presentation.clone(),
            },
        )
        .unwrap();
    assert!(settings.updated_by_human_management);
    assert!(!settings.extra.contains_key("updatedByPersonalAssistant"));
    let reopened = AgentManagementProvider::open_default().unwrap();
    assert_eq!(reopened.store().snapshot().unwrap().extra, before);
    assert_eq!(
        reopened
            .personal_assistant_project_action_status(&store, &caller, "restore-project")
            .unwrap(),
        restored
    );
}

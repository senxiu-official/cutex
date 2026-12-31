struct PersonalAssistantOfflineRuntime;

#[test]
fn pa_profile_switch_restarts_on_target_or_recovers_on_original_account() {
    use crate::agent_management::{file_sha256, ExplicitLaunchContract};
    use crate::launch::stock::{StockBundle, VerifiedFile};
    use crate::personal_assistants::{Config, Store, host, runtime_policy};
    use crate::profiles::{lifecycle::{create_profile, NewProfile, NewProfileKind}, materialize, runtime_variants};
    use crate::session::{model::CutexSessionRecord, store};
    use crate::management::v2::{profile_switch, user_input::UserInputExecutionError};

    let home = crate::profiles::lifecycle::tests::TestHome::new();
    let session = "cutex.pa-account-switch-fixture";
    let native = home.root().join("native");
    std::fs::create_dir(&native).unwrap();
    let native = native.canonicalize().unwrap();
    let artifact = |name: &str, contents: &str| {
        let path = native.join(name);
        std::fs::write(&path, contents).unwrap();
        VerifiedFile { sha256: file_sha256(&path).unwrap(), path }
    };
    let bundle = StockBundle {
        version: 4,
        upstream_commit: "fixture".into(),
        native_patch_commit: None,
        executable: artifact("fixture-server", "test data"),
        cli: None,
        code_mode_host: artifact(if cfg!(windows) { "codex-code-mode-host.exe" } else { "codex-code-mode-host" }, "test data"),
        facade: artifact("fixture-facade", "test data"),
        schema: artifact("schema.json", r#"{"required":["auto_review","hooks/list","mcp_tool"]}"#),
        shared_config: artifact("config.toml", ""),
        launch_config_sha256: None,
    };
    let manifest = native.join("bundle.json");
    std::fs::write(&manifest, serde_json::to_vec(&bundle).unwrap()).unwrap();
    let profile = |name: &str| {
        let account = create_profile(&NewProfile {
            name: name.into(), kind: NewProfileKind::Chatgpt, preset: None,
            base_url: None, model: Some("fixture-model".into()), api_key: None,
        }).unwrap();
        let files = materialize::materialized_account_files(&account).unwrap();
        // The launch configuration is checked, but the runtime callbacks below
        // never spawn this bundle or use a credential or network connection.
        std::fs::write(files.config_path, concat!(
            "model='fixture-model'\nmodel_provider='fixture'\ncutex_provider_mode='fake'\n",
            "[model_providers.fixture]\nname='Fixture'\nbase_url='http://127.0.0.1:9/v1'\nwire_api='responses'\n",
            "requires_openai_auth=false\nsupports_websockets=false\n",
        )).unwrap();
        account
    };
    let old = profile("PA Original");
    let new = profile("PA Target");
    let refusal = profile("PA Unavailable");
    std::fs::write(materialize::materialized_account_files(&refusal).unwrap().config_path, "[").unwrap();
    let pa = Store::open_default().unwrap();
    let row = pa.begin_agent("owner", "fixture-profile-switch", Config {
        name: "PA switch fixture".into(), profile: old.name.clone(),
        home_instance_id: "fixture-host".into(), project_ids: Default::default(),
    }, None, |_| Ok(())).unwrap();
    let row = pa.bind(&row.id, session).unwrap();
    let workspace = runtime_policy::workspace(&row).unwrap();
    std::fs::create_dir_all(&workspace).unwrap();
    let mut record = CutexSessionRecord::new(session.into(), Some("fixture-thread".into()),
        crate::platform::host::current_host_name(), workspace.to_string_lossy().into(), Some(old.name.clone())).unwrap();
    record.creation_action = Some(format!("human-agent:personal-assistant-{}", row.id));
    record.runtime_backend = crate::session::model::CutexSessionRuntimeBackend::Host;
    record.explicit_launch = Some(ExplicitLaunchContract {
        version: 2, migration_action_id: None, native_id: uuid::Uuid::new_v4().to_string(),
        native_home: native, bundle_manifest: manifest.clone(), bundle_sha256: file_sha256(&manifest).unwrap(),
    });
    record.sandbox_mode = Some("workspace-write".into());
    record.approval_policy = Some("on-request".into());
    record.approvals_reviewer = Some("auto_review".into());
    record.model_defaults = Some("custom-before-switch".into());
    record.reasoning_defaults = Some("high".into());
    record.profile_binding = Some(runtime_variants::plan(&old, Some("codex")).unwrap()
        .binding(record.model_defaults.clone(), record.reasoning_defaults.clone(), Some("fixture-pin".into())));
    record.runtime_pid = Some(1);
    record.runtime_generation = 3;
    host::check_start(&record).unwrap();
    store::with_locked_session_rows(&store::cutex_sessions_path().unwrap(), |rows| {
        rows.insert_session(session, record.clone());
        rows.commit()?;
        Ok(())
    }).unwrap();
    let from_snapshot = || store::shared_session_row(session).unwrap().unwrap();
    let repository = EventRepository::open(&home.root().join("events"), crate::platform::host::current_host_name()).unwrap();
    let mut context = safety_http_context();
    context.mutate_session = |id, method, params| {
        let path = store::cutex_sessions_path().unwrap();
        store::with_locked_session_rows(&path, |rows| {
            let row = rows.session_mut(id).unwrap();
            let response = if method == "cutex/runtime/offline" {
                assert_eq!(params["expectedRuntimeGeneration"], row.runtime_generation);
                row.runtime_pid = None;
                json!({"status":"offline","runtimeGeneration":row.runtime_generation})
            } else {
                assert_eq!(method, profile_switch::METHOD);
                assert_eq!(params["expectedRevision"], row.durable_revision());
                row.profile = params["profile"].as_str().map(str::to_owned);
                row.model_defaults = params["model"].as_str().map(str::to_owned);
                row.reasoning_defaults = params["reasoningEffort"].as_str().map(str::to_owned);
                runtime_policy::prepare_profile_change(row)?;
                let revision = row.bump_durable_revision()?;
                json!({"revision":revision,"configuredProfile":row.profile,"model":row.model_defaults})
            };
            rows.commit()?;
            Ok(response)
        }).map_err(|e| profile_switch::assistant_profile_error(&e, "route"))
    };
    context.online_session = |_, id, params| {
        let path = store::cutex_sessions_path().unwrap();
        let failure = |e: anyhow::Error| profile_switch::assistant_profile_error(&e, "runtime");
        let candidate = store::shared_session_row(id).map_err(failure)?.unwrap();
        host::check_start(&candidate).map_err(failure)?;
        if candidate.profile.as_deref() == Some("PA Target") && candidate.runtime_generation == 3 {
            return Err(UserInputExecutionError {
                stage: "runtime".into(), code: "fixture_start_failed".into(), message: "Injected startup failure.".into(),
                retryable: false, details: json!({}), outcome_unknown: false,
            });
        }
        store::with_locked_session_rows(&path, |rows| {
            let row = rows.session_mut(id).unwrap();
            assert_eq!(params["expectedRuntimeGeneration"], row.runtime_generation);
            row.runtime_generation += 1;
            row.runtime_pid = Some(1);
            let response = json!({"status":"online","runtimeGeneration":row.runtime_generation});
            rows.commit()?;
            Ok(response)
        }).map_err(failure)
    };
    let switch = |request: &str, from: &str, to: &str| {
        let current = from_snapshot();
        profile_switch::perform(&repository, context, None, session, &json!({
            "revision":current.durable_revision(),
            "runtime":{"status":"online","runtimeGeneration":current.runtime_generation},
        }), request, from, to, false, false)
    };
    let failed_preflight = switch("invalid-target", &old.name, &refusal.name).unwrap_err();
    assert_eq!(failed_preflight.code, "assistant_profile_target_unavailable");
    assert_eq!(*from_snapshot(), record);
    let failed_start = switch("failed-target-start", &old.name, &new.name).unwrap_err();
    assert_eq!(failed_start.code, "assistant_profile_start_failed", "{failed_start:?}");
    assert_eq!(failed_start.details["launchCode"], "fixture_start_failed");
    let restored = from_snapshot();
    assert_eq!(restored.profile, record.profile);
    assert_eq!(restored.profile_binding, record.profile_binding);
    assert_eq!(restored.model_defaults, record.model_defaults);
    assert_eq!(restored.reasoning_defaults, record.reasoning_defaults);
    assert_eq!(restored.runtime_pid, Some(1));
    assert_eq!(restored.runtime_generation, 4);
    assert_eq!(restored.durable_revision(), record.durable_revision() + 2);

    let switched = switch("switch-forward", &old.name, &new.name).unwrap();
    let started = from_snapshot();
    assert_eq!(started.profile.as_deref(), Some(new.name.as_str()));
    assert_eq!(started.profile_binding.as_ref().unwrap().profile_id, new.id);
    assert_eq!(started.profile_binding.as_ref().unwrap().runtime_package_version.as_deref(), Some("fixture-pin"));
    assert_eq!(started.explicit_launch, record.explicit_launch);
    assert_eq!(started.app_server_thread_id(), record.app_server_thread_id());
    assert_eq!(switched["runtimeRestarted"], true);
    assert_eq!(started.runtime_generation, 5);
    switch("switch-back", &new.name, &old.name).unwrap();
    assert_eq!(from_snapshot().profile_binding.as_ref().unwrap().profile_id, old.id);

    let mut mismatched = (*from_snapshot()).clone();
    mismatched.profile = Some(new.name);
    let failure = host::check_start(&mismatched).unwrap_err();
    assert_eq!(profile_switch::assistant_profile_error(&failure, "runtime").code,
        runtime_policy::PROFILE_BINDING_MISMATCH);
}

impl crate::agent_management::AgentArchiveRuntime for PersonalAssistantOfflineRuntime {
    fn prepare(&mut self,_:&crate::session::model::CutexSessionRecord,_:bool)->anyhow::Result<()> {Ok(())}
    fn stop_and_verify(&mut self,_:&crate::session::model::CutexSessionRecord)->anyhow::Result<()> {Ok(())}
    fn verify_offline(&mut self,_:&crate::session::model::CutexSessionRecord)->anyhow::Result<()> {Ok(())}
}
pub(super) fn personal_assistant_fixture_context() -> crate::management::server::ManagementRequestContext {
    use crate::agent_management::{
        AgentManagementProvider, ManagedAgentRecord, ManagedAgentSpec, ProjectId,
    };
    use crate::role_revision::{CutexSessionId, Rfc3339};
    let mut ctx = safety_http_context();
    ctx.execute_management_project_mutation = |p, req| {
        AgentManagementProvider::open_default()
            .unwrap()
            .execute_project_mutation_for_management(p, req)
    };
    ctx.execute_personal_assistant_project_lifecycle=ctx.execute_management_project_mutation;
    ctx.update_management_project_presentation=|p,req|AgentManagementProvider::open_default().unwrap().update_project_presentation_for_management(p,req);
    ctx.review_agent_archive=|p,req|AgentManagementProvider::open_default().unwrap().review_agent_archive(p,&crate::session::store::cutex_sessions_path().unwrap(),&req.cutex_session_id,req.operation);
    ctx.execute_agent_archive=|p,req|AgentManagementProvider::open_default().unwrap().execute_agent_archive(p,&crate::session::store::cutex_sessions_path().unwrap(),req,&mut PersonalAssistantOfflineRuntime);
    ctx.create_human_agent = |_, req| {
        assert!(!req.start);
        let id = format!("cutex.{}", uuid::Uuid::new_v4());
        let cwd = req.cwd.as_deref().unwrap();
        let sid = CutexSessionId::new(id.clone()).unwrap();
        let mut row = crate::session::creation_identity::with_action(
            &format!("human-agent:{}", req.request_id),
            || {
                crate::session::model::CutexSessionRecord::new(
                    id.clone(),
                    None,
                    crate::platform::host::current_host_name(),
                    cwd.into(),
                    None,
                )
                .unwrap()
            },
        );
        // Deterministic stand-in for the generic creator's one-time auto pick.
        row.profile = req.profile.clone().map(|p| {
            if p == "auto:anthropic" {
                "test-profile".into()
            } else {
                p
            }
        });
        row.agent_enabled = true;
        row.registration_class=crate::agent_bus::model::AgentRegistrationClass::Persistent;
        row.formal_agent_name=Some(req.name.clone());
        let mut sessions = crate::session::store::load_cutex_session_store().unwrap();
        sessions.sessions.insert(id.clone(), row);
        crate::session::store::save_cutex_session_store(&sessions).unwrap();
        let member = ManagedAgentRecord {
            project_id: Some(ProjectId::new(req.project_id.as_deref().unwrap()).unwrap()),
            created_by_director_session: None,
            created_by_operator_session: None,
            cutex_session_id: sid.clone(),
            native_session_id: format!("native-{id}"),
            created_at: Rfc3339::new(
                chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
            ).unwrap(),
            retired_at: None,
            spec: ManagedAgentSpec {
                name: req.name.clone(),
                cwd: cwd.into(),
                profile: req.profile.clone(),
                runtime_backend: "app_server".into(),
                model: "fixture".into(),
                reasoning: "medium".into(),
                permissions: "default".into(),
                approval_policy: "never".into(),
                sandbox_mode: "read-only".into(),
                groups: vec![],
                expose_to_im: false,
                pin: false,
                memory_injection: false,
            },
        };
        AgentManagementProvider::open_default()
            .unwrap()
            .store()
            .with_state(true, |mut state| {
                state.agents.insert(sid, member);
                Ok((state, (), true))
            })
            .unwrap();
        Ok(id)
    };
    ctx
}

#[test]
fn personal_assistants_provision_recovers_legacy_selector_and_committed_agent_after_profile_change()
{
    // The default repository pins its first existing instance in a process.
    // Use a fresh test process so this recovery exercises one coherent home,
    // regardless of which other Management test initialized that cache first.
    if crate::config::env::var_os("CUTEX_PA_RECOVERY_PROBE").is_none() {
        let _environment = crate::config::paths::test_home_env_lock();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "management::v2::server::tests::personal_assistants_provision_recovers_legacy_selector_and_committed_agent_after_profile_change", "--test-threads=1"])
            .env_remove("TETHYS_UNE_PA_RECOVERY_PROBE")
            .env("CUTEX_PA_RECOVERY_PROBE", "1").output().unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "the recovery child must execute exactly its test"
        );
        return;
    }
    use crate::config::instance::{self, Selection};
    use crate::management::control_plane::HumanManagementPrincipal;
    use crate::management::v2::user_input::UserInputExecutionError;
    use crate::personal_assistants::{host, Config, Store};
    let _home = crate::config::paths::test_home_env_lock();
    let root = crate::config::paths::home_dir()
        .unwrap()
        .join(format!("pa-recovery-{}", uuid::Uuid::new_v4()));
    crate::management::client_tokens::ensure_private_dir(&root).unwrap();
    std::fs::write(root.join(crate::config::paths::PRIVATE_HOME_MARKER), b"").unwrap();
    struct Reset(Selection);
    impl Drop for Reset {
        fn drop(&mut self) {
            instance::set_test_selection(self.0.clone());
        }
    }
    let _reset = Reset(instance::selected().unwrap());
    instance::set_test_selection(Selection::Custom(root.join(".cutex")));
    let accounts = json!({"version":crate::profiles::model::STORE_VERSION,"active_account_id":null,
        "accounts":[{"id":"fixture-profile","name":"test-profile","cli_kind":"claude"}]});
    std::fs::create_dir_all(crate::config::paths::config_dir().unwrap()).unwrap();
    std::fs::write(
        crate::config::paths::accounts_path().unwrap(),
        serde_json::to_vec(&accounts).unwrap(),
    )
    .unwrap();
    crate::personal_assistants::readiness::install_fixture_runtime(true);
    let principal = HumanManagementPrincipal::authenticated();
    let context = personal_assistant_fixture_context();
    let store = Store::open_default().unwrap();
    let cfg = |profile: &str| Config {
        name: format!("Recovery fixture {}",profile.replace(':',"-")),
        profile: profile.into(),
        home_instance_id: crate::management::instance::instance_id(),
        project_ids: Default::default(),
    };

    // r298 already reserved this selector, then committed its project before
    // the agent creator was interrupted. Current create rejects new selectors.
    let legacy = store
        .begin("owner", "legacy-auto", cfg("auto:anthropic"), |_| Ok(()))
        .unwrap();
    let mut project_only = context;
    project_only.create_human_agent = |_, _| {
        Err(UserInputExecutionError {
            stage: "fixture".into(),
            code: "fixture_interrupted".into(),
            message: "Before agent publication".into(),
            retryable: true,
            details: json!({}),
            outcome_unknown: false,
        })
    };
    let blocked = host::provision(&store, &legacy.id, &principal, &project_only).unwrap_err();
    assert_eq!(
        blocked
            .downcast_ref::<crate::personal_assistants::Fault>()
            .unwrap()
            .0,
        "assistant_profile_selector_unsupported"
    );
    // Seed the historical project effect explicitly: the first call above
    // can be refused by the current preflight before any new effect.
    let project_request:crate::management::control_plane::HumanManagementProjectMutationRequest = serde_json::from_value(json!({
        "schema":"cutex/human-management-project-mutation/v1","action_id":format!("{}-project",legacy.id),
        "project_id":legacy.coordination_project_id,"operation":{"kind":"create_project",
            "presentation":{"display_name":legacy.config.name,"badge_label":"PA","color":"blue"},
            "workspace_root":crate::config::paths::config_dir().unwrap().join("personal-assistant-workspaces").join(&legacy.id),
            "create_workspace_root":false,"director_cutex_session_id":null}
    })).unwrap();
    let workspace = crate::config::paths::config_dir()
        .unwrap()
        .join("personal-assistant-workspaces")
        .join(&legacy.id);
    crate::management::client_tokens::ensure_private_dir(&workspace).unwrap();
    (context.execute_management_project_mutation)(&principal, &project_request).unwrap();
    let count_before = host::with_directory(|dir| Ok(dir.project_states.len())).unwrap();
    assert!(host::provision(&store, &legacy.id, &principal, &project_only).is_err());
    assert!(store.get(&legacy.id).unwrap().session_id.is_none());
    let resumed = host::provision(&store, &legacy.id, &principal, &context).unwrap();
    let session = resumed.session_id.clone().unwrap();
    assert_eq!(
        crate::session::store::shared_session_row(&session)
            .unwrap()
            .unwrap()
            .profile
            .as_deref(),
        Some("test-profile")
    );
    assert_eq!(
        host::with_directory(|dir| Ok(dir.project_states.len())).unwrap(),
        count_before
    );
    assert_eq!(
        host::provision(&store, &legacy.id, &principal, &context)
            .unwrap()
            .session_id
            .as_deref(),
        Some(session.as_str())
    );

    // The generic creator committed an action-bound agent, then lost its
    // reply. Deleting the profile must not orphan that original native thread.
    let crash = store
        .begin("owner", "committed-agent", cfg("fixture-profile"), |_| {
            Ok(())
        })
        .unwrap();
    let mut lost_reply = context;
    lost_reply.create_human_agent = |principal, req| {
        (personal_assistant_fixture_context().create_human_agent)(principal, req)?;
        Err(UserInputExecutionError {
            stage: "fixture".into(),
            code: "fixture_interrupted".into(),
            message: "Lost committed creation reply".into(),
            retryable: true,
            details: json!({}),
            outcome_unknown: true,
        })
    };
    assert!(host::provision(&store, &crash.id, &principal, &lost_reply).is_err());
    assert!(store.get(&crash.id).unwrap().session_id.is_none());
    let action = format!("human-agent:personal-assistant-{}", crash.id);
    let active = crate::session::store::session_catalog(false).unwrap();
    let original =
        crate::session::creation_identity::bound_record(active.sessions.values(), &action)
            .unwrap()
            .unwrap()
            .clone();
    let mut missing = accounts.clone();
    missing["accounts"] = json!([]);
    std::fs::write(
        crate::config::paths::accounts_path().unwrap(),
        serde_json::to_vec(&missing).unwrap(),
    )
    .unwrap();
    let mut recover_only = context;
    recover_only.create_human_agent = |_, _| panic!("recovery must reuse the action-bound agent");
    let recovered = host::provision(&store, &crash.id, &principal, &recover_only).unwrap();
    assert_eq!(
        recovered.session_id.as_deref(),
        Some(original.cutex_session_id.as_str())
    );
    assert_eq!(
        *crate::session::store::shared_session_row(&original.cutex_session_id)
            .unwrap()
            .unwrap(),
        original
    );
    assert!(host::provision(&store, &crash.id, &principal, &recover_only).is_ok());
}
#[test]
fn personal_assistants_http_owner_scope_creation_recovery_and_revoke() {
    use crate::agent_management::{
        AgentActionId, ProjectId,
    };
    use crate::config::instance::{self, Selection};
    use crate::management::client_tokens::{DeviceScope, VerifiedClientToken};
    use crate::management::control_plane::*;
    use crate::management::users::{self, Principal};
    use crate::personal_assistants::{host, Store};
    let _home = crate::config::paths::test_home_env_lock();
    let root = crate::config::paths::home_dir()
        .unwrap()
        .join(format!("pa-http-{}", uuid::Uuid::new_v4().simple()));
    crate::management::client_tokens::ensure_private_dir(&root).unwrap();
    std::fs::write(root.join(crate::config::paths::PRIVATE_HOME_MARKER), b"").unwrap();
    struct Reset(Selection);
    impl Drop for Reset {
        fn drop(&mut self) {
            users::set_current_principal(None);
            crate::management::listeners::set_current_client_token(None);
            instance::set_test_selection(self.0.clone());
        }
    }
    let _reset = Reset(instance::selected().unwrap());
    instance::set_test_selection(Selection::Custom(root.join(".cutex")));
    let mut ctx = personal_assistant_fixture_context();
    ctx.settle_pa_self_action=|_,id,action,input,_| {
        assert!(crate::management::users::caller_is_owner());
        Ok(json!({"assistantId":id,"actionId":action,"review":input}))
    };
    let project = "fresh-empty-private-project";
    let project_req:HumanManagementProjectMutationRequest=serde_json::from_value(json!({
        "schema":"cutex/human-management-project-mutation/v1","action_id":AgentActionId::new("new-private-project").unwrap(),"project_id":project,
        "operation":{"kind":"create_project","workspace_root":root,
            "presentation":{"display_name":"Empty private test","badge_label":"T","color":"blue"}}
    })).unwrap();
    (ctx.execute_management_project_mutation)(
        &HumanManagementPrincipal::authenticated(),
        &project_req,
    )
    .unwrap();
    let directory = crate::memory::load_agent_management_directory().unwrap();
    assert!(crate::memory::project_member_session_ids(
        &directory,
        &ProjectId::new(project).unwrap()
    )
    .is_empty());
    let accounts = json!({"version":crate::profiles::model::STORE_VERSION,"active_account_id":null,
        "accounts":[{"id":"fixture-profile","name":"test-profile","cli_kind":"claude"},{"id":"unsupported-profile","name":"unsupported-profile"}]});
    std::fs::write(
        crate::config::paths::accounts_path().unwrap(),
        serde_json::to_vec(&accounts).unwrap(),
    )
    .unwrap();
    crate::personal_assistants::readiness::install_fixture_runtime(true);
    let send_raw = |method: &str, path: &str, bearer: Option<&str>, body: Vec<u8>| {
        let mut request = request(path);
        request.method = method.into();
        request.body = body;
        if let Some(value) = bearer {
            request
                .headers
                .insert("authorization".into(), format!("Bearer {value}"));
        }
        capture_http_response(|stream| {
            handle_v2_request(
                stream,
                &request,
                Some("fixture-agent"),
                Some("fixture-owner"),
                ctx,
            )
        })
    };
    let send = |method: &str, path: &str, bearer: Option<&str>, body: Value| {
        send_raw(method, path, bearer, serde_json::to_vec(&body).unwrap())
    };
    let base = super::super::personal_assistants::PREFIX;
    let overview = format!("{base}/overview");
    let contacts = format!("/v2/projects/{project}/assisting-personal-assistants");
    for token in [None, Some("fixture-agent"), Some("wrong")] {
        assert!(send("GET", &contacts, token, Value::Null).starts_with("HTTP/1.1 403"));
        assert!(send("GET", base, token, Value::Null).starts_with("HTTP/1.1 403"));
        assert!(send("GET", &overview, token, Value::Null).starts_with("HTTP/1.1 403"));
    }
    let owner = Some("fixture-owner");
    users::set_current_principal(Some(Principal::User {
        id: "other".into(),
        name: "Other".into(),
        grant: Default::default(),
    }));
    assert!(send("GET", base, owner, Value::Null).starts_with("HTTP/1.1 403"));
    assert!(send("GET", &overview, owner, Value::Null).starts_with("HTTP/1.1 403"));
    users::set_current_principal(Some(Principal::Owner));
    let mut read = VerifiedClientToken::test_token("test-read");
    read.scope = DeviceScope::Read;
    crate::management::listeners::set_current_client_token(Some(read));
    assert!(send("POST", base, owner, json!({})).starts_with("HTTP/1.1 403"));
    assert_eq!(
        response_json(&send("GET", base, owner, Value::Null))["items"],
        json!([])
    );
    assert_eq!(
        response_json(&send("GET", &overview, owner, Value::Null))["awaitingOwner"],
        json!({"items":[],"nextCursor":null})
    );
    crate::management::listeners::set_current_client_token(None);
    let repository = crate::management::v2::repository::management_v2_repository().unwrap();
    let checkpoint = repository.checkpoint().unwrap();
    let capabilities = super::super::capabilities::capabilities_resource();
    assert_eq!(
        capabilities["features"]["personalAssistantsQualifiedProjectRefsV1"],
        true
    );
    assert_eq!(
        capabilities["features"]["personalAssistantsCrossHostScopeV1"],
        true
    );
    assert_eq!(
        capabilities["features"]["personalAssistantsOwnerViewsV1"],
        true
    );
    let body = json!({"actionId":"http-first","config":{"name":"Test assistant","profile":"test-profile","homeInstanceId":crate::management::instance::instance_id(),"projectIds":[project]}});
    let mut missing_profile = body.clone();
    missing_profile["config"]["profile"] = json!("missing-fixture-profile");
    assert!(send("POST", base, owner, missing_profile).starts_with("HTTP/1.1 409"));
    assert!(Store::open_default()
        .unwrap()
        .list("", 10)
        .unwrap()
        .is_empty());
    let before = host::with_directory(|dir| Ok((dir.project_states.len(), dir.agents.len()))).unwrap();
    let mut profile_clash = body.clone();
    profile_clash["config"]["name"] = json!("TEST-PROFILE");
    let raw = send("POST", base, owner, profile_clash);
    assert!(raw.starts_with("HTTP/1.1 409"), "{raw}");
    let response = response_json(&raw);
    assert_eq!(response["error"]["code"], "name_is_profile");
    assert_eq!(response["error"]["details"]["suggestion"], "TEST-PROFILE-2");
    assert!(Store::open_default().unwrap().list("", 10).unwrap().is_empty());
    assert_eq!(host::with_directory(|dir| Ok((dir.project_states.len(), dir.agents.len()))).unwrap(), before);
    let mut unsupported = body.clone();
    unsupported["config"]["profile"] = json!("unsupported-profile");
    let rejected = send("POST", base, owner, unsupported);
    assert_eq!(response_json(&rejected)["error"]["code"], "assistant_provider_unqualified");
    assert!(Store::open_default().unwrap().list("",10).unwrap().is_empty());
    assert_eq!(host::with_directory(|dir| Ok((dir.project_states.len(), dir.agents.len()))).unwrap(), before);
    let options = response_json(&send("GET", &format!("{base}/create-options"), owner, Value::Null));
    assert_eq!(options["profiles"][0]["eligible"], false);
    assert_eq!(options["profiles"][0]["reason"], "assistant_facade_unverified");
    assert_eq!(response_json(&send("POST",base,owner,body.clone()))["error"]["code"],"assistant_facade_unverified");
    // Historical creation retries do not revalidate or widen an old receipt.
    Store::open_default().unwrap().begin("owner","http-first",serde_json::from_value(body["config"].clone()).unwrap(),|_|Ok(())).unwrap();
    assert_eq!(options["profiles"][1]["eligible"], false);
    let first = send("POST", base, owner, body.clone());
    assert!(first.starts_with("HTTP/1.1 201"), "{first}");
    assert_eq!(
        response_json(&first),
        response_json(&send("POST", base, owner, body.clone()))
    );
    let row = response_json(&first)["assistant"].clone();
    let id = row["id"].as_str().unwrap();
    let session = row["sessionId"].as_str().unwrap();
    let contacts_view=response_json(&send("GET",&contacts,owner,Value::Null));
    let assistant=&contacts_view["items"][0];
    assert_eq!(assistant["sessionId"],session,"{contacts_view}");
    assert_eq!(assistant["projectId"],project);
    assert_eq!(assistant["requestableActions"],json!(["sendRequest","leaveNote"]));
    assert!(assistant.get("profile").is_none() && assistant.get("brief").is_none());
    assert_eq!(capabilities["features"]["personalAssistantsOwnerSettingsV1"], true);
    let preferences_path = format!("{base}/owner-settings");
    let empty_preferences = response_json(&send("GET", &preferences_path, owner, Value::Null));
    assert_eq!(empty_preferences["revision"], 0);
    assert_eq!(empty_preferences["initialized"], false);
    let clear_default = json!({"actionId":"http-clear-default","expectedRevision":0,"defaultAssistant":null});
    let cleared = send("PATCH", &preferences_path, owner, clear_default.clone());
    assert!(cleared.starts_with("HTTP/1.1 200"), "{cleared}");
    assert_eq!(response_json(&cleared)["initialized"], true);
    assert_eq!(response_json(&cleared)["revision"], 1);
    assert_eq!(response_json(&send("PATCH", &preferences_path, owner, clear_default)), response_json(&cleared));
    assert!(send("PATCH", &preferences_path, owner, json!({"actionId":"http-stale-default","expectedRevision":0,"defaultAssistant":null})).starts_with("HTTP/1.1 409"));
    assert!(send("PATCH", &preferences_path, owner, json!({"actionId":"http-missing-default","expectedRevision":1})).starts_with("HTTP/1.1 400"));
    let actions_path = format!("{base}/{id}/self-actions");
    assert_eq!(response_json(&send("GET", &actions_path, owner, Value::Null))["items"], json!([]));
    assert!(send("GET", &format!("{actions_path}?cursor=-1"), owner, Value::Null).starts_with("HTTP/1.1 400"));
    assert!(send("GET", &format!("{actions_path}?limit=101"), owner, Value::Null).starts_with("HTTP/1.1 400"));
    let settle_path=format!("{actions_path}/settle");
    let settle_body=json!({"actionId":"owner / retry? #identity","settlement":{
        "expectedAssistantRevision":row["revision"],"expectedSessionRevision":1,
        "expectedRuntimeGeneration":0,"choice":{"kind":"cancel"}}});
    let settled=send("POST",&settle_path,owner,settle_body.clone());
    assert!(settled.starts_with("HTTP/1.1 200"),"{settled}");
    assert_eq!(response_json(&settled)["actionId"],settle_body["actionId"]);
    assert_eq!(response_json(&settled)["review"],settle_body["settlement"]);
    assert!(send("POST",&settle_path,Some("fixture-agent"),settle_body.clone()).starts_with("HTTP/1.1 403"));
    let mut read=VerifiedClientToken::test_token("settlement-read-only");
    read.scope=DeviceScope::Read;
    crate::management::listeners::set_current_client_token(Some(read));
    let denied=send("POST",&settle_path,owner,settle_body.clone());
    crate::management::listeners::set_current_client_token(None);
    assert!(denied.starts_with("HTTP/1.1 403"),"{denied}");
    let mut malformed=settle_body.clone();
    malformed["settlement"]["targetSessionId"]=json!("cutex.other");
    assert!(send("POST",&settle_path,owner,malformed).starts_with("HTTP/1.1 400"));
    for path in [&preferences_path, &actions_path] {
        assert!(send("GET", path, Some("fixture-agent"), Value::Null).starts_with("HTTP/1.1 403"));
        users::set_current_principal(Some(Principal::User {
            id: "other".into(), name: "Other".into(), grant: Default::default(),
        }));
        let denied = send("GET", path, owner, Value::Null);
        users::set_current_principal(Some(Principal::Owner));
        assert!(denied.starts_with("HTTP/1.1 403"), "{denied}");
    }
    let summary = &response_json(&send("GET", base, owner, Value::Null))["items"][0];
    assert_eq!(summary["id"], id);
    assert_eq!(
        summary["availability"],
        response_json(&first)["availability"]
    );
    assert_eq!(summary["activeProfile"], "test-profile");
    let detail = response_json(&first);
    assert_eq!(summary["capabilityDetails"], detail["capabilityDetails"]);
    assert_eq!(detail["capabilityDetails"]["agenda"]["effective"], false,
        "the metadata-only creator deliberately makes a legacy unsupported native binding");
    let self_view = crate::personal_assistants::tools::call(&Store::open_default().unwrap(),session,"pa_self",&json!({})).unwrap();
    assert_eq!(self_view["capabilityDetails"], detail["capabilityDetails"]);
    let rejected = send(
        "PATCH",
        &format!("{base}/{id}"),
        owner,
        json!({"actionId":"full-grant",
        "expectedRevision":row["revision"], "change":{"kind":"grants","grants":{"tier":"operational","fullOwner":true}}}),
    );
    assert!(rejected.starts_with("HTTP/1.1 403"), "{rejected}");
    assert_eq!(
        response_json(&rejected)["error"]["code"],
        "full_owner_native_confirmation_required"
    );
    assert_eq!(
        response_json(&send("GET", &format!("{base}/{id}"), owner, Value::Null))["assistant"],
        row
    );
    let record = crate::session::store::shared_session_row(session)
        .unwrap()
        .unwrap();
    assert!(host::dedicated_session(&record));
    assert_eq!(
        Store::open_default()
            .unwrap()
            .for_session(session)
            .unwrap()
            .id,
        id
    );
    assert!(
        host::check_start(&record).is_err(),
        "a runtime without the restricted catalog must stay offline"
    );
    let fresh_director = (ctx.create_human_agent)(
        &HumanManagementPrincipal::authenticated(),
        &serde_json::from_value(json!({
            "requestId":"test-director", "name":"Fixture Director", "profile":"test-profile",
            "projectId":project, "cwd":root, "start":false
        }))
        .unwrap(),
    )
    .unwrap();
    let seat: HumanManagementProjectMutationRequest = serde_json::from_value(json!({
        "schema":"cutex/human-management-project-mutation/v1", "action_id":"seat-fixture-director",
        "project_id":project, "expected_authority_epoch":0, "expected_project_revision":1,
        "operation":{"kind":"assign_director","cutex_session_id":fresh_director}
    }))
    .unwrap();
    (ctx.execute_management_project_mutation)(&HumanManagementPrincipal::authenticated(), &seat)
        .unwrap();
    let store = Store::open_default().unwrap();
    let tool = |caller: &str, name: &str, args: Value| {
        crate::personal_assistants::tools::call(&store, caller, name, &args).unwrap()
    };
    let notes_path = format!("{base}/{id}/notes?q=meeting&limit=1");
    for key in ["alpha", "bravo"] {
        tool(
            session,
            "pa_memory_write",
            json!({"actionId":key, "expectedRevision":0,
            "key":key, "content":"private meeting", "sourceRef":"fixture-note-source"}),
        );
    }
    assert!(
        send("GET", &notes_path, Some("fixture-agent"), Value::Null).starts_with("HTTP/1.1 403")
    );
    let first_note = response_json(&send("GET", &notes_path, owner, Value::Null));
    assert_eq!(first_note["items"][0]["key"], "alpha");
    assert_eq!(first_note["nextCursor"], "alpha");
    let next_note = response_json(&send(
        "GET",
        &format!("{notes_path}&cursor=alpha"),
        owner,
        Value::Null,
    ));
    assert_eq!(next_note["items"][0]["sourceRef"], "fixture-note-source");
    assert_eq!(next_note["items"][0]["key"], "bravo");
    assert!(next_note["nextCursor"].is_null());
    let draft = tool(
        session,
        "pa_request_prepare",
        json!({
            "actionId":"draft", "projectRef":{"instanceId":crate::management::instance::instance_id(),"projectId":project}, "outcome":"Prepare a fixture summary", "sourceRef":"fixture-turn"
        }),
    );
    assert_eq!(draft["projectRef"]["projectId"], project);
    assert_eq!(
        row["coordinationProjectRef"]["instanceId"],
        crate::management::instance::instance_id()
    );
    assert_eq!(
        row["coordinationProjectRef"]["projectId"],
        row["coordinationProjectId"]
    );
    let foreign = crate::personal_assistants::tools::call(
        &store,
        session,
        "pa_project_read",
        &json!({"projectRef":{"instanceId":"other-host","projectId":project}}),
    )
    .unwrap_err();
    assert_eq!(
        crate::personal_assistants::error_status(&foreign),
        (403, "project_outside_scope")
    );
    let request_path = format!("{base}/{id}/requests/{}", draft["id"].as_str().unwrap());
    let detail = response_json(&send("GET", &request_path, owner, Value::Null));
    assert_eq!(detail["currentDirector"]["sessionId"], fresh_director);
    assert_eq!(
        tool(&fresh_director, "director_request_list", json!({}))["items"],
        json!([])
    );
    let confirm = json!({"actionId":"submit", "expectedRevision":draft["revision"],
        "expectedAssistantRevision":detail["currentAssistantRevision"], "director":detail["currentDirector"]});
    let path = format!("{request_path}/confirm");
    let receipt = response_json(&send("POST", &path, owner, confirm.clone()));
    assert_eq!(receipt["request"]["state"], "queued");
    assert_eq!(receipt, response_json(&send("POST", &path, owner, confirm)));
    assert_eq!(
        tool(&fresh_director, "director_request_list", json!({}))["items"][0]["outcome"],
        draft["outcome"]
    );
    let mut waiting = Vec::new();
    for i in 0..50 {
        waiting.push(tool(session,"pa_request_prepare",json!({
            "actionId":format!("wait-{i}"),"projectId":project,"outcome":"Fixture draft","sourceRef":"fixture"
        })));
    }
    let listed = tool(&fresh_director, "director_request_list", json!({}));
    let reason = &listed["items"][0]["clarifyUnavailable"];
    assert_eq!(reason["code"], "open_request_limit");
    let refused = crate::personal_assistants::tools::call(&store,&fresh_director,"director_request_respond",&json!({
        "actionId":"clarify-full","requestId":draft["id"],"expectedRevision":2,"response":"clarify","detail":"More detail?"
    })).unwrap_err();
    let (status, code) = crate::personal_assistants::error_status(&refused);
    assert_eq!((status, code), (409, "open_request_limit"));
    assert_eq!(
        reason["message"],
        crate::personal_assistants::error_message(code)
    );
    let release = format!(
        "{base}/{id}/requests/{}/cancel",
        waiting[0]["id"].as_str().unwrap()
    );
    assert_eq!(
        response_json(&send(
            "POST",
            &release,
            owner,
            json!({
                "actionId":"free-slot","expectedRevision":1
            })
        ))["request"]["state"],
        "cancelled"
    );
    let listed = tool(&fresh_director, "director_request_list", json!({}));
    assert!(listed["items"][0].get("clarifyUnavailable").is_none());
    let accepted = tool(
        &fresh_director,
        "director_request_respond",
        json!({
            "actionId":"accept", "requestId":draft["id"], "expectedRevision":2, "response":"accept"
        }),
    );
    assert_eq!(accepted["state"], "accepted");
    assert_eq!(
        response_json(&send("GET", &request_path, owner, Value::Null))["request"]["state"],
        "accepted"
    );
    let templates = format!("{base}/{id}/templates");
    let reference =
        json!({"instanceId":crate::management::instance::instance_id(),"projectId":project});
    let project_list = format!(
        "{base}/requests?instanceId={}&projectId={project}",
        reference["instanceId"].as_str().unwrap()
    );
    let epoch = detail["currentDirector"]["epoch"].as_u64().unwrap();
    let all = format!(
        "{project_list}&directorSessionId={fresh_director}&directorEpoch={epoch}&state=accepted"
    );
    assert!(send("GET", &all, Some("fixture-agent"), Value::Null).starts_with("HTTP/1.1 403"));
    let only = response_json(&send("GET", &all, owner, Value::Null));
    assert_eq!(only["items"].as_array().unwrap().len(), 1);
    assert_eq!(only["items"][0]["id"], draft["id"]);
    assert!(only["nextCursor"].is_null());
    let get = |path: &str| response_json(&send("GET", path, owner, Value::Null));
    assert_eq!(get(&format!("{base}/{id}/agenda?displayTimezone=Australia%2FSydney"))["displayTimezone"], "Australia/Sydney");
    let note = store.memory_write(session,"unicode-query-note","中文-note",0,"中文内容","fixture").unwrap();
    let _ = note;
    assert_eq!(get(&format!("{base}/{id}/notes?q=%E4%B8%AD%E6%96%87"))["items"].as_array().unwrap().len(),1);
    assert_eq!(
        get(&format!(
            "{base}/requests?directorSessionId={fresh_director}&directorEpoch=0"
        ))["items"],
        json!([])
    );
    assert_eq!(
        get(&format!("{base}/requests?projectId={project}"))["error"]["code"],
        "invalid_project_ref"
    );
    assert_eq!(
        get(&format!(
            "{base}/requests?instanceId=other-instance&projectId={project}"
        ))["error"]["code"],
        "destination_scope_required"
    );
    assert_eq!(
        get(&format!("{base}/{id}/requests?state=unknown"))["error"]["code"],
        "invalid_request_state"
    );
    let newest = format!("{base}/{id}/requests?state=awaitingOwner&limit=1");
    let page = get(&newest);
    assert_eq!(page["items"][0]["id"], waiting[49]["id"]);
    let second = get(&format!(
        "{newest}&cursor={}",
        page["nextCursor"].as_i64().unwrap()
    ));
    assert_eq!(second["items"][0]["id"], waiting[48]["id"]);
    let overview = format!("{base}/overview?assistantId={id}&limit=1");
    let grouped = get(&overview);
    assert_eq!(grouped["awaitingOwner"]["items"][0]["id"], waiting[49]["id"]);
    let next = get(&format!(
        "{overview}&awaitingOwnerCursor={}",
        grouped["awaitingOwner"]["nextCursor"].as_str().unwrap(),
    ));
    assert_eq!(next["awaitingOwner"]["items"][0]["id"], waiting[48]["id"]);
    assert_eq!(next["inProgress"], grouped["inProgress"]);
    assert_eq!(get(&format!("{overview}&agendaCursor=bad"))["error"]["code"], "invalid_cursor");
    let pending = crate::personal_assistants::owner_views::pending_owner_requests().unwrap();
    assert!(pending.iter().any(|item| item.request_id == waiting[49]["id"] && item.session_id == session));
    assert!(!pending.iter().any(|item| item.request_id == draft["id"]));
    assert_eq!(row["config"]["projectRefs"], json!([reference]));
    let changes_after = |checkpoint: crate::management::v2::model::EventCheckpoint| {
        repository
            .page(crate::management::v2::repository::ReplayQuery {
                stream_id: Some(checkpoint.stream_id),
                after: checkpoint.cursor,
                limit: 1000,
                cutex_session_id: Some(
                    crate::management::v2::services::HOST_EVENT_SESSION_ID.into(),
                ),
            })
            .unwrap()
            .events
            .into_iter()
            .filter_map(|e| e.cutex)
            .filter(|m| {
                m.method == crate::personal_assistants::CHANGED_EVENT
                    && m.params["assistantId"] == id
            })
            .map(|m| m.params)
            .collect::<Vec<_>>()
    };
    let write_template = |method: &str, path: &str, body: Value| {
        let before = repository.checkpoint().unwrap();
        let response = send(method, path, owner, body.clone());
        assert_eq!(
            changes_after(before),
            [json!({"assistantId":id,"areas":["templates","agenda"]})],
            "{method} {path}: {response}"
        );
        let before_replay = repository.checkpoint().unwrap();
        let replay = send(method, path, owner, body);
        assert_eq!(response_json(&response), response_json(&replay));
        assert!(
            changes_after(before_replay).is_empty(),
            "replayed {method} {path}"
        );
        response
    };
    let confirmed = json!({"actionId":"owner-recurring","expectedAssistantRevision":row["revision"],
        "projectRef":reference,"confirmedSeat":detail["currentDirector"],"task":"projectStatus","rule":{"kind":"interval","hours":1}});
    let before_denied = repository.checkpoint().unwrap();
    let denied = send("POST", &templates, Some("fixture-agent"), confirmed.clone());
    assert!(denied.starts_with("HTTP/1.1 403"), "{denied}");
    let mut elsewhere = confirmed.clone();
    elsewhere["projectRef"]["instanceId"] = json!("other-instance");
    assert_eq!(
        response_json(&send("POST", &templates, owner, elsewhere))["error"]["code"],
        "destination_scope_required"
    );
    assert!(changes_after(before_denied).is_empty());
    let made = write_template("POST", &templates, confirmed.clone());
    assert!(made.starts_with("HTTP/1.1 201"), "{made}");
    let schedule = response_json(&made)["schedule"].clone();
    assert_eq!(schedule["assistantTemplate"]["projectRef"], reference);
    let key = schedule["id"].as_str().unwrap();
    let path = format!("{templates}/{key}");
    let db = crate::schedules::Store::open_default().unwrap();
    let due: chrono::DateTime<chrono::Utc> =
        serde_json::from_value(schedule["nextRunAt"].clone()).unwrap();
    let _worker = db.worker_lock().unwrap();
    assert_eq!(
        crate::schedules::runtime::tick_host(&db, due, |_, _| {
            panic!("submitting a confirmed request started an agent")
        })
        .unwrap(),
        1
    );
    let run = db.runs(key, None, 1).unwrap().data.pop().unwrap();
    assert_eq!(run.outcome, "handedOff", "{:?}", run.last_error);
    let r = run.request_id.clone().unwrap();
    assert_eq!(
        response_json(&send("GET", &format!("{path}/runs"), owner, Value::Null))["items"][0]
            ["requestId"],
        r
    );
    let ticket = response_json(&send(
        "GET",
        &format!("{base}/{id}/requests/{r}"),
        owner,
        Value::Null,
    ));
    assert_eq!(ticket["request"]["occurrence"]["occurrenceKey"], run.id);
    assert_eq!(ticket["request"]["projectRef"], reference);
    let paused = response_json(&write_template(
        "POST",
        &format!("{path}/pause"),
        json!({"actionId":"pause-rule","expectedRevision":1}),
    ));
    assert_eq!(paused["schedule"]["enabled"], false);
    let before_stale = repository.checkpoint().unwrap();
    let stale = send(
        "POST",
        &format!("{path}/cancel"),
        owner,
        json!({"actionId":"stale-end-rule","expectedRevision":1}),
    );
    assert!(stale.starts_with("HTTP/1.1 409"), "{stale}");
    assert!(changes_after(before_stale).is_empty());
    let mut renewed = confirmed.clone();
    renewed["actionId"] = json!("new-review");
    renewed["expectedRevision"] = json!(2);
    renewed["task"] = json!("dueRequests");
    let changed = response_json(&write_template("PUT", &path, renewed));
    assert_eq!(
        changed["schedule"]["assistantTemplate"]["templateRevision"],
        3
    );
    let stopped = response_json(&write_template(
        "POST",
        &format!("{path}/cancel"),
        json!({"actionId":"end-rule","expectedRevision":3}),
    ));
    assert!(stopped["schedule"]["deletedAt"].is_string());
    let audit = response_json(&send("GET", &format!("{path}/audit"), owner, Value::Null));
    assert_eq!(audit["items"].as_array().unwrap().len(), 4);
    assert_eq!(audit["items"][0]["actor"], "owner");
    let calendar_path = format!("{base}/{id}/calendar");
    let snap = json!({"actionId":"import-calendar","expectedRevision":0,"snapshot":{"source":"Fixture",
        "observedAt":"2026-11-20T00:00:00Z","events":[{"id":"private","title":"Private event","startsAt":"2026-11-20T11:00:00Z","endsAt":"2026-11-20T12:00:00Z"}]}});
    assert_eq!(
        response_json(&send("PUT", &calendar_path, owner, snap))["status"],
        "ready"
    );
    let overview = get(&format!("{base}/overview?assistantId={id}&date=2026-11-20&timezone=UTC"));
    let agenda = overview["agenda"]["items"].as_array().unwrap();
    assert!(agenda.iter().any(|entry|
        entry["kind"] == "event" && entry["id"] == "private" && entry["text"] == "Private event"
    ));
    assert_eq!(
        response_json(&send(
            "DELETE",
            &calendar_path,
            owner,
            json!({"actionId":"remove-calendar","expectedRevision":1})
        ))["status"],
        "disconnected"
    );
    let events: Vec<_> = (0..1000)
        .map(|i| {
            json!({"id":format!("event-{i}"),"title":"会".repeat(160),
        "startsAt":"2026-11-25T10:00:00Z","endsAt":"2026-11-25T10:30:00Z"})
        })
        .collect();
    let mut full = serde_json::to_vec(&json!({"actionId":"calendar-full","expectedRevision":2,
        "snapshot":{"source":"owner","observedAt":"2026-11-25T09:00:00Z","events":events}}))
    .unwrap();
    let cap = super::super::personal_assistants::CALENDAR_IMPORT_MAX_BYTES;
    assert!(full.len() > 512 * 1024 && full.len() < cap);
    full.resize(cap, b' ');
    let imported = send_raw("PUT", &calendar_path, owner, full.clone());
    assert!(imported.starts_with("HTTP/1.1 200"), "{imported}");
    full.push(b' ');
    assert_eq!(
        response_json(&send_raw("PUT", &calendar_path, owner, full))["error"]["code"],
        "body_too_large"
    );
    assert_eq!(
        response_json(&send_raw(
            "PATCH",
            &format!("{base}/{id}"),
            owner,
            vec![b' '; 65537]
        ))["error"]["code"],
        "body_too_large"
    );
    let stale = send(
        "PATCH",
        &format!("{base}/{id}"),
        owner,
        json!({"actionId":"revoke","expectedRevision":1,"change":{"kind":"enabled","enabled":false}}),
    );
    assert!(stale.starts_with("HTTP/1.1 409"), "{stale}");
    let ok = send(
        "PATCH",
        &format!("{base}/{id}"),
        owner,
        json!({"actionId":"revoke","expectedRevision":2,"change":{"kind":"enabled","enabled":false}}),
    );
    assert_eq!(response_json(&ok)["assistant"]["enabled"], false);
    assert_eq!(response_json(&send("GET",&contacts,owner,Value::Null))["items"],json!([]));
    assert_eq!(get(&notes_path)["items"][0]["content"], "private meeting");
    let events = changes_after(checkpoint);
    let count = |area: &str| {
        events
            .iter()
            .filter(|e| e["areas"].as_array().is_some_and(|areas|areas.contains(&json!(area))))
            .count()
    };
    assert_eq!(count("assistant"), 3); // create, bind, disable. Replays and refusals are silent.
    assert_eq!(count("notes"), 3);
    assert_eq!(count("calendar"), 3);
    assert!(events
        .iter()
        .any(|e| e["requestId"] == r && e["areas"] == json!(["requests", "audit"])));
    assert!(events.iter().any(|event| event["area"] == "communications"));
    for event in &events {
        let fields = event.as_object().unwrap();
        if event["area"] == "communications" {
            assert_eq!(fields.len(), 5, "{event}");
            assert_eq!(event["assistantId"], id, "{event}");
            assert_eq!(event["instanceId"], crate::management::instance::instance_id(), "{event}");
            assert_eq!(event["areas"], json!(["communications"]), "{event}");
            assert!(event["revision"].is_u64(), "{event}");
        } else {
            assert!(fields.keys().all(|k| matches!(k.as_str(), "assistantId" | "areas" | "requestId")), "{event}");
        }
    }
    let assistant_path = format!("{base}/{id}");
    let patch = |action: &str, change: Value| {
        let current = get(&assistant_path)["assistant"]["revision"].clone();
        let reply = send(
            "PATCH",
            &assistant_path,
            owner,
            json!({"actionId":action,"expectedRevision":current,"change":change}),
        );
        assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
        response_json(&reply)["assistant"]["revision"].clone()
    };
    let enabled = patch(
        "enable-for-review",
        json!({"kind":"enabled","enabled":true}),
    );
    let mut review = confirmed;
    review["actionId"] = json!("review-notice-rule");
    review["expectedAssistantRevision"] = enabled;
    let made = response_json(&send("POST", &templates, owner, review));
    let rule_id = made["schedule"]["id"].as_str().unwrap();
    let due: chrono::DateTime<chrono::Utc> =
        serde_json::from_value(made["schedule"]["nextRunAt"].clone()).unwrap();
    patch(
        "remove-reviewed-project",
        json!({"kind":"scopedSettings","name":"Review","projectRefs":[]}),
    );
    patch(
        "restore-project",
        json!({"kind":"scopedSettings","name":"Review","projectRefs":[reference]}),
    );
    for at in [due, due + chrono::Duration::hours(1)] {
        crate::schedules::runtime::tick_host(&db, at, |_, _| panic!("review started an agent"))
            .unwrap();
    }
    let warnings = get(&format!("{templates}/{rule_id}/audit"));
    assert_eq!(
        warnings["items"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| e["verb"] == "reconfirmationRequired")
            .count(),
        1
    );
    let notifications = crate::owner_notify::store::OwnerNotifyStore::open_default()
        .unwrap()
        .snapshot()
        .unwrap();
    let reviews: Vec<_> = notifications
        .notifications
        .values()
        .filter(|r| {
            r.template_review
                .as_ref()
                .is_some_and(|t| t.schedule_id == rule_id)
        })
        .collect();
    assert_eq!(reviews.len(), 1);
    let notice = serde_json::to_value(reviews[0]).unwrap();
    assert_eq!(
        notice["templateReview"],
        json!({"assistantId":id,"scheduleId":rule_id,"templateRevision":1,"reason":"confirmation_stale"})
    );
    assert_eq!(notice["systemKind"], "assistantTemplateNeedsReview");
    assert!(reviews[0].pending());
    // Real phase1 owner routes, including narrow device and principal guards.
    for feature in ["personalAssistantsScopeRulesV1","personalAssistantsBriefV1","personalAssistantsRemindersWriteV1","ownerPinsCreateV1"] {assert_eq!(capabilities["features"][feature],true);}
    assert_eq!(capabilities["features"]["personalAssistantsAgentV1"],false,"source fixtures cannot advertise an unverified launch pair");
    let scope_path=format!("{base}/{id}/scope-rules");let brief_path=format!("{base}/{id}/brief");let reminder_path=format!("{base}/{id}/reminders");
    assert_eq!(get(&scope_path)["revision"],0);
    let save=json!({"actionId":"scope-phase1","expectedRevision":0,"rules":[{"id":"observe","scope":{"kind":"all"},"role":"observe"}]});
    let saved=response_json(&send("PUT",&scope_path,owner,save.clone()));assert_eq!(saved["effective"][0]["role"],"observe");
    assert_eq!(saved,response_json(&send("PUT",&scope_path,owner,save)));
    assert_eq!(response_json(&send("PUT",&scope_path,owner,json!({"actionId":"scope-stale","expectedRevision":0,"rules":[]})))["error"]["code"],"revision_conflict");
    assert_eq!(get(&brief_path)["times"],json!([]));
    let brief=response_json(&send("PUT",&brief_path,owner,json!({"actionId":"brief-phase1","expectedRevision":0,"times":[],"timezone":null})));assert_eq!(brief["revision"],1);
    let at=(chrono::Utc::now()+chrono::Duration::hours(1)).to_rfc3339();
    let reminder=json!({"actionId":"reminder-phase1","at":at,"message":"HTTP reminder"});
    let made=response_json(&send("POST",&reminder_path,owner,reminder.clone()));assert!(made["alarmId"].is_string());assert_eq!(made,response_json(&send("POST",&reminder_path,owner,reminder)));
    let day = &at[..10];
    let agenda = get(&format!("{base}/overview?assistantId={id}&date={day}&timezone=UTC"));
    let entry = &agenda["agenda"]["items"][0];
    assert_eq!(entry["kind"], "reminder");
    assert_eq!(entry["id"], made["alarmId"]);
    assert_eq!(entry["assistantId"], id);
    assert_eq!(entry["text"], "HTTP reminder");
    let pin_body=json!({"actionId":"memo-phase1","kind":"note","title":"Owner memo","detail":"便".repeat(2000),"agentId":session});
    users::set_current_principal(Some(Principal::User{id:"other".into(),name:"Other".into(),grant:Default::default()}));
    assert!(send("POST","/v2/owner-pins",owner,pin_body.clone()).starts_with("HTTP/1.1 403"));users::set_current_principal(Some(Principal::Owner));
    let mut read=VerifiedClientToken::test_token("phase1-read");read.scope=DeviceScope::Read;crate::management::listeners::set_current_client_token(Some(read));
    assert!(send("POST","/v2/owner-pins",owner,pin_body.clone()).starts_with("HTTP/1.1 403"));
    assert!(send("PUT",&scope_path,owner,json!({})).starts_with("HTTP/1.1 403"));
    crate::management::listeners::set_current_client_token(None);
    let memo=response_json(&send("POST","/v2/owner-pins",owner,pin_body.clone()));assert_eq!(memo["author"],"owner");assert_eq!(memo["detail"],pin_body["detail"]);
    assert_eq!(memo,response_json(&send("POST","/v2/owner-pins",owner,pin_body)));
    assert_eq!(tool(session,"pa_owner_notes_read",json!({}))["items"][0]["detail"],memo["detail"]);
    assert_eq!(capabilities["features"]["paParityV1"], true);
    patch("parity-profile-policy", json!({"kind":"profileAccess","policy":{"profileIds":[]}}));
    let previous = get(&assistant_path)["assistant"].clone();
    let mut parity = json!({
        "memberContact":true, "memberRuntime":false, "memberPause":false, "memberSettings":false,
        "memberRename":false, "agendaRead":true, "agendaWrite":false, "memoRead":true,
        "memoWrite":false, "scheduleRead":true, "scheduleWrite":false, "upgradeRead":false
    });
    assert_eq!(previous["parity"], parity);
    parity["memberContact"] = json!(false);
    parity["memoWrite"] = json!(true);
    let edit = json!({"actionId":"change-parity","expectedRevision":previous["revision"],
        "change":{"kind":"parity","parity":parity}});
    assert!(send("PATCH", &assistant_path, Some("fixture-agent"), edit.clone()).starts_with("HTTP/1.1 403"));
    let mut parity_read_device = VerifiedClientToken::test_token("parity-read-only");
    parity_read_device.scope = DeviceScope::Read;
    crate::management::listeners::set_current_client_token(Some(parity_read_device));
    let denied = send("PATCH", &assistant_path, owner, edit.clone());
    crate::management::listeners::set_current_client_token(None);
    assert!(denied.starts_with("HTTP/1.1 403"), "{denied}");
    users::set_current_principal(Some(Principal::User {
        id: "other".into(), name: "Other".into(), grant: Default::default(),
    }));
    let denied = send("PATCH", &assistant_path, owner, edit.clone());
    users::set_current_principal(Some(Principal::Owner));
    assert!(denied.starts_with("HTTP/1.1 403"), "{denied}");

    let mut missing = edit.clone();
    missing["change"]["parity"].as_object_mut().unwrap().remove("agendaRead");
    let mut unknown = edit.clone();
    unknown["change"]["parity"]["owner"] = json!(true);
    let mut mistyped = edit.clone();
    mistyped["change"]["parity"]["memberContact"] = json!(1);
    for bad in [missing, unknown, mistyped] {
        let invalid = send("PATCH", &assistant_path, owner, bad);
        assert!(invalid.starts_with("HTTP/1.1 400"), "{invalid}");
    }
    let saved = send("PATCH", &assistant_path, owner, edit.clone());
    assert!(saved.starts_with("HTTP/1.1 200"), "{saved}");
    let saved = response_json(&saved);
    assert_eq!(saved, response_json(&send("PATCH", &assistant_path, owner, edit.clone())));
    assert_eq!(saved["assistant"]["parity"], parity);
    assert_eq!(saved["assistant"]["profileAccess"], previous["profileAccess"]);
    assert_eq!(get(&assistant_path)["assistant"]["parity"], parity);
    assert_eq!(get(base)["items"][0]["parity"], parity);
    let mut stale = edit;
    stale["actionId"] = json!("stale-parity");
    assert!(send("PATCH", &assistant_path, owner, stale).starts_with("HTTP/1.1 409"));

    // r301 name-only edit leaves dynamic management selection authoritative.
    let folders=format!("{base}/project-folders");
    let synced=response_json(&send("PUT",&folders,owner,json!({"actionId":"folders-r301","expectedRevision":0,"folders":[{"id":"research","name":"Research","members":[reference]}]})));
    assert_eq!(synced["revision"],1);
    let selection=format!("{base}/{id}/project-scope");
    let selected=response_json(&send("PUT",&selection,owner,json!({"actionId":"scope-r301","expectedRevision":0,"rules":[{"id":"folder","scope":{"kind":"group","groupId":"research"}}],"include":[],"exclude":[]})));
    assert_eq!(selected["ready"],true);assert_eq!(selected["effective"],json!([reference]));
    assert_eq!(get(&format!("{selection}/effective?limit=1"))["items"],json!([reference]));
    {
        let directory=crate::agent_management::AgentManagementStore::open_default().unwrap();
        let _writer=directory.lock_mutations().unwrap();
        let cached=get(&selection);
        assert_eq!(cached["scopeRefreshPending"],true,"owner read must not wait for the authority writer");
        assert_eq!(cached["effective"],selected["effective"]);
        assert_eq!(get(&format!("{base}/{id}/agenda"))["scopeRefreshPending"],true);
    }
    patch("rename-r301",json!({"kind":"name","name":"小爱测试"}));
    assert_eq!(get(&selection)["rules"],selected["rules"]);
    let renamed=crate::session::store::shared_session_row(session).unwrap().unwrap();
    assert_eq!(renamed.formal_agent_name.as_deref(),Some("小爱测试"));
    assert_eq!(renamed.cutex_session_id,session);
    let before_rename = store.get(id).unwrap();
    let raw = send("PATCH", &assistant_path, owner, json!({
        "actionId":"rename-profile-clash", "expectedRevision":before_rename.revision,
        "change":{"kind":"name","name":"TEST-PROFILE"},
    }));
    assert!(raw.starts_with("HTTP/1.1 409"), "{raw}");
    let response = response_json(&raw);
    assert_eq!(response["error"]["code"], "name_is_profile");
    assert_eq!(store.get(id).unwrap(), before_rename);
    assert!(crate::personal_assistants::naming_host::status(&store, id).unwrap().is_none());
    assert_eq!(crate::session::store::shared_session_row(session).unwrap().unwrap().formal_agent_name.as_deref(), Some("小爱测试"));

    // Seed the pre-fix state: the PA settings write committed while the
    // bound agent and coordination project still have the previous name.
    use crate::personal_assistants::naming::{Names, RenameIntent};
    let rejected_name = "test-profile";
    let previous = Names { session_name: "小爱测试".into(), project_display_name: "小爱测试".into() };
    let desired = Names { session_name: rejected_name.into(), project_display_name: rejected_name.into() };
    let intent = RenameIntent::plan(&before_rename, rejected_name, "old-stuck-rename", previous, desired).unwrap().unwrap();
    store.configure_named("owner", id, "old-stuck-rename", before_rename.revision,
        &crate::personal_assistants::Update::Name { name: rejected_name.into() }, Some(&intent), |_| Ok(())).unwrap();
    let error = crate::personal_assistants::naming_host::reconcile_locked(
        &store, id, &HumanManagementPrincipal::authenticated(), &ctx,
    ).unwrap_err();
    assert_eq!(error.downcast_ref::<crate::agent_names::NameError>().unwrap().code, "name_is_profile");
    assert!(crate::personal_assistants::naming::pending(&store.connection().unwrap(), id).unwrap().is_none());
    assert_eq!(crate::session::store::shared_session_row(session).unwrap().unwrap().formal_agent_name.as_deref(), Some("小爱测试"));
    patch("repair-rejected-name", json!({"kind":"name","name":"小爱测试 已恢复"}));
    patch("return-original-name", json!({"kind":"name","name":"小爱测试"}));
    let before_collision=store.list("",100).unwrap().len();
    let collision=response_json(&send("POST",base,owner,json!({"actionId":"collision-r301","config":{"name":"小爱测试","profile":"test-profile","homeInstanceId":crate::management::instance::instance_id(),"projectRefs":[]}})));
    assert_eq!(collision["error"]["code"],"assistant_name_collision");
    assert_eq!(collision["error"]["details"]["holders"][0]["cutexSessionId"],session);
    assert_eq!(store.list("",100).unwrap().len(),before_collision,"a definitive collision cannot create an orphaned registry entry");
    let current=get(&assistant_path);
    let internal=current["assistant"]["coordinationProjectId"].as_str().unwrap();
    let project_revision=||host::with_directory(|dir|Ok(crate::agent_management::project_entry(dir,&ProjectId::new(internal).unwrap()).unwrap().1.revision)).unwrap();
    let batch_path=super::super::project_batch::PATH;
    let blocked_batch=|action:&str,key:&str| {
        let body=json!({"requestId":key,"action":action,"items":[{"projectId":internal,"expectedRevision":project_revision()}]});
        let response=response_json(&send("POST",batch_path,owner,body.clone()));
        assert_eq!(response["items"][0]["status"],409,"{response}");
        assert_eq!(response["items"][0]["error"]["code"],"personal_assistant_lifecycle_managed");
        assert_eq!(response,response_json(&send("POST",batch_path,owner,body)));
    };
    blocked_batch("archive","pa-batch-archive-r301");
    let body=json!({"actionId":"archive-r301","expectedRevision":current["assistant"]["revision"]});
    let archived=response_json(&send("POST",&format!("{assistant_path}/archive"),owner,body.clone()));
    assert_eq!(archived["state"],"archived","{archived}");assert_eq!(archived["defaultInvalidationReason"],"assistantArchived");
    assert_eq!(get(&assistant_path)["lifecycle"],"archived");
    blocked_batch("restore","pa-batch-restore-r301");
    assert_eq!(get(&assistant_path)["lifecycle"],"archived");
    assert_eq!(archived,response_json(&send("POST",&format!("{assistant_path}/archive"),owner,body)));
    let restored=response_json(&send("POST",&format!("{assistant_path}/restore"),owner,json!({"actionId":"restore-r301","expectedRevision":archived["revision"]})));
    assert_eq!(restored["state"],"active","{restored}");
    assert_eq!(get(&assistant_path)["assistant"]["sessionId"],session);
}

#[test]
fn personal_assistant_project_rules_preview_is_read_only_and_legacy_writes_are_fenced() {
    let _home = crate::profiles::lifecycle::tests::TestHome::new();
    let _owner = crate::management::users::authenticated_owner_request(true);
    let store = crate::personal_assistants::Store::open_default().unwrap();
    let row = store.begin("owner", "create-project-rules-http", crate::personal_assistants::Config {
        name: "Rules HTTP".into(), profile: "fixture".into(), home_instance_id: crate::management::instance::instance_id(),
        project_ids: std::collections::BTreeSet::new(),
    }, |_| Ok(())).unwrap();
    let row = store.bind(&row.id, "cutex.rules-http").unwrap();
    let context = safety_http_context();
    let base = format!("/v2/personal-assistants/{}", row.id);
    let send = |method: &str, tail: &str, body: serde_json::Value, token: &str| {
        let mut input = request(&format!("{base}/{tail}"));
        input.method = method.into();
        input.headers.insert("authorization".into(), format!("Bearer {token}"));
        input.body = serde_json::to_vec(&body).unwrap();
        capture_http_response(|stream| handle_v2_request(stream, &input, Some("fixture-agent"),
            Some("fixture-owner"), context.clone()))
    };
    let preview_path = "project-rules/preview";
    let resolution_path = "project-rules/resolution?compare=legacy";
    let denied = send("GET", resolution_path, json!(null), "fixture-agent");
    assert!(denied.starts_with("HTTP/1.1 403"), "{denied}");
    let preview = response_json(&send("POST", preview_path, json!({}), "fixture-owner"));
    assert_eq!(preview["mode"], "reviewRequired");
    assert_eq!(preview["automatic"], true);
    let explanation = response_json(&send("GET", resolution_path, json!(null), "fixture-owner"));
    assert_eq!(explanation["mode"], "reviewRequired");
    assert_eq!(explanation["items"], json!([]));
    assert_eq!(store.get(&row.id).unwrap(), row);
    let unified = response_json(&send("GET", "project-rules", json!(null), "fixture-owner"));
    assert_eq!(unified["mode"], "unified", "{unified}");
    assert_eq!(unified["revision"], 1);
    let restore_preview_path = "project-rules/migration/rollback/preview";
    let denied = send("GET", restore_preview_path, json!(null), "fixture-agent");
    assert!(denied.starts_with("HTTP/1.1 403"), "{denied}");
    let before_restore_preview = store.get(&row.id).unwrap();
    let restore_preview = response_json(&send("GET", restore_preview_path, json!(null), "fixture-owner"));
    assert_eq!(restore_preview["revision"], 1, "{restore_preview}");
    assert_eq!(restore_preview["requiresReview"], false);
    assert!(restore_preview["rollbackDigest"].is_string());
    assert_eq!(store.get(&row.id).unwrap(), before_restore_preview);
    let stale = send("PUT", "scope-rules", json!({"actionId":"legacy-fenced","expectedRevision":0,"rules":[]}), "fixture-owner");
    assert!(stale.starts_with("HTTP/1.1 409"), "{stale}");
    assert_eq!(response_json(&stale)["error"]["code"], "project_rules_upgrade_required");
}

#[test]
fn personal_assistant_quota_scope_edits_are_owner_only() {
    let _home = crate::profiles::lifecycle::tests::TestHome::new();
    let store = crate::personal_assistants::Store::open_default().unwrap();
    let row = {
        let _owner = crate::management::users::authenticated_owner_request(true);
        let row = store.begin("owner", "create-quota-scope-http", crate::personal_assistants::Config {
            name: "Quota HTTP".into(), profile: "fixture".into(), home_instance_id: crate::management::instance::instance_id(),
            project_ids: std::collections::BTreeSet::new(),
        }, |_| Ok(())).unwrap();
        store.bind(&row.id, "cutex.quota-scope-http").unwrap()
    };
    let context = safety_http_context();
    let path = format!("/v2/personal-assistants/{}", row.id);
    let patch = |body: serde_json::Value, token: &str| {
        let mut input = request(&path);
        input.method = "PATCH".into();
        input.headers.insert("authorization".into(), format!("Bearer {token}"));
        input.body = serde_json::to_vec(&body).unwrap();
        capture_http_response(|stream| handle_v2_request(stream, &input, Some("fixture-agent"),
            Some("fixture-owner"), context.clone()))
    };
    let all = |action: &str| json!({"actionId":action,"expectedRevision":row.revision,
        "change":{"kind":"profileAccessAll","excludedProfileIds":["acct-hidden"]}});
    let explicit = json!({"actionId":"quota-explicit-agent","expectedRevision":row.revision,
        "change":{"kind":"profileAccess","policy":{"profileIds":[]}}});
    for (body, label) in [(all("quota-all-agent"), "profileAccessAll"), (explicit, "profileAccess")] {
        // A non-owner credential stops at the Personal Assistant route gate.
        let denied = patch(body.clone(), "fixture-agent");
        assert!(denied.starts_with("HTTP/1.1 403"), "{label}: {denied}");
        assert_eq!(response_json(&denied)["error"]["code"], "assistant_owner_required", "{label}");
        // Past that gate, the edit itself still requires the explicit owner.
        let mut input = request(&path);
        input.method = "PATCH".into();
        input.body = serde_json::to_vec(&body).unwrap();
        let routed = capture_http_response(|stream| crate::management::v2::personal_assistants::handle(stream, &input,
            &crate::management::control_plane::HumanManagementPrincipal::authenticated(), &context));
        assert!(routed.starts_with("HTTP/1.1 403"), "{label}: {routed}");
        assert_eq!(response_json(&routed)["error"]["code"], "owner_required", "{label}");
    }
    assert_eq!(store.get(&row.id).unwrap(), row);
    let saved = response_json(&patch(all("quota-all-owner"), "fixture-owner"));
    assert_eq!(saved["assistant"]["profileAccessExcluded"], json!(["acct-hidden"]), "{saved}");
    assert!(saved["assistant"].get("profileAccess").is_none(), "{saved}");
    assert_eq!(store.get(&row.id).unwrap().profile_access_excluded, ["acct-hidden".to_string()].into());
}

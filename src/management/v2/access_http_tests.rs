//! The access gate through the production Management dispatcher, on a
//! private instance (no live state, no daemon).
use crate::config::instance::{self, Selection};
use crate::management::{
    client_tokens::ClientTokenStore,
    listeners::{self, ConnectionInfo},
    server::{handle_management_request, ManagementRequestContext},
    users::{Grant, Projects, Scope, UserStore, OWNER},
};
use serde_json::{json, Value};
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    path::PathBuf,
    time::Duration,
};

const ROOT: &str = "access-http-test-root-credential";

#[test]
fn voice_requires_full_owner_and_never_logs_request_identifiers() {
    use crate::management::client_tokens::DeviceScope;
    use crate::session::model::{CutexSessionRecord, CutexSessionStore};
    let _home = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let id = format!("cutex.{}", uuid::Uuid::new_v4());
    let mut sessions = CutexSessionStore::default();
    let record = CutexSessionRecord::new(id.clone(), None, crate::platform::host::current_host_name(),
        std::env::temp_dir().display().to_string(), None).unwrap();
    let generation = record.runtime_generation;
    sessions.sessions.insert(id.clone(), record);
    crate::session::store::save_cutex_session_store(&sessions).unwrap();
    let path = format!("/v2/sessions/{id}/voice");
    let post = |token: &str, body: Value| exchange("POST", &path, Some(token), &body);
    let users = UserStore::open_default().unwrap();
    let viewer = users.create_user("Voice viewer", None, Grant::default(), "root").unwrap();
    let tokens = ClientTokenStore::open_default().unwrap();
    for (name, scope, user) in [("viewer", DeviceScope::Full, viewer.id.as_str()),
        ("chat", DeviceScope::Chat, OWNER), ("read", DeviceScope::Read, OWNER)] {
        let device = tokens.issue_scoped(name, scope).unwrap();
        users.bind_token(&device.token_id, Some(user), "root").unwrap();
        for action in ["status", "start", "poll", "stop", "list", "listVoices"] {
            assert_eq!(post(&device.token, json!({"action":action})).0, 403);
        }
    }
    let full = tokens.issue("voice owner").unwrap();
    users.bind_token(&full.token_id, Some(OWNER), "root").unwrap();
    for token in [ROOT, full.token.as_str()] {
        let (status, value) = post(token, json!({"action":"status"}));
        assert_eq!(status, 200, "{value}");
        assert_eq!(value["available"], false);
        assert_eq!(value["reason"], "offline");
        assert_eq!(value["runtimeGeneration"], generation);
        assert_eq!(post(token, json!({"action":"listVoices","runtimeGeneration":generation+1})).0, 412);
        assert_eq!(post(token, json!({"action":"list","runtimeGeneration":generation})).0, 409);
        assert_eq!(post(token, json!({"action":"status","threadId":"a=ice-pwd:voice-canary",
            "requestId":"a=candidate:voice-canary","sdp":"voice-canary"})).0, 400);
    }
    let log = crate::config::paths::runtime_dir().unwrap().join("service-logs/management-errors.jsonl");
    let log = std::fs::read_to_string(log).unwrap();
    assert!(log.contains("invalid_voice_request") && !log.contains("voice-canary"));
}

#[test]
fn same_service_profile_groups_require_owner_and_replay_by_stable_account_id() {
    use crate::profiles::{lifecycle, model::{AccountsStore, CliKind}, store};
    let _home = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let mut source = lifecycle::base_account("Alpha", CliKind::Codex, "custom");
    let target = lifecycle::base_account("Beta", CliKind::Codex, "custom");
    let claude = lifecycle::new_claude_account("Claude");
    let source_id = source.id.clone();
    let target_id = target.id.clone();
    let claude_id = claude.id.clone();
    let save = |accounts| store::save_store(&AccountsStore { accounts, ..Default::default() }).unwrap();
    save(vec![source.clone(), target.clone(), claude.clone()]);
    let path = "/v2/profile-switch-groups";
    let get = || exchange("GET", path, Some(ROOT), &json!({}));
    let post = |body: &Value| exchange("POST", path, Some(ROOT), body);
    assert_eq!(get(), (200, json!({"revision":0,"groups":[]})));
    let create = |action, revision, profile_ids| json!({
        "actionId":action, "expectedRevision":revision,
        "operation":{"kind":"create","name":" GPT ","profileIds":profile_ids}
    });
    let body = create("create", 0, vec![&source_id, &target_id]);
    let users = UserStore::open_default().unwrap();
    let viewer = users.create_user("Group viewer", None, Grant::default(), "root").unwrap();
    let tokens = ClientTokenStore::open_default().unwrap();
    let token = tokens.issue("profile-group-viewer").unwrap();
    users.bind_token(&token.token_id, Some(&viewer.id), "root").unwrap();
    assert_eq!(exchange("GET", path, Some(&token.token), &json!({})).0, 403);
    assert_eq!(exchange("POST", path, Some(&token.token), &body).0, 403);
    assert_eq!(post(&create("wrong-kind", 0, vec![&claude_id])).1["error"]["code"], "profile_switch_cli_mismatch");
    let created = post(&body);
    assert_eq!(created.0, 200, "{created:?}");
    assert_eq!(created.1["revision"], 1);
    let group = &created.1["groups"][0];
    assert_eq!(group["name"], "GPT");
    assert_eq!(group["profileIds"], json!([source_id, target_id]));
    let group_id = group["id"].as_str().unwrap();
    assert!(uuid::Uuid::parse_str(group_id).is_ok());
    assert_eq!(post(&body), created);

    assert_eq!(post(&create("create", 0, vec![])).1["error"]["code"], "idempotency_conflict");
    assert_eq!(post(&create("stale", 0, vec![])).1["error"]["code"], "revision_conflict");
    assert_eq!(post(&create("overlap", 1, vec![&source_id])).1["error"]["code"], "profile_switch_group_member_conflict");
    source.name = "Renamed".into();
    save(vec![source.clone(), target, claude.clone()]);
    assert_eq!(get(), created);
    let replacement = lifecycle::base_account("Beta", CliKind::Codex, "custom");
    save(vec![source, replacement, claude]);
    assert_eq!(get().1["groups"][0]["profileIds"], json!([source_id]));
    assert_eq!(post(&body), created);
    let deleted = post(&json!({
        "actionId":"delete","expectedRevision":1,"operation":{"kind":"delete","id":group_id}
    }));
    assert_eq!(deleted, (200, json!({"revision":2,"groups":[]})));
    assert_eq!(get(), deleted);
}

#[test]
fn same_service_switch_reads_require_owner_and_report_unverified_source() {
    use crate::session::model::{CutexSessionRecord, CutexSessionStore};

    let _home = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let id = format!("cutex.{}", uuid::Uuid::new_v4());
    let mut sessions = CutexSessionStore::default();
    let record = CutexSessionRecord::new(
        id.clone(), None, crate::platform::host::current_host_name(),
        std::env::temp_dir().display().to_string(), None,
    ).unwrap();
    let revision = record.revision;
    sessions.sessions.insert(id.clone(), record);
    crate::session::store::save_cutex_session_store(&sessions).unwrap();

    let path = format!("/v2/sessions/{id}/same-service-switch");
    let accounts = UserStore::open_default().unwrap();
    let viewer = accounts.create_user("Switch viewer", None, Grant::default(), "root").unwrap();
    let token = ClientTokenStore::open_default().unwrap().issue("switch-viewer").unwrap();
    accounts.bind_token(&token.token_id, Some(&viewer.id), "root").unwrap();
    assert_eq!(exchange("GET", &path, Some(&token.token), &json!({})).0, 403);
    assert_eq!(exchange("POST", &path, Some(&token.token), &json!({})).0, 403);
    assert_eq!(exchange("POST", &path, Some(ROOT), &json!({})).0, 400);
    let preview = format!("{path}/preview");
    assert_eq!(exchange("POST", &preview, Some(&token.token), &json!({})).0, 403);
    assert_eq!(exchange("POST", &preview, Some(ROOT), &json!({})).0, 400);

    let (status, response) = exchange("GET", &path, Some(ROOT), &json!({}));
    assert_eq!(status, 200);
    assert_eq!(response["sessionRevision"], revision);
    assert_eq!(response["sourceProfileId"], Value::Null);
    assert_eq!(response["targets"], json!([]));
    assert_eq!(response["reason"]["code"], "profile_switch_source_unverified");
    let (status, response) = exchange("GET", &format!("{path}/unknown"), Some(ROOT), &json!({}));
    assert_eq!(status, 404);
    assert_eq!(response["error"]["code"], "profile_switch_action_not_found");
    let (status, response) = exchange("POST", &path, Some(ROOT), &json!({
        "actionId": "switch-fixture", "previewId": uuid::Uuid::new_v4(),
    }));
    assert_eq!(status, 409);
    assert_eq!(response["error"]["code"], "profile_switch_preview_stale");
}

#[test]
fn same_service_switch_applies_an_offline_selection_without_starting_native() {
    test_offline_same_service_switch(false);
}

#[test]
fn same_service_switch_recovers_the_source_when_the_selected_target_route_changes() {
    test_offline_same_service_switch(true);
}

struct SameServiceFixture {
    id: String,
    thread: String,
    source: crate::profiles::model::StoredAccount,
    target: crate::profiles::model::StoredAccount,
    preview: crate::session::same_service_switch::Preview,
    sessions: crate::session::model::CutexSessionStore,
    planned_target: crate::session::model::CutexSessionRecord,
    pin_path: PathBuf,
    confirmed_bind_time: &'static str,
}

/// A private-home Native session staged mid-switch from Source to Target,
/// offline, with the target selection prepared but not yet applied.
fn with_same_service_fixture(was_online: bool, check: impl FnOnce(SameServiceFixture)) {
    use crate::agent_management::ExplicitLaunchContract;
    use crate::launch::stock::current_configuration;
    use crate::profiles::{lifecycle, materialize, model::{AccountsStore, CliKind}, providers, switch_groups};
    use crate::role_revision::Sha256;
    use crate::session::{model::{CutexSessionRecord, CutexSessionStore}, same_service_switch as journal, store};

    let _home = crate::config::paths::test_home_env_lock();
    let instance = PrivateInstance::new();
    let mut source = lifecycle::base_account("Source", CliKind::Codex, "custom");
    let mut target = lifecycle::base_account("Target", CliKind::Codex, "custom");
    for (account, provider) in [(&mut source, "source_fixture"), (&mut target, "target_fixture")] {
        account.options.allow_session_switch = Some(true);
        let files = materialize::materialized_account_files(account).unwrap();
        materialize::ensure_materialized_account_dir(&files).unwrap();
        crate::config::atomic::write_private_bytes_atomic(&files.config_path, format!(
            "cutex_provider_mode='selected_profile_v2'\nmodel='fixture-model'\nmodel_reasoning_effort='low'\nmodel_provider='{provider}'\n[model_providers.{provider}]\nname='{provider}'\nbase_url='https://{provider}.example.invalid/v1'\nwire_api='responses'\nenv_key='OPENAI_API_KEY'\nrequires_openai_auth=false\n"
        ).as_bytes()).unwrap();
        crate::config::atomic::write_private_bytes_atomic(&files.auth_path, br#"{"OPENAI_API_KEY":"local-fixture-key"}"#).unwrap();
        materialize::set_materialized_file_permissions(&files).unwrap();
    }
    let accounts = AccountsStore { accounts: vec![source.clone(), target.clone()], ..Default::default() };
    crate::profiles::store::save_store(&accounts).unwrap();
    let groups = switch_groups::update(serde_json::from_value(json!({
        "actionId": "group-fixture", "expectedRevision": 0, "operation": {
            "kind": "create", "name": "Fixture", "profileIds": [source.id, target.id]
        }
    })).unwrap()).unwrap();
    let switch_groups::Outcome::Saved(groups) = groups else { panic!("fixture group was refused") };

    let id = format!("cutex.{}", uuid::Uuid::new_v4());
    let thread = uuid::Uuid::new_v4().to_string();
    let pin_path = instance.root.canonicalize().unwrap();
    let mut record = CutexSessionRecord::new(id.clone(), Some(thread.clone()), crate::platform::host::current_host_name(), pin_path.display().to_string(), Some(source.name.clone())).unwrap();
    record.sandbox_mode = Some("read-only".into());
    record.permission_defaults = Some(":read-only".into());
    record.approval_policy = Some("never".into());
    record.provider_family = Some(providers::provider_family(&source).0);
    record.profile_binding = Some(crate::profiles::runtime_variants::plan(&source, None)
        .unwrap().binding(None, None, None));
    record.explicit_launch = Some(ExplicitLaunchContract {
        version: 4, migration_action_id: None, native_id: thread.clone(), native_home: pin_path.clone(),
        bundle_manifest: pin_path.join("manifest.json"), bundle_sha256: Sha256::new("a".repeat(64)).unwrap(),
    });
    let source_configuration = current_configuration(&record).unwrap();
    let target_configuration = super::super::super::same_service_switch::target_configuration(&record, &target).unwrap();
    let mut sessions = CutexSessionStore::default();
    sessions.sessions.insert(id.clone(), record.clone());
    store::save_cutex_session_store(&sessions).unwrap();

    let preview = journal::Preview {
        preview_id: uuid::Uuid::new_v4(), expires_at: chrono::Utc::now() + chrono::Duration::minutes(5),
        source_profile_id: source.id.clone(), target_profile_id: target.id.clone(), target_endpoint: None,
        target_model: target_configuration.model.clone(), session_revision: record.durable_revision(),
        group_revision: groups.revision, runtime_generation: record.runtime_generation, native_thread_id: thread.clone(),
        was_online, source_route: journal::route_identity(&source_configuration).unwrap(),
        target_route: journal::route_identity(&target_configuration).unwrap(),
        boundary: journal::Boundary { through_turn_id: None, waiting_for_turn_id: None },
        source_rollout_items: Some(1),
    };
    journal::save_preview(&id, preview.clone()).unwrap();
    let journal::Begin::Claimed(action) = journal::begin(&id, "offline-fixture", preview.preview_id).unwrap() else { panic!("fixture action was refused") };
    let mut planned_target = super::super::super::same_service_switch::target_record(&record, &target).unwrap();
    let confirmed_bind_time = "2026-01-01T00:00:00+00:00";
    planned_target.profile_binding.as_mut().unwrap().bound_at = confirmed_bind_time.into();
    let staged = journal::Receipt {
        rollback: Some(journal::Selection::read(&record)),
        launch: Some(journal::LaunchBoundary {
            boundary_id: uuid::Uuid::new_v4(), profile_id: target.id.clone(), provider_family: target_configuration.conversation_family(),
            selection: journal::Selection::read(&planned_target),
            native_thread_id: thread.clone(), native_binary_sha256: Sha256::new("b".repeat(64)).unwrap(),
            target_provider: target_configuration.model_provider, target_model: target_configuration.model,
            through_turn_id: None, source_rollout_items: 1, max_bytes: 100,
            target_route: preview.target_route.clone(), group_revision: groups.revision, source_profile_id: source.id.clone(),
        }),
        ..action.clone()
    };
    journal::update(&id, &action, staged).unwrap();
    check(SameServiceFixture { id, thread, source, target, preview, sessions, planned_target, pin_path, confirmed_bind_time });
}

fn test_offline_same_service_switch(change_target_after_selection: bool) {
    with_same_service_fixture(false, |fixture| check_offline_same_service_switch(fixture, change_target_after_selection));
}

fn check_offline_same_service_switch(fixture: SameServiceFixture, change_target_after_selection: bool) {
    use crate::launch::stock::current_configuration;
    use crate::profiles::materialize;
    use crate::session::{same_service_switch as journal, store};
    let SameServiceFixture { id, thread, source, target, preview, mut sessions, planned_target, pin_path, confirmed_bind_time } = fixture;
    if change_target_after_selection {
        sessions.sessions.insert(id.clone(), planned_target);
        store::save_cutex_session_store(&sessions).unwrap();
        let files = materialize::materialized_account_files(&target).unwrap();
        let edited = std::fs::read_to_string(&files.config_path).unwrap()
            .replace("target_fixture.example.invalid", "changed.example.invalid");
        crate::config::atomic::write_private_bytes_atomic(&files.config_path, edited.as_bytes()).unwrap();
    }
    use crate::management::v2::repository::{management_v2_repository, ReplayQuery};
    let repository = management_v2_repository().unwrap();
    let checkpoint = repository.checkpoint().unwrap();
    let mut context = context();
    context.load_runtime_status = |_| Ok(None);
    context.flush_user_input_queue = |_, _, _| Ok(0);
    super::super::super::same_service_switch::settle_test_action(context, &id, "offline-fixture").unwrap();
    let result = journal::read_receipt(&id, "offline-fixture").unwrap().unwrap();
    if change_target_after_selection {
        assert_eq!(result.status, journal::Status::Failed);
        assert_eq!(result.failure.as_ref().unwrap().code, "profile_switch_preview_stale");
        assert_eq!(result.failure.unwrap().recovery, journal::Recovery::SourceRestored);
        assert_eq!(result.effective_profile_id.as_deref(), Some(preview.source_profile_id.as_str()));
    } else {
        assert_eq!(result.status, journal::Status::Switched, "{:?}", result.failure);
        assert_eq!(result.effective_profile_id.as_deref(), Some(target.id.as_str()));
    }
    let updated = store::shared_session_row(&id).unwrap().unwrap();
    let expected = if change_target_after_selection { &source.name } else { &target.name };
    assert_eq!(updated.profile.as_deref(), Some(expected.as_str()));
    if !change_target_after_selection {
        assert_eq!(updated.profile_binding.as_ref().unwrap().bound_at, confirmed_bind_time);
        let pin = updated.explicit_launch.as_ref().unwrap();
        let boundary = journal::settled_boundary(&id).unwrap().unwrap();
        let executable = crate::launch::stock::VerifiedFile {
            path: pin_path.join("fixture-native"),
            sha256: boundary.native_binary_sha256.clone(),
        };
        let selected = current_configuration(&updated).unwrap();
        let mut drifted = selected.clone();
        drifted.provider.base_url.push_str("/changed");
        assert_eq!(drifted.conversation_family(), selected.conversation_family());
        let error = crate::session::materialize_native_same_service_boundary(&id, pin, &executable, &drifted)
            .unwrap_err();
        assert!(error.to_string().contains("confirmed same-service target route changed"));
        let first = crate::session::materialize_native_same_service_boundary(&id, pin, &executable, &selected)
            .unwrap().unwrap();
        assert!(first.ends_with(":fresh"));
        let proof = pin.native_home.join("cutex-same-service-context-v1")
            .join(format!("{}.{}.accepted", thread, boundary.boundary_id));
        std::fs::File::create(proof).unwrap();
        let resumed = crate::session::materialize_native_same_service_boundary(&id, pin, &executable, &selected)
            .unwrap().unwrap();
        assert!(resumed.ends_with(":established"));
    }
    assert_eq!(updated.app_server_thread_id(), Some(thread.as_str()));
    assert!(!crate::session::archive::record_has_runtime_claim(&updated));
    assert!(journal::active(&id).unwrap().is_none());
    let events = repository.page(ReplayQuery {
        stream_id: Some(checkpoint.stream_id),
        after: checkpoint.cursor,
        cutex_session_id: Some(id),
        ..Default::default()
    }).unwrap();
    let method = if change_target_after_selection {
        "cutex/session/profileSwitchFailed"
    } else {
        "cutex/session/profileSwitched"
    };
    assert!(events.events.iter().any(|event| {
        event.correlation.management_request_id.as_deref() == Some("offline-fixture")
            && event.cutex.as_ref().is_some_and(|message| message.method == method)
    }));
}

fn refuse_online(
    _: Option<&crate::management::control_plane::HumanManagementPrincipal>,
    _: &str,
    _: Value,
) -> Result<Value, crate::management::v2::user_input::UserInputExecutionError> {
    Err(crate::management::v2::user_input::UserInputExecutionError {
        stage: "route".into(), code: "fixture_start_refused".into(), message: "fixture".into(),
        retryable: true, details: json!({}), outcome_unknown: false,
    })
}

/// The source relaunch after a failed online switch is refused, as on EVA
/// (r346): recovery stays unconfirmed with its reason recorded, the claim
/// still holds input and starts, but the owner can stop the agent.
fn fail_source_recovery(fixture: &SameServiceFixture) -> ManagementRequestContext {
    use crate::session::{same_service_switch as journal, same_service_switch_blocks_mutation, same_service_switch_blocks_stop};
    use crate::management::v2::repository::{management_v2_repository, ReplayQuery};
    let id = &fixture.id;
    assert!(same_service_switch_blocks_stop(id).unwrap(), "a running switch keeps exclusive control");
    let repository = management_v2_repository().unwrap();
    let checkpoint = repository.checkpoint().unwrap();
    let mut context = context();
    context.load_runtime_status = |_| Ok(None);
    context.flush_user_input_queue = |_, _, _| Ok(0);
    context.online_session = refuse_online;
    super::super::super::same_service_switch::settle_test_action(context, id, "offline-fixture").unwrap();
    let receipt = journal::read_receipt(id, "offline-fixture").unwrap().unwrap();
    assert_eq!(receipt.status, journal::Status::Failed);
    assert_eq!(receipt.effective_profile_id, None);
    let failure = receipt.failure.clone().unwrap();
    assert_eq!(failure.code, "profile_switch_recovery_unconfirmed");
    assert_eq!(failure.recovery, journal::Recovery::Unconfirmed);
    assert_eq!(failure.cause.as_deref(), Some("profile_switch_preview_stale"));
    let detail = failure.detail.clone().unwrap();
    assert!(detail.contains("could not start the source runtime") && detail.contains("fixture_start_refused"), "{detail}");
    assert!(failure.message.contains("fixture_start_refused"), "{}", failure.message);
    assert_eq!(journal::active(id).unwrap().as_deref(), Some("offline-fixture"));
    assert!(same_service_switch_blocks_mutation(id).unwrap());
    assert!(!same_service_switch_blocks_stop(id).unwrap(), "an unconfirmed recovery must not hold the owner's offline");
    assert_eq!(crate::session::same_service_switch_recovery_pending(id).unwrap().as_deref(), Some("offline-fixture"));
    let events = repository.page(ReplayQuery {
        stream_id: Some(checkpoint.stream_id), after: checkpoint.cursor,
        cutex_session_id: Some(id.clone()), ..Default::default()
    }).unwrap();
    assert!(events.events.iter().any(|event| event.cutex.as_ref().is_some_and(|message| {
        message.method == "cutex/session/profileSwitchFailed"
            && message.params["error"]["code"] == "profile_switch_recovery_unconfirmed"
            && message.params["error"]["message"].as_str().is_some_and(|text| text.contains("fixture_start_refused"))
    })), "the recovery reason must reach the event stream");
    context
}

fn assert_recovered_offline_on_source(fixture: &SameServiceFixture) {
    use crate::session::{same_service_switch as journal, same_service_switch_blocks_mutation, store};
    let id = &fixture.id;
    let receipt = journal::read_receipt(id, "offline-fixture").unwrap().unwrap();
    assert_eq!(receipt.status, journal::Status::Failed);
    assert_eq!(receipt.effective_profile_id.as_deref(), Some(fixture.preview.source_profile_id.as_str()), "{:?}", receipt.failure);
    let failure = receipt.failure.unwrap();
    assert_eq!(failure.recovery, journal::Recovery::SourceRestored);
    assert_eq!(failure.code, "profile_switch_preview_stale", "the original switch failure is kept");
    assert_eq!(failure.detail, None);
    assert!(journal::active(id).unwrap().is_none());
    assert!(!same_service_switch_blocks_mutation(id).unwrap());
    assert!(journal::settled_boundary(id).unwrap().is_none(), "no target boundary survives a source recovery");
    let updated = store::shared_session_row(id).unwrap().unwrap();
    assert_eq!(updated.profile.as_deref(), Some(fixture.source.name.as_str()));
    assert_eq!(updated.app_server_thread_id(), Some(fixture.thread.as_str()));
    assert!(!crate::session::archive::record_has_runtime_claim(&updated), "recovery after offline never starts a runtime");
}

#[test]
fn same_service_unconfirmed_recovery_allows_owner_offline_and_settles_on_the_source() {
    with_same_service_fixture(true, |fixture| {
        let mut context = fail_source_recovery(&fixture);
        // Owner stop finished; recovery lands offline without any start.
        context.online_session = |_, _, _| panic!("recovery after an owner stop must not start a runtime");
        assert!(super::super::super::same_service_switch::settle_test_offline_recovery(context, &fixture.id).unwrap());
        assert_recovered_offline_on_source(&fixture);
        // Later owner actions see no pending claim and need no recovery.
        assert!(super::super::super::same_service_switch::settle_test_offline_recovery(context, &fixture.id).unwrap());
    });
}

#[test]
fn same_service_unconfirmed_recovery_retry_survives_target_selection_and_source_edit() {
    use crate::profiles::materialize;
    use crate::session::store;
    with_same_service_fixture(true, |fixture| {
        let mut context = fail_source_recovery(&fixture);
        // As on EVA the target selection may still be persisted, and the owner
        // may edit the source account before recovery is retried.
        let mut sessions = fixture.sessions.clone();
        let source_record = sessions.sessions[&fixture.id].clone();
        sessions.sessions.insert(fixture.id.clone(), fixture.planned_target.clone());
        store::save_cutex_session_store(&sessions).unwrap();
        let files = materialize::materialized_account_files(&fixture.source).unwrap();
        let edited = std::fs::read_to_string(&files.config_path).unwrap()
            .replace("model='fixture-model'", "model='fixture-model-edited'");
        crate::config::atomic::write_private_bytes_atomic(&files.config_path, edited.as_bytes()).unwrap();
        let edited_source = crate::launch::stock::current_configuration(&source_record).unwrap();
        assert_ne!(
            crate::session::same_service_switch::route_identity(&edited_source).unwrap(),
            fixture.preview.source_route,
            "the edit must change the reviewed source route"
        );
        context.online_session = |_, _, _| panic!("a retry keeps an offline agent offline");
        // The worker retry (also reached by reading the receipt) settles it.
        super::super::super::same_service_switch::settle_test_action(context, &fixture.id, "offline-fixture").unwrap();
        assert_recovered_offline_on_source(&fixture);
    });
}

/// Stand-in for the worker's stop of the running target. While it runs, the
/// owner takes the agent offline and settles on another thread (F1).
fn stop_target_while_owner_settles(
    session: &str,
    method: &str,
    _: Value,
) -> Result<Value, crate::management::v2::user_input::UserInputExecutionError> {
    use crate::session::store;
    assert_eq!(method, "cutex/runtime/offline");
    let before = store::shared_session_row(session).unwrap().unwrap();
    let mut after = (*before).clone();
    after.app_server_runtime = None;
    after.current_runtime_agent_id = None;
    after.runtime_pid = None;
    store::compare_and_swap_session_row(&store::cutex_sessions_path().unwrap(), session, Some(&*before), Some(after)).unwrap();
    let owner = session.to_owned();
    std::thread::spawn(move || {
        let mut context = context();
        context.load_runtime_status = |_| Ok(None);
        context.flush_user_input_queue = |_, _, _| Ok(0);
        context.online_session = |_, _, _| panic!("an owner stop must not start a runtime");
        assert!(super::super::super::same_service_switch::settle_test_offline_recovery(context, &owner).unwrap());
    }).join().unwrap();
    Ok(json!({ "status": "offline" }))
}

#[test]
fn same_service_recovery_retry_never_restarts_after_a_concurrent_owner_offline() {
    use crate::session::store;
    with_same_service_fixture(true, |fixture| {
        let mut context = fail_source_recovery(&fixture);
        // As on EVA: the target runtime is up on the target selection.
        let mut running = fixture.planned_target.clone();
        running.current_runtime_agent_id = Some("stock.fixture-target".into());
        running.runtime_pid = Some(std::process::id());
        running.app_server_runtime = Some(crate::session::model::CutexAppServerRuntimeBinding {
            transport: crate::session::model::CutexAppServerTransport::UnixSocket,
            endpoint: "unix://fixture/gone.sock".into(),
            pid: std::process::id(),
            runtime_dir: fixture.pin_path.display().to_string(),
            launched_profile: Some(fixture.target.name.clone()),
            launched_profile_id: Some(fixture.target.id.clone()),
            launch_profile_source: None,
            linux_scope: false,
            auth_token_path: None,
            diagnostic_journal_path: String::new(),
            schema_version: "test".into(),
            schema_sha256: "test".into(),
            started_at: "2026-01-01T00:00:00Z".into(),
        });
        let mut sessions = fixture.sessions.clone();
        sessions.sessions.insert(fixture.id.clone(), running);
        store::save_cutex_session_store(&sessions).unwrap();
        context.mutate_session = stop_target_while_owner_settles;
        context.online_session = |_, _, _| panic!("a recovery retry must never start a runtime");
        super::super::super::same_service_switch::settle_test_action(context, &fixture.id, "offline-fixture").unwrap();
        assert_recovered_offline_on_source(&fixture);
    });
}

#[test]
fn same_service_recovery_retry_lands_offline_when_the_source_account_is_gone() {
    use crate::profiles::model::AccountsStore;
    with_same_service_fixture(true, |fixture| {
        let mut context = fail_source_recovery(&fixture);
        // The owner removes the source account while recovery is pending.
        crate::profiles::store::save_store(&AccountsStore {
            accounts: vec![fixture.target.clone()],
            ..Default::default()
        }).unwrap();
        context.online_session = |_, _, _| panic!("a recovery retry must never start a runtime");
        assert!(super::super::super::same_service_switch::settle_test_offline_recovery(context, &fixture.id).unwrap());
        assert_recovered_offline_on_source(&fixture);
    });
}

#[test]
fn same_service_worker_stop_does_not_settle_its_recovery_twice() {
    use crate::session::{same_service_switch as journal, same_service_switch_blocks_mutation};
    with_same_service_fixture(true, |fixture| {
        let mut context = fail_source_recovery(&fixture);
        context.online_session = |_, _, _| panic!("settling after a stop must not start a runtime");
        let pending = journal::read_receipt(&fixture.id, "offline-fixture").unwrap().unwrap();
        // The worker's own stop reaches the post-offline settle inside its
        // execution: it must leave the receipt and claim to the worker.
        let settled = journal::in_execution(&fixture.id, "offline-fixture", || {
            assert!(!same_service_switch_blocks_mutation(&fixture.id).unwrap());
            super::super::super::same_service_switch::settle_test_offline_recovery(context, &fixture.id).unwrap()
        });
        assert!(!settled);
        assert_eq!(journal::read_receipt(&fixture.id, "offline-fixture").unwrap().unwrap(), pending);
        assert_eq!(journal::active(&fixture.id).unwrap().as_deref(), Some("offline-fixture"));
        // An owner stop outside the worker settles it.
        assert!(super::super::super::same_service_switch::settle_test_offline_recovery(context, &fixture.id).unwrap());
        assert_recovered_offline_on_source(&fixture);
    });
}

#[test]
fn owner_can_dismiss_and_restore_a_fork_reminder_with_idempotent_receipts() {
    use crate::management::client_tokens::DeviceScope;
    use crate::session::{fork, model::{CutexSessionRecord, CutexSessionStore}};

    let _home = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let source = format!("cutex.{}", uuid::Uuid::new_v4());
    let target = format!("cutex.{}", uuid::Uuid::new_v4());
    let missing = format!("cutex.{}", uuid::Uuid::new_v4());
    let mut sessions = CutexSessionStore::default();
    for id in [&source, &target] {
        let mut record = CutexSessionRecord::new(id.clone(), None, crate::platform::host::current_host_name(),
            std::env::temp_dir().display().to_string(), None).unwrap();
        record.display_name_override = Some("Named source".into());
        sessions.sessions.insert(id.clone(), record);
    }
    crate::session::store::save_cutex_session_store(&sessions).unwrap();
    let origin = fork::ForkOrigin {
        source_session_id: source.clone(), source_profile: None, target_profile: None,
        history_bytes: 123, cold_cache: false,
    };
    fork::save(&target, &origin).unwrap();
    let provenance_path = crate::config::paths::runtime_dir().unwrap().join("session-forks")
        .join(format!("{}.json", target.strip_prefix("cutex.").unwrap()));
    let provenance_bytes = std::fs::read(&provenance_path).unwrap();
    let source_path = format!("/v2/sessions/{source}/fork-reminder");
    let target_path = format!("/v2/sessions/{target}/fork-reminder");
    let write = |action, dismissed| json!({"actionId":action,"reminderDismissed":dismissed});
    let get = |path: &str| exchange("GET", path, Some(ROOT), &json!({}));
    let capabilities = get("/v2/capabilities").1;
    assert!(capabilities["featureList"].as_array().unwrap()
        .iter().any(|feature| feature == "session-fork-options"));
    assert_eq!(get(&source_path), (200, json!({"isFork":false,"sourceSessionId":null,"sourceName":null,
        "reminderDismissed":false,"updatedAt":null,"updatedBy":null,"reminderPolicy":{"mode":"always"},
        "deliveredCount":0,"remainingCount":null,"limitedReminderSupported":false})));
    assert_eq!(get(&format!("/v2/sessions/{missing}/fork-reminder")).0, 404);
    let not_fork = exchange("PUT", &source_path, Some(ROOT), &write("dismiss", true));
    assert_eq!(not_fork.0, 409);
    assert_eq!(not_fork.1["error"]["code"], "session_not_fork");
    let (status, initial) = get(&target_path);
    assert_eq!(status, 200);
    assert_eq!(initial["sourceSessionId"], source);
    assert_eq!(initial["sourceName"], "Named source");
    assert_eq!(initial["reminderDismissed"], false);
    let limited = exchange("PUT", &target_path, Some(ROOT), &json!({
        "actionId":"limited","reminderPolicy":{"mode":"firstN"},
    }));
    assert_eq!(limited.0, 409);
    assert_eq!(limited.1["error"]["code"], "fork_reminder_policy_unsupported");
    let ambiguous = exchange("PUT", &target_path, Some(ROOT), &json!({
        "actionId":"ambiguous","reminderPolicy":{"mode":"off"},"reminderDismissed":true,
    }));
    assert_eq!(ambiguous.0, 400);
    let users = UserStore::open_default().unwrap();
    let viewer = users.create_user("Fork reminder viewer", None, Grant::default(), "root").unwrap();
    let tokens = ClientTokenStore::open_default().unwrap();
    let token = tokens.issue("fork-reminder-viewer").unwrap();
    users.bind_token(&token.token_id, Some(&viewer.id), "root").unwrap();
    assert_eq!(exchange("GET", &target_path, Some(&token.token), &json!({})).0, 403);
    assert_eq!(exchange("PUT", &target_path, Some(&token.token), &write("dismiss", true)).0, 403);
    for (label, scope) in [("fork-reminder-owner-read", DeviceScope::Read), ("fork-reminder-owner-chat", DeviceScope::Chat)] {
        let owner_device = tokens.issue_scoped(label, scope).unwrap();
        users.bind_token(&owner_device.token_id, Some(OWNER), "root").unwrap();
        assert_eq!(exchange("GET", &target_path, Some(&owner_device.token), &json!({})), (200, initial.clone()));
        assert_eq!(exchange("PUT", &target_path, Some(&owner_device.token), &write("dismiss", true)).0, 403);
    }
    assert_eq!(get(&target_path).1, initial);

    let put = |action, dismissed| exchange("PUT", &target_path, Some(ROOT), &write(action, dismissed));
    let dismissed = put("dismiss", true);
    assert_eq!(dismissed.0, 200);
    assert_eq!(dismissed.1["reminderDismissed"], true);
    assert_eq!(dismissed.1["updatedBy"], OWNER);
    assert!(chrono::DateTime::parse_from_rfc3339(dismissed.1["updatedAt"].as_str().unwrap()).is_ok());
    assert_eq!(exchange("PUT", &target_path, Some(ROOT), &json!({
        "actionId":"dismiss","reminderPolicy":{"mode":"off"},
    })), dismissed);
    assert_eq!(put("same-value", true), dismissed);
    assert_eq!(put("dismiss", false).1["error"]["code"], "idempotency_conflict");
    assert_eq!(get(&target_path).1["reminderDismissed"], true);
    let reopened = put("reopen", false);
    assert_eq!(reopened.0, 200);
    assert_eq!(reopened.1["reminderDismissed"], false);
    assert_eq!(put("dismiss", true), dismissed);
    assert_eq!(get(&target_path).1["reminderDismissed"], false);
    assert_eq!(fork::load(&target), Some(origin));
    assert_eq!(std::fs::read(provenance_path).unwrap(), provenance_bytes);
}

fn agenda_runtime_roster() -> (crate::agent_management::ProjectId, &'static str, &'static str, crate::session::model::CutexSessionStore) {
    use crate::session::model::{CutexSessionRecord, CutexSessionStore};
    let project=crate::agent_management::ProjectId::new("agenda-runtime-fixture").unwrap();
    let manager="cutex.agenda-director";
    let member="cutex.agenda-member";
    let mut sessions=CutexSessionStore::default();
    for id in [manager,member]{
        let mut record=CutexSessionRecord::new_at(id.into(),None,"fixture-host".into(),
            std::env::temp_dir().to_string_lossy().into_owned(),None,"2026-12-01T00:00:00Z".into()).unwrap();
        record.agent_enabled=true;
        sessions.sessions.insert(id.into(),record);
    }
    crate::session::store::save_cutex_session_store(&sessions).unwrap();
    crate::agent_management::AgentManagementStore::open_default().unwrap().with_state(true,|mut state|{
        state.projects.insert(project.clone(),serde_json::from_value(json!({
            "project_id":project,"authorized_director_session":manager,"authority_epoch":1,"updated_at":"2026-12-01T00:00:00Z"
        })).unwrap());
        state.agents.insert(crate::role_revision::CutexSessionId::new(member).unwrap(),serde_json::from_value(json!({
            "project_id":project,"cutex_session_id":member,"native_session_id":"fixture-worker",
            "created_at":"2026-12-01T00:00:00Z","spec":{"name":"Worker","cwd":sessions.sessions[member].cwd,
                "profile":"fixture","runtime_backend":"codex","model":"fixture","reasoning":"medium",
                "permissions":"full-access","approval_policy":"never","sandbox_mode":"danger-full-access","groups":["default"]}
        })).unwrap());
        Ok((state,(),true))
    }).unwrap();
    (project, manager, member, sessions)
}

#[test]
fn project_member_requests_owner_settings_and_inbox_use_the_management_dispatcher() {
    use crate::asks::{scheduler::tests::world, store::AskStore, tools::tests::call};
    let _home = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let (project, director, member, _) = agenda_runtime_roster();
    let base = format!("/v2/projects/{project}/member-requests");
    let (status, root) = exchange("GET", &base, Some(ROOT), &Value::Null);
    assert_eq!(status, 200, "{root}");
    assert_eq!(root["settings"], json!({"enabled":false,"revision":0}));
    assert!(matches!(exchange("GET", &base, None, &Value::Null).0, 401 | 403));
    let settings = format!("{base}/settings");
    let (status, result) = exchange("PATCH", &settings, Some(ROOT), &json!({"enabled":true,"expectedRevision":0}));
    assert_eq!(status, 200, "{result}");
    assert_eq!(exchange("PATCH", &settings, Some(ROOT), &json!({"enabled":false,"expectedRevision":0})).0, 409);
    let (world, _) = world("member-requests-http");
    let asks = AskStore::open_default().unwrap();
    let request = call(&world,&asks,member,"project_request",json!({"op":"submit","kind":"assistance","text":"Check the handover"}),"create-request");
    assert_eq!(request["ok"],true,"{request}");
    let (status, inbox) = exchange("GET", &base, Some(ROOT), &Value::Null);
    assert_eq!(status,200,"{inbox}");
    assert_eq!(inbox["director"]["sessionId"],director);
    assert_eq!(inbox["items"][0],request["result"]["request"]);
    assert_eq!(inbox["items"][0]["state"],"pending");
}

#[test]
fn project_agendas_owner_selected_project_can_be_attached_by_owner_and_director() {
    use crate::asks::{scheduler::tests::world, store::{AskStore, tests::TARGET}};
    use crate::management::v2::asks::{execute_command, CREATE_METHOD};
    use crate::project_agendas::{tools, Choice, Store};

    let _home = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let (project, director, _, _) = agenda_runtime_roster();
    let (world, _) = world("owner-agenda-project");
    let asks = AskStore::open_default().unwrap();
    let now = chrono::Utc::now();
    let create = |params: &Value| execute_command(&asks, &world, TARGET, CREATE_METHOD, params, now);
    let selected = json!({"text":"Owner work","actionId":"selected","projectId":project});
    let created = create(&selected).unwrap();
    let ask = &created["ask"];
    assert_eq!(ask["requesterProjectId"], project.as_str());
    assert_ne!(ask["projectId"], project.as_str(), "routing still follows the target");
    let replay = create(&selected).unwrap();
    assert_eq!(replay["created"], false);
    assert_eq!(replay["ask"]["askId"], ask["askId"]);
    assert_eq!(create(&json!({"text":"Owner work","actionId":"selected"})).unwrap_err().code, "idempotency_conflict");
    let unscoped = create(&json!({"text":"Owner work","actionId":"unscoped"})).unwrap();
    assert!(unscoped["ask"].get("requesterProjectId").is_none());
    assert!(create(&json!({"text":"Owner work","actionId":"unscoped","projectId":project})).is_err());
    assert_eq!(create(&json!({"text":"Owner work","actionId":"missing","projectId":"absent"})).unwrap_err().code, "project_unavailable");

    let store = Store::for_host().unwrap();
    store.set_choice(project.as_str(), "enable", 0, Choice::On).unwrap();
    let agenda = tools::call(director, json!({"op":"create","title":"Owner work","goal":"Review"}), "agenda").unwrap();
    let host = crate::platform::host::current_host_name();
    let attach = |id: &Value| json!({"op":"attach","agendaId":agenda["agendaId"],"askRef":{"hostId":host,"askId":id},"expectedBindingRevision":0});
    let attached = tools::call(director, attach(&ask["askId"]), "director-attach").unwrap();
    assert_eq!(attached["bindingRevision"], 1);
    assert_eq!(tools::call(director, attach(&unscoped["ask"]["askId"]), "unscoped-attach").unwrap_err().to_string(), "agenda_delegation_unavailable");

    let another = create(&json!({"text":"Another task","actionId":"second","projectId":project})).unwrap();
    let mut action = attach(&another["ask"]["askId"]);
    action["actionId"] = json!("owner-attach");
    let path = format!("/v2/projects/{project}/agendas/actions");
    let (status, receipt) = exchange("POST", &path, Some(ROOT), &action);
    assert_eq!(status, 200, "{receipt}");
    assert_eq!(receipt["bindingRevision"], 1);
}

#[test]
fn project_agendas_owner_selection_respects_project_lifecycle_and_deputy_scope() {
    use crate::agent_management::{AgentManagementStore, ProjectId};
    use crate::asks::{scheduler::tests::world, store::{tests::TARGET, AskStore}};
    use crate::management::v2::asks::{execute_command, CREATE_METHOD};
    use crate::project_agendas::{tools, Choice, Store};
    use crate::role_revision::CutexSessionId;
    use crate::session::model::CutexSessionRecord;

    let _home = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let (project_a, director_a, deputy, mut sessions) = agenda_runtime_roster();
    let project_b = ProjectId::new("other-project").unwrap();
    let archived = ProjectId::new("archived-project").unwrap();
    let director_b = "cutex.other-director";
    let at = "2026-12-01T00:00:00Z";
    let mut record = CutexSessionRecord::new_at(director_b.into(), None, "fixture-host".into(),
        sessions.sessions[director_a].cwd.clone(), None, at.into()).unwrap();
    record.agent_enabled = true;
    sessions.sessions.insert(director_b.into(), record);
    crate::session::store::save_cutex_session_store(&sessions).unwrap();
    AgentManagementStore::open_default().unwrap().with_state(true, |mut state| {
        state.projects.insert(project_b.clone(), serde_json::from_value(json!({
            "project_id":project_b,"authorized_director_session":director_b,"authority_epoch":1,"updated_at":at
        })).unwrap());
        state.project_states.insert(archived.clone(), serde_json::from_value(json!({
            "project_id":archived,"lifecycle":"archived","revision":2,"created_at":at,"archived_at":at,"updated_at":at
        })).unwrap());
        state.operator_grants.entry(project_a.clone()).or_default().insert(
            CutexSessionId::new(deputy).unwrap(), serde_json::from_value(json!({
                "project_id":project_a,"operator_cutex_session_id":deputy,"grant_revision":1,
                "granted_at":at,"granted_by_primary_director_session":director_a
            })).unwrap());
        Ok((state, (), true))
    }).unwrap();

    let (world, _) = world("owner-selection-deputy");
    let asks = AskStore::open_default().unwrap();
    let create = |project: &ProjectId, action_id: &str| execute_command(&asks, &world, TARGET,
        CREATE_METHOD, &json!({"text":"Owner work","actionId":action_id,"projectId":project}), chrono::Utc::now());
    assert_eq!(create(&archived, "archived").unwrap_err().code, "project_unavailable");
    let created = create(&project_a, "selected-a").unwrap();
    let reference = json!({"hostId":crate::platform::host::current_host_name(),"askId":created["ask"]["askId"]});
    let store = Store::for_host().unwrap();
    let new_agenda = |project: &ProjectId, director: &str| {
        store.set_choice(project.as_str(), "enable", 0, Choice::On).unwrap();
        tools::call(director, json!({"projectId":project,"op":"create","title":"Owner work","goal":"Review"}), "agenda").unwrap()
    };
    let agenda_a = new_agenda(&project_a, director_a);
    let agenda_b = new_agenda(&project_b, director_b);
    let attach = |actor: &str, project: &ProjectId, agenda: &Value| tools::call(actor,
        json!({"op":"attach","projectId":project,"agendaId":agenda["agendaId"],"askRef":reference,"expectedBindingRevision":0}), "attach");
    assert_eq!(attach(director_b, &project_b, &agenda_b).unwrap_err().to_string(), "agenda_delegation_unavailable");
    assert_eq!(attach(deputy, &project_a, &agenda_a).unwrap()["bindingRevision"], 1);
}

#[test]
fn project_agendas_r329_rewrite_updates_state_and_delivers_the_member_result_to_the_director() {
    let _home = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let (project, manager, member, _) = agenda_runtime_roster();
    crate::project_agendas::protocol_tests::rollback_delivery(project.as_str(), manager, member);
}

#[test]
fn project_agendas_five_launch_serializers_member_bytes_and_manager_guidance() {
    use crate::session::model::CutexSessionRuntimeBackend as Backend;
    let _home=crate::config::paths::test_home_env_lock();
    let _instance=PrivateInstance::launch_comparison();
    let (project,manager,member,sessions)=agenda_runtime_roster();
    let views=|id:&str|{
        let mut record=sessions.sessions[id].clone();
        let mut values=serde_json::Map::new();
        for (backend,name) in [(Backend::Host,"native"),(Backend::ClaudeSubscription,"claude"),(Backend::Dsh,"dsh"),
            (Backend::Kimi,"kimi"),(Backend::Antigravity,"gemini")]{
            record.runtime_backend=backend;
            let mut active=crate::session::store::load_cutex_session_store().unwrap();
            active.sessions.insert(id.to_owned(),record.clone());
            crate::session::store::save_cutex_session_store(&active).unwrap();
            let cwd=std::path::Path::new(&record.cwd);
            let prompt=match backend {
                Backend::Host=>{
                    let augmentation=crate::memory::instructions::launch_augmentation_for_session(&record).unwrap();
                    crate::memory::resolve_launch_augmentation(&augmentation,None,Some(cwd),None,Some(&json!({}))).developer_instructions.unwrap()
                },
                Backend::ClaudeSubscription=>crate::memory::harness::join_sections(
                    &crate::memory::harness::claude_system_append_sections_with_transport(&record,true).unwrap()),
                Backend::Dsh|Backend::Antigravity=>crate::runtime::dsh::test_launch_instructions(&record).0.unwrap(),
                Backend::Kimi=>crate::runtime::kimi::instructions(&record).0.unwrap(),
                _=>unreachable!(),
            };
            values.insert(name.into(),json!(prompt));
            let (identity, _)=crate::memory::harness::current_identity(&record).unwrap();
            values.insert(format!("{name}.identity"),json!(identity));
            values.insert(format!("{name}.listing"),crate::agent_bus::tool_policy::tools_list_for_session(id));
            values.insert(format!("{name}.toolset"),crate::agent_bus::tool_policy::toolset_response(id,crate::agent_bus::tool_policy::roles_for_session(id).unwrap()));
        }
        Value::Object(values)
    };
    let off_manager=views(manager);
    let off_member=views(member);
    let store=crate::project_agendas::Store::for_host().unwrap();
    store.set_choice(project.as_str(),"enable",0,crate::project_agendas::Choice::On).unwrap();
    let enabled=views(manager);
    let mut enabled_member = views(member);
    for name in ["native", "claude", "dsh", "kimi", "gemini"] {
        let listing = &mut enabled_member[format!("{name}.listing")]["tools"];
        let tools = listing.as_array_mut().unwrap();
        let position = tools.iter().position(|tool| tool["name"] == "agenda").expect(name);
        let agenda = tools.remove(position);
        assert_eq!(agenda["inputSchema"]["properties"]["op"]["enum"], json!(["attach", "detach"]));
        let toolset = enabled_member[format!("{name}.toolset")].as_object_mut().unwrap();
        assert_eq!(toolset.remove("agendaSurface"), Some(json!({
            "select": false, "manage": false, "approve": false, "artifact_only": true
        })));
        let names = toolset.get_mut("tools").unwrap().as_array_mut().unwrap();
        let position = names.iter().position(|tool| tool == "agenda").expect(name);
        names.remove(position);
    }
    assert_eq!(serde_json::to_vec(&enabled_member).unwrap(), serde_json::to_vec(&off_member).unwrap());
    for name in ["native","claude","dsh","kimi","gemini"]{
        let field=if matches!(name,"native"|"claude") {
            assert_eq!(off_manager[name],enabled[name],"stable launch prompt for {name}");
            format!("{name}.identity")
        } else {
            name.to_owned()
        };
        let old=off_manager[&field].as_str().unwrap();
        let new=enabled[&field].as_str().unwrap();
        assert!(!old.contains(crate::project_agendas::context::MANAGER_GUIDANCE),"{name}");
        assert!(new.contains(crate::project_agendas::context::MANAGER_GUIDANCE),"{name}");
    }
    for name in ["native","claude","dsh","kimi","gemini"] {
        let listing=format!("{name}.listing");
        assert!(enabled[&listing]["tools"].as_array().unwrap().iter().any(|t|t["name"]=="agenda"),"{name}");
    }
    store.set_choice(project.as_str(),"disable",1,crate::project_agendas::Choice::Off).unwrap();
    assert_eq!(serde_json::to_vec(&views(manager)).unwrap(),serde_json::to_vec(&off_manager).unwrap());
    if let Some(directory)=crate::config::env::var_os("CUTEX_AGENDA_FIXTURE_OUTPUT"){
        let directory=PathBuf::from(directory);
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join("launch-serializers.json"),serde_json::to_vec(&json!({
            "managerOff":off_manager,"managerOn":enabled,"member":off_member
        })).unwrap()).unwrap();
    }
    store.set_choice(project.as_str(),"wire-enable",2,crate::project_agendas::Choice::On).unwrap();
    crate::project_agendas::protocol_tests::verify(Backend::Host,manager,false);
    let wire_agenda=store.action(project.as_str(),&crate::project_agendas::Actor{id:"owner",authority:crate::project_agendas::Authority::Owner},
        "create-wire-agenda",&serde_json::from_value(json!({"op":"create","title":"Analyze results","goal":"Check results","notes":"sensitive note"})).unwrap()).unwrap();
    for backend in [Backend::Host,Backend::ClaudeSubscription,Backend::Dsh,Backend::Kimi,Backend::Antigravity] {
        crate::project_agendas::protocol_tests::verify(backend,manager,true);
        crate::project_agendas::protocol_tests::verify(backend,member,false);
    }
    crate::project_agendas::protocol_tests::result_delivery(&store,project.as_str(),wire_agenda["agendaId"].as_str().unwrap(),manager,member);
}

#[test]
fn project_profile_scope_is_owner_only_and_validates_profile_ids() {
    let _home = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let project = crate::agent_management::ProjectId::new("profile-policy").unwrap();
    crate::agent_management::AgentManagementStore::open_default().unwrap().with_state(true, |mut state| {
        state.projects.insert(project.clone(), serde_json::from_value(json!({
            "project_id":project,"authorized_director_session":"cutex.profile-director",
            "authority_epoch":1,"updated_at":"2026-12-14T00:00:00Z"
        })).unwrap());
        Ok((state, (), true))
    }).unwrap();
    let path = "/v2/projects/profile-policy/profile-scope";
    let empty = json!({"revision":0,"allowedProfileIds":[],"defaultProfileId":null,"ultrafastPolicies":{},"outOfScopeMemberSessionIds":[]});
    assert_eq!(exchange("GET", path, Some(ROOT), &json!({})), (200, empty.clone()));
    let denied = exchange("GET", path, None, &json!({})).0;
    assert!(matches!(denied, 401 | 403));
    assert_eq!(exchange("PUT", path, Some(ROOT), &json!({"expectedRevision":0,"allowedProfileIds":["not-installed"],"defaultProfileId":null})).0, 400);
    assert_eq!(exchange("PUT", path, Some(ROOT), &json!({"expectedRevision":0,"allowedProfileIds":[],"defaultProfileId":null})), (200, empty));
    let mut profiles = crate::profiles::model::AccountsStore::default();
    profiles.accounts.push(serde_json::from_value(json!({"id":"local-profile","name":"Local Profile"})).unwrap());
    crate::config::atomic::write_private_pretty_json_atomic(&crate::config::paths::accounts_path().unwrap(), &profiles, "project Profile scope test").unwrap();
    let (status, error) = exchange("PUT", path, Some(ROOT), &json!({"expectedRevision":0,"allowedProfileIds":[" local-profile "],"defaultProfileId":null}));
    assert_eq!(status, 400);
    assert_eq!(error["error"]["code"], "project_profile_unknown");
    let (status, error) = exchange("PUT", path, Some(ROOT), &json!({"expectedRevision":0,"allowedProfileIds":[],"defaultProfileId":" local-profile "}));
    assert_eq!(status, 400);
    assert_eq!(error["error"]["code"], "project_profile_invalid_default");
    let update = json!({"expectedRevision":0,"allowedProfileIds":["local-profile"],"defaultProfileId":"local-profile"});
    let applied = json!({"revision":1,"allowedProfileIds":["local-profile"],"defaultProfileId":"local-profile","ultrafastPolicies":{},"outOfScopeMemberSessionIds":[]});
    assert_eq!(exchange("PUT", path, Some(ROOT), &update), (200, applied.clone()));
    assert_eq!(exchange("PUT", path, Some(ROOT), &update), (200, applied.clone()));
    assert_eq!(exchange("GET", path, Some(ROOT), &json!({})), (200, applied));

    let update = json!({"expectedRevision":1,"allowedProfileIds":["local-profile"],"defaultProfileId":"local-profile",
        "ultrafastPolicies":{"local-profile":"always"}});
    let (status, policy) = exchange("PUT", path, Some(ROOT), &update);
    assert_eq!(status, 200);
    assert_eq!(policy["revision"], 2);
    assert_eq!(policy["ultrafastPolicies"], json!({"local-profile":"always"}));
    let legacy = json!({"expectedRevision":2,"allowedProfileIds":["local-profile"],"defaultProfileId":null});
    assert_eq!(exchange("PUT", path, Some(ROOT), &legacy).1["ultrafastPolicies"], policy["ultrafastPolicies"]);
    let outside = json!({"expectedRevision":3,"allowedProfileIds":["local-profile"],"defaultProfileId":null,
        "ultrafastPolicies":{"wrong-profile":"never"}});
    let (status, error) = exchange("PUT", path, Some(ROOT), &outside);
    assert_eq!(status, 400);
    assert_eq!(error["error"]["code"], "project_profile_ultrafast_policy_not_allowed");
    let padded = json!({"expectedRevision":3,"allowedProfileIds":[],"defaultProfileId":null,
        "ultrafastPolicies":{" local-profile ":"never"}});
    let (status, error) = exchange("PUT", path, Some(ROOT), &padded);
    assert_eq!(status, 400);
    assert_eq!(error["error"]["code"], "project_profile_ultrafast_policy_not_allowed");
    assert_eq!(exchange("GET", path, Some(ROOT), &json!({})).1["revision"], 3);
}

#[test]
fn project_agendas_settings_actions_and_reads_through_the_dispatcher() {
    // The approval decision starts a control worker tied to this instance.
    if crate::test_support::test_runs_in_private_home(
        "management::v2::access::tests::http::project_agendas_settings_actions_and_reads_through_the_dispatcher",
    ) {
        return;
    }
    let _home=crate::config::paths::test_home_env_lock();
    let _instance=PrivateInstance::new();
    let project=crate::agent_management::ProjectId::new("agenda-contract").unwrap();
    crate::agent_management::AgentManagementStore::open_default().unwrap().with_state(true,|mut state|{
        state.projects.insert(project.clone(),serde_json::from_value(json!({
            "project_id":project,"authorized_director_session":"cutex.contract-director",
            "authority_epoch":1,"updated_at":"2026-12-05T00:00:00Z"
        })).unwrap());
        Ok((state,(),true))
    }).unwrap();
    let base="/v2/projects/agenda-contract/agendas";
    let settings="/v2/projects/agenda-contract/agenda-settings";
    let (status,initial)=exchange("GET",settings,Some(ROOT),&json!({}));
    assert_eq!(status,200,"{initial}");
    assert_eq!(initial["choice"],"inherit");
    assert_eq!(exchange("GET",base,Some(ROOT),&json!({})).0,409);
    let (code,enabled)=exchange("PATCH",settings,Some(ROOT),&json!({"choice":"on","actionId":"enable","expectedRevision":0}));
    assert_eq!(code,200,"{enabled}");
    let create=json!({"op":"create","actionId":"one","title":"Estimate","goal":"Compare","notes":"internal note"});
    let (code,receipt)=exchange("POST",&format!("{base}/actions"),Some(ROOT),&create);
    assert_eq!(code,200,"{receipt}");
    assert_eq!(exchange("POST",&format!("{base}/actions"),Some(ROOT),&create).1,receipt);
    let (code,list)=exchange("GET",base,Some(ROOT),&json!({}));
    assert_eq!(code,200);
    assert_eq!(list["items"][0]["agendaId"],receipt["agendaId"]);
    assert!(!list.to_string().contains("internal note"));
    let id=receipt["agendaId"].as_str().unwrap();
    let limit_notes = "é".repeat(8192);
    let with_notes = |notes: &str| json!({"op":"update","agendaId":id,"actionId":"max-notes","expectedRevision":1,"notes":notes});
    let (status, too_big) = exchange("POST",&format!("{base}/actions"),Some(ROOT),&with_notes(&format!("{limit_notes}a")));
    assert_eq!(status,400,"{too_big}");
    assert_eq!(too_big["error"]["code"],"agenda_notes_too_large");
    assert!(!too_big["error"]["message"].as_str().unwrap().contains("agenda_notes_too_large"));
    // The dispatcher validates the decision envelope before resolving the agenda.
    let incomplete = json!({"decision":"approve","agenda":id,"actionId":"incomplete-decision","expectedBindingRevision":0});
    let (status, invalid) = exchange("POST","/v2/delegation-approvals/missing-approval/decision",Some(ROOT),&incomplete);
    assert_eq!(status,409,"{invalid}");
    assert_eq!(invalid["error"]["code"],"invalid_arguments");
    let path = "/v2/delegation-approvals/missing-approval/decision";
    let decision = json!({
        "decision":"approve", "agenda":id, "actionId":"unknown-approval",
        "expectedBindingRevision":0, "expectedDigest":"0".repeat(64), "expectedRevision":1,
    });
    // The control queue validates the decision before looking up the
    // approval. A binding revision cannot stand in for either approval field.
    for field in ["expectedDigest", "expectedRevision"] {
        let mut invalid = decision.clone();
        invalid["actionId"] = json!(format!("missing-{field}"));
        invalid.as_object_mut().unwrap().remove(field);
        let (status, rejected) = exchange("POST", path, Some(ROOT), &invalid);
        assert_eq!(status, 409, "{rejected}");
        assert_eq!(rejected["error"]["code"], "invalid_arguments", "{rejected}");
    }
    let (status, unknown) = exchange("POST", path, Some(ROOT), &decision);
    assert_eq!(status,409,"{unknown}");
    assert_eq!(unknown["error"]["code"],"agenda_not_found");
    assert_eq!(unknown["error"]["message"],"The requested item could not be found.");
    let (code,detail)=exchange("GET",&format!("{base}/{id}"),Some(ROOT),&json!({}));
    assert_eq!(code,200);
    assert_eq!(detail["agenda"]["notes"],"internal note");
    let users = UserStore::open_default().unwrap();
    let grant = serde_json::from_value(json!({"projectRoles":{"agenda-contract":"viewer"}})).unwrap();
    let viewer = users.create_user("Agenda viewer", None, grant, "root").unwrap();
    let token = ClientTokenStore::open_default().unwrap().issue("agenda-viewer").unwrap();
    users.bind_token(&token.token_id, Some(&viewer.id), "root").unwrap();
    let summary = json!({"agendaId":id,"title":"Estimate","state":"open","statusLine":null});
    assert_eq!(exchange("GET",&format!("{base}/{id}"),Some(&token.token),&json!({})), (200,json!({"agenda":summary})));
    assert_eq!(exchange("GET",base,Some(&token.token),&json!({})).1["items"], json!([summary]));
    assert_eq!(exchange("GET", &format!("{base}/{id}/refs"), Some(&token.token), &json!({})),
        (200, json!({"revision":1,"refs":[],"filtered":true})));
    assert_eq!(exchange("GET", &format!("{base}/{id}/events"), Some(&token.token), &json!({})).0, 403);
    assert_eq!(exchange("POST",&format!("{base}/lookup"),Some(ROOT),&json!({"askRefs":[]})),(200,json!({"items":[]})));
    let (status, at_limit) = exchange("POST",&format!("{base}/actions"),Some(ROOT),&with_notes(&limit_notes));
    assert_eq!(status,200,"{at_limit}");
    assert_eq!(exchange("GET",&format!("{base}/{id}"),Some(ROOT),&json!({})).1["agenda"]["notes"],limit_notes);
}

#[test]
fn profile_quota_alert_mode_http_requires_owner_and_validates_the_window() {
    let _home = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let path = "/v2/profile-quota-alerts";
    let profile = "/v2/profiles/quota-fixture/quota-alerts";
    let mut accounts = crate::profiles::model::AccountsStore::default();
    accounts.accounts.push(serde_json::from_value(json!({"id":"quota-fixture","name":"quota-fixture"})).unwrap());
    crate::config::atomic::write_private_pretty_json_atomic(&crate::config::paths::accounts_path().unwrap(), &accounts, "quota HTTP test").unwrap();

    let users = UserStore::open_default().unwrap();
    let user = users.create_user("Quota viewer", None, Grant::default(), "root").unwrap();
    let token = ClientTokenStore::open_default().unwrap().issue("quota-viewer").unwrap();
    users.bind_token(&token.token_id, Some(&user.id), "root").unwrap();
    let set_mode = json!({"mode":"thisCycle"});
    let set_window = json!({"windowId":"5h","resetAt":1,"armed":true});
    for (route, patch) in [(path, &set_mode), (profile, &set_window)] {
        for bearer in [None, Some(token.token.as_str())] {
            assert!(matches!(exchange("GET", route, bearer, &json!({})).0, 401 | 403));
            assert!(matches!(exchange("PUT", route, bearer, patch).0, 401 | 403));
        }
    }
    assert_eq!(exchange("GET", path, Some(ROOT), &json!({})), (200, json!({"mode":"off"})));
    assert_eq!(exchange("PUT", path, Some(ROOT), &set_mode), (200, set_mode));
    assert_eq!(exchange("GET", profile, Some(ROOT), &json!({})).0, 200);
    let (status, body) = exchange("PUT", profile, Some(ROOT), &set_window);
    assert_eq!(status, 409, "{body}");
    assert_eq!(body["error"]["code"], "quota_alert_cycle_changed");
}

#[test]
fn project_agendas_artifact_refs_enforce_owner_detach_and_allow_reorder() {
    use crate::artifacts::{Scope, host::ManagementHost, store::{ArtifactStore, tests::{agent, blob}}};
    use crate::asks::{scheduler::tests::world, store::AskStore, tools::tests::call};
    use crate::project_agendas::{Choice, Store, artifact_refs::PublishAttachment};

    let _home = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let (project, director, member, _) = agenda_runtime_roster();
    Store::for_host().unwrap().set_choice(project.as_str(), "enable", 0, Choice::On).unwrap();
    let (world, _) = world("agenda-artifact-compat");
    let asks = AskStore::open_default().unwrap();
    let mcp = |caller, action, args| call(&world, &asks, caller, "agenda", args, action);
    let base = format!("/v2/projects/{project}/agendas");
    let manage = |args| exchange("POST", &format!("{base}/actions"), Some(ROOT), &args);
    let (status, created) = manage(json!({"op":"create","actionId":"create","title":"Release","goal":"Validate"}));
    assert_eq!(status, 200, "{created}");
    let agenda = created["agendaId"].as_str().unwrap();
    let scope = Scope::project(project.as_str());
    let artifacts = ArtifactStore::open_default().unwrap();
    let publish = |name, text, session| {
        let mut input = blob(&scope, name, text, agent(session));
        input.audience = Some("owner".into());
        artifacts.publish(input, u64::MAX, chrono::Utc::now()).unwrap().artifact
    };
    let first = publish("report.md", "first", member);
    let attach = json!({"op":"attach","agendaId":agenda,"artifactId":first.artifact_id});
    let attached = mcp(member, "attach", attach.clone());
    assert_eq!(attached["ok"], true, "{attached}");
    let revised = publish("report.md", "second", director);
    assert_eq!(revised.artifact_id, first.artifact_id);
    let other = publish("other.md", "first", director);
    let second_publisher = publish("other.md", "second", member);
    assert_eq!(second_publisher.artifact_id, other.artifact_id);
    let denied = PublishAttachment::prepare(&scope, Some(agenda), None).unwrap()
        .finish(&ManagementHost, &second_publisher, Some(member)).unwrap();
    assert_eq!(denied["state"], "skipped");
    assert_eq!(denied["code"], "agenda_artifact_unavailable");

    let (status, link) = manage(json!({"op":"refs","agendaId":agenda,"actionId":"link",
        "expectedRevision":attached["result"]["revision"],"change":{"type":"add","label":"Notes","kind":"url","target":{"url":"https://example.test/notes"}}}));
    assert_eq!(status, 200, "{link}");
    let (status, http) = exchange("GET", &format!("{base}/{agenda}/refs"), Some(ROOT), &Value::Null);
    assert_eq!(status, 200);
    let tool = mcp(director, "refs", json!({"op":"refs","agendaId":agenda}));
    for rows in [&http["refs"], &tool["result"]["refs"]] {
        let refs = rows.as_array().unwrap();
        assert_eq!(refs.len(), 2);
        let row = &refs[0];
        assert_eq!(row["kind"], "artifact");
        assert!(!row["target"]["hostId"].as_str().unwrap().is_empty());
        assert_eq!(row["target"]["artifactId"], first.artifact_id);
        assert_eq!(row["target"]["version"], "latest");
        assert!(row["target"].get("follow").is_none());
    }
    if let Some(output) = crate::config::env::var_os("CUTEX_AGENDA_FIXTURE_OUTPUT") {
        let output = PathBuf::from(output);
        std::fs::create_dir_all(&output).unwrap();
        std::fs::write(output.join("artifact-ref-responses.json"), serde_json::to_vec(&json!({"http":http,"mcp":tool})).unwrap()).unwrap();
    }
    let refs = http["refs"].as_array().unwrap();
    let (status, reordered) = manage(json!({"op":"refs","agendaId":agenda,"actionId":"reorder",
        "expectedRevision":http["revision"],"change":{"type":"reorder","refIds":[refs[1]["refId"],refs[0]["refId"]]}}));
    assert_eq!(status, 200, "{reordered}");
    let (status, detached) = manage(json!({"op":"detach","agendaId":agenda,"artifactId":first.artifact_id,"actionId":"owner-detach"}));
    assert_eq!(status, 200, "{detached}");
    let denied = mcp(member, "restore-member", attach.clone());
    assert_eq!(denied["ok"], false, "{denied}");
    let pinned = json!({"op":"attach","agendaId":agenda,"artifactId":format!("{}@1", first.artifact_id)});
    assert_eq!(mcp(member, "restore-pinned", pinned)["ok"], false);
    let allowed = mcp(director, "restore-director", attach);
    assert_eq!(allowed["ok"], true, "{allowed}");
}

#[test]
fn owner_pin_answer_http_requires_owner_and_accepts_custom_once() {
    use crate::owner_pins::{OwnerPinsStore, store::AgentCaller};
    let _home = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let caller = AgentCaller { agent_id: "cutex.pin-answer".into(), agent_name: None, turn_id: None };
    let pin = OwnerPinsStore::open_default().unwrap().agent_write(&caller,
        crate::owner_pins::tool::request(json!({"kind":"decide","title":"How to release?"})).unwrap(),
        "pin-answer", "digest", chrono::Utc::now()).unwrap().1.unwrap();
    let route = format!("/v2/owner-pins/{}/answer", pin.pin_id);
    let args = json!({"expectedRevision":1,"text":"Stage it first","note":"EVA"});
    assert!(matches!(exchange("POST", &route, None, &args).0, 401 | 403));
    let (status, output) = exchange("POST", &route, Some(ROOT), &args);
    assert_eq!(status, 200, "{output}");
    assert_eq!(output["pin"]["state"], "done");
    assert_eq!(output["pin"]["answer"]["kind"], "custom");
    assert_eq!(output["pin"]["answer"]["text"], "Stage it first");
    assert_eq!(exchange("POST", &route, Some(ROOT), &args), (200, output.clone()));
    let (status, refusal) = exchange("POST", &route, Some(ROOT), &json!({"expectedRevision":1,"text":"Deploy now"}));
    assert_eq!(status, 409);
    assert_eq!(refusal["error"]["code"], "pin_answer_conflict");
    let (_, listed) = exchange("GET", "/v2/owner-pins?state=all", Some(ROOT), &Value::Null);
    assert_eq!(listed["pins"][0]["answer"], output["pin"]["answer"]);
    let (status, reopened) = exchange("PATCH", &format!("/v2/owner-pins/{}", pin.pin_id), Some(ROOT), &json!({"state":"open","expectedRevision":2}));
    assert_eq!(status, 200, "{reopened}");
    assert_eq!(reopened["pin"]["state"], "open");
    assert_eq!(reopened["pin"]["answer"], Value::Null);
    assert_eq!(exchange("POST", &route, Some(ROOT), &args).0, 409);
    assert_eq!(exchange("POST", &route, Some(ROOT), &json!({"expectedRevision":3,"text":"Ship Friday"})).1["pin"]["answer"]["text"], "Ship Friday");
}

#[test]
fn owner_notify_agent_settings_are_owner_only_versioned_and_preserve_old_preferences() {
    use crate::agent_bus::tool_policy::{owner_notify_allowed, roles_for_session, tools_list_for_session, toolset_response};
    use crate::config::store::{load_codez_config_checked, save_codez_config};
    use crate::session::model::{CutexSessionArchiveState, CutexSessionRecord, CutexSessionStore};
    use crate::session::store::{cutex_sessions_path, save_cutex_session_store, update_session_row};

    let _home = crate::config::paths::test_home_env_lock();
    let instance = PrivateInstance::new();
    let first = "cutex.notify-one";
    let second = "cutex.notify-two";
    let first_path = format!("/v2/settings/owner-notify/agents/{first}");
    let second_path = format!("/v2/settings/owner-notify/agents/{second}");
    let cwd = instance.root.to_string_lossy();
    let mut sessions = CutexSessionStore::default();
    let roster = crate::agent_management::AgentManagementStore::open_default().unwrap();
    roster.with_state(true, |mut state| {
        for (id, name) in [(first, "Notify one"), (second, "Notify two")] {
            let native = uuid::Uuid::new_v4().to_string();
            let mut session = CutexSessionRecord::new(id.into(), Some(native.clone()), "test-host".into(), cwd.to_string(), None).unwrap();
            session.agent_enabled = true;
            sessions.sessions.insert(id.into(), session);
            let row: crate::agent_management::ManagedAgentRecord = serde_json::from_value(json!({
                "cutex_session_id": id, "native_session_id": native, "project_id": null,
                "created_by_director_session": "cutex.notify-parent", "created_at": "2026-12-11T00:00:00Z",
                "spec": {"name": name, "cwd": cwd, "profile": "test", "runtime_backend": "codex", "model": "test",
                    "reasoning": "medium", "permissions": "default", "approval_policy": "never", "sandbox_mode": "workspace-write", "groups": []}
            })).unwrap();
            state.agents.insert(row.cutex_session_id.clone(), row);
        }
        Ok((state, (), true))
    }).unwrap();
    save_cutex_session_store(&sessions).unwrap();

    let mut config = load_codez_config_checked().unwrap();
    // Pre-upgrade owner_notify JSON intentionally omits the new fields.
    config.owner_notify = serde_json::from_value(json!({
        "rate_limit": {"per_hour": 120, "urgent_per_hour": 30},
        "big_alert_sound": false,
        "delivery": {"urgent": ["phone"], "attention": [], "info": ["desktop"]},
        "agent_overrides": {(second): "mute"}
    })).unwrap();
    let previous = config.owner_notify.clone();
    save_codez_config(&config).unwrap();
    let guest = UserStore::open_default().unwrap().create_user("Notify guest", None, Grant::default(), "root").unwrap();
    let tokens = ClientTokenStore::open_default().unwrap();
    let guest_token = tokens.issue("notify-guest").unwrap();
    UserStore::open_default().unwrap().bind_token(&guest_token.token_id, Some(&guest.id), "root").unwrap();
    let edit = json!({"expectedRevision": 0, "allowed": true, "deliveryOverride": "force"});
    assert_eq!(exchange("GET", &first_path, Some(&guest_token.token), &Value::Null).0, 403);
    assert_eq!(exchange("PATCH", &first_path, Some(&guest_token.token), &edit).0, 403);
    assert_eq!(exchange("PATCH", "/v2/settings", Some(&guest_token.token), &json!({"ownerNotify":{"allowedAgents":[first]}})).0, 403);
    let (status, initial) = exchange("GET", &first_path, Some(ROOT), &Value::Null);
    assert_eq!(status, 200, "{initial}");
    assert_eq!(initial["includedByAudience"], false);
    assert_eq!(initial["toolAllowed"], false);
    assert_eq!(initial["revision"], 0);

    let (status, busy) = std::thread::scope(|scope| {
        let lane = crate::management::v2::user_input::session_input_lock(first).unwrap();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        scope.spawn(move || {
            let _reservation = lane.reserve().unwrap();
            ready_tx.send(()).unwrap();
            let _ = release_rx.recv();
        });
        ready_rx.recv().unwrap();
        let response = exchange("PATCH", &first_path, Some(ROOT), &edit);
        release_tx.send(()).unwrap();
        response
    });
    assert_eq!((status, code(&busy)), (409, "agent_busy"));
    crate::management::v2::schema_export::assert_valid("owner-notify-settings", "agentBusy", &busy);

    let (status, updated) = exchange("PATCH", &first_path, Some(ROOT), &edit);
    assert_eq!(status, 200, "{updated}");
    crate::management::v2::schema_export::assert_valid("owner-notify-settings", "agent", &updated);
    assert_eq!(updated["toolListRequiresRestart"], true);
    assert_eq!(updated["toolAllowed"], true);
    assert_eq!(updated["deliveryOverride"], "force");
    let (status, stale) = exchange("PATCH", &second_path, Some(ROOT), &edit);
    assert_eq!((status, code(&stale)), (409, "stale_revision"));
    let current = load_codez_config_checked().unwrap().owner_notify;
    assert_eq!(current.rate_limit, previous.rate_limit);
    assert_eq!(current.delivery, previous.delivery);
    assert_eq!(current.big_alert_sound, previous.big_alert_sound);
    assert_eq!(current.agent_overrides.get(second).map(String::as_str), Some("mute"));
    assert!(owner_notify_allowed(first, &current));
    assert!(!owner_notify_allowed(second, &current));
    let lists = |id: &str| {
        let claude = tools_list_for_session(id)["tools"].as_array().unwrap().iter().map(|tool| tool["name"].clone()).collect::<Vec<_>>();
        let codex = toolset_response(id, roles_for_session(id).unwrap())["tools"].as_array().unwrap().clone();
        [claude, codex]
    };
    for list in lists(first) {
        assert!(list.contains(&json!("owner_notify")));
        assert!(!list.contains(&json!("owner_pin")) && !list.contains(&json!("owner_pins")));
    }
    for list in lists(second) { assert!(!list.contains(&json!("owner_notify"))); }

    // The settings page was opened before the grant dialog updated first.
    // Its stale snapshot never contained first and explicitly removes second.
    let (status, disabled) = exchange("PATCH", "/v2/settings", Some(ROOT), &json!({
        "ownerNotify":{"toolAudience":"none","agentOverrides":{(second):null}}
    }));
    assert_eq!(status, 200, "{disabled}");
    assert_eq!(disabled["ownerNotify"]["allowedAgents"], json!([first]));
    assert_eq!(disabled["ownerNotify"]["agentOverrides"], json!({(first):"force"}));
    assert_eq!(disabled["ownerNotify"]["agentSettingsRevision"], 2);
    assert_eq!(exchange("PATCH", "/v2/settings", Some(ROOT), &json!({"ownerNotify":{"allowedAgents":[]}})).0, 400);
    assert!(!owner_notify_allowed(first, &load_codez_config_checked().unwrap().owner_notify));
    for list in lists(first) { assert!(!list.contains(&json!("owner_notify"))); }

    let (status, _) = exchange("PATCH", "/v2/settings", Some(ROOT), &json!({"ownerNotify":{"toolAudience":"ownerFacing"}}));
    assert_eq!(status, 200);
    let path = cutex_sessions_path().unwrap();
    update_session_row(&path, first, |record| {
        record.archive_state = CutexSessionArchiveState::Retired;
        Ok(())
    }).unwrap();
    let current = load_codez_config_checked().unwrap().owner_notify;
    assert!(!owner_notify_allowed(first, &current));
    for list in lists(first) { assert!(!list.contains(&json!("owner_notify"))); }
    let (_, archived) = exchange("GET", &first_path, Some(ROOT), &Value::Null);
    assert_eq!(archived["allowed"], true);
    assert_eq!(archived["toolAllowed"], false);

    update_session_row(&path, first, |record| {
        record.archive_state = CutexSessionArchiveState::Active;
        Ok(())
    }).unwrap();
    let (_, restored) = exchange("GET", &first_path, Some(ROOT), &Value::Null);
    assert_eq!(restored["toolAllowed"], true);
    assert_eq!(restored["deliveryOverride"], "force");
    for list in lists(first) { assert!(list.contains(&json!("owner_notify"))); }

    let row = crate::session::store::shared_session_row(first).unwrap().unwrap();
    crate::session::store::remove_cutex_session_record(&row).unwrap();
    crate::agent_management::AgentManagementProvider::open_default().unwrap()
        .forget_deleted_session(&crate::role_revision::CutexSessionId::new(first).unwrap()).unwrap();
    let after_delete = load_codez_config_checked().unwrap().owner_notify;
    assert!(!after_delete.allowed_agents.contains(first));
    assert!(!after_delete.agent_overrides.contains_key(first));
    assert_eq!(after_delete.agent_settings_revision, 4);
    assert_eq!(after_delete.rate_limit, previous.rate_limit);
}

#[test]
fn storage_directories_admit_only_owner_local_credentials() {
    let _home = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::open_default().unwrap();
    let owner = tokens.issue("owner-over-ssh").unwrap();
    users.bind_token(&owner.token_id, Some(OWNER), "root").unwrap();
    let (paired, _) = tokens.issue_device("owner-pairing", "Owner device", "other").unwrap();
    users.bind_token(&paired.token_id, Some(OWNER), "root").unwrap();
    let guest = users.create_user("Guest", None, Grant::default(), "root").unwrap();
    let guest_token = tokens.issue("guest").unwrap();
    users.bind_token(&guest_token.token_id, Some(&guest.id), "root").unwrap();

    let path = "/v2/storage/default-directories";
    let root = crate::config::env::var_os("CUTEX_TEST_PRIVATE_HOME").map(PathBuf::from)
        .expect("directory access tests require a marked private home");
    let external = root.join(format!("ah-dirs-{}", uuid::Uuid::new_v4().simple()));
    std::fs::create_dir(&external).unwrap();
    let patch = json!({"expectedRevision":0,"changes":{"quickChatRoot":external.join("quick-chat")}});
    assert_eq!(exchange("GET", path, None, &json!({})).0, 401);
    assert_eq!(exchange("PATCH", path, Some(&guest_token.token), &patch).0, 403);
    assert_eq!(exchange("GET", path, Some(&paired.token), &json!({})).0, 403);
    REMOTE.with(|remote| remote.set(true));
    let remote_status = exchange("PATCH", path, Some(&owner.token), &patch).0;
    REMOTE.with(|remote| remote.set(false));
    assert_eq!(remote_status, 403);
    assert!(!external.join("quick-chat").exists());
    let (status, saved) = exchange("PATCH", path, Some(&owner.token), &patch);
    assert_eq!(status, 200, "{saved}");
    assert_eq!(saved["revision"], 1);
    assert_eq!(saved["directories"]["quickChatRoot"].get("recoveryActions"), Some(&Value::Null));
    assert_eq!(exchange("GET", path, Some(ROOT), &json!({})), (200, saved));
    let (status, selected) = exchange("PATCH", path, Some(ROOT), &json!({
        "expectedRevision": 1, "changes": {"runtimeTempRoot": external.join("temp-root")}
    }));
    assert_eq!(status, 200, "{selected}");
    let root_id = selected["directories"]["runtimeTempRoot"]["rootId"].as_str().unwrap();
    let recovery = format!("{path}/temp-roots/{root_id}");
    assert_eq!(exchange("GET", &recovery, Some(&paired.token), &json!({})).0, 403);
    let reset = format!("{recovery}/reset-sessions");
    assert_eq!(exchange("POST", &reset, Some(&guest_token.token), &json!({})).0, 403);
    let (status, affected) = exchange("GET", &recovery, Some(ROOT), &json!({}));
    assert_eq!(status, 200, "{affected}");
    assert_eq!(affected["rootId"], root_id);
    assert_eq!(affected.get("recoveryActions"), Some(&Value::Null));
    let workspace_id = selected["directories"]["quickChatRoot"]["rootId"].as_str().unwrap();
    let workspace = format!("{path}/roots/{workspace_id}");
    assert_eq!(exchange("GET", &workspace, Some(&paired.token), &json!({})).0, 403);
    let (status, data) = exchange("GET", &workspace, Some(ROOT), &json!({}));
    assert_eq!(status, 200, "{data}");
    assert_eq!(data["kind"], "quickChatRoot");
    assert_eq!(data.get("recoveryActions"), Some(&Value::Null));
    let (status, data) = exchange("POST", &format!("{workspace}/rebind"), Some(ROOT),
        &json!({"expectedRevision":2,"confirmed":true}));
    assert_eq!(status, 200, "{data}");
    assert_eq!(data["directories"]["quickChatRoot"]["rootId"], workspace_id);

    std::fs::rename(external.join("quick-chat"), external.join("old-quick-chat")).unwrap();
    std::fs::rename(external.join("temp-root"), external.join("old-temp")).unwrap();
    let (status, data) = exchange("GET", &workspace, Some(ROOT), &json!({}));
    assert_eq!(status, 200, "{data}");
    assert_eq!(data["recoveryActions"], json!([]));
    let (status, data) = exchange("GET", &recovery, Some(ROOT), &json!({}));
    assert_eq!(status, 200, "{data}");
    assert_eq!(data["recoveryActions"], json!(["resetSessions"]));

    crate::management::v2::storage_cleanup_fs::create_archive_directory(&external.join("quick-chat")).unwrap();
    let (status, data) = exchange("GET", path, Some(ROOT), &json!({}));
    assert_eq!(status, 200, "{data}");
    let directories = &data["directories"];
    assert_eq!(directories["quickChatRoot"]["recoveryActions"], json!(["rebind"]));
    assert_eq!(directories["runtimeTempRoot"]["recoveryActions"], json!(["resetSessions"]));
    let (status, data) = exchange("GET", &workspace, Some(ROOT), &json!({}));
    assert_eq!(status, 200, "{data}");
    assert_eq!(data["recoveryActions"], json!(["rebind"]));
    std::fs::remove_dir_all(external).unwrap();
}

#[test]
fn operation_notice_owner_http_response_is_independent_of_the_delivery_writer() {
    let _home = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let directory = crate::config::paths::runtime_dir().unwrap().join("operation-notices");
    crate::management::client_tokens::ensure_private_dir(&directory).unwrap();
    let mut blocked = rusqlite::Connection::open(directory.join("outbox.sqlite3")).unwrap();
    let claim = blocked.transaction_with_behavior(rusqlite::TransactionBehavior::Exclusive).unwrap();
    let update = json!({"agentSecurity":{"links":[["project:alpha","project:beta"]]}});
    let (status, value) = exchange("PATCH", "/v2/settings", Some(ROOT), &update);
    assert_eq!(status, 200, "{value}");
    assert_eq!(value["changed"], true);
    let saved = crate::config::store::load_codez_config_checked().unwrap();
    assert_eq!(saved.operation_link_facts.len(), 1);
    assert_eq!(saved.operation_link_facts[0]["projects"], json!(["alpha", "beta"]));
    let (status, _) = exchange("PATCH", "/v2/settings", Some(ROOT), &update);
    assert_eq!(status, 200);
    assert_eq!(crate::config::store::load_codez_config_checked().unwrap().operation_link_facts.len(), 1);
    claim.rollback().unwrap();
}

#[test]
fn operation_notice_owner_online_has_one_fact_and_marked_maintenance_has_none() {
    // The event, request, and Bus repositories stay pinned while their old
    // home exists. Isolate the complete HTTP-to-outbox fixture in a child.
    if crate::test_support::test_runs_in_private_home(
        "management::v2::access::tests::http::operation_notice_owner_online_has_one_fact_and_marked_maintenance_has_none",
    ) {
        return;
    }
    use crate::agent_bus::operation_notices::{Fact, SuppressStockRuntimeNotice, UPGRADE_MAINTENANCE_REASON};
    use crate::session::{model::CutexSessionRecord, store::{load_cutex_session_store, save_cutex_session_store}};
    let _home = crate::config::paths::test_home_env_lock();
    let instance = PrivateInstance::new();
    let sid = "cutex.00000000-0000-4000-8000-000000000053";
    let mut sessions = load_cutex_session_store().unwrap();
    let mut row = CutexSessionRecord::new(sid.into(), None,
        crate::platform::host::current_host_name(), instance.root.display().to_string(), None).unwrap();
    row.agent_enabled = true;
    row.exposed_to_backend = true;
    sessions.sessions.insert(sid.into(), row);
    save_cutex_session_store(&sessions).unwrap();

    let mut ctx = p2_context();
    ctx.online_session = |owner, _, _| {
        assert!(owner.is_some());
        assert!(SuppressStockRuntimeNotice::active());
        Ok(json!({"status":"online","runtimeGeneration":1,"runtimeAgentId":"stock.fixture","actionId":"stock-fixture"}))
    };
    let request = |id, reason: Option<&str>| {
        let params = reason.map_or_else(|| json!({}), |reason| json!({"reason":reason}));
        let body = json!({"requestId":id,"method":"cutex/runtime/online","params":params});
        let (status, _, bytes) = exchange_with(ctx, "POST", &format!("/v2/sessions/{sid}/cutex/requests"),
            Some(ROOT), body.to_string().into_bytes(), "application/json", "");
        assert_eq!(status, 200, "{}", String::from_utf8_lossy(&bytes));
    };
    request("owner-online-fact", None);
    request("owner-online-fact", None);
    request("maintenance-no-fact", Some(UPGRADE_MAINTENANCE_REASON));
    request("desktop-upgrade-no-fact", Some("desktop runtime package run"));
    request("desktop-upgrade-rollback-no-fact", Some("desktop runtime package run rollback"));
    let db = rusqlite::Connection::open(crate::config::paths::runtime_dir().unwrap()
        .join("management-v2/request-idempotency.sqlite3")).unwrap();
    let mut stmt = db.prepare("SELECT fact FROM operation_notice_facts").unwrap();
    let facts = stmt.query_map([], |row| row.get::<_, String>(0)).unwrap()
        .collect::<rusqlite::Result<Vec<_>>>().unwrap();
    assert_eq!(facts.len(), 1);
    let fact: Fact = serde_json::from_str(&facts[0]).unwrap();
    assert_eq!(fact.change, crate::agent_bus::operation_notices::Change::Online);
    assert_eq!(fact.subject.as_deref(), Some(sid));
    assert!(fact.id.ends_with(":owner-online-fact"));
    let events = crate::management::v2::repository::management_v2_repository().unwrap();
    let audit = std::fs::read_to_string(events.root().join("events.jsonl")).unwrap();
    assert!(audit.contains(UPGRADE_MAINTENANCE_REASON));
    for (request_id, reason) in [
        ("desktop-upgrade-no-fact", "desktop runtime package run"),
        ("desktop-upgrade-rollback-no-fact", "desktop runtime package run rollback"),
    ] {
        assert!(audit.lines().filter_map(|line| serde_json::from_str::<Value>(line).ok()).any(|event| {
            event["correlation"]["managementRequestId"] == request_id
                && event["cutex"]["method"] == "cutex/runtime/online"
                && event["cutex"]["params"]["reason"] == reason
        }), "missing terminal audit event for {request_id}");
    }

    db.execute("UPDATE operation_notice_facts SET fact=json_set(fact,'$.at',?)",
        [chrono::Utc::now().timestamp() - 31]).unwrap();
    let messages = crate::management::v2::agent_bus_state::agent_bus_message_repository().unwrap();
    assert_eq!(crate::agent_bus::operation_notices::drain(messages).unwrap(), 0);
    assert!(messages.pending_v2().unwrap().is_empty());

    ctx.mutate_session = |_, method, _| {
        match method {
            "cutex/runtime/offline" => Ok(json!({"status":"offline","runtimeGeneration":0})),
            crate::management::v2::profile_switch::METHOD => Ok(json!({"revision":2, "configuredProfile":"fixture-b"})),
            _ => panic!("unexpected action in Profile switch: {method}"),
        }
    };
    let owner = crate::management::control_plane::HumanManagementPrincipal::authenticated();
    let online = json!({"runtime":{"status":"online","runtimeGeneration":0,"backend":"host"}});
    for id in ["profile-immediate", "profile-scheduled:afterTurn"] {
        let result = crate::management::v2::profile_switch::perform(events, ctx, Some(&owner),
            sid, &online, id, "fixture-a", "fixture-b", false, true).unwrap();
        assert_eq!(result["status"], "switched");
    }
    let profile_count: i64 = db.query_row("SELECT count(*) FROM operation_notice_facts WHERE
        json_extract(fact,'$.change')='liveProfile'", [], |row| row.get(0)).unwrap();
    let total: i64 = db.query_row("SELECT count(*) FROM operation_notice_facts", [], |row| row.get(0)).unwrap();
    assert_eq!((profile_count, total), (2, 3));
}

#[test]
fn b3held_conditional_stop_refusal_is_http_409_with_request_and_generation() {
    if crate::test_support::test_runs_in_private_home(
        "management::v2::access::tests::http::b3held_conditional_stop_refusal_is_http_409_with_request_and_generation",
    ) {
        return;
    }
    use crate::agent_bus::operation_notices::UPGRADE_MAINTENANCE_REASON;
    use crate::session::{model::CutexSessionRecord, store::{load_cutex_session_store, save_cutex_session_store}};
    let _home = crate::config::paths::test_home_env_lock();
    let instance = PrivateInstance::new();
    let sid = "cutex.00000000-0000-4000-8000-0000000000b3";
    let mut sessions = load_cutex_session_store().unwrap();
    let mut row = CutexSessionRecord::new(sid.into(), None,
        crate::platform::host::current_host_name(), instance.root.display().to_string(), None).unwrap();
    row.agent_enabled = true;
    row.exposed_to_backend = true;
    // The route fences expectedRuntimeGeneration before the mutation runs.
    row.runtime_generation = 7;
    sessions.sessions.insert(sid.into(), row);
    save_cutex_session_store(&sessions).unwrap();
    let mut ctx = p2_context();
    // The mutation's own recheck refused (the real check is unit-tested in
    // app_server::maintenance_stop); this exercises the HTTP route.
    ctx.mutate_session = |_, method, params| {
        assert_eq!(method, "cutex/runtime/offline");
        assert_eq!(params["maintenanceStop"]["workState"], "held");
        Err(crate::management::v2::user_input::UserInputExecutionError {
            stage: "route".into(), code: "runtime_not_idle".into(),
            message: "the runtime is busy or its idle state could not be confirmed".into(), retryable: true,
            details: json!({"runtimeGeneration": 7, "maintenanceStop": {"refused": "pause-changed", "workState": "held"}}),
            outcome_unknown: false,
        })
    };
    let body = json!({"requestId": "b3held-refused", "method": "cutex/runtime/offline", "params": {
        "expectedRuntimeGeneration": 7, "force": false, "reason": UPGRADE_MAINTENANCE_REASON,
        "maintenanceStop": {"workState": "held", "turnId": "turn-a", "callId": "call-1",
            "pauseId": "maintenance:1", "maintenancePauseId": "maintenance:1"}}});
    for _ in 0..2 {
        let (status, _, bytes) = exchange_with(ctx, "POST", &format!("/v2/sessions/{sid}/cutex/requests"),
            Some(ROOT), body.to_string().into_bytes(), "application/json", "");
        let reply: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(status, 409, "{reply}");
        assert_eq!(reply["requestId"], "b3held-refused");
        assert_eq!(reply["error"]["code"], "runtime_not_idle");
        assert_eq!(reply["error"]["retryable"], true);
        assert_eq!(reply["error"]["details"]["runtimeGeneration"], 7);
        assert_eq!(reply["error"]["details"]["maintenanceStop"]["refused"], "pause-changed");
        assert!(reply["error"]["details"].get("resyncRequired").is_none(), "a definite refusal: {reply}");
    }
}

#[test]
fn project_workspace_root_reads_as_host_info_but_only_owner_can_set_it() {
    let _lock = crate::config::paths::test_home_env_lock();
    let instance = PrivateInstance::new();
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::open_default().unwrap();
    let member = users.create_user("Member", None, Grant::default(), "root").unwrap();
    let device = tokens.issue("member-workspace").unwrap();
    users.bind_token(&device.token_id, Some(&member.id), "root").unwrap();
    let path = "/v2/settings/project-workspace-root";
    let (status, default) = exchange("GET", path, Some(&device.token), &json!({}));
    assert_eq!(status, 200, "{default}");
    assert!(default["root"].as_str().unwrap().ends_with(".cutex-project-workspaces"));
    assert!(default["configuredRoot"].is_null());
    assert_eq!(exchange("PUT", path, Some(&device.token), &json!({"root":null})).0, 403);
    let (status, refused) = exchange("PUT", path, Some(ROOT), &json!({"root":crate::config::paths::config_dir().unwrap().join("projects")}));
    assert_eq!((status, code(&refused)), (400, "project_workspace_root_inside_cutex_home"));
    let (status, refused) = exchange("PUT", path, Some(ROOT), &json!({"root":r"\\unreachable.invalid\share\workspaces"}));
    assert_eq!((status, code(&refused)), (400, "project_workspace_root_network"));
    assert_eq!(refused["error"]["retryable"], false);
    let root = instance.root.join("workspace-root");
    let (status, configured) = exchange("PUT", path, Some(ROOT), &json!({"root":root}));
    assert_eq!(status, 200, "{configured}");
    assert_eq!(configured["root"], configured["configuredRoot"]);
    assert!(!root.exists());
    // If GET resolves or stats the saved folder, a file here would make the
    // host preference unreadable. The operation needs the stored path only.
    std::fs::write(&root, b"unavailable as a directory").unwrap();
    let (_, host) = exchange("GET", "/v2/host", Some(ROOT), &json!({}));
    assert_eq!(host["projectWorkspaceRoot"], configured["root"]);
    assert_eq!(exchange("PUT", path, Some(ROOT), &json!({"root":null})), (200, default));
}

#[test]
fn owner_image_history_projects_only_the_bound_owner_item() {
    use crate::management::v2::{owner_images,user_input::{self,InputDelivery}};
    let _lock = crate::config::paths::test_home_env_lock();
    let instance = PrivateInstance::new();
    let path = instance.root.join("source.gif");
    std::fs::write(&path,b"GIF89aone").unwrap();
    let input = user_input::UserInputSubmitParams {
        client_user_message_id:"img-msg".into(),origin:user_input::UserInputOrigin {
            kind:user_input::UserInputOriginKind::Android,client_id:"client".into()
        },strategy:user_input::UserInputStrategy::Auto,
        input:vec![json!({"type":"text","text":"see"}),json!({"type":"localImage","path":path})],
        interrupt_send:None,expected_turn_id:None,join_delegation:None,
    };
    let session = "cutex.img-history";
    let repo = user_input::user_input_repository().unwrap();
    repo.register_identity_and_images(session,&input,true,||Ok(None)).unwrap();
    let dir = crate::config::paths::runtime_dir().unwrap().join("owner-image-forward");
    crate::management::client_tokens::ensure_private_dir(&dir).unwrap();
    let mut db = rusqlite::Connection::open(dir.join("images.sqlite3")).unwrap();
    let refs = owner_images::stage(&mut db,session,"img-msg",&user_input::input_identity_sha256(&input).unwrap(),
        &["project".into()],&input.input).unwrap();
    assert_eq!(refs[0]["inputIndex"],1);
    assert_eq!(refs[0]["size"],9);
    let accepted = InputDelivery::Accepted { thread_id:"thread".into(),turn_id:Some("turn".into()),
        accepted_at:chrono::Utc::now().to_rfc3339() };
    assert!(repo.set_delivery(session,"img-msg",None,Some(accepted)).unwrap());
    let item = json!({"type":"userMessage","clientId":"img-msg"});
    let mut native = json!({"result":{"thread":{"id":"thread","turns":[
        {"id":"turn","items":[item,{"type":"agentMessage","clientId":"img-msg"}]},
        {"id":"wrong-turn","items":[item]}]}}});
    owner_images::annotate_history(session,&mut native).unwrap();
    let turns = native.pointer("/result/thread/turns").unwrap();
    assert_eq!(turns[0]["items"][0]["attachmentRefs"],json!(refs));
    assert!(turns[0]["items"][1].get("attachmentRefs").is_none());
    assert!(turns[1]["items"][0].get("attachmentRefs").is_none());
}

#[test]
fn merged_owner_images_reuse_snapshots_for_insert_and_retry() {
    use crate::management::v2::{owner_images, user_input::*};
    let _lock = crate::config::paths::test_home_env_lock();
    let instance = PrivateInstance::new();
    let repo = user_input_repository().unwrap();
    let dir = crate::config::paths::runtime_dir().unwrap().join("owner-image-forward");
    crate::management::client_tokens::ensure_private_dir(&dir).unwrap();
    let mut db = rusqlite::Connection::open(dir.join("images.sqlite3")).unwrap();
    for (case, with_image) in [[true, false], [true, true], [false, true]].into_iter().enumerate() {
        let session = format!("cutex.merge-images-{case}");
        let mut items = Vec::new();
        let mut merged_input = vec![json!({"type":"text","text":"first\n\nsecond"})];
        let mut originals = Vec::new();
        let mut survivor = None;
        for (index, has_image) in with_image.into_iter().enumerate() {
            let mut params = UserInputSubmitParams {
                client_user_message_id: format!("msg-{index}"),
                origin: UserInputOrigin { kind: UserInputOriginKind::Backend, client_id: "client".into() },
                strategy: UserInputStrategy::Auto,
                input: vec![json!({"type":"text","text":(["first","second"][index])})],
                interrupt_send: None, expected_turn_id: None, join_delegation: None,
            };
            if has_image {
                let path = instance.root.join(format!("{case}-{index}.gif"));
                let bytes = format!("GIF89a{index}").into_bytes();
                std::fs::write(&path, &bytes).unwrap();
                let image = json!({"type":"localImage","path":path});
                params.input.push(image.clone());
                merged_input.push(image);
                owner_images::stage(&mut db, &session, &params.client_user_message_id,
                    &input_identity_sha256(&params).unwrap(), &["project".into()], &params.input).unwrap();
                std::fs::remove_file(path).unwrap();
                originals.push(bytes);
            }
            repo.register_identity_and_images(&session, &params, has_image, || Ok(None)).unwrap();
            let QueueEnqueueDecision::Queued(item) = repo.enqueue(&session, "thread", "request", &params).unwrap()
                else { panic!("fixture input was not queued") };
            items.push((item.queue_id, item.revision));
            if index == 0 { survivor = Some(params); }
        }
        let (merged, removed) = repo.merge(&session, &items, Some(merged_input)).unwrap().unwrap();
        assert_eq!(removed.len(), 1);
        let mut params = survivor.unwrap();
        assert_eq!(merged.client_user_message_id, params.client_user_message_id);
        params.input = merged.input;
        let command = UserInputSubmitCommand {
            management_request_id: "insert".into(), cutex_session_id: session.clone(),
            thread_id: "thread".into(), params,
        };
        let body = json!({"input":command.params.input});
        let insert = owner_images::project_owner_input(&command, body.clone()).unwrap();
        assert_eq!(owner_images::project_owner_input(&command, body).unwrap(), insert);
        let images: Vec<_> = insert["input"].as_array().unwrap().iter()
            .filter(|part| part["type"] == "localImage")
            .map(|part| std::fs::read(part["path"].as_str().unwrap()).unwrap()).collect();
        assert_eq!(images, originals);
        assert_eq!(insert["input"][0]["text"], "first\n\nsecond");

        let mut tampered = command.clone();
        tampered.params.input[0]["text"] = json!("different text under the same message ID");
        let error = owner_images::project_owner_input(&tampered, json!({"input":tampered.params.input})).unwrap_err();
        let conflict = owner_images::input_error("queue", &error).unwrap();
        assert_eq!(conflict.code, "attachment_message_conflict");
        assert!(!conflict.retryable && !conflict.outcome_unknown);

        let accepted = InputDelivery::Accepted { thread_id: "thread".into(), turn_id: Some("turn".into()),
            accepted_at: chrono::Utc::now().to_rfc3339() };
        assert!(repo.set_delivery(&session, &command.params.client_user_message_id, None, Some(accepted)).unwrap());
        let refs = owner_images::message_refs(&session, &command.params).unwrap();
        assert_eq!(refs.len(), originals.len());
        db.execute("INSERT INTO owner_image_merge SELECT session,message,input_digest,'orphan',input_index,ref_id
            FROM owner_image_merge WHERE session=?1", [&session]).unwrap();
        repo.prune_unbound_image_inputs().unwrap();
        let orphan_count: i64 = db.query_row("SELECT count(*) FROM owner_image_merge WHERE binding='orphan'", [], |row| row.get(0)).unwrap();
        assert_eq!(orphan_count, 0);
        assert_eq!(owner_images::message_refs(&session, &command.params).unwrap(), refs);
        let mut native = json!({"result":{"thread":{"id":"thread","turns":[{"id":"turn","items":[
            {"type":"userMessage","clientId":command.params.client_user_message_id}
        ]}]}}});
        owner_images::annotate_history(&session, &mut native).unwrap();
        assert_eq!(native.pointer("/result/thread/turns/0/items/0/attachmentRefs").unwrap(), &json!(refs));
    }
}

#[test]
fn received_image_http_requires_owner_and_same_recipient_persisted_image() {
    let _lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let session = "cutex.00000000-0000-0000-0000-0000000000a7";
    let uuid = "11111111-1111-4111-8111-111111111111";
    let path = format!("/v2/sessions/{session}/received-images/{uuid}");
    let reference = format!("cutex:attachment/{uuid}");
    let bytes = b"GIF89aone";
    let digest = crate::asks::sha256_hex(bytes);
    let root = crate::launch::stock::ExternalInputBinding::image_snapshot_root(session).unwrap();
    let snapshot = root.join(format!("{digest}.gif"));
    crate::config::atomic::write_private_bytes_atomic(&snapshot,bytes).unwrap();
    let parent = crate::config::paths::runtime_dir().unwrap().join("owner-image-forward");
    let db = rusqlite::Connection::open(parent.join("images.sqlite3")).unwrap();
    db.execute_batch("CREATE TABLE image_message_modes(recipient,sender,message,refs,images);
        CREATE TABLE image_ask_history(recipient,sender,message,thread,digest,images,persisted);").unwrap();
    db.execute("INSERT INTO image_message_modes VALUES (?1,'director','ask',?2,1)",
        rusqlite::params![session,json!([reference]).to_string()]).unwrap();
    let images = json!([{"attachmentRef":reference,"mime":"image/gif","size":bytes.len(),
        "sha256":digest,"localPath":snapshot,"origin":{"kind":"owner","sessionId":"director","messageId":"owner-msg"}}]);
    db.execute("INSERT INTO image_ask_history VALUES (?1,'director','ask','thread','digest',?2,0)",
        rusqlite::params![session,images.to_string()]).unwrap();
    assert_eq!(exchange_raw("GET",&path,Some(ROOT),&Value::Null,"").0,404);
    db.execute("UPDATE image_ask_history SET persisted=1",[]).unwrap();
    let (status,head,body) = exchange_raw("GET",&path,Some(ROOT),&Value::Null,"");
    assert_eq!(status,200,"{}",String::from_utf8_lossy(&body));
    assert_eq!(body,bytes);
    assert!(head.contains("Content-Type: image/gif"));
    let other = path.replace(session,"cutex.00000000-0000-0000-0000-0000000000a8");
    assert_eq!(exchange_raw("GET",&other,Some(ROOT),&Value::Null,"").0,404);
    let outsider = UserStore::open_default().unwrap().create_user("Reader",None,Grant::default(),"root").unwrap();
    let token = ClientTokenStore::open_default().unwrap().issue("reader").unwrap();
    UserStore::open_default().unwrap().bind_token(&token.token_id,Some(&outsider.id),"root").unwrap();
    assert_eq!(exchange_raw("GET",&path,Some(&token.token),&Value::Null,"").0,404);
}

#[test]
fn project_icon_picture_http_cas_visibility_and_fallback() {
    use crate::management::client_tokens::DeviceScope;
    use crate::management::v2::project_icon_pictures::{DIR, PATH, sweep};
    use base64::Engine;

    let _home = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let (project, _, _, _) = agenda_runtime_roster();
    let users = UserStore::open_default().unwrap();
    let tokens = ClientTokenStore::open_default().unwrap();
    let issue = |label, scope, user| {
        let token = tokens.issue_scoped(label, scope).unwrap();
        users.bind_token(&token.token_id, Some(user), "root").unwrap();
        token.token
    };
    let reader = users.create_user("Project reader", None, Grant {
        projects: Projects::Only(vec![project.to_string()]),
        ..Grant::default()
    }, "root").unwrap();
    let outsider = users.create_user("Outside project", None, Grant::default(), "root").unwrap();
    let reader_read = issue("scoped reader", DeviceScope::Read, reader.id.as_str());
    let reader_full = issue("scoped full", DeviceScope::Full, reader.id.as_str());
    let outside_read = issue("outside reader", DeviceScope::Read, outsider.id.as_str());
    let owner_chat = issue("owner chat", DeviceScope::Chat, OWNER);
    let owner_full = issue("owner full", DeviceScope::Full, OWNER);

    let encode = |format, mime| {
        let mut buffer = std::io::Cursor::new(Vec::new());
        image::DynamicImage::new_rgba8(32, 32).write_to(&mut buffer, format).unwrap();
        let bytes = buffer.into_inner();
        let data = base64::engine::general_purpose::STANDARD.encode(&bytes);
        (json!({ "content_type": mime, "data": data }), bytes)
    };
    let (png, png_bytes) = encode(image::ImageFormat::Png, "image/png");
    let (webp, webp_bytes) = encode(image::ImageFormat::WebP, "image/webp");
    let mut upload = json!({
        "schema": "cutex/human-management-project-icon-picture/v1",
        "project_id": project,
        "expected_authority_epoch": 1,
        "expected_presentation_revision": 0,
        "picture": { "mode": "mask", "image": png, "dark": webp },
    });
    crate::management::v2::schema_export::assert_valid("project-presentation", "pictureUpdateRequest", &upload);
    for bearer in [&reader_full, &owner_chat] {
        assert_eq!(exchange("POST", PATH, Some(bearer), &upload).0, 403);
    }
    assert_eq!(exchange("POST", PATH, None, &upload).0, 401);
    let mut missing = upload.clone();
    missing.as_object_mut().unwrap().remove("picture");
    assert_eq!(exchange("POST", PATH, Some(ROOT), &missing).0, 400);
    let mut invalid = upload.clone();
    invalid["picture"]["dark"]["content_type"] = json!("image/png");
    assert_eq!(exchange("POST", PATH, Some(ROOT), &invalid).0, 400);
    let dir = crate::config::paths::config_dir().unwrap().join(DIR);
    assert!(!dir.exists());

    let (status, result) = exchange("POST", PATH, Some(&owner_full), &upload);
    assert_eq!(status, 200, "{result}");
    crate::management::v2::schema_export::assert_valid("project-presentation", "pictureUpdateResponse", &result);
    assert_eq!(result["presentation_revision"], 1);
    let picture = &result["icon_picture"];
    let version = picture["version"].as_str().unwrap();
    let dark_version = picture["dark_version"].as_str().unwrap();
    sweep(&dir).unwrap();
    assert!(dir.join(version).is_file() && dir.join(dark_version).is_file());
    let url = |version| format!("{PATH}?project_id={project}&version={version}");
    let etag = format!("If-None-Match: \"{version}\"\r\n");
    assert_eq!(exchange("GET", &url(version), None, &Value::Null).0, 401);
    assert_eq!(exchange_raw("GET", &url(version), Some(&outside_read), &Value::Null, &etag).0, 404);
    assert_eq!(exchange_raw("GET", &url(version), Some(&reader_read), &Value::Null, &etag).0, 304);
    for (tag, bytes, mime) in [(version, png_bytes, "image/png"), (dark_version, webp_bytes, "image/webp")] {
        let (status, headers, response) = exchange_raw("GET", &url(tag), Some(&reader_read), &Value::Null, "");
        assert_eq!((status, response), (200, bytes));
        assert!(headers.contains(&format!("Content-Type: {mime}")));
        assert!(headers.contains("Cache-Control: private, no-cache"));
    }
    let detail = format!("/v2/agent-management/projects/{project}");
    let mut ctx = context();
    ctx.read_management_project = |principal, project| {
        crate::agent_management::AgentManagementProvider::open_default()
            .map_err(|_| crate::agent_management::AgentManagementError::PersistenceUnavailable)?
            .read_cutex_project_for_management(principal, project, &|_: &crate::role_revision::CutexSessionId| {
                Err(crate::agent_management::AgentManagementError::PersistenceUnavailable)
            })
    };
    let read_detail = || {
        let (status, _, bytes) = exchange_with(
            ctx, "GET", &detail, Some(&reader_read), Vec::new(), "application/json", "",
        );
        (status, serde_json::from_slice::<Value>(&bytes).unwrap())
    };
    let (status, value) = read_detail();
    assert_eq!(status, 200, "{value}");
    assert_eq!(value["presentation"]["icon_picture"], *picture);
    assert_eq!(exchange("POST", PATH, Some(ROOT), &upload).0, 409);
    upload["expected_presentation_revision"] = json!(1);
    assert_eq!(exchange("POST", PATH, Some(ROOT), &upload), (200, result.clone()));
    upload["expected_authority_epoch"] = json!(0);
    assert_eq!(exchange("POST", PATH, Some(ROOT), &upload).0, 409);

    let provider = crate::agent_management::AgentManagementProvider::open_default().unwrap();
    let principal = crate::management::control_plane::HumanManagementPrincipal::authenticated();
    let change = serde_json::from_value(json!({
        "schema": "cutex/human-management-project-presentation/v1",
        "project_id": project,
        "expected_authority_epoch": 1,
        "expected_presentation_revision": 1,
        "presentation": { "display_name": "Updated by legacy client", "badge_label": "UP", "color": "blue" }
    })).unwrap();
    let updated = provider.update_project_presentation_for_management(&principal, &change).unwrap();
    assert_eq!(updated.extra["icon_picture"], *picture);
    upload["expected_authority_epoch"] = json!(1);
    upload["expected_presentation_revision"] = json!(2);
    upload["picture"] = Value::Null;
    upload["icon"] = json!({ "kind": "text", "value": "NP" });
    let (status, clear) = exchange("POST", PATH, Some(ROOT), &upload);
    assert_eq!(status, 200, "{clear}");
    assert_eq!(clear["presentation_revision"], 3);
    assert!(clear["icon_picture"].is_null());
    assert_eq!(exchange_raw("GET", &url(version), Some(&reader_read), &Value::Null, &etag).0, 404);
    let (status, value) = read_detail();
    assert_eq!(status, 200, "{value}");
    assert_eq!(value["presentation"]["icon"], upload["icon"]);
    sweep(&dir).unwrap();
    assert!(!dir.join(version).exists());
    assert!(!dir.join(dark_version).exists());
}

#[test]
fn session_avatar_picture_reads_respect_session_scope_and_owner_write() {
    use std::io::Cursor;
    const ID: &str = "cutex.00000000-0000-0000-0000-0000000000a7";
    const PATH: &str = "/v2/sessions/cutex.00000000-0000-0000-0000-0000000000a7/avatar";

    let _home_lock = crate::config::paths::test_home_env_lock();
    let instance = PrivateInstance::new();
    let mut buffer = Cursor::new(Vec::new());
    image::DynamicImage::new_rgba8(32, 32).write_to(&mut buffer, image::ImageFormat::Png).unwrap();
    let bytes = buffer.into_inner();
    let version = {
        use sha2::{Digest, Sha256};
        format!("{:x}", Sha256::digest(&bytes))
    };
    let mut record = crate::session::model::CutexSessionRecord::new(
        ID.into(), None, crate::platform::host::current_host_name(),
        instance.root.to_string_lossy().into_owned(), None,
    ).unwrap();
    record.agent_enabled = true;
    record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
    record.avatar_picture_sha256 = Some(version.clone());
    let mut sessions = crate::session::model::CutexSessionStore::default();
    sessions.sessions.insert(ID.into(), record);
    let path = crate::config::paths::config_dir().unwrap().join(crate::management::v2::session_avatars::DIR).join(&version);
    crate::config::atomic::write_private_bytes_atomic(&path, &bytes).unwrap();
    crate::session::store::save_cutex_session_store(&sessions).unwrap();

    let users = UserStore::open_default().unwrap();
    let tokens = ClientTokenStore::open_default().unwrap();
    let issue = |name: &str, grant| {
        let user = users.create_user(name, None, grant, "root").unwrap();
        let token = tokens.issue(name).unwrap();
        users.bind_token(&token.token_id, Some(&user.id), "root").unwrap();
        token.token
    };
    let reader = issue("Picture reader", Grant { standalone_agents: [ID.into()].into(), ..Grant::default() });
    let outsider = issue("Outside picture", Grant::default());
    assert_eq!(exchange("GET", PATH, None, &Value::Null).0, 401);
    assert_eq!(exchange("PUT", PATH, None, &Value::Null).0, 401);
    assert_eq!(exchange("GET", PATH, Some(&outsider), &Value::Null).0, 404);
    assert_eq!(exchange("PUT", PATH, Some(&reader), &Value::Null).0, 403);
    let path = format!("{PATH}?version={version}");
    crate::management::v2::schema_export::assert_valid("sessions", "avatar", &json!({
        "kind":"picture", "value":version, "version":version,
    }));
    let (status, headers, result) = exchange_raw("GET", &path, Some(&reader), &Value::Null, "");
    assert_eq!((status, result), (200, bytes));
    assert!(headers.contains(&format!("ETag: \"{version}\"")));
    assert!(headers.contains("Content-Type: image/png"));
    let (status, _, result) = exchange_raw("GET", &path, Some(&reader), &Value::Null,
        &format!("If-None-Match: \"{version}\"\r\n"));
    assert_eq!((status, result), (304, Vec::new()));
    assert_eq!(exchange_raw("GET", &path, Some(&reader), &Value::Null, "If-None-Match: *\r\n").0, 304);
    assert_eq!(exchange("GET", &format!("{PATH}?version={}", "0".repeat(64)), Some(ROOT), &Value::Null).0, 404);

    let ctx = p2_context();
    let read_session = |headers: &str| {
        let (status, _, body) = exchange_with(ctx, "GET", &format!("/v2/sessions/{ID}"),
            Some(&reader), vec![], "application/json", headers);
        let value: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(status, 200, "{value}");
        value
    };
    let legacy = read_session("");
    assert_eq!(legacy["avatar"], Value::Null);
    assert!(legacy.get("avatarPicture").is_none());
    let capable = read_session("X-Cutex-Session-Avatar-Pictures: 1\r\n");
    assert_eq!(capable["avatar"]["version"], version);
    assert_eq!(capable.get("avatarFallback"), Some(&Value::Null));
}

#[test]
fn owner_fork_and_revert_refuse_unavailable_obligations_for_an_imported_native_session() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let instance = PrivateInstance::new();
    let id = "cutex.00000000-0000-0000-0000-0000000000f1";
    let mut record = crate::session::model::CutexSessionRecord::new(id.into(),
        Some("imported-native-thread".into()), crate::platform::host::current_host_name(),
        instance.root.to_string_lossy().into_owned(), None).unwrap();
    record.agent_enabled = false;
    record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
    let mut sessions = crate::session::model::CutexSessionStore::default();
    sessions.sessions.insert(id.into(), record);
    crate::session::store::save_cutex_session_store(&sessions).unwrap();
    for (method, params) in [("cutex/session/fork", json!({})),
        ("cutex/session/history/revert", json!({"beforeTurnId":"turn-1"}))] {
        let path = format!("/v2/sessions/{id}/cutex/requests");
        let body = json!({"requestId":format!("gate-{}",uuid::Uuid::new_v4()),"method":method,"params":params});
        // Both mutation callbacks panic: the gate must fail before native IO.
        let (status, _, bytes) = crate::asks::lifecycle::with_unavailable_store(||
            exchange_with(p2_context(), "POST", &path, Some(ROOT), body.to_string().into_bytes(), "application/json", ""));
        let result: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(status, 503, "{method}: {result}");
        assert_eq!(result["error"]["code"], "persistence_unavailable");
        assert_eq!(result["error"]["retryable"], true);
        assert!(result["error"]["message"].as_str().unwrap().contains("ask store is unavailable"));
        assert_eq!(result["error"]["details"]["store"], "asks");
    }
}

#[test]
fn interaction_history_http_reads_submitted_replies_after_disconnect_with_session_scope() {
    use crate::app_server::manager::AppServerManagedRuntimeStatus;
    use crate::management::server::ManagementNativeForwardError;
    use crate::management::v2::server_requests::{clear_session, record_request, resolve_request};

    const SESSION: &str = "cutex.interaction-history";
    const HISTORY: &str = "/v2/sessions/cutex.interaction-history/history/interactions";
    const RESPOND: &str = "/v2/sessions/cutex.interaction-history/app-server/server-request-responses";
    let _home_lock = crate::config::paths::test_home_env_lock();
    let instance = PrivateInstance::new();
    let mut record = crate::session::model::CutexSessionRecord::new(
        SESSION.into(), Some("interaction-thread".into()), crate::platform::host::current_host_name(),
        instance.root.to_string_lossy().into_owned(), None,
    ).unwrap();
    record.runtime_generation = 7;
    record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
    let mut sessions = crate::session::model::CutexSessionStore::default();
    sessions.sessions.insert(SESSION.into(), record);
    crate::session::store::save_cutex_session_store(&sessions).unwrap();

    let users = UserStore::open_default().unwrap();
    let tokens = ClientTokenStore::open_default().unwrap();
    let user = users.create_user("History reader", None, Grant {
        standalone_agents: [SESSION.into()].into(), send: true, ..Grant::default()
    }, "root").unwrap();
    let token = tokens.issue("history-reader").unwrap();
    users.bind_token(&token.token_id, Some(&user.id), "root").unwrap();
    let outsider = users.create_user("Outside history", None, Grant::default(), "root").unwrap();
    let outsider_token = tokens.issue("outside-history").unwrap();
    users.bind_token(&outsider_token.token_id, Some(&outsider.id), "root").unwrap();

    let mut ctx = p2_context();
    ctx.load_runtime_status = |session| Ok((session == SESSION).then(|| AppServerManagedRuntimeStatus {
        background_work: None,
        claude_diagnostics: None,
        cutex_session_id: SESSION.into(),
        thread_id: "interaction-thread".into(),
        runtime_generation: 7,
        connected: true,
        active_turn_id: Some("question-turn".into()),
        active_turn_observed_at: None,
        thread_status: None,
        thread_status_observed_at: None,
        thread_settings: None,
        thread_settings_source: None,
        thread_settings_complete: false,
        thread_settings_observed_at: None,
        runtime_workspace_roots: None,
        instruction_sources: None,
        resume_snapshot_observed_at: None,
        work: Default::default(),
        event_method_counts: Default::default(),
        same_service_context_v1: false,
        initialized_user_agent: None,
        last_event_at: None,
        last_error: None,
    }));
    ctx.respond_native_server_request = |session, generation, reply| {
        assert_eq!((session, generation), (SESSION, 7));
        match reply["id"].as_str() {
            Some("failed") => Err(ManagementNativeForwardError::BeforeForward("fixture".into())),
            Some("uncertain") => Err(ManagementNativeForwardError::OutcomeUnknown("fixture".into())),
            Some("1") => {
                // A disconnect can clear the claim before the writer returns.
                clear_session(session).unwrap();
                Ok(())
            }
            _ => {
                // Resolution may arrive before the Management write returns.
                assert!(resolve_request(session, generation, &reply["id"]).unwrap());
                Ok(())
            }
        }
    };
    let post = |token: &str, body: Value| {
        exchange_with(ctx, "POST", RESPOND, Some(token), body.to_string().into_bytes(), "application/json",
            "If-Match: \"cutex-runtime-generation:7\"\r\n").0
    };
    let question = json!({"id":1,"method":"item/tool/requestUserInput","params":{
        "turnId":"question-turn","questions":[{"id":"q","question":"Which?","options":null},
            {"id":"secret","question":"Private input","isSecret":true,"options":null}] }});
    record_request(SESSION, 7, question.clone()).unwrap();
    let answer = json!({"responseId":"question-reply","native":{"message":{"id":1,"result":{"answers":{
        "q":{"answers":["Windows"]},"secret":{"answers":["fixture-password"]}}}}}});
    assert_eq!(post(&token.token, answer.clone()), 200);
    assert_eq!(post(ROOT, answer), 200, "a retry must keep the original answerer");

    for (id, status) in [("1", 200), ("failed", 502), ("uncertain", 409), ("cancelled", 200), ("abandoned", 0)] {
        record_request(SESSION, 7, json!({"id":id,"method":"item/commandExecution/requestApproval","params":{
            "turnId":"approval-turn","command":"git status","reason":"Inspect worktree"}})).unwrap();
        if id == "abandoned" {
            assert!(resolve_request(SESSION, 7, &json!(id)).unwrap());
            continue;
        }
        let reply = if id == "cancelled" {
            json!({"id":id,"error":{"code":-32800,"message":"cancelled"}})
        } else {
            json!({"id":id,"result":{"decision":"decline"}})
        };
        assert_eq!(post(ROOT, json!({"responseId":id,"native":{"message":reply}})), status);
    }
    clear_session(SESSION).unwrap();

    // The offline context has a registry but panics if asked for native history.
    let get = |path: &str, token: Option<&str>| {
        let (status, _, bytes) = exchange_with(p2_context(), "GET", path, token, vec![], "application/json", "");
        (status, serde_json::from_slice::<Value>(&bytes).unwrap_or_default())
    };
    REMOTE.with(|remote| remote.set(true));
    let unauthenticated = get(HISTORY, None);
    REMOTE.with(|remote| remote.set(false));
    assert_eq!(unauthenticated.0, 401);
    let (status, first) = get(&format!("{HISTORY}?limit=1"), Some(&token.token));
    assert_eq!(status, 200, "{first}");
    assert_eq!(first["contractVersion"], 2);
    assert_eq!(first["interactions"][0]["native"]["id"], "1");
    assert_eq!(first["interactions"][0]["result"], json!({"decision":"decline"}));
    assert_eq!(first["interactions"][0]["actor"], json!({"kind":"owner"}));
    let cursor = first["nextCursor"].as_str().unwrap();
    let (_, older) = get(&format!("{HISTORY}?limit=1&cursor={cursor}"), Some(ROOT));
    assert_eq!(older["interactions"][0]["native"], question);
    assert_eq!(older["interactions"][0]["actor"], json!({"kind":"user","userId":user.id,"name":"History reader"}));
    assert_eq!(older["interactions"][0]["result"], json!({"answers":{"q":{"answers":["Windows"]}}}));
    assert_eq!(older["interactions"][0]["redactedQuestionIds"], json!(["secret"]));
    assert!(chrono::DateTime::parse_from_rfc3339(older["interactions"][0]["answeredAt"].as_str().unwrap()).is_ok());
    assert!(older["nextCursor"].is_null());
    let (_, turn) = get(&format!("{HISTORY}?turnIds=%5B%22question-turn%22%2C%22a-different-turn%22%5D"), Some(ROOT));
    assert_eq!(turn["interactions"], older["interactions"]);
    assert_eq!(get(&format!("{HISTORY}?cursor=broken"), Some(ROOT)).0, 400);
    assert_eq!(get("/v2/sessions/cutex.missing/history/interactions", Some(ROOT)).0, 404);
    let (status, denied) = get(HISTORY, Some(&outsider_token.token));
    assert_eq!(status, 404, "{denied}");
    assert!(denied.get("interactions").is_none());
    crate::management::v2::interaction_history::forget_deleted_session(SESSION).unwrap();
    let (_, empty) = get(HISTORY, Some(ROOT));
    assert_eq!(empty["interactions"], json!([]));
    assert!(empty["nextCursor"].is_null());
}

#[test]
fn queue_steer_http_releases_lane_without_releasing_the_request_claim() {
    use crate::management::v2::user_input::{
        parse_user_input_submit_params, session_input_lock, user_input_repository,
        UserInputDisposition, UserInputSubmitExecution,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Instant;

    const SESSION: &str = "cutex.steer-http-retry";
    static ATTEMPTS: AtomicUsize = AtomicUsize::new(0);
    static ACCEPTED: AtomicUsize = AtomicUsize::new(0);
    ATTEMPTS.store(0, Ordering::SeqCst);
    ACCEPTED.store(0, Ordering::SeqCst);
    let _home_lock = crate::config::paths::test_home_env_lock();
    let instance = PrivateInstance::new();
    let thread = uuid::Uuid::new_v4().to_string();
    let mut sessions = crate::session::model::CutexSessionStore::default();
    let mut record = crate::session::model::CutexSessionRecord::new(
        SESSION.into(), Some(thread.clone()), crate::platform::host::current_host_name(),
        instance.root.to_string_lossy().into_owned(), None,
    ).unwrap();
    record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
    sessions.sessions.insert(SESSION.into(), record);
    crate::session::store::save_cutex_session_store(&sessions).unwrap();
    let queue = user_input_repository().unwrap();
    let params = parse_user_input_submit_params(&json!({
        "clientUserMessageId":"steer-input", "origin":{"kind":"other","clientId":"private-test"},
        "strategy":"queue", "input":[{"type":"text","text":"steer once"}],
    })).unwrap();
    queue.enqueue(SESSION, &thread, "enqueue", &params).unwrap();
    let item = queue.list(SESSION).unwrap().1.remove(0);
    let path = format!("/v2/sessions/{SESSION}/cutex/requests");
    let body = json!({"requestId":"steer-request","method":"cutex/userInput/queue/steer","params":{
        "queueId":item.queue_id,"expectedRevision":item.revision,"expectedTurnId":"turn-1","ifIdle":"fail",
    }}).to_string().into_bytes();
    let mut context = p2_context();
    context.steer_user_input_queue = |command, start_if_idle, _| {
        assert_eq!(command.params.client_user_message_id, "steer-input");
        assert_eq!(command.params.expected_turn_id.as_deref(), Some("turn-1"));
        assert!(!start_if_idle);
        if ATTEMPTS.fetch_add(1, Ordering::SeqCst) == 0 {
            let lane = session_input_lock(SESSION).unwrap();
            let deadline = Instant::now() + Duration::from_secs(5);
            while lane.snapshot().unwrap().waiting == 0 {
                assert!(Instant::now() < deadline, "duplicate HTTP request never reached the lane");
                std::thread::sleep(Duration::from_millis(1));
            }
            return Err(crate::management::v2::queue_order::steer_unavailable("admissionBusy"));
        }
        ACCEPTED.fetch_add(1, Ordering::SeqCst);
        Ok(UserInputSubmitExecution {
            disposition: UserInputDisposition::Steered, app_server_accepted: true,
            native_request_id: Some(json!("native-1")), native_method: Some("turn/steer".into()),
            turn_id: Some("turn-1".into()), queue: None, queue_paused: false,
            passive_notes: None, join_refusal: None, queued_reason: None,
        })
    };

    let post = || exchange_with(context, "POST", &path, Some(ROOT), body.clone(), "application/json", "");
    let selection = instance::selected().unwrap();
    let (status, accepted) = std::thread::scope(|scope| {
        let first = scope.spawn(|| {
            let _selection = instance::scoped_test_selection(selection.clone());
            post()
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        while ATTEMPTS.load(Ordering::SeqCst) == 0 {
            if first.is_finished() {
                let (status, _, response) = first.join().unwrap();
                panic!("original HTTP request exited before steer: {status} {}", String::from_utf8_lossy(&response));
            }
            assert!(Instant::now() < deadline, "original HTTP request never reached steer");
            std::thread::sleep(Duration::from_millis(1));
        }
        let retry_started = Instant::now();
        let (status, _, duplicate) = post();
        assert_eq!(status, 202, "{}", String::from_utf8_lossy(&duplicate));
        let duplicate: Value = serde_json::from_slice(&duplicate).unwrap();
        assert_eq!(duplicate["error"]["code"], "request_in_progress");
        let (status, _, response) = first.join().unwrap();
        assert!(retry_started.elapsed() < Duration::from_secs(2), "steer exhausted its retry window");
        (status, response)
    });
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&accepted));
    let (_, _, replay) = post();
    assert_eq!(serde_json::from_slice::<Value>(&accepted).unwrap(), serde_json::from_slice::<Value>(&replay).unwrap());
    assert_eq!(ATTEMPTS.load(Ordering::SeqCst), 2);
    assert_eq!(ACCEPTED.load(Ordering::SeqCst), 1);
    assert!(queue.list(SESSION).unwrap().1.is_empty());
}

#[test]
fn scoped_offline_submit_http_never_receives_owner_runtime_review_authority() {
    use std::sync::atomic::{AtomicUsize,Ordering};
    static OWNER_STARTS:AtomicUsize=AtomicUsize::new(0);
    static SCOPED_STARTS:AtomicUsize=AtomicUsize::new(0);
    let _home_lock=crate::config::paths::test_home_env_lock();let instance=PrivateInstance::new();
    let ids=["cutex.offline-http-owner","cutex.offline-http-scoped"];
    let mut sessions=crate::session::model::CutexSessionStore::default();
    for sid in ids {
        let mut record=crate::session::model::CutexSessionRecord::new(sid.into(),Some(uuid::Uuid::new_v4().to_string()),
            crate::platform::host::current_host_name(),instance.root.to_string_lossy().into_owned(),None).unwrap();
        record.registration_class=crate::agent_bus::model::AgentRegistrationClass::Persistent;
        sessions.sessions.insert(sid.into(),record);
    }
    crate::session::store::save_cutex_session_store(&sessions).unwrap();
    let users=UserStore::open_default().unwrap();let tokens=ClientTokenStore::open_default().unwrap();
    let user=users.create_user("Offline sender",None,Grant{standalone_agents:ids.iter().map(|id|(*id).into()).collect(),send:true,..Grant::default()},"root").unwrap();
    let token=tokens.issue_scoped("offline-sender",crate::management::client_tokens::DeviceScope::Chat).unwrap();
    users.bind_token(&token.token_id,Some(&user.id),"root").unwrap();
    OWNER_STARTS.store(0,Ordering::SeqCst);SCOPED_STARTS.store(0,Ordering::SeqCst);
    let mut ctx=p2_context();
    ctx.handle_user_input=|command|{
        use crate::management::v2::user_input::{self,QueueEnqueueDecision,UserInputSubmitExecution,UserInputDisposition};
        let decision=user_input::user_input_repository().unwrap().enqueue(&command.cutex_session_id,&command.thread_id,
            &command.management_request_id,&command.params).unwrap();
        let queue=match decision {QueueEnqueueDecision::Queued(item)|QueueEnqueueDecision::Deduplicated(item)=>item,
            _=>panic!("private input identity unexpectedly conflicted")};
        Ok(UserInputSubmitExecution{disposition:UserInputDisposition::Queued,app_server_accepted:false,
            native_request_id:None,native_method:None,turn_id:None,queue:Some(queue),queue_paused: false, passive_notes: None,join_refusal:None,queued_reason:None})
    };
    ctx.online_session=|owner,_,_|{
        if owner.is_some(){OWNER_STARTS.fetch_add(1,Ordering::SeqCst);}else{SCOPED_STARTS.fetch_add(1,Ordering::SeqCst);}
        Err(crate::management::v2::user_input::UserInputExecutionError{stage:"route".into(),code:"fixture_no_runtime_effect".into(),
            message:"record authority only; no runtime launched".into(),retryable:false,outcome_unknown:false,details:json!({})})
    };
    let intake = OwnerIngressFixture::enter();
    for (n,bearer) in [ROOT,token.token.as_str()].into_iter().enumerate() {
        let sid=ids[n];
        let body=json!({"requestId":format!("offline-http-{n}"),"method":"cutex/userInput/submit","params":{
            "clientUserMessageId":format!("offline-input-{n}"),"origin":{"kind":"other","clientId":"private-test"},
            "strategy":"auto","startIfOffline":true,"input":[{"type":"text","text":"private fixture"}]}});
        let(status,_,bytes)=exchange_with(ctx,"POST",&format!("/v2/sessions/{sid}/cutex/requests"),Some(bearer),
            body.to_string().into_bytes(),"application/json","");
        assert_eq!(status,200,"{}",String::from_utf8_lossy(&bytes));
        if n == 0 {
            let row = intake.dispatch(ctx, sid, "offline-input-0", &serde_json::from_slice(&bytes).unwrap());
            assert_eq!(row["outcome"]["disposition"], "queued", "{row}");
        }
        let deadline=std::time::Instant::now()+Duration::from_secs(5);
        while !matches!(super::super::super::offline_submit::start_outcome(sid),Some(super::super::super::offline_submit::StartOutcome::Failed{..})) {
            assert!(std::time::Instant::now()<deadline,"background authority callback did not settle");std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(OWNER_STARTS.load(Ordering::SeqCst),1,"scoped request inherited an owner-only runtime review proof");
        assert_eq!(SCOPED_STARTS.load(Ordering::SeqCst),n);
    }
    // A scoped offline steer must not acquire the owner-only automatic
    // review/run path either. Keeping the item queued is safe when no live
    // runtime can be reconnected.
    let _ledger=crate::management::v2::input_ledger::pin_enabled(Some(true));
    ctx.steer_user_input_queue=|_,_,_|Err(crate::management::v2::user_input::UserInputExecutionError{
        stage:"route".into(),code:"session_offline".into(),message:"private offline fixture".into(),
        retryable:true,outcome_unknown:false,details:json!({})});
    let sid=ids[1];let queue=crate::management::v2::user_input::user_input_repository().unwrap();
    let item=queue.list(sid).unwrap().1.remove(0);
    let body=json!({"requestId":"scoped-offline-steer","method":"cutex/userInput/queue/steer","params":{
        "queueId":item.queue_id,"expectedRevision":item.revision,"ifIdle":"start"}});
    let(status,_,bytes)=exchange_with(ctx,"POST",&format!("/v2/sessions/{sid}/cutex/requests"),Some(&token.token),
        body.to_string().into_bytes(),"application/json","");
    let response:Value=serde_json::from_slice(&bytes).unwrap();assert_ne!(status,200,"{response}");
    assert_eq!(response["error"]["code"],"session_offline");
    assert_ne!(response["error"]["details"]["runtimeStarting"],true);
    assert_eq!(OWNER_STARTS.load(Ordering::SeqCst),1);
    assert_eq!(SCOPED_STARTS.load(Ordering::SeqCst),1);
    assert_eq!(queue.list(sid).unwrap().1.len(),1);
}

#[test]
fn scoped_stop_http_provenance_survives_client_token_bearer_normalization() {
    use crate::management::client_tokens::DeviceScope;
    let _home_lock=crate::config::paths::test_home_env_lock();
    let instance=PrivateInstance::new();
    let sid="cutex.stop-http-principal";
    let mut sessions=crate::session::model::CutexSessionStore::default();
    let mut record=crate::session::model::CutexSessionRecord::new(sid.into(),None,
        crate::platform::host::current_host_name(),instance.root.to_string_lossy().into_owned(),None).unwrap();
    record.registration_class=crate::agent_bus::model::AgentRegistrationClass::Persistent;
    record.exposed_to_backend=false;
    sessions.sessions.insert(sid.into(),record);
    crate::session::store::save_cutex_session_store(&sessions).unwrap();
    let users=UserStore::open_default().unwrap();let tokens=ClientTokenStore::open_default().unwrap();
    let sender=users.create_user("Scoped Stop sender",None,Grant{standalone_agents:vec![sid.into()],send:true,..Grant::default()},"root").unwrap();
    let chat=tokens.issue_scoped("scoped-stop-chat",DeviceScope::Chat).unwrap();
    let full=tokens.issue("scoped-stop-full-device").unwrap();
    let owner=tokens.issue_scoped("owner-stop-chat",DeviceScope::Chat).unwrap();
    for token in [&chat,&full] {users.bind_token(&token.token_id,Some(&sender.id),"root").unwrap();}
    users.bind_token(&owner.token_id,Some(OWNER),"root").unwrap();
    let store=crate::asks::store::AskStore::open_default().unwrap();
    // Alternate owner/scoped requests on one session: the scoped request
    // must revoke an earlier owner's proof, including on a full device.
    for (index,(bearer,is_owner)) in [(ROOT,true),(chat.token.as_str(),false),
        (owner.token.as_str(),true),(full.token.as_str(),false)].into_iter().enumerate() {
        let (status,_,bytes)=exchange_with(p2_context(),"GET","/v2/capabilities",Some(bearer),vec![],"application/json","");
        let capabilities:Value=serde_json::from_slice(&bytes).unwrap();assert_eq!(status,200,"{capabilities}");
        assert_eq!(capabilities["user"]["isOwner"],is_owner);
        let body=json!({"requestId":format!("stop-principal-{index}"),"method":"cutex/turn/stop","params":{}});
        let (status,_,bytes)=exchange_with(p2_context(),"POST",&format!("/v2/sessions/{sid}/cutex/requests"),
            Some(bearer),body.to_string().into_bytes(),"application/json","");
        let response:Value=serde_json::from_slice(&bytes).unwrap();assert_eq!(status,200,"{response}");
        let state=store.snapshot().unwrap();let pause=&state.pauses[sid];
        assert!(pause.stop_hold);assert_eq!(pause.stop_answer_authorized,is_owner,"{response}");
        assert_eq!(pause.origin.as_deref(),Some(crate::asks::control::ORIGIN_OWNER_STOP));
    }
}

#[test]
fn path_reapproval_requires_full_owner_and_persists_a_fresh_snapshot() {
    use crate::management::client_tokens::DeviceScope;
    use crate::session::model::{CutexSessionRecord, CutexSessionStore, SessionCreatedBy};
    let _home_lock = crate::config::paths::test_home_env_lock();
    let instance = PrivateInstance::new();
    let cwd = instance.root.join("workspace"); std::fs::create_dir_all(&cwd).unwrap();
    let mut child = CutexSessionRecord::new("cutex.reapprove".into(), None, "test".into(), cwd.to_str().unwrap().into(), None).unwrap();
    child.created_by = Some(SessionCreatedBy::Agent { cutex_session_id: crate::role_revision::CutexSessionId::new("cutex.creator").unwrap(), role: None });
    let id = child.cutex_session_id.clone();
    let mut sessions = CutexSessionStore::default(); sessions.sessions.insert(id.clone(), child);
    crate::session::store::save_cutex_session_store(&sessions).unwrap();
    let path = format!("/v2/sessions/{id}/reapprove-paths");
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::open_default().unwrap();
    for scope in [DeviceScope::Read, DeviceScope::Chat] {
        let token = tokens.issue_scoped("reapprove-narrowed", scope).unwrap();
        users.bind_token(&token.token_id, Some(OWNER), "root").unwrap();
        assert_eq!(exchange("POST", &path, Some(&token.token), &json!({})).0, 403);
    }
    let member = users.create_user("Reapprove member", None, Grant::default(), "root").unwrap();
    let token = tokens.issue("reapprove-member").unwrap();
    users.bind_token(&token.token_id, Some(&member.id), "root").unwrap();
    assert_eq!(exchange("POST", &path, Some(&token.token), &json!({})).0, 403);
    assert!(matches!(exchange("POST", &path, Some("ordinary-agent-bus-credential"), &json!({})).0, 401 | 403));
    // A valid ordinary Management/Agent Bus bridge bearer is insufficient,
    // even though that same bearer can read a normal bridge resource.
    const BUS: &str = "valid-agent-bus-bridge-credential";
    let bus_call = |method: &str, path: &str| exchange_with_tokens(context(), method, path, Some(BUS), b"{}".to_vec(), "application/json", "", (Some(BUS), Some(ROOT)));
    assert_eq!(bus_call("GET", "/v2/capabilities").0, 200);
    assert_eq!(bus_call("POST", &path).0, 403);
    assert!(crate::session::store::load_cutex_session_store().unwrap().sessions[&id].creator_path_snapshot.is_none());
    let (status, result) = exchange("POST", &path, Some(ROOT), &json!({}));
    assert_eq!(status, 200, "{result}");
    assert_eq!(result["cutexSessionId"], id);
    assert_eq!(result["ownerApproved"], true);
    crate::management::v2::schema_export::assert_valid("session-paths", "response", &result);
    assert_eq!(result["creatorPathSnapshot"]["owner_approved"], true);
    let saved = crate::session::store::load_cutex_session_store().unwrap().sessions[&id].clone();
    assert!(saved.creator_path_snapshot.unwrap().owner_approved);
    let owner = tokens.issue("reapprove-full-owner").unwrap();
    users.bind_token(&owner.token_id, Some(OWNER), "root").unwrap();
    assert_eq!(exchange("POST", &path, Some(&owner.token), &json!({})).0, 200);
    assert_eq!(exchange("POST", &path, Some(ROOT), &json!({"ownerApproved":true})).0, 400);
    assert_eq!(exchange("GET", &path, Some(ROOT), &json!({})).0, 405);
    let capabilities = crate::management::v2::capabilities::capabilities_resource();
    assert!(capabilities["featureList"].as_array().unwrap().iter().any(|value| value == "session-path-reapproval"));
}
#[path = "archive_api_http_tests.rs"]
mod archive_api_http_tests;
// r290 P10 (A1)
#[path = "project_action_receipts_http_tests.rs"]
mod project_action_receipts_http_tests;
#[path = "user_layout_http_tests.rs"]
mod user_layout_http_tests;

#[test]
fn media_attachments_and_pending_requests_follow_session_read_grants() {
    use crate::management::client_tokens::DeviceScope;
    let _home_lock=crate::config::paths::test_home_env_lock();
    let instance=PrivateInstance::new();
    let host=crate::platform::host::current_host_name();
    let mut sessions=crate::session::model::CutexSessionStore::default();
    for id in ["cutex.blob-a","cutex.blob-b","cutex.blob-hidden"] {
        let mut session=crate::session::model::CutexSessionRecord::new(id.into(),None,host.clone(),instance.root.to_string_lossy().into_owned(),None).unwrap();
        session.exposed_to_backend=true;
        session.registration_class=crate::agent_bus::model::AgentRegistrationClass::Persistent;
        sessions.sessions.insert(id.into(),session);
    }
    crate::session::store::save_cutex_session_store(&sessions).unwrap();
    let tokens=ClientTokenStore::open_default().unwrap();
    let users=UserStore::open_default().unwrap();
    let reader=users.create_user("Blob reader",None,Grant {standalone_agents:vec!["cutex.blob-a".into(),"cutex.blob-b".into()],..Grant::default()},"root").unwrap();
    let token=tokens.issue_scoped("blob-reader",DeviceScope::Read).unwrap();
    users.bind_token(&token.token_id,Some(&reader.id),"root").unwrap();
    let blobs=crate::management::v2::event_blobs::EventBlobStore::open_default().unwrap();
    let descriptor=blobs.put("cutex.blob-a","application/octet-stream",b"image bytes").unwrap();
    blobs.put("cutex.blob-hidden","application/octet-stream",b"image bytes").unwrap();
    let id=descriptor["blobId"].as_str().unwrap();
    let get=|session:&str,bearer:Option<&str>|exchange_with(p2_context(),"GET",&format!("/v2/sessions/{session}/blobs/{id}"),bearer,b"{}".to_vec(),"application/json","");
    let (status,_,body)=get("cutex.blob-a",Some(&token.token));
    assert_eq!(status,200,"{}",String::from_utf8_lossy(&body));
    assert_eq!(body,b"image bytes");
    assert_eq!(get("cutex.blob-a",None).0,401);
    assert_eq!(get("cutex.blob-b",Some(&token.token)).0,404,"no grant for the same hash in this visible session");
    assert_eq!(get("cutex.blob-hidden",Some(&token.token)).0,404,"hidden session stays hidden even with a blob grant");
    for (session, status) in [("cutex.blob-a",200),("cutex.blob-b",404),("cutex.blob-hidden",404)] {
        let (actual, _, bytes) = exchange_with(p2_context(),"GET",&format!("/v2/sessions/{session}/media/{id}"),Some(&token.token),vec![],"application/json","");
        assert_eq!(actual,status,"{}",String::from_utf8_lossy(&bytes));
        if status == 200 { assert_eq!(bytes,b"image bytes"); }
    }
    let png = b"\x89PNG\r\n\x1a\nimage fixture";
    let root = crate::management::v2::attachments::attachments_root().unwrap();
    let (_, attachment) = crate::management::v2::attachments::store_upload(&root,"cutex.blob-a",Some("image/png"),png,Default::default()).unwrap();
    let attachment_id = attachment["attachmentId"].as_str().unwrap();
    for bearer in [token.token.as_str(), ROOT] {
        let read_context = if bearer == ROOT { context() } else { p2_context() };
        let (status, _, bytes) = exchange_with(read_context,"GET",&format!("/v2/sessions/cutex.blob-a/attachments/{attachment_id}"),Some(bearer),vec![],"application/json","");
        assert_eq!(status,200,"{}",String::from_utf8_lossy(&bytes));
        assert_eq!(bytes,png);
        let (status, _, bytes) = exchange_with(p2_context(),"GET","/v2/sessions/cutex.blob-a/server-requests",Some(bearer),vec![],"application/json","");
        assert_eq!(status,200,"{}",String::from_utf8_lossy(&bytes));
        let body:Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["requests"],json!([])); // offline; no bootstrap/native callback
    }
    for suffix in [format!("attachments/{attachment_id}"),"server-requests".to_owned()] {
        let (status, _, _) = exchange_with(p2_context(),"GET",&format!("/v2/sessions/cutex.blob-hidden/{suffix}"),Some(&token.token),vec![],"application/json","");
        assert_eq!(status,404);
    }
}

#[test]
fn guides_preferences_dispatch_shares_owner_state_and_enforces_device_scope() {
    use crate::management::client_tokens::DeviceScope;
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::open_default().unwrap();
    let path = crate::management::v2::guides_preferences::PATH;
    let body = json!({"schema":1,"skippedThrough":"0.2.0","updatedAt":"client-time","future":true});
    assert_eq!(exchange("GET", path, None, &json!({})).0, 401);
    let member = users.create_user("Guides member", None, Grant::default(), "root").unwrap();
    let member_token = tokens.issue("guides-member").unwrap();
    users.bind_token(&member_token.token_id, Some(&member.id), "root").unwrap();
    let pending = tokens.issue("guides-pending").unwrap();
    for token in [&member_token.token, &pending.token] {
        assert_eq!(exchange("GET", path, Some(token), &json!({})).0, 403);
        assert_eq!(exchange("PUT", path, Some(token), &body).0, 403);
    }
    let default = exchange("GET", path, Some(ROOT), &json!({}));
    assert_eq!(default, (200, json!({"schema":1,"skippedThrough":null,"updatedAt":null})));
    let storage = crate::config::paths::runtime_dir().unwrap().join("users/guides-preferences-v1.json");
    assert!(!storage.exists());
    for scope in [DeviceScope::Read, DeviceScope::Chat] {
        let narrowed = tokens.issue_scoped("guides-narrowed", scope).unwrap();
        users.bind_token(&narrowed.token_id, Some(OWNER), "root").unwrap();
        assert_eq!(exchange("GET", path, Some(&narrowed.token), &json!({})).0, 200);
        assert_eq!(exchange("PUT", path, Some(&narrowed.token), &body).0, 403);
    }
    let (paired, _) = tokens.issue_device("guides-owner", "Synthetic desktop", "other").unwrap();
    users.bind_token(&paired.token_id, Some(OWNER), "root").unwrap();
    REMOTE.with(|remote| remote.set(true));
    let saved = exchange("PUT", path, Some(&paired.token), &body);
    REMOTE.with(|remote| remote.set(false));
    assert_eq!(saved.0, 200, "{saved:?}");
    assert_eq!(saved.1["skippedThrough"], "0.2.0");
    assert_ne!(saved.1["updatedAt"], "client-time");
    assert_eq!(exchange("GET", path, Some(ROOT), &json!({})), saved);
    assert_eq!(exchange("PUT", path, Some(ROOT), &json!({"schema":2,"skippedThrough":null})).0, 400);
    let reset = exchange("PUT", path, Some(ROOT), &json!({"schema":1,"skippedThrough":null}));
    assert_eq!(reset.0, 200);
    assert!(reset.1["skippedThrough"].is_null());
    assert!(reset.1["updatedAt"].is_string());
    assert!(storage.exists());
}

#[test]
fn feature_profiles_http_is_owner_only_and_never_projects_credentials() {
    use crate::management::v2::{feature_profiles, schema_export::assert_valid};

    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let users = UserStore::open_default().unwrap();
    let tokens = ClientTokenStore::open_default().unwrap();
    let member = users.create_user("Feature Profile member", None, Grant::default(), "root").unwrap();
    let member_token = tokens.issue("feature-profile-member").unwrap();
    users.bind_token(&member_token.token_id, Some(&member.id), "root").unwrap();
    let path = feature_profiles::PATH;
    let create = json!({
        "name":"Rewrite provider", "protocol":"openaiResponses", "baseUrl":"http://127.0.0.1:9/v1",
        "model":"rewrite-fixture", "quotaType":"balance", "apiKey":"synthetic-fixture-key"
    });
    assert_valid("feature-profiles", "create", &create);
    assert_eq!(exchange("POST", path, None, &create).0, 401);
    assert_eq!(exchange("POST", path, Some(&member_token.token), &create).0, 403);
    let (status, created) = exchange("POST", path, Some(ROOT), &create);
    assert_eq!(status, 201, "{created}");
    assert_valid("feature-profiles", "detail", &created);
    assert!(!created.to_string().contains("synthetic-fixture-key"));
    let id = created["profile"]["id"].as_str().unwrap();
    let item = format!("{path}/{id}");
    assert_eq!(exchange("GET", &item, Some(&member_token.token), &json!({})).0, 403);
    let narrowed = tokens.issue_scoped("feature-rewrite-read", crate::management::client_tokens::DeviceScope::Read).unwrap();
    users.bind_token(&narrowed.token_id, Some(OWNER), "root").unwrap();
    let rewrite = |route| exchange("POST", "/v2/text-rewrite", Some(&narrowed.token),
        &json!({"templateId":"prompt-enhance-v1","text":"fixture","route":route}));
    for route in [
        json!({"mode":"featureProfiles","featureProfileIds":[id]}),
        json!({"mode":"profile","profileIds":[id]}),
        json!({"mode":"agent","sessionId":"cutex.missing","fallbackFeatureProfileIds":[id]}),
        json!({"mode":"agent","sessionId":"cutex.missing","fallbackProfileIds":[id]}),
    ] {
        let (status, error) = rewrite(route);
        assert_eq!((status,code(&error)), (403,"device_scope_denied"), "{error}");
    }
    let (status, error) = exchange("POST", "/v2/text-rewrite", Some(ROOT), &json!({
        "templateId":"prompt-enhance-v1", "text":"fixture",
        "route":{"mode":"agent","sessionId":"cutex.missing"},
    }));
    assert_eq!((status,code(&error)), (422,"invalid_rewrite_route"), "{error}");

    let (status, listed) = exchange("GET", path, Some(ROOT), &json!({}));
    assert_eq!(status, 200, "{listed}");
    assert_valid("feature-profiles", "list", &listed);
    assert_eq!(listed["profiles"], json!([created["profile"]]));
    let (status, ordinary) = exchange("GET", "/v2/profiles", Some(ROOT), &json!({}));
    assert_eq!(status, 200, "{ordinary}");
    assert!(!ordinary.to_string().contains(id));
    assert!(!ordinary.to_string().contains("Rewrite provider"));
    let capability = exchange("GET", "/v2/capabilities", Some(ROOT), &json!({})).1;
    assert_eq!(capability["features"]["featureProfiles"], true);
    assert_eq!(capability["features"]["featureProfileTestV1"], true);
    let test_path = feature_profiles::TEST_PATH;
    let saved = json!({"profileId":id});
    assert_eq!(exchange("POST", test_path, None, &saved).0, 401);
    assert_eq!(exchange("POST", test_path, Some(&member_token.token), &saved).0, 403);
    assert_eq!(exchange("POST", test_path, Some(&narrowed.token), &saved).0, 403);
    assert_eq!(exchange("GET", test_path, Some(ROOT), &json!({})).0, 405);
    let mixed = json!({"profileId":id, "draft":{"apiKey":"synthetic-invalid-key"}});
    let (status, error) = exchange("POST", test_path, Some(ROOT), &mixed);
    assert_eq!(status, 400, "{error}");
    assert!(!error.to_string().contains("synthetic-invalid-key"));
    let draft = json!({"draft":{
        "protocol":"openaiResponses", "baseUrl":"http://example.invalid/v1",
        "model":"fixture", "apiKey":"synthetic-invalid-key"
    }});
    let (status, tested) = exchange("POST", test_path, Some(ROOT), &draft);
    assert_eq!(status, 200, "{tested}");
    assert_eq!(tested["error"]["class"], "badEndpoint");
    assert_valid("feature-profiles", "testResult", &tested);
    assert!(!tested.to_string().contains("synthetic-invalid-key"));


    let (status, patched) = exchange("PATCH", &item, Some(ROOT), &json!({"quotaType":"periodicAllowance"}));
    assert_eq!(status, 200, "{patched}");
    assert_eq!(patched["profile"]["quotaType"], "periodicAllowance");
    let recorded = feature_profiles::provider(id).unwrap().unwrap();
    assert_eq!(recorded.key, crate::profiles::stored_keys::SecretKey::new("synthetic-fixture-key").unwrap());
    assert_eq!(exchange("PATCH", &item, Some(ROOT), &json!({"apiKey":null})).0, 400);
    let (status, _) = exchange("PATCH", &item, Some(ROOT), &json!({"apiKey":"synthetic-replacement"}));
    assert_eq!(status, 200);
    let recorded = feature_profiles::provider(id).unwrap().unwrap();
    assert_eq!(recorded.key, crate::profiles::stored_keys::SecretKey::new("synthetic-replacement").unwrap());

    let (status, deleted) = exchange("DELETE", &item, Some(ROOT), &json!({}));
    assert_eq!(status, 200, "{deleted}");
    assert_valid("feature-profiles", "deleted", &deleted);
    assert_eq!(exchange("GET", &item, Some(ROOT), &json!({})).0, 404);
    assert!(feature_profiles::provider(id).unwrap().is_none());
    assert_eq!(exchange("POST", test_path, Some(ROOT), &saved).0, 404);
}

#[test]
fn structured_text_rewrite_templates_are_full_owner_configuration() {
    use crate::management::v2::schema_export::assert_valid;

    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let users = UserStore::open_default().unwrap();
    let tokens = ClientTokenStore::open_default().unwrap();
    let narrowed = tokens.issue_scoped("rewrite-read", crate::management::client_tokens::DeviceScope::Read).unwrap();
    users.bind_token(&narrowed.token_id, Some(OWNER), "root").unwrap();
    let path = "/v2/text-rewrite/templates";
    let global = "/v2/text-rewrite/route";
    let correction = "/v2/text-rewrite/templates/grammar-correction-v1";
    assert_eq!(exchange("GET", path, None, &json!({})).0, 401);
    assert_eq!(exchange("GET", path, Some(&narrowed.token), &json!({})).0, 403);
    assert_eq!(exchange("GET", global, None, &json!({})).0, 401);
    assert_eq!(exchange("PATCH", global, Some(&narrowed.token), &json!({})).0, 403);
    let (status, global_view) = exchange("GET", global, Some(ROOT), &json!({}));
    assert_eq!(status, 200);
    assert_valid("text-rewrite-v2", "globalRoute", &global_view);
    let (status, default) = exchange("GET", path, Some(ROOT), &json!({}));
    assert_eq!(status, 200, "{default}");
    assert_valid("text-rewrite-v2", "templates", &default);
    assert_eq!(default["templates"].as_array().unwrap().len(), 1);
    let built_in = &default["templates"][0];
    assert_eq!(built_in["id"], "grammar-correction-v1");
    assert_eq!(built_in["builtIn"], true);
    assert_eq!(built_in["kind"], "correction");
    assert_eq!(built_in["name"], "语法纠错");
    assert_eq!(built_in["route"], json!({"mode":"agent","model":null,"fallback":[]}));
    let prompt = built_in["prompt"].as_str().unwrap();
    for requirement in ["Never translate", "smallest necessary edits", "Leave protected spans unchanged"] {
        assert!(prompt.contains(requirement), "{requirement}");
    }

    let route = json!({"mode":"agent","model":"strong-model","fallback":[]});
    assert_valid("text-rewrite-v2", "globalRoutePatch", &json!({"route":route}));
    assert_eq!(exchange("PATCH", correction, Some(ROOT), &json!({"prompt":"no"})).0, 409);
    assert_eq!(exchange("DELETE", correction, Some(ROOT), &json!({})).0, 409);
    let (status, saved) = exchange("PATCH", correction, Some(ROOT), &json!({"route":route}));
    assert_eq!(status, 200, "{saved}");
    assert_eq!(saved["template"]["route"], route);
    let (_, reset) = exchange("PATCH", correction, Some(ROOT), &json!({"route":null}));
    assert!(reset["template"]["route"]["model"].is_null());

    let create = json!({"kind":"correction","name":"French","prompt":"Fix grammar only","route":{"mode":"agent"}});
    assert_valid("text-rewrite-v2", "create", &create);
    let (status, created) = exchange("POST", path, Some(ROOT), &create);
    assert_eq!(status, 201, "{created}");
    assert_valid("text-rewrite-v2", "detail", &created);
    let id = created["template"]["id"].as_str().unwrap();
    let item = format!("{path}/{id}");
    let (status, renamed) = exchange("PATCH", &item, Some(ROOT), &json!({"name":"French practice"}));
    assert_eq!(status, 200, "{renamed}");
    let (_, list) = exchange("GET", path, Some(ROOT), &json!({}));
    assert_eq!(list["templates"][1]["name"], "French practice");
    let (status, deleted) = exchange("DELETE", &item, Some(ROOT), &json!({}));
    assert_eq!(status, 200, "{deleted}");
    assert_valid("text-rewrite-v2", "deleted", &deleted);

    let request = json!({"templateId":id,"uiLanguage":"zh-CN","text":"fixture"});
    assert_valid("text-rewrite-v2", "request", &request);
    let (status, result) = exchange("POST", "/v2/text-rewrite/structured", Some(ROOT), &request);
    assert_eq!((status, code(&result)), (404, "rewrite_template_not_found"));
    let capability = exchange("GET", "/v2/capabilities", Some(ROOT), &json!({})).1;
    assert_eq!(capability["features"]["textRewriteV2"], true);
    assert_eq!(capability["features"]["textRewriteGlobalRoute"], true);
}

#[test]
fn feature_profiles_http_reports_control_port_refusals() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let config = crate::profiles::model::CodezConfig {
        management_port: Some(35470),
        agent_bus_port: Some(35460),
        ..Default::default()
    };
    crate::config::store::save_codez_config(&config).unwrap();

    let path = crate::management::v2::feature_profiles::PATH;
    let mut create = json!({
        "name":"Rewrite provider", "protocol":"openaiResponses",
        "baseUrl":"http://127.0.0.1:35470/v1", "model":"rewrite-fixture",
        "quotaType":"balance", "apiKey":"synthetic-fixture-key"
    });
    let (status, error) = exchange("POST", path, Some(ROOT), &create);
    assert_eq!((status, code(&error)), (400, "feature_profile_control_port"));

    create["baseUrl"] = json!("invalid URL");
    let (status, error) = exchange("POST", path, Some(ROOT), &create);
    assert_eq!((status, code(&error)), (400, "invalid_feature_profile"));

    create["baseUrl"] = json!("https://example.invalid/v1");
    let (status, created) = exchange("POST", path, Some(ROOT), &create);
    assert_eq!(status, 201, "{created}");
    let id = created["profile"]["id"].as_str().unwrap();
    let item = format!("{path}/{id}");
    let patch = json!({"baseUrl":"http://127.0.0.1:35460/v1"});
    let (status, error) = exchange("PATCH", &item, Some(ROOT), &patch);
    assert_eq!((status, code(&error)), (400, "feature_profile_control_port"));

    let (status, current) = exchange("GET", &item, Some(ROOT), &json!({}));
    assert_eq!(status, 200, "{current}");
    assert_eq!(current["profile"]["baseUrl"], create["baseUrl"]);
}

#[test]
fn feature_profiles_list_marks_damaged_files_and_keeps_create_available() {
    use crate::management::v2::{feature_profiles, schema_export::assert_valid};
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let good = feature_profiles::create_rewrite_fixture();
    let ids = ["fp-00000000-0000-4000-8000-000000000001", "fp-00000000-0000-4000-8000-000000000002"];
    let root = crate::config::paths::config_dir().unwrap().join(feature_profiles::DIR);
    std::fs::write(root.join(format!("{}.json",ids[0])), "invalid synthetic private payload").unwrap();
    std::fs::write(root.join(format!("{}.json",ids[1])), vec![b'X'; 16385]).unwrap();
    let list = || {
        let (status, value) = exchange("GET", feature_profiles::PATH, Some(ROOT), &json!({}));
        assert_eq!(status, 200, "{value}");
        assert_valid("feature-profiles", "list", &value);
        assert_eq!(value["errors"], json!([
            {"id":ids[0],"code":"invalid_feature_profile_record"},
            {"id":ids[1],"code":"invalid_feature_profile_record"},
        ]));
        assert!(!value.to_string().contains("synthetic private payload"));
        value["profiles"].as_array().unwrap().iter()
            .map(|item| item["id"].as_str().unwrap().to_owned()).collect::<Vec<_>>()
    };
    assert_eq!(list(), [good.clone()]);
    let added = feature_profiles::create_rewrite_fixture();
    let mut found = list();
    found.sort_unstable();
    let mut expected = vec![good, added];
    expected.sort_unstable();
    assert_eq!(found, expected);
}

#[test]
fn avatar_style_dispatch_enforces_owner_scope_and_publishes_only_saved_changes() {
    use crate::management::client_tokens::DeviceScope;
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::open_default().unwrap();
    let member = users.create_user("Style member", None, Grant::default(), "root").unwrap();
    let member_token = tokens.issue("style-member").unwrap();
    users.bind_token(&member_token.token_id, Some(&member.id), "root").unwrap();
    let (status, created) = exchange("POST", "/v2/profiles", Some(ROOT),
        &json!({"name":"Style owner","kind":"apiKey","preset":"glm","apiKey":"synthetic-placeholder"}));
    assert_eq!(status, 201, "{created}");
    let id = created["profile"]["id"].as_str().unwrap();
    let path = format!("/v2/profiles/{id}");
    let style = json!({"avatarStyle":{"kind":"portrait","portraitThemes":["future-pack/theme"]}});
    assert_eq!(exchange("PATCH", &path, None, &style).0, 401);
    assert_eq!(exchange("PATCH", &path, Some(&member_token.token), &style).0, 403);
    for scope in [DeviceScope::Read, DeviceScope::Chat] {
        let narrowed = tokens.issue_scoped("style-narrowed", scope).unwrap();
        users.bind_token(&narrowed.token_id, Some(OWNER), "root").unwrap();
        assert_eq!(exchange("PATCH", &path, Some(&narrowed.token), &style).0, 403);
    }
    let (paired, _) = tokens.issue_device("style-owner", "Synthetic desktop", "other").unwrap();
    users.bind_token(&paired.token_id, Some(OWNER), "root").unwrap();
    let repository = crate::management::v2::repository::management_v2_repository().unwrap();
    let checkpoint = repository.checkpoint().unwrap();
    REMOTE.with(|remote| remote.set(true));
    let saved = exchange("PATCH", &path, Some(&paired.token), &style);
    REMOTE.with(|remote| remote.set(false));
    assert_eq!(saved.0, 200, "{saved:?}");
    assert_eq!(saved.1["profile"]["appearance"]["avatarStyle"], style["avatarStyle"]);
    assert_eq!(exchange("PATCH", &path, Some(ROOT), &style).1["changed"], false);
    assert_eq!(exchange("PATCH", &path, Some(ROOT), &json!({"avatarStyle":{"kind":"unknown"}})).0, 400);
    assert_eq!(exchange("PATCH", &path, Some(ROOT), &json!({"avatarThemes":["cats"]})).0, 200);
    let events = host_events(&checkpoint, crate::management::v2::profiles_api::PROFILES_CHANGED_EVENT);
    assert_eq!(events.len(), 1, "only the committed style change publishes");
    assert_eq!(events[0]["profileId"], id);
    assert_eq!(events[0]["fields"], json!(["avatarStyle"]));
    assert!(!events[0].to_string().contains("future-pack"));
    assert_eq!(exchange("PATCH", &path, Some(ROOT), &json!({"avatarStyle":null})).0, 200);
    assert_eq!(host_events(&checkpoint, crate::management::v2::profiles_api::PROFILES_CHANGED_EVENT).len(), 2);
}

#[test]
fn profile_link_secret_dispatch_enforces_owner_full_and_never_returns_secret() {
    use base64::Engine;
    use sha2::Digest;
    use crate::management::client_tokens::DeviceScope;
    let _home_lock=crate::config::paths::test_home_env_lock();
    let _instance=PrivateInstance::new();
    let tokens=ClientTokenStore::open_default().unwrap();
    let users=UserStore::open_default().unwrap();
    let full=tokens.issue("profile-link-owner").unwrap();
    users.snapshot().unwrap();
    let member=users.create_user("Link member",None,Grant::default(),"root").unwrap();
    let member_token=tokens.issue("link-member").unwrap();
    users.bind_token(&member_token.token_id,Some(&member.id),"root").unwrap();
    let secret=base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(sha2::Sha256::digest(b"synthetic-secret-dispatch-first"));
    let replacement=base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(sha2::Sha256::digest(b"synthetic-secret-dispatch-replacement"));
    let body=json!({"secret":secret});
    let path=crate::management::v2::profile_link::SECRET_PATH;
    assert_eq!(exchange("GET",path,None,&json!({})).0,401);
    assert_eq!(exchange("GET",path,Some(&member_token.token),&json!({})).0,403);
    for scope in [DeviceScope::Read,DeviceScope::Chat] {
        let narrowed=tokens.issue_scoped("link-narrowed",scope).unwrap();
        users.bind_token(&narrowed.token_id,Some(OWNER),"root").unwrap();
        for (method,payload) in [("GET",json!({})),("PUT",body.clone()),("DELETE",json!({}))] {
            let denied=exchange(method,path,Some(&narrowed.token),&payload);
            assert_eq!(denied.0,403,"{denied:?}");assert_eq!(any_code(&denied.1),"device_scope_denied");
        }
    }
    assert_eq!(exchange("GET",path,Some(ROOT),&json!({})).1["secretId"],Value::Null);
    let (paired,_)=tokens.issue_device("link-owner-device","Synthetic desktop","other").unwrap();
    users.bind_token(&paired.token_id,Some(OWNER),"root").unwrap();
    REMOTE.with(|remote|remote.set(true));
    let (status,stored)=exchange("PUT",path,Some(&paired.token),&body);
    REMOTE.with(|remote|remote.set(false));
    assert_eq!(status,200,"{stored}");assert!(stored.get("secret").is_none());assert!(!stored.to_string().contains(&secret));
    assert_eq!(exchange("GET",path,Some(&full.token),&json!({})).1,stored);
    assert_eq!(exchange("PUT",path,Some(&paired.token),&body).0,403);
    assert_eq!(exchange("DELETE",path,Some(&paired.token),&json!({})).0,403);
    REMOTE.with(|remote|remote.set(true));
    let remote=exchange("PUT",path,Some(&paired.token),&body);
    let remote_get=exchange("GET",path,Some(&paired.token),&json!({}));
    let remote_delete=exchange("DELETE",path,Some(&paired.token),&json!({}));
    REMOTE.with(|remote|remote.set(false));
    assert_eq!(remote.0,403,"{remote:?}");assert_eq!(any_code(&remote.1),"owner_local_only");
    assert_eq!(remote_get,(200,stored.clone()));assert_eq!(remote_delete.0,403);
    let rotated=exchange("PUT",path,Some(ROOT),&json!({"secret":replacement}));
    assert_eq!(rotated.0,200);assert_ne!(rotated.1["secretId"],stored["secretId"]);
    assert_eq!(exchange("DELETE",path,Some(ROOT),&json!({})).1["secretId"],Value::Null);
    REMOTE.with(|remote|remote.set(true));
    let initialized=exchange("PUT",path,Some(&paired.token),&body);
    REMOTE.with(|remote|remote.set(false));
    assert_eq!(initialized.0,403);
    let off=exchange("GET",path,Some(&paired.token),&json!({}));
    assert_eq!(off.1["disabled"],true);assert_eq!(off.1["secretId"],Value::Null);
    let enabled=exchange("PUT",path,Some(ROOT),&body);
    assert_eq!(enabled,(200,stored.clone()));
    assert_eq!(exchange("DELETE",path,Some(ROOT),&json!({})).1["secretId"],Value::Null);
    let audit=std::fs::read_to_string(crate::config::paths::runtime_dir().unwrap().join("profile-link/audit.jsonl")).unwrap();
    let events:Vec<Value>=audit.lines().map(|line|serde_json::from_str(line).unwrap()).collect();
    assert_eq!(events.len(),5);
    assert!(events.iter().all(|e|e["action"]=="profileLinkSecretSet"));
    assert_eq!(events[0]["details"]["secretIdBefore"],Value::Null);
    assert_eq!(events[0]["details"]["secretIdAfter"],stored["secretId"]);
    assert_eq!(events[0]["details"]["actor"],paired.token_id);
    assert_eq!(events[3]["details"]["actor"],"root");
    assert!(!audit.contains(&secret)&&!audit.contains(&replacement));
    let malformed=exchange("PUT",path,Some(ROOT),&json!({"secret":secret,"actionId":secret,"requestId":secret}));
    assert_eq!(malformed.0,400);
    let log=std::fs::read_to_string(crate::config::paths::runtime_dir().unwrap().join("service-logs/management-errors.jsonl")).unwrap_or_default();
    assert!(!log.contains(&secret));
}

thread_local! {
    /// The next exchanges arrive on a remote (non-loopback) listener.
    static REMOTE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

struct PrivateInstance {
    root: PathBuf,
    previous: Selection,
}

#[test]
fn scoped_collection_read_failure_never_falls_through_to_owner_handler() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static READS: AtomicUsize = AtomicUsize::new(0);
    let _lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::open_default().unwrap();
    let user = users.create_user("No project grants", None, Grant::default(), "root").unwrap();
    let token = tokens.issue("filter-failure-audit").unwrap();
    users.bind_token(&token.token_id, Some(&user.id), "root").unwrap();
    let mut context = p2_context();
    READS.store(0, Ordering::SeqCst);
    context.list_management_projects = |_| {
        if READS.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(crate::agent_management::AgentManagementError::PersistenceUnavailable);
        }
        // A retry of the owner handler sees the recovered, host-wide collection.
        Ok(crate::management::control_plane::HumanManagementProjectCollection {
            schema: crate::management::control_plane::HumanManagementProjectSchema::V1,
            projects: vec![], archived_projects: vec![],
            available_agents: vec![crate::agent_management::ProjectAgentChoice {
                cutex_session_id: crate::role_revision::CutexSessionId::new("cutex.hidden-agent").unwrap(),
                name: "Hidden agent in another project".into(),
                current_project_id: Some(crate::agent_management::ProjectId::new("hidden-project").unwrap()),
            }],
        })
    };
    let (status, _, bytes) = exchange_with(context, "GET", "/v2/agent-management/projects",
        Some(&token.token), vec![], "application/json", "");
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(status, 503, "transient scope-filter failure exposed owner data: {value}");
    assert_eq!(READS.load(Ordering::SeqCst), 1, "the unfiltered owner handler must not run");
    assert!(!String::from_utf8_lossy(&bytes).contains("hidden-agent"));
}

impl PrivateInstance {
    fn new() -> Self {
        Self::new_named(&format!("ah-{}", uuid::Uuid::new_v4().simple()))
    }

    fn launch_comparison() -> Self {
        Self::new_named("agenda-launch-comparison")
    }

    fn new_named(name: &str) -> Self {
        let root = crate::config::paths::home_dir().unwrap().join(name);
        // The A/B launch fixture needs the same private paths in both binaries.
        // Exclusive creation also prevents cleanup from touching a preexisting home.
        // Both are auth ancestors. Create them privately before repository
        // recovery can create .cutex with the process's default permissions.
        let home = root.join(".cutex");
        let mut dirs = std::fs::DirBuilder::new();
        dirs.recursive(false);
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut dirs, 0o700);
        dirs.create(&root).unwrap();
        dirs.create(&home).unwrap();
        std::fs::write(root.join(crate::config::paths::PRIVATE_HOME_MARKER), b"").unwrap();
        let previous = instance::selected().unwrap();
        instance::set_test_selection(Selection::Custom(home));
        // Every fixture starts with an empty registry. Finish its empty
        // journal recovery before exercising routes whose callbacks must not
        // be invoked; otherwise batch order can trigger an unrelated load.
        crate::management::v2::repository::management_v2_repository().unwrap()
            .materialize_recovery_reset(&[],true).unwrap();
        Self { root, previous }
    }
}

impl Drop for PrivateInstance {
    fn drop(&mut self) {
        listeners::set_current_connection(None);
        listeners::set_current_client_token(None);
        crate::management::users::set_current_principal(None);
        instance::set_test_selection(self.previous.clone());
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn context() -> ManagementRequestContext {
    // Denied and gate-answered requests never reach native runtime callbacks.
    ManagementRequestContext {
        explicit_launch_action: |_, _| panic!("unexpected runtime action"),
        promote_quick_chat: |_, _, _| panic!("unexpected quick chat promotion"),
        adopt_saved_native: |_, _| panic!("unexpected native adoption"),
        review_agent_archive: |_, _| panic!("unexpected archive review"),
        owner_archive_action: |_, _| panic!("unexpected permanent archive"),
        settle_project_helper_archive: |_, _| panic!("unexpected helper settlement"),
        prepare_pa_project_director: |_, _| panic!("unexpected PA project Director preparation"),
        plan_pa_project_director: |_, _, _, _| panic!("unexpected PA project Director planner"),
        execute_pa_self_effect: |_| panic!("unexpected PA self effect"),
        settle_pa_self_action: |_,_,_,_,_| panic!("unexpected PA self settlement"),
        execute_agent_archive: |_, _| panic!("unexpected archive"),
        durable_agent_candidates: |_| panic!("unexpected agent candidates"),
        import_durable_agent: |_, _| panic!("unexpected agent import"),
        load_registry: || panic!("unexpected registry load"),
        load_runtime_status: |_| panic!("unexpected runtime status"),
        forward_native_request: |_, _| panic!("unexpected native request"),
        respond_native_server_request: |_, _, _| panic!("unexpected native response"),
        handle_user_input: |_| panic!("unexpected user input"),
        flush_user_input_queue: |_, _, _| panic!("unexpected queue flush"),
        steer_user_input_queue: |_, _, _| panic!("unexpected queue steer"),
        interrupt_active_turn: |_, _, _, _| panic!("unexpected interrupt"),
        load_bootstrap_state: |_, _, _| panic!("unexpected bootstrap"),
        load_latest_plan: |_| panic!("unexpected plan"),
        // r290 P6
        load_board_plan: |_| serde_json::Value::Null,
        load_latest_token_usage: |_| panic!("unexpected usage"),
        revert_session_history: |_, _, _| panic!("unexpected revert"),
        delete_session: |_, _| panic!("unexpected session delete"),
        fork_session: |_, _, _| panic!("unexpected fork"),
        side_chat: |_, _, _| panic!("unexpected side chat"),
        open_offline_history: |_| panic!("unexpected history"),
        mutate_session: |_, _, _| panic!("unexpected session mutation"),
        online_session: |_, _, _| panic!("unexpected online request"),
        bind_project_authority: |_| panic!("unexpected project bind"),
        import_legacy_director_ownership: |_| panic!("unexpected ownership import"),
        reconcile_agent_reservation: |_| panic!("unexpected reservation"),
        abandon_agent_create: |_| panic!("unexpected reservation"),
        list_management_projects: |_| panic!("unexpected project list"),
        read_management_project: |_, _| panic!("unexpected project read"),
        update_management_project_presentation: |_, _| panic!("unexpected project update"),
        execute_management_operator_action: |_, _| panic!("unexpected operator action"),
        execute_personal_assistant_project_lifecycle: |_, _| panic!("unexpected PA lifecycle effect"),
        execute_management_project_mutation: |_, _| panic!("unexpected project mutation"),
        create_human_agent: |_, _| panic!("unexpected agent create"),
        create_human_session: |_, _| panic!("unexpected session create"),
    }
}

#[test]
fn storage_cleanup_categories_private_http_removes_only_selected_cache() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::open_default().unwrap();
    let owner = tokens.issue("storage-http").unwrap();
    users.bind_token(&owner.token_id, Some(OWNER), "root").unwrap();
    let home = crate::config::paths::config_dir().unwrap();
    let native = uuid::Uuid::new_v4().to_string();
    let base = home.join("runtime/light/agents").join(&native);
    let mut record = crate::session::model::CutexSessionRecord::new(
        format!("cutex.{}", uuid::Uuid::new_v4()), Some(native.clone()),
        crate::platform::host::current_host_name(), home.to_string_lossy().into_owned(), None,
    ).unwrap();
    record.explicit_launch = Some(crate::agent_management::ExplicitLaunchContract {
        version: 4, migration_action_id: None, native_id: native, native_home: base.clone(),
        bundle_manifest: base.join("bundle.json"), bundle_sha256: crate::role_revision::sha256_bytes(b"fixture"),
    });
    let mut store = crate::session::model::CutexSessionStore::default();
    store.sessions.insert(record.cutex_session_id.clone(), record);
    crate::session::store::save_cutex_session_store(&store).unwrap();
    let keep = [".tmp/entry", "sessions/history", "artifacts/report", "generated_images/picture.png"];
    for name in keep.into_iter().chain(["cache/entry"]) {
        let path = base.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, b"fixture").unwrap();
    }
    let api = "/v2/storage/cleanups";
    let (status, preview) = exchange("POST", &format!("{api}/preview"), Some(&owner.token),
        &json!({"action":"native-cache"}));
    assert_eq!(status, 200, "{preview}");
    let chosen = preview["items"].as_array().unwrap().iter()
        .find(|item| item["path"].as_str().unwrap().ends_with("/cache")).unwrap();
    assert_eq!(chosen["eligible"], true, "{preview}");
    assert!(base.join("cache/entry").is_file());
    let (status, run) = exchange("POST", api, Some(&owner.token), &json!({
        "requestId":uuid::Uuid::new_v4().to_string(), "previewId":preview["previewId"],
        "items":[chosen["id"]], "confirmed":true, "confirmText":"删除"
    }));
    assert_eq!(status, 202, "{run}");
    let url = format!("{api}/{}", run["runId"].as_str().unwrap());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let (status, result) = exchange("GET", &url, Some(&owner.token), &Value::Null);
        assert_eq!(status, 200, "{result}");
        if result["state"] != "running" {
            assert_eq!(result["freedBytes"], 7, "{result}");
            assert_eq!(result["items"][0]["outcome"], "deleted", "{result}");
            break;
        }
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert!(!base.join("cache").exists());
    for name in keep {
        assert_eq!(std::fs::read(base.join(name)).unwrap(), b"fixture");
    }
}

#[test]
fn quick_chat_promote_http_is_owner_only_strict_and_replayable() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::open_default().unwrap();
    let guest = users.create_user("Chat reader", None, Grant::default(), "root").unwrap();
    let guest_token = tokens.issue("reader-device").unwrap();
    users.bind_token(&guest_token.token_id, Some(&guest.id), "root").unwrap();
    let owner = tokens.issue("owner-device").unwrap();
    users.bind_token(&owner.token_id, Some(OWNER), "root").unwrap();
    let mut record = crate::session::model::CutexSessionRecord::new(
        "cutex.promote-http".into(), Some(uuid::Uuid::new_v4().to_string()),
        crate::platform::host::current_host_name(), crate::config::paths::config_dir().unwrap().to_string_lossy().into_owned(), None,
    ).unwrap();
    record.registration_class = crate::agent_bus::model::AgentRegistrationClass::LocalOnly;
    record.agent_enabled = false;
    let mut store = crate::session::model::CutexSessionStore::default();
    store.sessions.insert(record.cutex_session_id.clone(), record.clone());
    crate::session::store::save_cutex_session_store(&store).unwrap();
    let path = "/v2/human/sessions/cutex.promote-http/promote";
    let body = json!({"requestId":"upgrade","expectedRevision":record.revision,"name":"HTTP Agent"});
    assert_eq!(exchange("POST", path, None, &body).0, 401);
    assert_eq!(exchange("POST", path, Some(&guest_token.token), &body).0, 403);
    let mut ctx = context();
    ctx.promote_quick_chat = |principal, session, payload| {
        crate::agent_management::AgentManagementProvider::open_default()?.promote_quick_chat(
            principal, &crate::session::store::cutex_sessions_path()?, session, payload)
    };
    let call = |body: &Value| {
        let (status, _, bytes) = exchange_with(ctx, "POST", path, Some(&owner.token), body.to_string().into_bytes(), "application/json", "");
        (status, serde_json::from_slice::<Value>(&bytes).unwrap())
    };
    crate::management::v2::schema_export::assert_valid("quick-chat-promote", "request", &body);
    let mut invalid = body.clone(); invalid["start"] = json!(true);
    let (status, error) = call(&invalid);
    assert_eq!((status, code(&error)), (400, "invalid_request"));
    let (status, result) = call(&body);
    assert_eq!(status, 200, "{result}");
    assert_eq!(result["complete"], true, "{result}");
    let tools = crate::agent_bus::tool_policy::tools_list_for_session("cutex.promote-http");
    assert!(tools["tools"].as_array().unwrap().iter().any(|t| t["name"] == "agent_list"), "{tools}");
    crate::management::v2::schema_export::assert_valid("quick-chat-promote", "response", &result);
    assert_eq!(call(&body), (200, result));
    let mut changed = body.clone(); changed["name"] = json!("Changed");
    let (status, error) = call(&changed);
    assert_eq!((status, code(&error)), (409, "request_id_payload_conflict"));
    let caps = crate::management::v2::capabilities::capabilities_resource();
    assert!(caps.to_string().contains("quick-chat-promote-v1"));
}

fn exchange(method: &str, path: &str, bearer: Option<&str>, body: &Value) -> (u16, Value) {
    let (status, _, body) = exchange_raw(method, path, bearer, body, "");
    (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
}

#[test]
fn chat_bubble_library_and_appearance_use_assigned_user_credentials() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::open_default().unwrap();
    users.snapshot().unwrap();
    let alice = users.create_user("Fixture", None, Grant::default(), "root").unwrap();
    let alice_token = tokens.issue("fixture-client").unwrap();
    users.bind_token(&alice_token.token_id, Some(&alice.id), "root").unwrap();
    let bob = users.create_user("Second fixture", None, Grant::default(), "root").unwrap();
    let bob_token = tokens.issue("fixture-second-client").unwrap();
    users.bind_token(&bob_token.token_id, Some(&bob.id), "root").unwrap();
    let (owner_device, _) = tokens.issue_device("bubble-owner", "Owner phone", "android").unwrap();
    users.bind_token(&owner_device.token_id, Some(OWNER), "root").unwrap();
    let pending = tokens.issue("fixture-pending").unwrap();
    let repository = crate::management::v2::repository::management_v2_repository().unwrap();
    let checkpoint = repository.checkpoint().unwrap();
    let public = crate::chat_bubbles::tests::pack("qq.unmarked", "1.0.0", false);
    let marked = crate::chat_bubbles::tests::pack("qq.fixture", "1.0.0", true);
    let upload = |token, path, pack: &Vec<u8>| {
        let (status, _, reply) = exchange_with(context(), "POST", path, token, pack.clone(), "application/zip", "");
        (status, serde_json::from_slice::<Value>(&reply).unwrap())
    };
    let library = "/v1/appearance/bubbles";
    assert_eq!(upload(None, library, &public).0, 401);
    assert_eq!(upload(Some(&pending.token), library, &public).0, 403);
    let (status, created) = upload(Some(&alice_token.token), library, &public);
    assert_eq!(status, 201, "{created}");
    let sha = created["sha256"].as_str().unwrap();
    let public_path = format!("{library}/{sha}");
    assert_eq!(upload(Some(&alice_token.token), &public_path, &public).0, 200);
    let selected_fixture = instance::selected().unwrap();
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                let _selection = instance::scoped_test_selection(selected_fixture.clone());
                let (status, _, body) = exchange_raw("GET", &public_path, Some(&alice_token.token), &Value::Null, "");
                assert_eq!(status, 200);
                assert_eq!(body, public);
            });
        }
    });
    let (status, _, body) = exchange_raw("GET", &format!("/v2/appearance/bubbles/{sha}"), Some(ROOT), &Value::Null, "");
    assert_eq!(status, 200);
    assert_eq!(body, public);
    let (status, headers, body) = exchange_raw("HEAD", &format!("{library}/{sha}"), Some(ROOT), &Value::Null, "");
    assert_eq!(status, 200);
    assert!(headers.contains(&format!("Content-Length: {}", public.len())));
    assert!(body.is_empty());

    let (status, created) = upload(Some(&alice_token.token), library, &marked);
    assert_eq!(status, 201, "{created}");
    let marked_sha = created["sha256"].as_str().unwrap();
    let marked_path = format!("{library}/{marked_sha}");
    REMOTE.with(|remote| remote.set(true));
    let owner_read = exchange_raw("GET", &marked_path, Some(&owner_device.token), &Value::Null, "");
    let owner_head = exchange_raw("HEAD", &marked_path, Some(&owner_device.token), &Value::Null, "");
    REMOTE.with(|remote| remote.set(false));
    assert_eq!((owner_read.0, owner_read.2), (200, marked.clone()));
    assert_eq!(owner_head.0, 200);
    assert!(owner_head.2.is_empty());
    let (status, _, bytes) = exchange_raw("GET", &marked_path, Some(&bob_token.token), &Value::Null, "");
    assert_eq!((status, bytes), (200, marked));
    assert_eq!(exchange_raw("HEAD", &marked_path, Some(&bob_token.token), &Value::Null, "").0, 200);
    assert_eq!(exchange_raw("HEAD", &marked_path, None, &Value::Null, "").0, 401);
    assert_eq!(exchange("DELETE", &marked_path, Some(&bob_token.token), &Value::Null).0, 403);
    let absent = format!("{library}/{}", "0".repeat(64));
    for method in ["HEAD", "GET", "DELETE"] {
        assert_eq!(exchange_raw(method, &absent, Some(&alice_token.token), &Value::Null, "").0, 404, "{method}");
    }
    let (_, list) = exchange("GET", library, Some(&alice_token.token), &Value::Null);
    let items = list["bubbles"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    assert!(items.iter().all(|item| item["uploadedBy"] == alice.id && item.get("private").is_none()));

    let owner = "/v1/users/owner/appearance";
    let mine = "/v1/users/me/appearance";
    let them = format!("/v2/users/{}/appearance", alice.id);
    let bob_path = format!("/v2/users/{}/appearance", bob.id);
    let bubble = json!({"chatBubble": {"id": "qq.unmarked", "sha256": sha}});
    assert_eq!(exchange("PATCH", owner, Some(&alice_token.token), &bubble).0, 403);
    assert!(matches!(exchange("PATCH", &bob_path, Some(&alice_token.token), &bubble).0, 403 | 404));
    assert_eq!(exchange("PATCH", mine, Some(&alice_token.token), &bubble).0, 200);
    assert_eq!(exchange("PATCH", &them, Some(ROOT), &json!({"chatBubble": null})).0, 200);
    let selection = json!({"id": "qq.fixture", "sha256": marked_sha});
    assert_eq!(exchange("PATCH", mine, Some(&alice_token.token), &json!({"chatBubble": selection})).0, 200);
    let (_, appearance) = exchange("PATCH", mine, Some(ROOT), &json!({"chatBubble": selection, "chatBubbleEnabled": false}));
    assert_eq!(appearance["user"]["chatBubble"]["sha256"], marked_sha);
    assert_eq!(appearance["user"]["chatBubbleEnabled"], false);
    let (_, appearance) = exchange("GET", owner, Some(&alice_token.token), &Value::Null);
    assert_eq!(appearance["user"]["chatBubble"], selection);
    let (status, refusal) = exchange("DELETE", &marked_path, Some(ROOT), &Value::Null);
    assert_eq!(status, 409, "{refusal}");
    assert_eq!(refusal["error"]["code"], "bubble_in_use");

    let store = crate::personal_assistants::Store::open_default().unwrap();
    let assistant = store.begin("owner", "fixture-create-pa", crate::personal_assistants::Config {
        name: "Bubble fixture".into(), profile: "fixture".into(), home_instance_id: "fixture-home".into(),
        project_ids: Default::default(),
    }, |_| Ok(())).unwrap();
    let assistant = store.bind(&assistant.id, "cutex.bubble-fixture").unwrap();
    let pa_path = format!("/v2/personal-assistants/{}", assistant.id);
    let edit = json!({"actionId": "fixture-pa-bubble", "expectedRevision": assistant.revision,
        "change": {"kind": "chatBubble", "chatBubble": selection}});
    assert_eq!(exchange("PATCH", &pa_path, Some(&alice_token.token), &edit).0, 403);
    let (status, updated) = exchange("PATCH", &pa_path, Some(&owner_device.token), &edit);
    assert_eq!(status, 200, "{updated}");
    assert_eq!(updated["assistant"]["config"]["chatBubble"], selection);
    assert_eq!(exchange("PATCH", &pa_path, Some(&owner_device.token), &edit).0, 200);
    assert_eq!(exchange("DELETE", &public_path, Some(&alice_token.token), &Value::Null).0, 200);

    let edit = json!({"actionId": "fixture-pa-default", "expectedRevision": assistant.revision + 1,
        "change": {"kind": "chatBubble", "chatBubble": null}});
    assert_eq!(exchange("PATCH", &pa_path, Some(ROOT), &edit).0, 200);
    assert_eq!(exchange("PATCH", mine, Some(&alice_token.token), &json!({"chatBubble": null})).0, 200);
    assert_eq!(exchange("PATCH", mine, Some(ROOT), &json!({"chatBubble": null})).0, 200);
    assert_eq!(exchange("DELETE", &marked_path, Some(ROOT), &Value::Null).0, 200);

    let event_method = crate::chat_bubbles::CHANGED_EVENT;
    let library_event = json!({"area": "library"});
    let alice_event = json!({"area": "user", "userId": alice.id});
    let owner_event = json!({"area": "user", "userId": OWNER});
    let pa_event = json!({"area": "personalAssistant", "assistantId": assistant.id});
    let all = host_events(&checkpoint, event_method);
    assert_eq!(all, [library_event.clone(), library_event.clone(), alice_event.clone(), alice_event.clone(),
        alice_event.clone(), owner_event.clone(), pa_event.clone(), library_event.clone(), pa_event,
        alice_event.clone(), owner_event, library_event.clone()]);
    for params in &all {
        crate::management::v2::contract_validation::validate_cutex_event_message(
            &json!({"method": event_method, "params": params})).unwrap();
    }
    let since = checkpoint.cursor.as_ref().map_or_else(String::new, |cursor| format!("&after={cursor}"));
    let replay_path = format!("/v2/events?cutexSessionId=cutex.host&limit=1000&streamId={}{since}", checkpoint.stream_id);
    for (token, expected) in [
        (&alice_token.token, vec![library_event.clone(), library_event.clone(), alice_event.clone(), alice_event.clone(),
            alice_event.clone(), library_event.clone(), alice_event, library_event.clone()]),
        (&bob_token.token, vec![library_event; 4]),
        (&owner_device.token, all),
    ] {
        let (status, page) = exchange("GET", &replay_path, Some(token), &Value::Null);
        assert_eq!(status, 200, "{page}");
        let received: Vec<_> = page["events"].as_array().unwrap().iter().filter_map(|event| {
            (event["cutex"]["method"] == event_method).then(|| event["cutex"]["params"].clone())
        }).collect();
        assert_eq!(received, expected);
    }
}

#[test]
fn chat_bubble_http_errors_report_retry_delay_and_committed_host_usage() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let library = "/v1/appearance/bubbles";
    let upload = |id| {
        let bytes = crate::chat_bubbles::tests::pack(id, "1.0.0", false);
        let (status, _, raw) = exchange_with(context(), "POST", library, Some(ROOT), bytes, "application/zip", "");
        (status, serde_json::from_slice::<Value>(&raw).unwrap())
    };
    let (status, first) = upload("fixture.first");
    assert_eq!(status, 201, "{first}");
    let path = format!("{library}/{}", first["sha256"].as_str().unwrap());
    crate::chat_bubbles::tests::with_library_writer(|| {
        for (status, body) in [exchange("GET", &path, Some(ROOT), &Value::Null), upload("fixture.busy")] {
            assert_eq!(status, 503, "{body}");
            assert_eq!(body["error"]["code"], "bubble_library_busy");
            assert_eq!(body["error"]["retryable"], true);
            assert_eq!(body["error"]["details"], json!({"retryAfterMs": 250}));
        }
    });
    let host_limit = 1024 * 1024 * 1024;
    crate::personal_assistants::Store::open_default().unwrap().connection().unwrap().execute(
        "UPDATE cutex_chat_bubble_migration SET stored_bytes=?1 WHERE version=1", [host_limit],
    ).unwrap();
    let (status, refused) = upload("fixture.excess");
    assert_eq!(status, 409, "{refused}");
    assert_eq!(refused["error"]["code"], "bubble_host_quota_exceeded");
    assert_eq!(refused["error"]["retryable"], false);
    assert_eq!(refused["error"]["details"], json!({
        "limit": {"packs": null, "bytes": host_limit},
        "usage": {"packs": 1, "bytes": host_limit},
    }));
    let (status, _, _) = exchange_raw("GET", &path, Some(ROOT), &Value::Null, "");
    assert_eq!(status, 200);
}

#[test]
fn chat_bubble_colors_are_private_versioned_and_follow_the_pack_series() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let users = UserStore::open_default().unwrap();
    users.snapshot().unwrap();
    let tokens = ClientTokenStore::open_default().unwrap();
    let member = users.create_user("Bubble colors", None, Grant::default(), "root").unwrap();
    let member_token = tokens.issue("colors-member").unwrap();
    users.bind_token(&member_token.token_id, Some(&member.id), "root").unwrap();
    let chat = tokens.issue_scoped("colors-chat", crate::management::client_tokens::DeviceScope::Chat).unwrap();
    users.bind_token(&chat.token_id, Some(&member.id), "root").unwrap();
    let read = tokens.issue_scoped("colors-read", crate::management::client_tokens::DeviceScope::Read).unwrap();
    users.bind_token(&read.token_id, Some(&member.id), "root").unwrap();
    let repository = crate::management::v2::repository::management_v2_repository().unwrap();
    let checkpoint = repository.checkpoint().unwrap();
    let library = "/v2/appearance/bubbles";
    let color_path = |token: &str, version, marked| {
        let bytes = crate::chat_bubbles::tests::pack("fixture.colors", version, marked);
        let (status, _, raw) = exchange_with(context(), "POST", library, Some(token), bytes, "application/zip", "");
        let reply: Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(status, 201, "{reply}");
        format!("/v2/users/me/bubble-colors/{}", reply["sha256"].as_str().unwrap())
    };
    let old = color_path(ROOT, "1.0.0", false);
    let collision = color_path(&member_token.token, "1.0.0", true);
    let (status, defaults) = exchange("GET", &old, Some(&read.token), &Value::Null);
    assert_eq!(status, 200, "{defaults}");
    assert_eq!(defaults["revision"], 0);
    assert_eq!(defaults["light"], json!({"text":null,"fill":null}));
    let (status, owner_colors) = exchange("PATCH", &old, Some(ROOT),
        &json!({"expectedRevision":0,"light":{"text":"#212121"}}));
    assert_eq!(status, 200, "{owner_colors}");
    assert_eq!(owner_colors["revision"], 1);
    let patch = json!({"expectedRevision":0,"light":{"text":"#aabbcc","fill":"#11112280"},"dark":{"text":"#FFFFFF"}});
    assert_eq!(exchange("PATCH", &old, Some(&read.token), &patch).0, 403);
    let (status, _, raw) = exchange_with(context(), "PATCH", &old, Some(&chat.token),
        b"{".to_vec(), "application/json", "");
    let malformed: Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!((status, code(&malformed)), (400, "invalid_request"));
    let (status, missing_revision) = exchange("PATCH", &old, Some(&chat.token), &json!({"light":{"text":"#FFFFFF"}}));
    assert_eq!((status, code(&missing_revision)), (400, "invalid_request"));
    for bad in [
        json!({"light":{"text":"#FFFFFF80"}}),
        json!({"light":{"text":"var(--color)"}}),
        json!({"dark":{"fill":"url(https://example.com)"}}),
        json!({"light":{"fill":"#abcdef\n"}}),
    ] {
        let mut bad = bad;
        bad["expectedRevision"] = json!(0);
        let (status, invalid_color) = exchange("PATCH", &old, Some(&chat.token), &bad);
        assert_eq!((status, code(&invalid_color)), (400, "invalid_bubble_color"));
    }
    let (status, changed) = exchange("PATCH", &old, Some(&chat.token), &patch);
    assert_eq!(status, 200, "{changed}");
    assert_eq!(changed["revision"], 1);
    assert_eq!(changed["light"], json!({"text":"#AABBCC","fill":"#11112280"}));
    assert_eq!(changed["dark"], json!({"text":"#FFFFFF","fill":null}));
    assert_eq!(exchange("GET", &old, Some(ROOT), &Value::Null).1, owner_colors);
    assert_eq!(exchange("GET", &collision, Some(&member_token.token), &Value::Null).1["revision"], 0);
    let next = color_path(ROOT, "2.0.0", false);
    assert_eq!(exchange("GET", &next, Some(&read.token), &Value::Null).1, changed);
    let (status, stale) = exchange("PATCH", &next, Some(&chat.token), &patch);
    assert_eq!(status, 409, "{stale}");
    assert_eq!(stale["error"]["code"], "bubble_colors_revision_conflict");
    assert_eq!(stale["error"]["details"]["current"], changed);
    let (status, partial) = exchange("PATCH", &next, Some(&chat.token),
        &json!({"expectedRevision":1,"light":{"text":null}}));
    assert_eq!(status, 200, "{partial}");
    assert_eq!(partial["revision"], 2);
    assert_eq!(partial["light"], json!({"text":null,"fill":"#11112280"}));
    assert_eq!(partial["dark"], changed["dark"]);
    let (status, reset) = exchange("PATCH", &next, Some(&chat.token), &json!({
        "expectedRevision":2,"light":{"text":null,"fill":null},"dark":{"text":null,"fill":null}
    }));
    assert_eq!(status, 200, "{reset}");
    assert_eq!(reset["revision"], 3);
    assert_eq!(reset["light"], defaults["light"]);
    assert_eq!(reset["dark"], defaults["dark"]);
    let list = "/v2/users/me/bubble-colors?limit=1";
    assert_eq!(exchange("GET", list, Some(&read.token), &Value::Null).1, json!({"colors":[reset],"nextCursor":null}));
    assert_eq!(exchange("GET", list, Some(ROOT), &Value::Null).1, json!({"colors":[owner_colors],"nextCursor":null}));
    let (status, other_series) = exchange("PATCH", &collision, Some(&chat.token),
        &json!({"expectedRevision":0,"dark":{"fill":"#222222"}}));
    assert_eq!(status, 200, "{other_series}");
    assert_eq!(other_series["publisherId"], member.id);
    let (status, page) = exchange("GET", list, Some(&read.token), &Value::Null);
    assert_eq!(status, 200, "{page}");
    let cursor = page["nextCursor"].as_str().unwrap();
    let page_two = exchange("GET", &format!("{list}&after={cursor}"), Some(&read.token), &Value::Null).1;
    assert_eq!(page_two["nextCursor"], Value::Null);
    let first = &page["colors"][0];
    let second = &page_two["colors"][0];
    assert!((first == &reset && second == &other_series) || (first == &other_series && second == &reset));

    let since = checkpoint.cursor.as_ref().map_or_else(String::new, |cursor| format!("&after={cursor}"));
    let events = format!("/v2/events?cutexSessionId=cutex.host&limit=1000&streamId={}{since}", checkpoint.stream_id);
    for (token, viewer, expected) in [(ROOT, "owner", 1), (member_token.token.as_str(), member.id.as_str(), 4)] {
        let (status, page) = exchange("GET", &events, Some(token), &Value::Null);
        assert_eq!(status, 200, "{page}");
        let colors: Vec<_> = page["events"].as_array().unwrap().iter()
            .filter(|event| event["cutex"]["params"]["area"] == "colors").collect();
        assert_eq!(colors.len(), expected);
        for event in colors {
            assert_eq!(event["cutex"]["params"]["userId"], viewer);
            assert_eq!(event["cutex"]["params"]["packId"], "fixture.colors");
            crate::management::v2::contract_validation::validate_cutex_event_message(
                &json!({"method":event["cutex"]["method"],"params":event["cutex"]["params"]})).unwrap();
        }
    }
}

#[test]
fn chat_bubble_colors_event_stream_only_exposes_the_viewers_events() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let users = UserStore::open_default().unwrap();
    users.snapshot().unwrap();
    let tokens = ClientTokenStore::open_default().unwrap();
    let shared_user = |name| {
        let user = users.create_user(name, None, Grant::default(), "root").unwrap();
        let token = tokens.issue(name).unwrap();
        users.bind_token(&token.token_id, Some(&user.id), "root").unwrap();
        (user.id, token.token)
    };
    let (viewer_id, viewer_token) = shared_user("Colors viewer");
    let (other_id, other_token) = shared_user("Colors other viewer");
    let repository = crate::management::v2::repository::management_v2_repository().unwrap();
    let checkpoint = repository.checkpoint().unwrap();
    let publish = |params| crate::management::v2::documents::publish_host_event(
        crate::chat_bubbles::CHANGED_EVENT, params,
    );
    for user_id in [viewer_id.as_str(), other_id.as_str(), OWNER] {
        publish(json!({"area":"colors","userId":user_id,"publisherId":OWNER,"packId":"fixture.colors"}));
    }
    // All viewers receive this marker after their visible colour events.
    publish(json!({"area":"library"}));
    let since = checkpoint.cursor.as_ref().map_or_else(String::new, |cursor| format!("&after={cursor}"));
    let path = format!("/v2/events/stream?cutexSessionId=cutex.host&streamId={}{since}", checkpoint.stream_id);
    for (token, user_id) in [
        (viewer_token.as_str(), viewer_id.as_str()),
        (other_token.as_str(), other_id.as_str()),
        (ROOT, OWNER),
    ] {
        let (status, headers, body) = exchange_with_response(
            context(), "GET", &path, Some(token), Vec::new(), "application/json", "", (Some(ROOT), Some(ROOT)),
            |stream| {
                stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
                let mut reader = BufReader::new(stream);
                let mut response = Vec::new();
                loop {
                    let offset = response.len();
                    if reader.read_until(b'\n', &mut response).expect("read through library notice") == 0 {
                        break;
                    }
                    if let Some(data) = response[offset..].strip_prefix(b"data: ") {
                        let event: Value = serde_json::from_slice(data).unwrap();
                        if event["cutex"]["params"]["area"] == "library" {
                            break;
                        }
                    }
                }
                response
            },
        );
        assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
        assert!(headers.to_ascii_lowercase().contains("content-type: text/event-stream"));
        let body = String::from_utf8(body).unwrap();
        let params: Vec<_> = body.lines().filter_map(|line| line.strip_prefix("data: "))
            .map(|data| serde_json::from_str::<Value>(data).unwrap())
            .filter(|event| event["cutex"]["method"] == crate::chat_bubbles::CHANGED_EVENT)
            .map(|event| event["cutex"]["params"].clone())
            .collect();
        assert_eq!(params, vec![
            json!({"area":"colors","userId":user_id,"publisherId":OWNER,"packId":"fixture.colors"}),
            json!({"area":"library"}),
        ]);
    }
}

#[test]
fn chat_bubble_upload_rejects_before_waiting_for_the_body() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::open_default().unwrap();
    users.snapshot().unwrap();
    let pending = tokens.issue("header-only-pending").unwrap();
    users.bind_token(&pending.token_id, None, "root").unwrap();
    assert_eq!(users.principal_for_token(&pending.token_id), crate::management::users::Principal::Pending);
    let read_only = tokens.issue_scoped("header-only-reader", crate::management::client_tokens::DeviceScope::Read).unwrap();
    users.bind_token(&read_only.token_id, Some(OWNER), "root").unwrap();
    for (bearer, expected) in [
        (None, 401),
        (Some(pending.token.as_str()), 403),
        (Some(read_only.token.as_str()), 403),
        (Some(ROOT), 413),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let bearer = bearer.map(|bearer| format!("Authorization: Bearer {bearer}\r\n")).unwrap_or_default();
        let client = std::thread::spawn(move || {
            let mut stream = TcpStream::connect(address).unwrap();
            stream.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            write!(stream, "POST /v1/appearance/bubbles HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/zip\r\nContent-Length: 4194305\r\nExpect: 100-continue\r\n{bearer}\r\n").unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).unwrap();
            response
        });
        let (mut server, _) = listener.accept().unwrap();
        handle_management_request(&mut server, Some(ROOT), Some(ROOT), context()).unwrap();
        drop(server);
        let response = client.join().unwrap();
        assert!(response.starts_with(&format!("HTTP/1.1 {expected} ")), "expected {expected} before body: {response}");
        listeners::set_current_client_token(None);
        crate::management::users::set_current_principal(None);
    }
}

/// `exchange` with extra request headers; returns the response head and raw body.
fn exchange_raw(method: &str, path: &str, bearer: Option<&str>, body: &Value, extra: &str) -> (u16, String, Vec<u8>) {
    exchange_with(context(), method, path, bearer, body.to_string().into_bytes(), "application/json", extra)
}

/// The full form: own context, raw body and content type.
fn exchange_with(
    context: ManagementRequestContext,
    method: &str,
    path: &str,
    bearer: Option<&str>,
    body: Vec<u8>,
    content_type: &str,
    extra: &str,
) -> (u16, String, Vec<u8>) {
    exchange_with_tokens(context, method, path, bearer, body, content_type, extra, (Some(ROOT), Some(ROOT)))
}

fn exchange_with_tokens(
    context: ManagementRequestContext,
    method: &str,
    path: &str,
    bearer: Option<&str>,
    body: Vec<u8>,
    content_type: &str,
    extra: &str,
    credentials: (Option<&str>, Option<&str>),
) -> (u16, String, Vec<u8>) {
    let label = format!("{method} {path}");
    exchange_with_response(context, method, path, bearer, body, content_type, extra, credentials, move |mut stream| {
        let started = std::time::Instant::now();
        // Native Git scans have their own 30-second budget. Let the handler close the socket.
        let mut response = vec![];
        stream.read_to_end(&mut response).unwrap_or_else(|error| panic!("{label} client read after {:?}: {error}", started.elapsed()));
        if started.elapsed() >= Duration::from_secs(10) {
            eprintln!("HTTP test completed {label} after {:?}", started.elapsed());
        }
        response
    })
}

fn exchange_with_response(
    context: ManagementRequestContext,
    method: &str,
    path: &str,
    bearer: Option<&str>,
    body: Vec<u8>,
    content_type: &str,
    extra: &str,
    credentials: (Option<&str>, Option<&str>),
    read: impl FnOnce(TcpStream) -> Vec<u8> + Send + 'static,
) -> (u16, String, Vec<u8>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let mut request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n",
        body.len()
    ).into_bytes();
    if let Some(bearer) = bearer {
        request.extend_from_slice(format!("Authorization: Bearer {bearer}\r\n").as_bytes());
    }
    request.extend_from_slice(extra.as_bytes());
    request.extend_from_slice(b"\r\n");
    request.extend_from_slice(&body);
    let client = std::thread::spawn(move || {
        let mut stream = TcpStream::connect(address).unwrap();
        stream.write_all(&request).unwrap();
        read(stream)
    });
    let (mut server, _) = listener.accept().unwrap();
    listeners::set_current_connection(Some(ConnectionInfo {
        remote: REMOTE.with(std::cell::Cell::get),
        peer: "127.0.0.1:43210".parse().unwrap(),
    }));
    listeners::set_current_client_token(None);
    crate::management::users::set_current_principal(None);
    crate::http::server::set_keep_alive(crate::http::server::KeepAlive::Off);
    crate::http::server::set_extra_response_headers(String::new());
    crate::http::server::set_accept_gzip(false);
    let (ordinary, root) = credentials;
    let handled = handle_management_request(&mut server, ordinary, root, context);
    listeners::set_current_connection(None);
    listeners::set_current_client_token(None);
    crate::management::users::set_current_principal(None);
    drop(server);
    handled.unwrap_or_else(|error| panic!("{method} {path} handler: {error:#}"));
    let response = client.join().unwrap();
    let split = response.windows(4).position(|v| v == b"\r\n\r\n").unwrap();
    let headers = std::str::from_utf8(&response[..split]).unwrap();
    let status = headers.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, headers.to_string(), response[split + 4..].to_vec())
}

#[test]
fn management_v2_without_credentials_denies_every_generic_route_family() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let routes = [
        ("GET", "/v2/capabilities"),
        ("GET", "/v2/sessions"),
        ("GET", "/v2/sessions/page"),
        ("GET", "/v2/sessions/changes"),
        ("GET", "/v2/sessions/cutex.fixture"),
        ("GET", "/v2/sessions/cutex.fixture/bootstrap"),
        ("GET", "/v2/sessions/cutex.fixture/history/interactions"),
        ("GET", "/v2/sessions/cutex.fixture/server-requests"),
        ("GET", "/v2/events"),
        ("GET", "/v2/events/stream"),
        ("GET", "/v2/summary"),
        ("GET", "/v2/summary/events"),
        ("GET", "/v2/projects/fixture/events"),
        ("GET", "/v2/projects/fixture/events/stream"),
        ("GET", "/v2/projects/fixture/background"),
        ("GET", "/v2/attention"),
        ("POST", "/v2/attention/read"),
        ("POST", "/v2/attention/dismiss"),
        ("POST", "/v2/summary/read"),
        ("GET", "/v2/notifications/states"),
        ("GET", "/v2/notifications/outbound"),
        ("GET", "/v2/notifications/deliveries"),
        ("GET", "/v2/notifications/session"),
        ("POST", "/v2/notifications/ack"),
        ("POST", "/v2/notifications/outbound"),
        ("POST", "/v2/notifications/test"),
        ("POST", "/v2/notifications/retry"),
        ("POST", "/v2/notifications/session"),
        ("POST", "/v2/sessions/cutex.fixture/app-server/requests"),
        ("POST", "/v2/sessions/cutex.fixture/app-server/server-request-responses"),
        ("POST", "/v2/sessions/cutex.fixture/cutex/requests"),
        ("GET", "/v2/host"),
        ("POST", "/v2/agent-management/actions"),
    ];
    for credential in [None, Some(""), Some(" \t ")] {
        for (method, path) in routes {
            let (status, _, body) = exchange_with_tokens(
                context(), method, path, None, b"{}".to_vec(), "application/json", "",
                (credential, credential),
            );
            let value: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!((status, code(&value)), (401, "unauthorized"), "{method} {path}");
        }
    }

    for (path, credentials) in [
        ("/v2/capabilities", (None, Some(ROOT))),
        ("/v2/host", (Some(ROOT), None)),
    ] {
        let (status, _, _) = exchange_with_tokens(
            context(), "GET", path, Some(ROOT), vec![], "application/json", "", credentials,
        );
        assert_eq!(status, 401, "{path}");
    }
    for (method, path, expected) in [
        ("GET", "/", 200),
        ("OPTIONS", "/v2/capabilities", 204),
        ("POST", "/v2/pair", 400),
    ] {
        let (status, _, _) = exchange_with_tokens(
            context(), method, path, None, b"{}".to_vec(), "application/json", "",
            (None, None),
        );
        assert_eq!(status, expected, "{method} {path}");
    }
}

#[test]
fn management_v2_accepts_configured_root_and_scoped_paired_devices() {
    use crate::management::client_tokens::DeviceScope;

    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    for path in ["/v2/capabilities", "/v2/host"] {
        let (status, _) = exchange("GET", path, Some(ROOT), &json!({}));
        assert_eq!(status, 200, "{path}");
        for bearer in [None, Some("fixture-unrecognized-bearer")] {
            assert_eq!(exchange("GET", path, bearer, &json!({})).0, 401, "{path}");
        }
    }
    let tokens = ClientTokenStore::open_default().unwrap();
    let (device, _) = tokens.issue_device_scoped(
        "fixture-owner", "Waveline fixture", "android", DeviceScope::Read,
    ).unwrap();
    UserStore::open_default().unwrap().bind_token(&device.token_id, Some(OWNER), "root").unwrap();
    REMOTE.with(|remote| remote.set(true));
    let (status, caps) = exchange("GET", "/v2/capabilities", Some(&device.token), &json!({}));
    let (write_status, write_error) = exchange(
        "POST", "/v2/notifications/outbound", Some(&device.token), &json!({}),
    );
    REMOTE.with(|remote| remote.set(false));
    assert_eq!(status, 200, "{caps}");
    assert_eq!(caps["user"]["scope"], "read");
    assert_eq!(caps["user"]["isOwner"], true);
    assert_eq!((write_status, code(&write_error)), (403, "device_scope_denied"));
}

fn code(value: &Value) -> &str {
    value.pointer("/error/code").and_then(Value::as_str).unwrap_or("")
}

#[test]
fn service_notifications_loopback_listener_accepts_only_the_non_browser_service_bearer() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let slug = "service-notification-http-test";
    let (status, service) = exchange("POST", "/v2/services", Some(ROOT), &json!({
        "slug": slug,
        "runtime": "integration",
        "displayName": "Service notification test",
        "lifetime": "persistent",
    }));
    assert_eq!(status, 201, "{service}");
    let settings = serde_json::to_value(crate::services::notifications::Settings {
        enabled: true,
        ..Default::default()
    }).unwrap();
    let (status, configured) = exchange(
        "PUT", &format!("/v2/services/{slug}/notification-settings"), Some(ROOT), &settings,
    );
    assert_eq!(status, 200, "{configured}");
    let (status, issued) = exchange(
        "POST", &format!("/v2/services/{slug}/notification-credential"), Some(ROOT),
        &json!({"mode": "manual"}),
    );
    assert_eq!(status, 201);
    let token = issued["token"].as_str().unwrap();
    assert!(token.starts_with("ctsvc1_"));

    let route = format!("/v2/services/{slug}/notifications");
    let body = json!({"title": "Synthetic service notice", "priority": "normal", "dedupKey": "loopback"});
    let (status, value) = exchange("POST", &route, Some(token), &body);
    assert_eq!(status, 201, "{value}");
    assert_eq!(value["disposition"], "accepted");
    let (status, _, response) = exchange_raw(
        "POST", &route, Some(token), &body, "Origin: https://service-notification.invalid\r\n",
    );
    assert_eq!(status, 401);
    assert_eq!(code(&serde_json::from_slice(&response).unwrap()), "service_credential_required");
}

#[test]
fn owner_user_and_pending_tokens_get_exactly_their_rights() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let tokens = ClientTokenStore::open_default().unwrap();
    // Existing token before the first users read: migrated to owner.
    let owner = tokens.issue("owner-desktop").unwrap();
    let users = UserStore::open_default().unwrap();
    assert_eq!(users.principal_for_token(&owner.token_id), crate::management::users::Principal::Owner);
    let pending = tokens.issue("ssh-device").unwrap();
    let user2 = users
        .create_user("User 2", None, Grant { projects: Projects::Only(vec!["p1".into()]), standalone_agents: vec![], send: false, ..Grant::default() }, "root")
        .unwrap();
    let device = tokens.issue("device-c").unwrap();
    users.bind_token(&device.token_id, Some(&user2.id), "root").unwrap();
    std::thread::sleep(Duration::from_millis(30));

    // Capabilities: every principal, with its own user.
    let (status, caps) = exchange("GET", "/v2/capabilities", Some(&owner.token), &json!({}));
    assert_eq!(status, 200);
    assert_eq!(caps["user"]["isOwner"], true);
    assert!(caps["featureList"].as_array().unwrap().iter().any(|f| f == "users"));
    let (_, caps) = exchange("GET", "/v2/capabilities", Some(ROOT), &json!({}));
    assert_eq!(caps["user"]["id"], OWNER);
    let (status, caps) = exchange("GET", "/v2/capabilities", Some(&pending.token), &json!({}));
    assert_eq!((status, &caps["user"]["pending"]), (200, &json!(true)));
    let (status, caps) = exchange("GET", "/v2/capabilities", Some(&device.token), &json!({}));
    assert_eq!(status, 200);
    assert_eq!(caps["user"]["id"], user2.id.as_str());
    assert_eq!(caps["user"]["grant"]["projects"], json!(["p1"]));
    let (status, host) = exchange("GET", "/v2/host", Some(&device.token), &json!({}));
    assert_eq!(status, 200);
    assert!(host.get("executable").is_none());

    // Pending: nothing else.
    for (method, path) in [("GET", "/v2/sessions"), ("GET", "/v2/settings"), ("GET", "/v2/summary"), ("GET", "/v2/storage"), ("POST", "/v2/storage/refresh")] {
        let (status, value) = exchange(method, path, Some(&pending.token), &json!({}));
        assert_eq!((status, code(&value)), (403, "access_pending"), "{method} {path}");
    }

    // Non-owner: owner routes refused, invisible objects 404, users API closed.
    for (method, path, body) in [
        ("GET", "/v2/settings", json!({})),
        ("GET", "/v2/storage", json!({})),
        ("POST", "/v2/storage/refresh", json!({})),
        ("GET", "/v2/users", json!({})),
        ("POST", "/v2/users", json!({"name": "escalate"})),
        ("PUT", &format!("/v2/users/token-bindings/{}", device.token_id) as &str, json!({"userId": "owner"})),
        ("PATCH", &format!("/v2/users/{}", user2.id) as &str, json!({"grant": {"projects": "all", "send": true}})),
        ("POST", "/v2/pairing-codes", json!({"userId": "owner"})),
        ("GET", "/v2/client-tokens", json!({})),
        ("PATCH", &format!("/v2/client-tokens/{}", device.token_id) as &str, json!({"name": "mine"})),
        ("GET", "/v2/peers", json!({})),
        ("GET", "/v2/fs/file?path=/etc/passwd", json!({})),
        ("POST", "/v2/terminals", json!({})),
        ("GET", "/v2/sessions?includeHidden=true", json!({})),
        ("GET", "/v2/sessions?lifecycle=retired", json!({})),
        ("GET", "/v2/brand-new-route", json!({})),
    ] {
        let (status, value) = exchange(method, path, Some(&device.token), &body);
        assert_eq!((status, code(&value)), (403, "owner_required"), "{method} {path}");
    }
    for (method, path, body) in [
        ("GET", "/v2/sessions/cutex.hidden", json!({})),
        ("GET", "/v2/sessions/cutex.hidden/bootstrap", json!({})),
        ("GET", "/v2/sessions/cutex.hidden/history", json!({})),
        ("GET", "/v2/sessions/cutex.hidden/bus-messages", json!({})),
        ("POST", "/v2/sessions/cutex.hidden/cutex/requests", json!({"requestId": "r", "method": "cutex/session/get", "params": {}})),
        ("POST", "/v2/sessions/cutex.hidden/app-server/requests", json!({"requestId": "r", "native": {"message": {"id": 1, "method": "thread/read"}}})),
        ("GET", "/v2/events?cutexSessionId=cutex.hidden", json!({})),
    ] {
        let (status, value) = exchange(method, path, Some(&device.token), &body);
        assert_eq!((status, code(&value)), (404, "session_not_found"), "{method} {path}");
    }
    let (status, value) = exchange("GET", "/v2/agent-management/projects/p2", Some(&device.token), &json!({}));
    assert_eq!((status, code(&value)), (404, "project_not_found"));

    // Storage is owner-only; a read uses no runtime callbacks and does not scan.
    for token in [&owner.token, ROOT] {
        let (status,value)=exchange("GET", "/v2/storage", Some(token), &json!({}));
        assert_eq!(status,200,"{value}");
        crate::management::v2::schema_export::assert_valid("storage","overview",&value);
        assert_eq!(value["walk"]["state"],"idle");
    }
    // The owner keeps everything, including the users API.
    let (status, listing) = exchange("GET", "/v2/users", Some(&owner.token), &json!({}));
    assert_eq!(status, 200);
    let tokens_view = listing["tokens"].as_array().unwrap();
    let find = |id: &str| tokens_view.iter().find(|t| t["tokenId"] == id).unwrap().clone();
    assert_eq!(find(&owner.token_id)["userId"], OWNER);
    assert_eq!(find(&pending.token_id)["pending"], true);
    assert_eq!(find(&device.token_id)["userId"], user2.id.as_str());
    assert!(!listing.to_string().contains("cxm1."), "no secrets in the listing");
    let (status, _) = exchange("GET", "/v2/users", Some(ROOT), &json!({}));
    assert_eq!(status, 200);

    // Owner assigns the pending device; it is then the user's.
    let (status, bound) = exchange(
        "PUT",
        &format!("/v2/users/token-bindings/{}", pending.token_id),
        Some(&owner.token),
        &json!({"userId": user2.id}),
    );
    assert_eq!((status, &bound["pending"]), (200, &json!(false)));
    std::thread::sleep(Duration::from_millis(30));
    let (status, value) = exchange("GET", "/v2/settings", Some(&pending.token), &json!({}));
    assert_eq!((status, code(&value)), (403, "owner_required"));
}

#[test]
fn rebinding_or_regranting_ends_open_streams_but_revocation_is_distinct() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::open_default().unwrap();
    let issued = tokens.issue("desktop").unwrap();
    users.bind_token(&issued.token_id, Some(OWNER), "root").unwrap();
    let mut request = crate::http::server::SimpleHttpRequest {
        method: "GET".into(),
        path: "/v2/events/stream".into(),
        headers: [("authorization".to_string(), format!("Bearer {}", issued.token))].into_iter().collect(),
        body: Vec::new(),
    };
    let verified = crate::management::client_tokens::authenticate_management_request_with(&mut request, Some(ROOT), &tokens).unwrap();
    assert!(verified.still_valid_in(&tokens));
    let user = users.create_user("C", None, Grant::default(), "root").unwrap();
    users.bind_token(&issued.token_id, Some(&user.id), "root").unwrap();
    std::thread::sleep(Duration::from_millis(30));
    assert!(!verified.still_valid_in(&tokens), "a rebound owner token must end its streams");

    // The access-changed frame (token still issued) differs from revoked.
    let mut out = Vec::new();
    listeners::write_revoked_frame(&mut out, &issued.token_id).unwrap();
    assert!(String::from_utf8_lossy(&out).starts_with("event: cutex/access/changed"));
    tokens.revoke(&issued.token_id).unwrap();
    let mut out = Vec::new();
    listeners::write_revoked_frame(&mut out, &issued.token_id).unwrap();
    assert!(String::from_utf8_lossy(&out).starts_with("event: cutex/device/revoked"));
}

#[test]
fn scoped_sessions_check_methods_send_and_input_types() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let mut store = crate::session::model::CutexSessionStore::default();
    for id in ["cutex.solo", "cutex.other"] {
        let mut record = crate::session::model::CutexSessionRecord::new(
            id.to_string(),
            None,
            "test-host".to_string(),
            "/tmp".to_string(),
            None,
        )
        .unwrap();
        record.exposed_to_backend = true;
        store.sessions.insert(id.to_string(), record);
    }
    let mut hidden = crate::session::model::CutexSessionRecord::new(
        "cutex.hidden".to_string(), None, "test-host".to_string(), "/tmp".to_string(), None,
    )
    .unwrap();
    hidden.exposed_to_backend = false;
    hidden.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
    store.sessions.insert("cutex.hidden".to_string(), hidden);
    let mut local = crate::session::model::CutexSessionRecord::new(
        "cutex.local-hidden".to_string(), None, "test-host".to_string(), "/tmp".to_string(), None,
    )
    .unwrap();
    local.exposed_to_backend = false;
    store.sessions.insert("cutex.local-hidden".to_string(), local);
    crate::session::store::save_cutex_session_store(&store).unwrap();
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::open_default().unwrap();
    let reader = users
        .create_user("Reader", None, Grant { standalone_agents: vec!["cutex.solo".into()], ..Grant::default() }, "root")
        .unwrap();
    let sender = users
        .create_user("Sender", None, Grant { standalone_agents: vec!["cutex.solo".into()], send: true, ..Grant::default() }, "root")
        .unwrap();
    let read_token = tokens.issue("reader").unwrap();
    let send_token = tokens.issue("sender").unwrap();
    users.bind_token(&read_token.token_id, Some(&reader.id), "root").unwrap();
    users.bind_token(&send_token.token_id, Some(&sender.id), "root").unwrap();
    std::thread::sleep(Duration::from_millis(30));

    let scope = Scope::load(&Grant { standalone_agents: vec!["cutex.solo".into()], ..Grant::default() }).unwrap();
    assert!(scope.sees_session("cutex.solo") && !scope.sees_session("cutex.other"));
    // The retired IM exposure flag no longer hides a durable agent: the grant decides.
    let unexposed_grant = Grant { standalone_agents: vec!["cutex.hidden".into()], ..Grant::default() };
    let unexposed = Scope::load(&unexposed_grant).unwrap();
    assert!(unexposed.sees_session("cutex.hidden"), "a granted unexposed durable agent is visible");
    assert!(!unexposed.sees_session("cutex.solo"), "grants still scope the user");
    let local_grant = Grant { standalone_agents: vec!["cutex.local-hidden".into()], ..Grant::default() };
    assert!(
        !Scope::load(&local_grant).unwrap().sees_session("cutex.local-hidden"),
        "an unexposed local-only session stays the owner's"
    );
    let all = Scope::load(&Grant { projects: Projects::All, ..Grant::default() }).unwrap();
    assert!(!all.sees_session("cutex.solo"), "\"all\" projects never includes standalone agents");

    let cutex = |method: &str, params: Value| json!({"requestId": "r-1", "method": method, "params": params});
    let text = json!({"clientUserMessageId": "m", "origin": {"kind": "desktop", "clientId": "c"}, "strategy": "queue", "input": [{"type": "text", "text": "hi"}]});
    let image = json!({"clientUserMessageId": "m", "origin": {"kind": "desktop", "clientId": "c"}, "strategy": "queue", "input": [{"type": "localImage", "path": "/etc/shadow"}]});
    let path = "/v2/sessions/cutex.solo/cutex/requests";
    for method in ["cutex/userInput/submit", "cutex/userInput/queue/steer"] {
        for join in [json!({"askId":"ask-live","attempt":1,"expectedTurnId":"turn-live","runtimeGeneration":7}), Value::Null, json!({})] {
            let mut params = if method.ends_with("submit") {
                let mut params = text.clone();
                params["strategy"] = json!("auto");
                params
            } else { json!({"queueId":"q","expectedRevision":1}) };
            params["joinDelegation"] = join;
            for token in [&read_token.token, &send_token.token] {
                let (status, value) = exchange("POST", path, Some(token), &cutex(method, params.clone()));
                assert_eq!((status, code(&value)), (403, "owner_required"), "{method}: {params}");
            }
        }
    }
    // The root owner's malformed join reaches ordinary schema validation.
    let mut owner_params = text.clone();
    owner_params["strategy"] = json!("auto");
    owner_params["joinDelegation"] = Value::Null;
    let (status, value) = exchange("POST", path, Some(ROOT), &cutex("cutex/userInput/submit", owner_params));
    assert_ne!(status, 403, "root owner must bypass the non-owner gate: {value}");
    let cases: Vec<(&str, Value, u16, &str)> = vec![
        (read_token.token.as_str(), cutex("cutex/session/retire", json!({})), 403, "owner_required"),
        (send_token.token.as_str(), cutex("cutex/session/delete", json!({})), 403, "owner_required"),
        (send_token.token.as_str(), cutex("cutex/ask/create", json!({})), 403, "owner_required"),
        (send_token.token.as_str(), cutex("cutex/runtime/online", json!({})), 403, "owner_required"),
        (read_token.token.as_str(), cutex("cutex/userInput/submit", text.clone()), 403, "send_not_granted"),
        (send_token.token.as_str(), cutex("cutex/userInput/submit", image), 403, "attachment_not_owned"),
    ];
    for (token, body, status, expected) in cases {
        let (got, value) = exchange("POST", path, Some(token), &body);
        assert_eq!((got, code(&value)), (status, expected), "{body}");
    }
    let native = |method: &str| json!({"requestId": "r", "native": {"message": {"id": 1, "method": method, "params": {"threadId": "t"}}}});
    let native_path = "/v2/sessions/cutex.solo/app-server/requests";
    for (token, method, expected) in [
        (send_token.token.as_str(), "turn/start", "owner_required"),
        (send_token.token.as_str(), "turn/steer", "owner_required"),
        (send_token.token.as_str(), "thread/settings/update", "owner_required"),
        (read_token.token.as_str(), "turn/interrupt", "send_not_granted"),
    ] {
        let (got, value) = exchange("POST", native_path, Some(token), &native(method));
        assert_eq!((got, code(&value)), (403, expected), "{method}");
    }
    let (got, value) = exchange("POST", "/v2/sessions/cutex.solo/app-server/server-request-responses", Some(&read_token.token), &json!({}));
    assert_eq!((got, code(&value)), (403, "send_not_granted"));
    let (got, value) = exchange("POST", "/v2/sessions/cutex.other/cutex/requests", Some(&send_token.token), &cutex("cutex/userInput/submit", text));
    assert_eq!((got, code(&value)), (404, "session_not_found"));
}

fn png(side: u32) -> Vec<u8> {
    let mut out = std::io::Cursor::new(Vec::new());
    image::DynamicImage::new_rgba8(side, side).write_to(&mut out, image::ImageFormat::Png).unwrap();
    out.into_inner()
}

#[test]
fn self_service_profiles_and_avatar_visibility() {
    use base64::Engine;
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let mut store = crate::session::model::CutexSessionStore::default();
    for id in ["cutex.profile-shared", "cutex.profile-apart"] {
        let mut record = crate::session::model::CutexSessionRecord::new(
            id.to_string(), None, "test-host".to_string(), "/tmp".to_string(), None,
        )
        .unwrap();
        record.exposed_to_backend = true;
        store.sessions.insert(id.to_string(), record);
    }
    crate::session::store::save_cutex_session_store(&store).unwrap();
    let tokens = ClientTokenStore::open_default().unwrap();
    let owner = tokens.issue("owner-desktop").unwrap();
    let users = UserStore::open_default().unwrap();
    users.snapshot().unwrap();
    let pending = tokens.issue("pending").unwrap();
    let shared = |send| Grant { standalone_agents: vec!["cutex.profile-shared".into()], send, ..Grant::default() };
    let alice = users.create_user("Alias A", None, shared(true), "root").unwrap();
    let bob = users.create_user("Alias B", None, shared(false), "root").unwrap();
    let carol = users
        .create_user("Alias C", None, Grant { standalone_agents: vec!["cutex.profile-apart".into()], ..Grant::default() }, "root")
        .unwrap();
    let a = tokens.issue("alice-laptop").unwrap();
    let b = tokens.issue("bob-laptop").unwrap();
    let c = tokens.issue("carol-laptop").unwrap();
    users.bind_token(&a.token_id, Some(&alice.id), "root").unwrap();
    users.bind_token(&b.token_id, Some(&bob.id), "root").unwrap();
    users.bind_token(&c.token_id, Some(&carol.id), "root").unwrap();
    std::thread::sleep(Duration::from_millis(30));

    let avatar = |side| json!({"contentType": "image/png", "data": base64::engine::general_purpose::STANDARD.encode(png(side))});

    // Everyone assigned reads and edits only their own record.
    let (status, me) = exchange("GET", "/v2/users/me", Some(&a.token), &json!({}));
    assert_eq!(status, 200);
    assert_eq!(me["user"], json!({"id": alice.id, "name": "Alias A", "isOwner": false, "displayName": null, "avatarEtag": null}));
    crate::management::v2::schema_export::assert_valid("users", "selfProfile", &me);
    let (status, me) = exchange("PATCH", "/v2/users/me", Some(&a.token), &json!({"displayName": "Alice", "avatar": avatar(128)}));
    assert_eq!(status, 200, "{me}");
    assert_eq!(me["user"]["displayName"], "Alice");
    let alice_etag = me["user"]["avatarEtag"].as_str().unwrap().to_string();
    assert_eq!(alice_etag.len(), 16);
    let (status, me) = exchange("PATCH", "/v2/users/me", Some(&owner.token), &json!({"displayName": "Riley", "avatar": avatar(64)}));
    assert_eq!((status, &me["user"]["id"]), (200, &json!(OWNER)));
    let (status, me) = exchange("GET", "/v2/users/me", Some(ROOT), &json!({}));
    assert_eq!((status, &me["user"]["displayName"]), (200, &json!("Riley")), "root credential = owner");

    for (body, expected) in [
        (json!({"grant": {"projects": "all", "send": true}}), "invalid_request"),
        (json!({"name": "rename my alias"}), "invalid_request"),
        (json!({"displayName": ""}), "invalid_request"),
        (json!({"avatar": {"contentType": "image/webp", "data": base64::engine::general_purpose::STANDARD.encode(png(128))}}), "invalid_avatar"),
        (json!({"avatar": avatar(600)}), "invalid_avatar"),
    ] {
        let (status, value) = exchange("PATCH", "/v2/users/me", Some(&b.token), &body);
        assert_eq!((status, code(&value)), (400, expected), "{body}");
    }
    let (status, value) = exchange("PATCH", "/v2/users/me", Some(&pending.token), &json!({"displayName": "Mallory"}));
    assert_eq!((status, code(&value)), (403, "access_pending"));
    let (status, value) = exchange("GET", &format!("/v2/users/{}/avatar", alice.id), Some(&pending.token), &json!({}));
    assert_eq!((status, code(&value)), (403, "access_pending"));
    // Another user's record or the users API stay the owner's.
    let (status, value) = exchange("PATCH", &format!("/v2/users/{}", bob.id), Some(&a.token), &json!({"name": "x"}));
    assert_eq!((status, code(&value)), (403, "owner_required"));

    // Capabilities and the owner's listing carry the profile.
    let (_, caps) = exchange("GET", "/v2/capabilities", Some(&a.token), &json!({}));
    assert!(caps["featureList"].as_array().unwrap().iter().any(|f| f == "users-self-profile"));
    assert_eq!((&caps["user"]["displayName"], &caps["user"]["avatarEtag"]), (&json!("Alice"), &json!(alice_etag)));
    crate::management::v2::schema_export::assert_valid("users", "capabilityUser", &caps["user"]);
    let (_, caps) = exchange("GET", "/v2/capabilities", Some(&owner.token), &json!({}));
    assert_eq!(caps["user"]["displayName"], "Riley");
    let (_, caps) = exchange("GET", "/v2/capabilities", Some(&pending.token), &json!({}));
    assert!(caps["user"].get("displayName").is_none());
    let (status, listing) = exchange("GET", "/v2/users", Some(&owner.token), &json!({}));
    assert_eq!(status, 200);
    crate::management::v2::schema_export::assert_valid("users", "userList", &listing);
    let row = |id: &str| listing["users"].as_array().unwrap().iter().find(|u| u["id"] == id).unwrap().clone();
    assert_eq!((row(&alice.id)["name"].clone(), row(&alice.id)["displayName"].clone()), (json!("Alias A"), json!("Alice")));
    assert_eq!(row(&bob.id)["avatarEtag"], Value::Null);

    // Avatars: owner sees everyone, a user the owner, itself and users sharing an agent.
    let avatar_path = |id: &str| format!("/v2/users/{id}/avatar");
    let (status, head, bytes) = exchange_raw("GET", &avatar_path(&alice.id), Some(&owner.token), &json!({}), "");
    assert_eq!(status, 200);
    assert!(head.contains("Content-Type: image/png") && head.contains(&format!("ETag: \"{alice_etag}\"")), "{head}");
    assert_eq!(bytes, png(128));
    let (status, _, bytes) = exchange_raw("GET", &avatar_path(&alice.id), Some(&b.token), &json!({}), &format!("If-None-Match: \"{alice_etag}\"\r\n"));
    assert_eq!((status, bytes.len()), (304, 0), "shared agent → visible, ETag honoured");
    let (status, _, _) = exchange_raw("GET", &avatar_path(OWNER), Some(&c.token), &json!({}), "");
    assert_eq!(status, 200, "everyone sees the owner");
    let (status, value) = exchange("GET", &avatar_path(&alice.id), Some(&c.token), &json!({}));
    assert_eq!((status, code(&value)), (404, "avatar_not_found"), "no shared agent → invisible");
    let (status, value) = exchange("GET", &avatar_path(&bob.id), Some(&a.token), &json!({}));
    assert_eq!((status, code(&value)), (404, "avatar_not_found"), "visible but no avatar");

    // actingUser of a non-owner send carries the profile.
    crate::management::users::set_current_principal(Some(users.principal_for_token(&a.token_id)));
    let acting = crate::management::users::current_acting_user().unwrap();
    crate::management::users::set_current_principal(None);
    assert_eq!(acting, json!({"id": alice.id, "name": "Alias A", "displayName": "Alice", "avatarEtag": alice_etag}));
    crate::management::v2::schema_export::assert_valid("users", "actingUser", &acting);

    // Clearing; deleting a user drops its profile.
    let (status, me) = exchange("PATCH", "/v2/users/me", Some(&a.token), &json!({"avatar": null}));
    assert_eq!((status, &me["user"]["avatarEtag"]), (200, &Value::Null));
    users.bind_token(&c.token_id, None, "root").unwrap();
    let (status, _) = exchange("PATCH", "/v2/users/me", Some(&b.token), &json!({"displayName": "Bob"}));
    assert_eq!(status, 200);
    users.bind_token(&b.token_id, None, "root").unwrap();
    let (status, _) = exchange("DELETE", &format!("/v2/users/{}", bob.id), Some(&owner.token), &json!({}));
    assert_eq!(status, 200);
    let profiles = crate::management::user_profiles::ProfileStore::open_default().unwrap();
    assert!(profiles.snapshot().unwrap().profile(&bob.id).is_none());
}

/// user-own-token / user-own-devices: every connection sees its own token;
/// owner, root and members list / revoke only their own devices; pending
/// devices get 403 user_pending.
#[test]
fn own_token_and_own_devices_for_owner_member_pending_and_root() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let tokens = ClientTokenStore::open_default().unwrap();
    let (owner, _) = tokens.issue_device("owner-desktop", "Owner PC", "windows").unwrap();
    let users = UserStore::open_default().unwrap();
    users.snapshot().unwrap();
    let (owner_phone, _) = tokens.issue_device("owner-phone", "Owner Phone", "android").unwrap();
    users.bind_token(&owner_phone.token_id, Some(OWNER), "root").unwrap();
    let alice = users.create_user("Alice", None, Grant::default(), "root").unwrap();
    let bob = users.create_user("Bob", None, Grant::default(), "root").unwrap();
    let (a1, _) = tokens.issue_device("alice-laptop", "Alice Laptop", "linux").unwrap();
    let a2 = tokens.issue("alice-cli").unwrap();
    let (b1, _) = tokens.issue_device("bob-laptop", "Bob Laptop", "macos").unwrap();
    let (pending, _) = tokens.issue_device("stranger", "Stranger PC", "windows").unwrap();
    users.bind_token(&a1.token_id, Some(&alice.id), "root").unwrap();
    users.bind_token(&a2.token_id, Some(&alice.id), "root").unwrap();
    users.bind_token(&b1.token_id, Some(&bob.id), "root").unwrap();
    tokens.rename(&a1.token_id, Some("Alice's work laptop")).unwrap();
    std::thread::sleep(Duration::from_millis(30));

    // C1: capabilities user.token, for every kind of connection.
    let caps = |bearer: &str| exchange("GET", "/v2/capabilities", Some(bearer), &json!({})).1;
    let value = caps(&a1.token);
    assert!(value["featureList"].as_array().unwrap().iter().any(|f| f == "user-own-token"));
    assert!(value["featureList"].as_array().unwrap().iter().any(|f| f == "user-own-devices"));
    assert_eq!(value["user"]["token"], json!({
        "id": a1.token_id, "label": "alice-laptop", "deviceName": "Alice Laptop",
        "ownerName": "Alice's work laptop", "platform": "linux", "scope": "full", "issuedVia": "pairing",
    }));
    crate::management::v2::schema_export::assert_valid("users", "capabilityUser", &value["user"]);
    let value = caps(&a2.token);
    assert_eq!(value["user"]["token"], json!({
        "id": a2.token_id, "label": "alice-cli", "deviceName": null, "ownerName": null, "platform": null, "scope": "full", "issuedVia": "hostCli",
    }));
    let value = caps(&owner.token);
    assert_eq!((&value["user"]["isOwner"], &value["user"]["token"]["id"]), (&json!(true), &json!(owner.token_id)));
    crate::management::v2::schema_export::assert_valid("users", "capabilityUser", &value["user"]);
    let value = caps(&pending.token);
    assert_eq!((&value["user"]["pending"], &value["user"]["token"]["deviceName"]), (&json!(true), &json!("Stranger PC")));
    crate::management::v2::schema_export::assert_valid("users", "capabilityUser", &value["user"]);
    let value = caps(ROOT);
    assert_eq!(value["user"]["token"], Value::Null, "root credential: no client token");
    crate::management::v2::schema_export::assert_valid("users", "capabilityUser", &value["user"]);

    // C2: listing — a member sees exactly its own tokens, current flagged.
    let devices = |bearer: &str| exchange("GET", "/v2/users/me/devices", Some(bearer), &json!({}));
    let ids = |value: &Value| {
        let mut ids: Vec<(String, bool)> = value["devices"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| (d["tokenId"].as_str().unwrap().to_string(), d["current"].as_bool().unwrap()))
            .collect();
        ids.sort();
        ids
    };
    let sorted = |mut v: Vec<(String, bool)>| { v.sort(); v };
    let (status, value) = devices(&a1.token);
    assert_eq!(status, 200, "{value}");
    crate::management::v2::schema_export::assert_valid("users", "ownDevices", &value);
    assert_eq!(value["userId"], json!(alice.id));
    assert_eq!(ids(&value), sorted(vec![(a1.token_id.clone(), true), (a2.token_id.clone(), false)]));
    let item = value["devices"].as_array().unwrap().iter().find(|d| d["tokenId"] == a1.token_id).unwrap().clone();
    assert_eq!((&item["ownerName"], &item["deviceName"], &item["kind"], &item["pending"], &item["userId"]),
        (&json!("Alice's work laptop"), &json!("Alice Laptop"), &json!("device"), &json!(false), &json!(alice.id)));
    let (_, value) = devices(&b1.token);
    assert_eq!(ids(&value), vec![(b1.token_id.clone(), true)]);
    // Owner token and root: the owner user's devices.
    let (status, value) = devices(&owner.token);
    assert_eq!((status, &value["userId"]), (200, &json!(OWNER)));
    assert_eq!(ids(&value), sorted(vec![(owner.token_id.clone(), true), (owner_phone.token_id.clone(), false)]));
    let (status, value) = devices(ROOT);
    assert_eq!(status, 200);
    assert_eq!(ids(&value), sorted(vec![(owner.token_id.clone(), false), (owner_phone.token_id.clone(), false)]));
    // Pending: 403 user_pending on both routes.
    let (status, value) = devices(&pending.token);
    assert_eq!((status, code(&value)), (403, "user_pending"));
    let path = |id: &str| format!("/v2/users/me/devices/{id}");
    let (status, value) = exchange("DELETE", &path(&pending.token_id), Some(&pending.token), &json!({}));
    assert_eq!((status, code(&value)), (403, "user_pending"));

    // Removal: another user's / the owner's / an unknown token reads as 404.
    for target in [&b1.token_id, &owner.token_id, &pending.token_id, &"mct-doesnotexist".to_string()] {
        let (status, value) = exchange("DELETE", &path(target), Some(&a1.token), &json!({}));
        assert_eq!((status, code(&value)), (404, "client_token_not_found"), "{target}");
    }
    let (status, value) = exchange("DELETE", &path(&a2.token_id), Some(&owner.token), &json!({}));
    assert_eq!((status, code(&value)), (404, "client_token_not_found"), "the owner's me = the owner user only");
    // Other methods stay closed for members.
    let (status, value) = exchange("POST", "/v2/users/me/devices", Some(&a1.token), &json!({}));
    assert_eq!((status, code(&value)), (403, "owner_required"));
    let (status, value) = exchange("GET", &path(&a2.token_id), Some(&a1.token), &json!({}));
    assert_eq!((status, code(&value)), (403, "owner_required"));
    let (status, value) = exchange("POST", "/v2/users/me/devices", Some(ROOT), &json!({}));
    assert_eq!((status, code(&value)), (405, "method_not_allowed"));

    // A member removes its other device, then itself (= signing out).
    let (status, value) = exchange("DELETE", &path(&a2.token_id), Some(&a1.token), &json!({}));
    assert_eq!(status, 200, "{value}");
    assert_eq!(value, json!({"tokenId": a2.token_id, "revoked": true, "current": false}));
    crate::management::v2::schema_export::assert_valid("users", "ownDeviceRevoked", &value);
    assert!(tokens.list().unwrap().iter().all(|t| t.token_id != a2.token_id));
    let (status, _) = devices(&a2.token);
    assert_eq!(status, 401, "a revoked token is refused");
    let (status, value) = exchange("DELETE", &path(&a1.token_id), Some(&a1.token), &json!({}));
    assert_eq!((status, &value["current"]), (200, &json!(true)));
    std::thread::sleep(Duration::from_millis(30));
    let (status, _) = devices(&a1.token);
    assert_eq!(status, 401, "self-removal signs the device out");
    // The owner removes its own phone; root sees the rest.
    let (status, _) = exchange("DELETE", &path(&owner_phone.token_id), Some(ROOT), &json!({}));
    assert_eq!(status, 200);
    let (_, value) = devices(&owner.token);
    assert_eq!(ids(&value), vec![(owner.token_id.clone(), true)]);
    // Bob and the pending device were untouched.
    let remaining: Vec<String> = tokens.list().unwrap().into_iter().map(|t| t.token_id).collect();
    assert!(remaining.contains(&b1.token_id) && remaining.contains(&pending.token_id));
}

/// Person identity through the dispatcher: challenge / claim for every
/// principal (pending included), auto-binding, owner-only key management
/// and the decorated listing.
#[test]
fn person_identity_claims_and_owner_key_management() {
    use base64::Engine;
    use ring::signature::KeyPair;
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::open_default().unwrap();
    let b64 = |bytes: &[u8]| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
    let person = |seed: u8| ring::signature::Ed25519KeyPair::from_seed_unchecked(&[seed; 32]).unwrap();
    let (me, colleague) = (person(11), person(12));
    let public = |pair: &ring::signature::Ed25519KeyPair| b64(pair.public_key().as_ref());
    let challenge = |bearer: &str| {
        let (status, value) = exchange("GET", "/v2/identity/challenge", Some(bearer), &json!({}));
        assert_eq!(status, 200, "{value}");
        crate::management::v2::schema_export::assert_valid("users", "identityChallenge", &value);
        value
    };
    let signed = |pair: &ring::signature::Ed25519KeyPair, challenge: &Value| {
        let message = crate::management::persons::signing_message(
            challenge["hostId"].as_str().unwrap(),
            challenge["nonce"].as_str().unwrap(),
            challenge["tokenId"].as_str().unwrap(),
        );
        json!({"publicKey": public(pair), "signature": b64(pair.sign(message.as_bytes()).as_ref()), "nonce": challenge["nonce"]})
    };

    let owner_device = tokens.issue("owner-desktop").unwrap();
    users.snapshot().unwrap();
    // The local desktop (root credential) records its person on owner.
    let c = challenge(ROOT);
    assert_eq!(c["tokenId"], "root");
    let (status, result) = exchange("POST", "/v2/identity/claim", Some(ROOT), &signed(&me, &c));
    assert_eq!((status, &result["outcome"]), (200, &json!("ownerKeyAdded")), "{result}");
    crate::management::v2::schema_export::assert_valid("users", "identityClaimResult", &result);
    // Each nonce works once.
    let (status, value) = exchange("POST", "/v2/identity/claim", Some(ROOT), &signed(&me, &c));
    assert_eq!((status, code(&value)), (400, "challenge_invalid"));

    // A pending device of the same person: bound to owner at once.
    let laptop = tokens.issue("laptop").unwrap();
    std::thread::sleep(Duration::from_millis(30));
    assert_eq!(users.principal_for_token(&laptop.token_id), crate::management::users::Principal::Pending);
    let c = challenge(&laptop.token);
    assert_eq!(c["tokenId"], laptop.token_id.as_str());
    // A wrong signature spends the nonce and changes nothing.
    let mut forged = signed(&colleague, &c);
    forged["publicKey"] = json!(public(&me));
    let (status, value) = exchange("POST", "/v2/identity/claim", Some(&laptop.token), &forged);
    assert_eq!((status, code(&value)), (400, "invalid_signature"));
    let (status, value) = exchange("POST", "/v2/identity/claim", Some(&laptop.token), &signed(&me, &c));
    assert_eq!((status, code(&value)), (400, "challenge_invalid"));
    // A claim signed for another token does not verify for this caller.
    let c = challenge(&laptop.token);
    let mut other_token = c.clone();
    other_token["tokenId"] = json!(owner_device.token_id);
    let (status, value) = exchange("POST", "/v2/identity/claim", Some(&laptop.token), &signed(&me, &other_token));
    assert_eq!((status, code(&value)), (400, "invalid_signature"));
    // Without `nonce` the caller's live nonces are tried.
    let c = challenge(&laptop.token);
    let mut body = signed(&me, &c);
    body.as_object_mut().unwrap().remove("nonce");
    let (status, result) = exchange("POST", "/v2/identity/claim", Some(&laptop.token), &body);
    assert_eq!(status, 200, "{result}");
    assert_eq!((&result["outcome"], &result["userId"], &result["pending"]), (&json!("autoBound"), &json!(OWNER), &json!(false)));
    std::thread::sleep(Duration::from_millis(30));
    let (status, _) = exchange("GET", "/v2/users", Some(&laptop.token), &json!({}));
    assert_eq!(status, 200, "an auto-bound owner device has owner rights");

    // An unknown person on a pending device stays pending, with its name.
    let guest = tokens.issue("guest").unwrap();
    std::thread::sleep(Duration::from_millis(30));
    let c = challenge(&guest.token);
    let mut body = signed(&colleague, &c);
    body["displayName"] = json!("Colleague");
    let (status, result) = exchange("POST", "/v2/identity/claim", Some(&guest.token), &body);
    assert_eq!((status, &result["outcome"], &result["pending"]), (200, &json!("pending"), &json!(true)), "{result}");
    let (status, value) = exchange("GET", "/v2/settings", Some(&guest.token), &json!({}));
    assert_eq!((status, code(&value)), (403, "access_pending"));
    // Key management is the owner's.
    let user = users.create_user("Colleague", None, Grant::default(), "root").unwrap();
    let keys_path = format!("/v2/users/{}/person-keys", user.id);
    for bearer in [&guest.token] {
        let (status, value) = exchange("PUT", &keys_path, Some(bearer), &json!({"personKeys": []}));
        assert_eq!((status, code(&value)), (403, "access_pending"));
    }
    let (status, value) = exchange("PUT", &keys_path, Some(&laptop.token), &json!({"personKeys": [{"publicKey": public(&me)}]}));
    assert_eq!((status, code(&value)), (409, "person_key_in_use"));
    let (status, value) = exchange("PUT", &keys_path, Some(&laptop.token), &json!({"personKeys": [{"publicKey": public(&colleague), "label": "Colleague"}]}));
    assert_eq!(status, 200, "{value}");
    crate::management::v2::schema_export::assert_valid("users", "personKeysResult", &value);
    let (status, _) = exchange("PATCH", "/v2/users/owner/person-keys", Some(&laptop.token), &json!({}));
    assert_eq!(status, 405);
    // The colleague's next claim on that pending device binds it.
    let c = challenge(&guest.token);
    let (_, result) = exchange("POST", "/v2/identity/claim", Some(&guest.token), &signed(&colleague, &c));
    assert_eq!((&result["outcome"], &result["userId"]), (&json!("autoBound"), &json!(user.id)));
    // A bound device presenting another person is only recorded.
    let c = challenge(&guest.token);
    let (_, result) = exchange("POST", "/v2/identity/claim", Some(&guest.token), &signed(&me, &c));
    assert_eq!((&result["outcome"], &result["userId"], &result["personUserId"]), (&json!("recorded"), &json!(user.id), &json!(OWNER)));

    // The owner's listing.
    let (status, listing) = exchange("GET", "/v2/users", Some(&laptop.token), &json!({}));
    assert_eq!(status, 200);
    crate::management::v2::schema_export::assert_valid("users", "userList", &listing);
    let row = |id: &str| listing["users"].as_array().unwrap().iter().find(|u| u["id"] == id).unwrap().clone();
    assert_eq!(row(OWNER)["personKeys"][0]["publicKey"], public(&me));
    assert_eq!(row(&user.id)["personKeys"][0]["label"], "Colleague");
    assert_eq!(listing["tokenPersons"][&laptop.token_id], public(&me));
    let token = listing["tokens"].as_array().unwrap().iter().find(|t| t["tokenId"] == guest.token_id.as_str()).unwrap();
    assert_eq!(token["person"]["publicKey"], public(&me));
    assert_eq!(token["person"]["previousPublicKey"], public(&colleague));
    assert_eq!(token["person"]["displayName"], "Colleague");
    assert!(!listing.to_string().contains("cxm1."), "no secrets in the listing");
    let (_, caps) = exchange("GET", "/v2/capabilities", Some(&guest.token), &json!({}));
    assert!(caps["featureList"].as_array().unwrap().iter().any(|f| f == "person-identity"));
    // Other methods on the identity routes are not for non-owners.
    let (status, value) = exchange("DELETE", "/v2/identity/claim", Some(&guest.token), &json!({}));
    assert_eq!((status, code(&value)), (403, "owner_required"));

    // Acknowledging the change (owner only) clears previousPublicKey.
    let ack = format!("/v2/users/token-persons/{}/previous", guest.token_id);
    let (status, value) = exchange("DELETE", &ack, Some(&guest.token), &json!({}));
    assert_eq!((status, code(&value)), (403, "owner_required"));
    let (status, value) = exchange("DELETE", &ack, Some(&laptop.token), &json!({}));
    assert_eq!((status, &value["cleared"]), (200, &json!(true)), "{value}");
    crate::management::v2::schema_export::assert_valid("users", "tokenPersonPreviousCleared", &value);
    let (_, listing) = exchange("GET", "/v2/users", Some(ROOT), &json!({}));
    crate::management::v2::schema_export::assert_valid("users", "userList", &listing);
    let token = listing["tokens"].as_array().unwrap().iter().find(|t| t["tokenId"] == guest.token_id.as_str()).unwrap();
    assert_eq!((&token["person"]["previousPublicKey"], &token["person"]["publicKey"]), (&Value::Null, &json!(public(&me))));
    assert_eq!(users.principal_for_token(&guest.token_id), crate::management::users::Principal::User {
        id: user.id.clone(), name: "Colleague".into(), grant: Grant::default(),
    });
    let (status, value) = exchange("DELETE", "/v2/users/token-persons/mct-missing/previous", Some(ROOT), &json!({}));
    assert_eq!((status, code(&value)), (404, "client_token_not_found"));
}

#[test]
fn narrowed_host_cli_owner_tokens_cannot_read_host_control_credentials() {
    use crate::management::client_tokens::DeviceScope;
    let _lock = crate::config::paths::test_home_env_lock();
    let instance = PrivateInstance::new();
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::open_default().unwrap();
    let full = tokens.issue("secret-full-owner").unwrap();
    users.snapshot().unwrap();
    let mut config = crate::config::store::load_codez_config();
    config.agent_bus_token = Some("synthetic-control-secret-audit".into());
    crate::config::store::save_codez_config(&config).unwrap();
    let config = crate::config::paths::config_path().unwrap();
    let link = crate::config::paths::config_dir().unwrap().join("runtime/profile-link/secret-v1");
    std::fs::create_dir_all(link.parent().unwrap()).unwrap();
    std::fs::write(&link,"synthetic-control-secret-audit").unwrap();
    let report = instance.root.join("report.txt");
    std::fs::write(&report,"ordinary report").unwrap();
    let url = |path: &std::path::Path| format!("/v2/fs/file?path={}", url::form_urlencoded::byte_serialize(path.to_string_lossy().as_bytes()).collect::<String>());
    for scope in [DeviceScope::Read, DeviceScope::Chat] {
        let token = tokens.issue_scoped("narrowed-secret-owner",scope).unwrap();
        users.bind_token(&token.token_id,Some(OWNER),"root").unwrap();
        let caps = exchange("GET","/v2/capabilities",Some(&token.token),&json!({})).1;
        assert_eq!(caps["user"]["ownerLocal"],true,"location semantics remain unchanged");
        for secret in [&config,&link] {
            let (status,value) = exchange("GET",&url(secret),Some(&token.token),&json!({}));
            assert_eq!(status,403,"a narrowed token could recover a control credential");
            assert!(!value.to_string().contains("synthetic-control-secret-audit"));
        }
        assert_eq!(exchange("GET",&url(&report),Some(&token.token),&json!({})).0,200);
    }
    for bearer in [ROOT,full.token.as_str()] {
        assert_eq!(exchange("GET",&url(&config),Some(bearer),&json!({})).0,200);
    }
}

/// A context whose session lookups work on the private instance (empty
/// registry, no runtime); user input stops at a marker error.
fn p2_context() -> ManagementRequestContext {
    let mut context = context();
    context.load_registry = || Ok(Default::default());
    context.load_runtime_status = |_| Ok(None);
    context.handle_user_input = |_| {
        Err(crate::management::v2::user_input::UserInputExecutionError {
            stage: "route".into(),
            code: "test_user_input_reached".into(),
            message: "the access gate let the input through".into(),
            retryable: false,
            details: json!({}),
            outcome_unknown: false,
        })
    };
    context
}

fn p2_exchange(method: &str, path: &str, bearer: &str, body: &Value) -> (u16, Value) {
    let (status, _, body) = exchange_with(p2_context(), method, path, Some(bearer), body.to_string().into_bytes(), "application/json", "");
    (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
}

/// P2 access (capability users-p2-access): read-only workspace files of
/// visible agents, own attachments as images, delegation commands on
/// visible asks.
#[test]
fn p2_users_read_workspaces_send_own_images_and_act_on_visible_asks() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let instance = PrivateInstance::new();
    let work = instance.root.join("work");
    std::fs::create_dir_all(work.join("src")).unwrap();
    std::fs::write(work.join("src/main.rs"), "fn main() {}\n").unwrap();
    std::fs::write(instance.root.join("outside-secret.txt"), "secret").unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(instance.root.join("outside-secret.txt"), work.join("escape.txt")).unwrap();
    let has_git = std::process::Command::new("git").args(["init", "-q"]).current_dir(&work).status().is_ok_and(|s| s.success());
    let host = crate::platform::host::current_host_name();
    let mut store = crate::session::model::CutexSessionStore::default();
    for (id, cwd, exposed) in [
        ("cutex.p2-solo", work.clone(), true),
        ("cutex.p2-other", work.clone(), true),
        ("cutex.p2-broad", instance.root.clone(), true),
        ("cutex.p2-unexposed", work.clone(), false),
    ] {
        let mut record = crate::session::model::CutexSessionRecord::new(
            id.to_string(), None, host.clone(), cwd.to_string_lossy().into_owned(), None,
        )
        .unwrap();
        record.exposed_to_backend = exposed;
        record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
        store.sessions.insert(id.to_string(), record);
    }
    crate::session::store::save_cutex_session_store(&store).unwrap();
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::open_default().unwrap();
    users.snapshot().unwrap();
    let visible = vec!["cutex.p2-solo".to_string(), "cutex.p2-broad".to_string(), "cutex.p2-unexposed".to_string()];
    let reader = users.create_user("Reader", None, Grant { standalone_agents: visible.clone(), ..Grant::default() }, "root").unwrap();
    let sender = users.create_user("Sender", None, Grant { standalone_agents: visible.clone(), send: true, ..Grant::default() }, "root").unwrap();
    let read_token = tokens.issue("p2-reader").unwrap();
    let send_token = tokens.issue("p2-sender").unwrap();
    let send_token_2 = tokens.issue("p2-sender-phone").unwrap();
    users.bind_token(&read_token.token_id, Some(&reader.id), "root").unwrap();
    users.bind_token(&send_token.token_id, Some(&sender.id), "root").unwrap();
    users.bind_token(&send_token_2.token_id, Some(&sender.id), "root").unwrap();
    std::thread::sleep(Duration::from_millis(30));
    let (_, caps) = exchange("GET", "/v2/capabilities", Some(&read_token.token), &json!({}));
    assert!(caps["featureList"].as_array().unwrap().iter().any(|f| f == "users-p2-access"));

    // (a) Read-only files of a visible agent's cwd, read grant suffices.
    let (status, dir) = p2_exchange("GET", "/v2/sessions/cutex.p2-solo/fs/dir", &read_token.token, &json!({}));
    assert_eq!(status, 200, "{dir}");
    assert!(dir["entries"].as_array().unwrap().iter().any(|e| e["name"] == "src"), "{dir}");
    let (status, file) = p2_exchange("GET", "/v2/sessions/cutex.p2-solo/fs/file?path=src/main.rs", &read_token.token, &json!({}));
    assert_eq!((status, &file["content"]), (200, &json!("fn main() {}\n")), "{file}");
    let (status, _) = p2_exchange("GET", "/v2/sessions/cutex.p2-solo/fs/search?q=main", &read_token.token, &json!({}));
    assert_eq!(status, 200);
    let (status, git) = p2_exchange("GET", "/v2/sessions/cutex.p2-solo/git/status", &read_token.token, &json!({}));
    assert_eq!(status, 200, "{git}");
    for (path, expected) in [
        ("/v2/sessions/cutex.p2-solo/fs/file?path=../outside-secret.txt", (403, "path_outside_root")),
        ("/v2/sessions/cutex.p2-solo/fs/file?path=src/../../outside-secret.txt", (403, "path_outside_root")),
        ("/v2/sessions/cutex.p2-broad/fs/dir", (403, "workspace_root_too_broad")),
        ("/v2/sessions/cutex.p2-broad/fs/file?path=.cutex/config.json", (403, "workspace_root_too_broad")),
        ("/v2/sessions/cutex.p2-other/fs/dir", (404, "session_not_found")),
        ("/v2/projects/p-not-granted/fs/dir", (404, "project_not_found")),
    ] {
        let (status, value) = p2_exchange("GET", path, &read_token.token, &json!({}));
        assert_eq!((status, code(&value)), expected, "{path}");
    }
    // A granted agent with the retired IM exposure flag off is visible like any other.
    let (status, value) = p2_exchange("GET", "/v2/sessions/cutex.p2-unexposed/fs/dir", &read_token.token, &json!({}));
    assert_eq!(status, 200, "{value}");
    #[cfg(unix)]
    {
        let (status, value) = p2_exchange("GET", "/v2/sessions/cutex.p2-solo/fs/file?path=escape.txt", &read_token.token, &json!({}));
        assert_eq!((status, code(&value)), (403, "path_outside_root"), "symlink escape");
    }
    if has_git {
        let (status, value) = p2_exchange("GET", "/v2/sessions/cutex.p2-solo/git/diff?path=../outside-secret.txt", &read_token.token, &json!({}));
        assert_eq!((status, code(&value)), (403, "path_outside_root"));
        let (status, value) = p2_exchange("GET", "/v2/sessions/cutex.p2-solo/git/diff?path=src/main.rs", &read_token.token, &json!({}));
        assert_eq!(status, 200, "{value}");
        assert!(value.to_string().contains("fn main"), "untracked file diffed against /dev/null: {value}");
        #[cfg(unix)]
        {
            let (status, value) = p2_exchange("GET", "/v2/sessions/cutex.p2-solo/git/diff?path=escape.txt", &read_token.token, &json!({}));
            assert_eq!(status, 200, "{value}");
            assert!(!value.to_string().contains("secret"), "an untracked symlink out of the root is not diffed: {value}");
        }
    }
    // Writes, terminals and host-wide files stay the owner's.
    for (method, path) in [
        ("POST", "/v2/sessions/cutex.p2-solo/terminals"),
        ("GET", "/v2/sessions/cutex.p2-solo/terminals"),
        ("POST", "/v2/sessions/cutex.p2-solo/fs/file"),
        ("GET", "/v2/fs/file?path=/etc/hostname"),
        ("GET", "/v2/fs/dirs"),
    ] {
        let (status, value) = p2_exchange(method, path, &send_token.token, &json!({}));
        assert_eq!((status, code(&value)), (403, "owner_required"), "{method} {path}");
    }
    // The owner keeps the broad root.
    let (status, _) = p2_exchange("GET", "/v2/sessions/cutex.p2-broad/fs/dir", ROOT, &json!({}));
    assert_eq!(status, 200);

    // (b) Image inputs: own uploads only.
    let upload = |bearer: &str, session: &str| {
        let (status, _, body) = exchange_with(
            p2_context(), "POST", &format!("/v2/sessions/{session}/attachments"), Some(bearer), png(8), "image/png", "",
        );
        (status, serde_json::from_slice::<Value>(&body).unwrap_or(Value::Null))
    };
    let (status, value) = upload(&read_token.token, "cutex.p2-solo");
    assert_eq!((status, code(&value)), (403, "send_not_granted"));
    let (status, value) = upload(&send_token.token, "cutex.p2-other");
    assert_eq!((status, code(&value)), (404, "session_not_found"));
    let (status, attachment) = upload(&send_token.token, "cutex.p2-solo");
    assert_eq!(status, 201, "{attachment}");
    let own_path = attachment["path"].as_str().unwrap().to_string();
    assert!(crate::management::v2::attachments::uploaded_by("cutex.p2-solo", &send_token.token_id, &own_path));
    assert!(!crate::management::v2::attachments::uploaded_by("cutex.p2-solo", &send_token_2.token_id, &own_path));
    let submit = |path: &str| json!({
        "requestId": "r-img", "method": "cutex/userInput/submit",
        "params": {"clientUserMessageId": "m-img", "origin": {"kind": "backend", "clientId": "c"}, "strategy": "queue",
            "input": [{"type": "text", "text": "look"}, {"type": "localImage", "path": path}]},
    });
    let requests = "/v2/sessions/cutex.p2-solo/cutex/requests";
    let (status, value) = p2_exchange("POST", requests, &send_token.token, &submit(&own_path));
    // Past the gate: the handler answers (no runtime in this test).
    assert_ne!(status, 403, "{value}");
    assert!(matches!(code(&value), "session_offline" | "test_user_input_reached"), "{value}");
    for (bearer, path) in [
        (&send_token_2.token, own_path.as_str()),
        (&send_token.token, "/etc/hostname"),
        (&send_token.token, &format!("{own_path}.by-x") as &str),
    ] {
        let (status, value) = p2_exchange("POST", requests, bearer, &submit(path));
        assert_eq!((status, code(&value)), (403, "attachment_not_owned"), "{path}");
    }
    let (status, value) = p2_exchange("POST", requests, &send_token.token, &json!({
        "requestId": "r-url", "method": "cutex/userInput/submit",
        "params": {"clientUserMessageId": "m-url", "origin": {"kind": "backend", "clientId": "c"}, "strategy": "queue",
            "input": [{"type": "image", "url": "https://example.invalid/x.png"}]},
    }));
    assert_eq!((status, code(&value)), (403, "input_type_not_allowed"));

    // (c) Delegation commands on visible, related asks.
    let asks = crate::asks::store::AskStore::open_default().unwrap();
    let agent = |id: &str| crate::asks::model::Requester::Agent { cutex_session_id: id.into(), name: None };
    let mut new = crate::asks::store::tests::new_ask("p2-visible", "please");
    new.requester = agent("cutex.p2-solo");
    new.target_cutex_session_id = "cutex.p2-broad".into();
    let (visible_ask, _) = asks.with_state(|state| state.create_ask(new, chrono::Utc::now())).unwrap().unwrap();
    let mut new = crate::asks::store::tests::new_ask("p2-hidden", "secret");
    new.requester = agent("cutex.p2-solo");
    new.target_cutex_session_id = "cutex.p2-other".into();
    let (hidden_ask, _) = asks.with_state(|state| state.create_ask(new, chrono::Utc::now())).unwrap().unwrap();
    asks.with_state(|state|{
        let question:crate::asks::model::QuestionRecord=serde_json::from_value(json!({
            "questionId":"q-visible-mixed-target","askId":visible_ask.ask_id,"attempt":1,"runtimeGeneration":1,
            "native":{"threadId":"t","turnId":"u","itemId":"i","requestId":1},
            "questions":[],"route":"owner","state":"open","createdAt":"2026-11-17T00:00:00Z"
        })).unwrap();
        let mut hidden_question=question.clone();hidden_question.question_id="q-hidden-mixed-target".into();
        hidden_question.ask_id=hidden_ask.ask_id.clone();
        state.questions.insert(question.question_id.clone(),question);
        state.questions.insert(hidden_question.question_id.clone(),hidden_question);
    }).unwrap();
    let command = |method: &str, params: Value| json!({"requestId": format!("r-{method}"), "method": method, "params": params});
    for (bearer, session, body, expected) in [
        (&read_token.token, "cutex.p2-solo", command("cutex/ask/stop", json!({"askId": visible_ask.ask_id})), (403, "send_not_granted")),
        (&send_token.token, "cutex.p2-solo", command("cutex/ask/stop", json!({"askId": hidden_ask.ask_id})), (404, "ask_not_found")),
        (&send_token.token, "cutex.p2-solo", command("cutex/ask/stop", json!({"askId":hidden_ask.ask_id,"questionId":"q-visible-mixed-target"})), (404, "ask_not_found")),
        (&send_token.token, "cutex.p2-solo", command("cutex/ask/reopen", json!({"askId":hidden_ask.ask_id,"questionId":"q-visible-mixed-target","note":"private scope-confusion test"})), (404, "ask_not_found")),
        (&send_token.token, "cutex.p2-solo", command("cutex/ask/close", json!({"askId":hidden_ask.ask_id,"questionId":"q-visible-mixed-target","outcome":"abandoned"})), (404, "ask_not_found")),
        (&send_token.token, "cutex.p2-solo", command("cutex/ask/retry", json!({"askId":hidden_ask.ask_id,"questionId":"q-visible-mixed-target"})), (404, "ask_not_found")),
        (&send_token.token, "cutex.p2-solo", command("cutex/ask/resume", json!({"askId":hidden_ask.ask_id,"questionId":"q-visible-mixed-target"})), (404, "ask_not_found")),
        (&send_token.token, "cutex.p2-solo", command("cutex/ask/respond", json!({"askId":visible_ask.ask_id,"questionId":"q-hidden-mixed-target","answers":{}})), (404, "question_not_found")),
        (&send_token.token, "cutex.p2-other", command("cutex/ask/stop", json!({"askId": visible_ask.ask_id})), (404, "session_not_found")),
        (&send_token.token, "cutex.p2-solo", command("cutex/ask/respond", json!({"questionId": "q-missing", "answers": {}})), (404, "question_not_found")),
        (&send_token.token, "cutex.p2-solo", command("cutex/ask/create", json!({"text": "x", "actionId": "a"})), (403, "owner_required")),
        (&send_token.token, "cutex.p2-solo", command("cutex/asks/pause", json!({})), (403, "owner_required")),
    ] {
        let (status, value) = p2_exchange("POST", &format!("/v2/sessions/{session}/cutex/requests"), bearer, &body);
        assert_eq!((status, code(&value)), expected, "{body}");
    }
    // A visible ask through either end's path reaches the handler.
    let (status, value) = p2_exchange(
        "POST", "/v2/sessions/cutex.p2-broad/cutex/requests", &send_token.token,
        &command("cutex/ask/stop", json!({"askId": visible_ask.ask_id})),
    );
    assert_eq!(status, 200, "{value}");
    assert_eq!(value.pointer("/cutex/result/ask/askId"), Some(&json!(visible_ask.ask_id)), "{value}");
    assert_eq!(value.pointer("/cutex/result/ask/closed"), Some(&json!("stopped")), "{value}");
    let state = asks.snapshot().unwrap();
    assert!(state.asks[&hidden_ask.ask_id].closed.is_none(), "the refused ask is untouched");
}

#[test]
fn boot_auto_online_update_requires_owner_and_full_token() {
    use crate::management::client_tokens::DeviceScope;

    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let id = "cutex.boot-setting";
    let mut store = crate::session::model::CutexSessionStore::default();
    let mut record = crate::session::model::CutexSessionRecord::new(
        id.into(), None, "test-host".into(), "/tmp".into(), None,
    ).unwrap();
    record.exposed_to_backend = true;
    store.sessions.insert(id.into(), record);
    crate::session::store::save_cutex_session_store(&store).unwrap();

    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::open_default().unwrap();
    let grant = Grant { standalone_agents: vec![id.into()], send: true, ..Grant::default() };
    let member = users.create_user("Boot setting member", None, grant, "root").unwrap();
    let token = tokens.issue("boot-setting-member").unwrap();
    users.bind_token(&token.token_id, Some(&member.id), "root").unwrap();

    let path = format!("/v2/sessions/{id}/cutex/requests");
    let body = json!({
        "requestId": "boot-setting-member-request",
        "method": "cutex/session/autoOnlineOnBoot/update",
        "params": {"enabled": true},
    });
    let (status, value) = exchange("POST", &path, Some(&token.token), &body);
    assert_eq!((status, code(&value)), (403, "owner_required"), "{value}");
    for scope in [DeviceScope::Read, DeviceScope::Chat] {
        let owner = tokens.issue_scoped("boot-setting-owner", scope).unwrap();
        users.bind_token(&owner.token_id, Some(OWNER), "root").unwrap();
        let (status, value) = exchange("POST", &path, Some(&owner.token), &body);
        assert_eq!((status, code(&value)), (403, "cutex_method_denied"), "{value}");

        let narrowed_member = tokens.issue_scoped("boot-setting-member-narrowed", scope).unwrap();
        users.bind_token(&narrowed_member.token_id, Some(&member.id), "root").unwrap();
        let (status, value) = exchange("POST", &path, Some(&narrowed_member.token), &body);
        assert_eq!((status, code(&value)), (403, "owner_required"), "{value}");
    }
    assert_eq!(crate::session::store::shared_session_row(id).unwrap().unwrap().auto_online_on_boot, None);
}

/// Safety grants (capability `claude-safety-grants`): only the owner decides.
/// The user gate, Management authentication, and the command's Owner check
/// each refuse callers without the authority required at that layer.
#[test]
fn safety_check_decisions_and_list_are_the_owners_only() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let mut store = crate::session::model::CutexSessionStore::default();
    let mut record = crate::session::model::CutexSessionRecord::new(
        "cutex.solo".to_string(), None, "test-host".to_string(), "/tmp".to_string(), None,
    )
    .unwrap();
    record.exposed_to_backend = true;
    store.sessions.insert("cutex.solo".to_string(), record);
    crate::session::store::save_cutex_session_store(&store).unwrap();
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::open_default().unwrap();
    let grant = Grant { standalone_agents: vec!["cutex.solo".into()], send: true, ..Grant::default() };
    let sender = users.create_user("Sender", None, grant.clone(), "root").unwrap();
    let reader = users.create_user("Reader", None, Grant { send: false, ..grant }, "root").unwrap();
    let send_token = tokens.issue("sender").unwrap();
    let read_token = tokens.issue("reader").unwrap();
    users.bind_token(&send_token.token_id, Some(&sender.id), "root").unwrap();
    users.bind_token(&read_token.token_id, Some(&reader.id), "root").unwrap();
    std::thread::sleep(Duration::from_millis(30));

    let path = "/v2/sessions/cutex.solo/cutex/requests";
    for method in ["cutex/safetyCheck/grant", "cutex/safetyCheck/dismiss"] {
        let body = json!({"requestId": "r-1", "method": method, "params": {"blockId": "sb-1"}});
        for token in [send_token.token.as_str(), read_token.token.as_str()] {
            let (status, value) = exchange("POST", path, Some(token), &body);
            assert_eq!((status, code(&value)), (403, "owner_required"), "{method}");
        }
        for bearer in [None, Some("agent-bus-token-is-not-a-management-credential")] {
            let (status, value) = exchange("POST", path, bearer, &body);
            assert_eq!((status, code(&value)), (401, "unauthorized"), "{method} {bearer:?}");
        }
        const BRIDGE: &str = "safety-check-fixture-bridge";
        let (status, _, bytes) = exchange_with_tokens(
            context(), "POST", path, Some(BRIDGE), body.to_string().into_bytes(),
            "application/json", "", (Some(BRIDGE), Some(ROOT)),
        );
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!((status, code(&value)), (403, "cutex_method_denied"), "{method}");
    }
    for token in [send_token.token.as_str(), read_token.token.as_str()] {
        let (status, value) = exchange("GET", "/v2/safety-checks", Some(token), &Value::Null);
        assert_eq!((status, code(&value)), (403, "owner_required"));
    }
    for bearer in [None, Some("agent-bus-token-is-not-a-management-credential")] {
        let (status, _) = exchange("GET", "/v2/safety-checks", bearer, &Value::Null);
        assert_eq!(status, 401, "{bearer:?}");
    }
    let (status, value) = exchange("GET", "/v2/safety-checks?state=all", Some(ROOT), &Value::Null);
    assert_eq!((status, &value["blocks"]), (200, &json!([])), "{value}");
}

/// host-owner-person: every principal sees `/v2/host` `owner`; only
/// owner-local requests (root or a CLI-issued owner token, on loopback) may
/// set or clear the owner person.
#[test]
fn host_owner_is_visible_to_everyone_and_set_only_locally() {
    use base64::Engine;
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let tokens = ClientTokenStore::open_default().unwrap();
    let owner_device = tokens.issue("owner-desktop").unwrap();
    let users = UserStore::open_default().unwrap();
    users.snapshot().unwrap();
    let pending = tokens.issue("ssh-device").unwrap();
    let member = users.create_user("Member", None, Grant::default(), "root").unwrap();
    let device = tokens.issue("member-phone").unwrap();
    users.bind_token(&device.token_id, Some(&member.id), "root").unwrap();
    let key = |seed: u8| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode([seed; 32]);
    for seed in [1, 2] {
        let claim = crate::management::persons::VerifiedClaim { token_id: None, public_key: key(seed), display_name: None };
        users.apply_claim(&claim, "root").unwrap();
    }
    std::thread::sleep(Duration::from_millis(30));
    let fingerprint = crate::management::persons::fingerprint(&key(1));

    for bearer in [ROOT, owner_device.token.as_str(), device.token.as_str(), pending.token.as_str()] {
        let (status, host) = exchange("GET", "/v2/host", Some(bearer), &json!({}));
        assert_eq!(status, 200, "{host}");
        assert_eq!(
            host["owner"],
            json!({"displayName": "Owner", "fingerprint": fingerprint, "confirmed": true, "source": "firstRootClaim"}),
            "{host}"
        );
        crate::management::v2::schema_export::assert_valid("host", "host", &host);
    }
    let caps = crate::management::v2::capabilities::capabilities_resource();
    assert!(caps["featureList"].as_array().unwrap().iter().any(|f| f == "host-owner-person"));
    assert_eq!(caps["features"]["hostOwnerPerson"], true);

    // A paired device's token is refused, even owner-bound on loopback; so
    // are member and pending tokens. (The SSH-tunnelled desktop's
    // CLI-issued owner token may: below.)
    let (paired, _) = tokens.issue_device("owner-phone", "Pixel", "android").unwrap();
    users.bind_token(&paired.token_id, Some(OWNER), "pairing-code").unwrap();
    std::thread::sleep(Duration::from_millis(30));
    let path = "/v2/users/owner-person";
    let (status, value) = exchange("PUT", path, Some(&paired.token), &json!({"publicKey": key(2)}));
    assert_eq!((status, code(&value)), (403, "owner_person_local_only"), "{value}");
    assert_eq!(value["error"]["details"], json!({"clientToken": true, "issuedVia": "pairing"}));
    let (status, value) = exchange("DELETE", path, Some(&paired.token), &json!({}));
    assert_eq!((status, code(&value)), (403, "owner_person_local_only"), "{value}");
    for bearer in [device.token.as_str(), pending.token.as_str()] {
        let (status, _) = exchange("PUT", path, Some(bearer), &json!({"publicKey": key(2)}));
        assert_eq!(status, 403);
    }
    // A remote listener: refused (root is not even accepted there).
    REMOTE.with(|remote| remote.set(true));
    let (status, value) = exchange("PUT", path, Some(&owner_device.token), &json!({"publicKey": key(2)}));
    assert_eq!((status, code(&value)), (403, "owner_person_local_only"), "{value}");
    let (status, _) = exchange("PUT", path, Some(ROOT), &json!({"publicKey": key(2)}));
    assert_eq!(status, 401);
    let (status, host) = exchange("GET", "/v2/host", Some(&device.token), &json!({}));
    assert_eq!((status, &host["owner"]["fingerprint"]), (200, &json!(fingerprint)));
    REMOTE.with(|remote| remote.set(false));

    // Root on loopback: set, validation, clear.
    let (status, value) = exchange("PUT", path, Some(ROOT), &json!({"publicKey": key(9)}));
    assert_eq!((status, code(&value)), (400, "not_an_owner_key"), "{value}");
    let (status, value) = exchange("PUT", path, Some(ROOT), &json!({"publicKey": key(2), "x": 1}));
    assert_eq!((status, code(&value)), (400, "invalid_request"), "{value}");
    let (status, value) = exchange("PUT", path, Some(ROOT), &json!({"publicKey": key(2)}));
    assert_eq!(status, 200, "{value}");
    let second = crate::management::persons::fingerprint(&key(2));
    assert_eq!(value["owner"], json!({"displayName": "Owner", "fingerprint": second, "confirmed": true, "source": "local"}));
    let (_, host) = exchange("GET", "/v2/host", Some(&pending.token), &json!({}));
    assert_eq!(host["owner"], value["owner"]);
    let (status, value) = exchange("DELETE", path, Some(ROOT), &json!({}));
    assert_eq!(status, 200, "{value}");
    assert_eq!(value["owner"], json!({"displayName": "Owner", "fingerprint": null, "confirmed": false, "source": null}));
    let (status, value) = exchange("GET", path, Some(ROOT), &json!({}));
    assert_eq!((status, code(&value)), (405, "method_not_allowed"));
    // "本机和 SSH 都算": the owner token issued by `client-token issue` on the
    // host (an SSH-tunnelled desktop) on loopback sets and clears it too.
    let (status, value) = exchange("PUT", path, Some(&owner_device.token), &json!({"publicKey": key(1)}));
    assert_eq!(status, 200, "{value}");
    assert_eq!(value["owner"]["fingerprint"], json!(fingerprint));
    let (status, value) = exchange("DELETE", path, Some(&owner_device.token), &json!({}));
    assert_eq!((status, &value["owner"]["confirmed"]), (200, &json!(false)), "{value}");
    let audit = std::fs::read_to_string(users.dir().join("audit.jsonl")).unwrap();
    assert!(audit.contains("\"ownerPersonSet\""));
}

/// The latest host events named `method` since `checkpoint`.
fn host_events(checkpoint: &crate::management::v2::model::EventCheckpoint, method: &str) -> Vec<Value> {
    let repository = crate::management::v2::repository::management_v2_repository().unwrap();
    let page = repository
        .page(crate::management::v2::repository::ReplayQuery {
            stream_id: Some(checkpoint.stream_id.clone()),
            after: checkpoint.cursor.clone(),
            limit: 1000,
            cutex_session_id: Some(crate::management::v2::services::HOST_EVENT_SESSION_ID.into()),
        })
        .unwrap();
    page.events
        .iter()
        .filter_map(|event| event.cutex.as_ref())
        .filter(|message| message.method == method)
        .map(|message| message.params.clone())
        .collect()
}

/// A v2 error code, or the peers routes' top-level `code`.
fn any_code(value: &Value) -> &str {
    value.pointer("/error/code").or_else(|| value.get("code")).and_then(Value::as_str).unwrap_or("")
}

/// Owner's paired devices, limit 1 (owner-device-notice): owner pairing
/// codes are short-lived and single use; every new owner device (pairing,
/// assignment, person-key auto-binding, CLI) is listed until acknowledged
/// and announced on the host event stream.
#[test]
fn owner_device_notices_for_pairing_assignment_person_key_and_cli() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::open_default().unwrap();
    let first = tokens.issue("local-desktop").unwrap();
    users.snapshot().unwrap(); // migrated: the first token is the owner's, no notice
    let member = users.create_user("Member", None, Grant::default(), "root").unwrap();
    let member_token = tokens.issue("member-laptop").unwrap();
    users.bind_token(&member_token.token_id, Some(&member.id), "root").unwrap();
    let repository = crate::management::v2::repository::management_v2_repository().unwrap();
    let checkpoint = repository.checkpoint().unwrap();

    // Codes: owner 5 minutes and `ownerDevice`, a member's 10; scope checked.
    let (status, owner_code) = exchange("POST", "/v2/pairing-codes", Some(ROOT), &json!({"label": "Phone", "scope": "chat"}));
    assert_eq!(status, 201, "{owner_code}");
    assert_eq!((&owner_code["ttlSeconds"], &owner_code["ownerDevice"], &owner_code["scope"]), (&json!(300), &json!(true), &json!("chat")));
    crate::management::v2::schema_export::assert_valid("pair", "pairingCode", &owner_code);
    let (status, member_code) = exchange("POST", "/v2/pairing-codes", Some(ROOT), &json!({"userId": member.id}));
    assert_eq!(status, 201, "{member_code}");
    assert_eq!((&member_code["ttlSeconds"], &member_code["ownerDevice"], &member_code["scope"]), (&json!(600), &json!(false), &json!("full")));
    let (status, value) = exchange("POST", "/v2/pairing-codes", Some(ROOT), &json!({"scope": "admin"}));
    assert_eq!((status, code(&value)), (400, "invalid_scope"));
    // Loopback only (already): a remote listener never creates codes.
    REMOTE.with(|remote| remote.set(true));
    let (status, value) = exchange("POST", "/v2/pairing-codes", Some(&first.token), &json!({}));
    assert_eq!((status, code(&value)), (403, "loopback_only"), "{value}");
    REMOTE.with(|remote| remote.set(false));

    // Pairing with the owner code: an owner device with the code's scope, announced at once.
    let (status, paired) = exchange("POST", "/v2/pair", None, &json!({"code": owner_code["code"], "deviceName": "Pixel", "platform": "android"}));
    assert_eq!(status, 200, "{paired}");
    assert_eq!((&paired["userId"], &paired["device"]["scope"]), (&json!(OWNER), &json!("chat")));
    let phone = paired["device"]["tokenId"].as_str().unwrap().to_string();
    let phone_token = paired["token"].as_str().unwrap().to_string();
    let (status, value) = exchange("POST", "/v2/pair", None, &json!({"code": owner_code["code"]}));
    assert_eq!((status, code(&value)), (401, "invalid_pairing_code"), "single use");
    let (status, _) = exchange("POST", "/v2/pair", None, &json!({"code": member_code["code"], "deviceName": "Tab"}));
    assert_eq!(status, 200);
    let added = host_events(&checkpoint, crate::management::users::OWNER_DEVICE_ADDED);
    assert_eq!(added.len(), 1, "{added:?}");
    assert_eq!((&added[0]["tokenId"], &added[0]["via"], &added[0]["scope"], &added[0]["deviceName"]), (&json!(phone), &json!("pairing"), &json!("chat"), &json!("Pixel")));

    // Assignment of a pending device by an owner principal.
    let pending = tokens.issue("ssh-desktop").unwrap();
    let (status, _) = exchange("PUT", &format!("/v2/users/token-bindings/{}", pending.token_id), Some(&first.token), &json!({"userId": "owner"}));
    assert_eq!(status, 200);
    // A pending device that claims a person key the owner holds.
    let key = base64::Engine::encode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, [7u8; 32]);
    users.apply_claim(&crate::management::persons::VerifiedClaim { token_id: None, public_key: key.clone(), display_name: None }, "root").unwrap();
    let laptop = tokens.issue("laptop").unwrap();
    let claimed = users.apply_claim(&crate::management::persons::VerifiedClaim { token_id: Some(laptop.token_id.clone()), public_key: key, display_name: None }, "laptop").unwrap();
    assert_eq!(claimed.outcome, crate::management::persons::ClaimOutcome::AutoBound);
    // The CLI on the host (`client-token issue --user owner`, `users assign`).
    let cli = tokens.issue("desktop-over-ssh").unwrap();
    users.bind_token(&cli.token_id, Some(OWNER), "cli").unwrap();
    assert!(users.snapshot().unwrap().new_owner_devices.iter().any(|n| n.token_id == cli.token_id && !n.announced));
    std::thread::sleep(Duration::from_millis(30));
    // The daemon's next request announces what the CLI (or the store API) added.
    let (status, _) = exchange("GET", "/v2/capabilities", Some(ROOT), &json!({}));
    assert_eq!(status, 200);
    let added = host_events(&checkpoint, crate::management::users::OWNER_DEVICE_ADDED);
    let vias: Vec<(String, String)> = added.iter().map(|e| (e["tokenId"].as_str().unwrap().to_string(), e["via"].as_str().unwrap().to_string())).collect();
    for (token, via) in [(&phone, "pairing"), (&pending.token_id, "assigned"), (&laptop.token_id, "personKey"), (&cli.token_id, "ssh")] {
        assert_eq!(vias.iter().filter(|(t, v)| t == token && v == via).count(), 1, "{token} {via}: {vias:?}");
    }
    assert_eq!(vias.len(), 4, "each new owner device is announced once: {vias:?}");

    // The list: owner principals only (a narrowed owner device may read it).
    let path = "/v2/users/owner/new-devices";
    let (status, listed) = exchange("GET", path, Some(&phone_token), &json!({}));
    assert_eq!(status, 200, "{listed}");
    let devices = listed["devices"].as_array().unwrap();
    assert_eq!(devices.len(), 4, "{listed}");
    let phone_item = devices.iter().find(|d| d["tokenId"] == phone.as_str()).unwrap();
    assert_eq!((&phone_item["via"], &phone_item["current"], &phone_item["scope"], &phone_item["userId"]), (&json!("pairing"), &json!(true), &json!("chat"), &json!(OWNER)));
    assert!(phone_item["at"].is_string() && phone_item["deviceName"] == "Pixel");
    assert!(!listed.to_string().contains("cxm1."), "no secrets");
    let (status, value) = exchange("GET", path, Some(&member_token.token), &json!({}));
    assert_eq!((status, code(&value)), (403, "owner_required"));
    // Ack: a full owner principal; the chat phone may not.
    let ack = |id: &str| format!("{path}/{id}/ack");
    let (status, value) = exchange("POST", &ack(&phone), Some(&phone_token), &json!({}));
    assert_eq!((status, code(&value)), (403, "device_scope_denied"), "{value}");
    let (status, value) = exchange("POST", &ack(&phone), Some(&first.token), &json!({}));
    assert_eq!((status, &value), (200, &json!({"tokenId": phone, "acknowledged": true})));
    let (status, value) = exchange("POST", &ack(&phone), Some(ROOT), &json!({}));
    assert_eq!((status, &value["acknowledged"]), (200, &json!(false)), "idempotent");
    let (status, value) = exchange("GET", &ack(&phone), Some(ROOT), &json!({}));
    assert_eq!((status, code(&value)), (405, "method_not_allowed"));
    // Revoking (or rebinding away from owner) drops the notice.
    tokens.revoke(&cli.token_id).unwrap();
    users.bind_token(&pending.token_id, Some(&member.id), "root").unwrap();
    std::thread::sleep(Duration::from_millis(30));
    let (_, listed) = exchange("GET", path, Some(ROOT), &json!({}));
    let ids: Vec<&str> = listed["devices"].as_array().unwrap().iter().map(|d| d["tokenId"].as_str().unwrap()).collect();
    assert_eq!(ids, vec![laptop.token_id.as_str()], "{listed}");
    let audit = std::fs::read_to_string(users.dir().join("audit.jsonl")).unwrap();
    assert!(audit.contains("\"ownerDeviceAcknowledged\""));
}

/// Rewrite one record of the private `tokens.json` (simulating a record of
/// an older build, or an unknown origin): `None` removes `issuedVia`.
fn set_issued_via(tokens: &ClientTokenStore, token_id: &str, via: Option<&str>) {
    let path = tokens.tokens_path();
    let mut raw: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    for record in raw["tokens"].as_array_mut().unwrap() {
        if record["tokenId"] == token_id {
            match via {
                Some(via) => record["issuedVia"] = json!(via),
                None => {
                    record.as_object_mut().unwrap().remove("issuedVia");
                }
            }
        }
    }
    std::fs::write(&path, serde_json::to_vec_pretty(&raw).unwrap()).unwrap();
}

/// Owner's paired devices, limit 2 (owner-local-only; "本机和 SSH 都算"):
/// root-identity actions need a loopback listener and either the root
/// credential or an owner token issued by `client-token issue` on the host
/// (the SSH-tunnelled desktop). A paired device's token never counts, even
/// owner-bound on loopback; tightening stays open to it.
#[test]
fn root_identity_actions_are_owner_local_only() {
    use crate::management::client_tokens::DeviceScope;
    let _home_lock = crate::config::paths::test_home_env_lock();
    let instance = PrivateInstance::new();
    let tokens = ClientTokenStore::open_default().unwrap();
    // The SSH-tunnelled desktop: `client-token issue` on the host, the owner's.
    let ssh = tokens.issue("desktop-over-ssh").unwrap();
    let users = UserStore::open_default().unwrap();
    users.snapshot().unwrap();
    // The owner's paired phone (an owner pairing code).
    let (paired, _) = tokens.issue_device("owner-phone", "Pixel", "android").unwrap();
    users.bind_token(&paired.token_id, Some(OWNER), "pairing-code").unwrap();
    // Tokens of an older build (no issuedVia): inferred from kind.
    let old_ssh = tokens.issue("old-ssh-desktop").unwrap();
    users.bind_token(&old_ssh.token_id, Some(OWNER), "cli").unwrap();
    let (old_paired, _) = tokens.issue_device("old-phone", "iPhone", "ios").unwrap();
    users.bind_token(&old_paired.token_id, Some(OWNER), "pairing-code").unwrap();
    // An origin this build does not know: never local.
    let unknown = tokens.issue("unknown-origin").unwrap();
    users.bind_token(&unknown.token_id, Some(OWNER), "cli").unwrap();
    // CLI-issued but not the owner's (pending; a member), or narrowed.
    let ssh_pending = tokens.issue("ssh-member-pending").unwrap();
    let member = users.create_user("Member", None, Grant::default(), "root").unwrap();
    let ssh_member = tokens.issue("ssh-member").unwrap();
    users.bind_token(&ssh_member.token_id, Some(&member.id), "cli").unwrap();
    let ssh_chat = tokens.issue_scoped("ssh-chat", DeviceScope::Chat).unwrap();
    users.bind_token(&ssh_chat.token_id, Some(OWNER), "cli").unwrap();
    set_issued_via(&tokens, &old_ssh.token_id, None);
    set_issued_via(&tokens, &old_paired.token_id, None);
    set_issued_via(&tokens, &unknown.token_id, Some("invite"));
    std::thread::sleep(Duration::from_millis(30));
    let via = |id: &str| tokens.list().unwrap().into_iter().find(|t| t.token_id == id).unwrap().issued_via;
    use crate::management::client_tokens::IssuedVia;
    assert_eq!(
        (via(&ssh.token_id), via(&paired.token_id), via(&old_ssh.token_id), via(&old_paired.token_id), via(&unknown.token_id)),
        (IssuedVia::HostCli, IssuedVia::Pairing, IssuedVia::HostCli, IssuedVia::Pairing, IssuedVia::Unknown)
    );

    // /v2/capabilities says whether the connection counts (user.ownerLocal).
    let caps = |bearer: &str| exchange("GET", "/v2/capabilities", Some(bearer), &json!({})).1;
    for (bearer, local) in [
        (ROOT, true),
        (ssh.token.as_str(), true),
        (old_ssh.token.as_str(), true),
        (ssh_chat.token.as_str(), true),
        (paired.token.as_str(), false),
        (old_paired.token.as_str(), false),
        (unknown.token.as_str(), false),
        (ssh_pending.token.as_str(), false),
        (ssh_member.token.as_str(), false),
    ] {
        let value = caps(bearer);
        assert_eq!(value["user"]["ownerLocal"], json!(local), "{bearer}: {}", value["user"]);
        crate::management::v2::schema_export::assert_valid("users", "capabilityUser", &value["user"]);
    }
    let value = caps(&ssh.token);
    assert_eq!((&value["user"]["token"]["issuedVia"], &value["features"]["ownerLocalOnly"]), (&json!("hostCli"), &json!(true)));
    assert_eq!(caps(&paired.token)["user"]["token"]["issuedVia"], "pairing");
    REMOTE.with(|remote| remote.set(true));
    assert_eq!(caps(&ssh.token)["user"]["ownerLocal"], false, "a remote listener never counts");
    REMOTE.with(|remote| remote.set(false));

    let local_only = |value: &Value, action: &str| {
        // r290 P10 (B6): a full-scope owner device is asked to confirm (428).
        assert_eq!(any_code(value), "owner_confirm_required", "{value}");
        let details = value.pointer("/error/details").or_else(|| value.get("details")).unwrap();
        assert_eq!(details["action"], action, "{value}");
    };
    let refused = [paired.token.as_str(), old_paired.token.as_str(), unknown.token.as_str()];
    let allowed = [ROOT, ssh.token.as_str(), old_ssh.token.as_str()];

    // Approval: owner devices may turn it on; off only owner-local.
    let settings = "/v2/users/settings";
    for bearer in refused {
        let (status, value) = exchange("PATCH", settings, Some(bearer), &json!({"ownerRequiresApproval": false}));
        assert_eq!(status, 428, "{value}"); // r290 P10 (B6)
        local_only(&value, "disableOwnerApproval");
    }
    let (_, value) = exchange("PATCH", settings, Some(&paired.token), &json!({"ownerRequiresApproval": false}));
    // r290 P10 (B6): the 428 details also carry summary, confirmToken, expiresAt, ttlSeconds.
    for (key, expected) in [("action", json!("disableOwnerApproval")), ("clientToken", json!(true)), ("issuedVia", json!("pairing"))] {
        assert_eq!(value["error"]["details"][key], expected, "{value}");
    }
    let (status, value) = exchange("PATCH", settings, Some(&paired.token), &json!({"ownerRequiresApproval": true}));
    assert_eq!(status, 200, "{value}");
    for bearer in allowed {
        let (status, value) = exchange("PATCH", settings, Some(bearer), &json!({"ownerRequiresApproval": false}));
        assert_eq!((status, &value["settings"]["ownerRequiresApproval"]), (200, &json!(false)), "{value}");
        exchange("PATCH", settings, Some(ROOT), &json!({"ownerRequiresApproval": true}));
    }
    // A narrowed SSH token: the scope gate refuses first.
    let (status, value) = exchange("PATCH", settings, Some(&ssh_chat.token), &json!({"ownerRequiresApproval": false}));
    assert_eq!((status, code(&value)), (403, "device_scope_denied"), "{value}");
    // A member's CLI token: the user gate refuses first.
    let (status, value) = exchange("PATCH", settings, Some(&ssh_member.token), &json!({"ownerRequiresApproval": false}));
    assert_eq!((status, code(&value)), (403, "owner_required"), "{value}");
    REMOTE.with(|remote| remote.set(true));
    let (status, value) = exchange("PATCH", settings, Some(&ssh.token), &json!({"ownerRequiresApproval": false}));
    assert_eq!(status, 428); // r290 P10 (B6)
    local_only(&value, "disableOwnerApproval");
    REMOTE.with(|remote| remote.set(false));

    // Peers: pairing and enabling.
    for (method, path, body, action) in [
        ("POST", "/v2/peers/invites", json!({}), "peerPair"),
        ("POST", "/v2/peers", json!({"invite": "x"}), "peerPair"),
        ("POST", "/v2/peers/ci-00000000000000000000000000000000/upgrade-owner-pair", json!({"phase":"prepare"}), "peerOwnerPairUpgrade"),
        ("PATCH", "/v2/peers/peer-1", json!({"enabled": true}), "peerEnable"),
        ("PATCH", "/v2/settings", json!({"peers": {"enabled": true}}), "peersEnable"),
    ] {
        for bearer in refused {
            let (status, value) = exchange(method, path, Some(bearer), &body);
            assert_eq!(status, 428, "{method} {path}: {value}"); // r290 P10 (B6)
            local_only(&value, action);
        }
        for bearer in allowed {
            let (_, value) = exchange(method, path, Some(bearer), &body);
            assert_ne!(any_code(&value), "owner_local_only", "{method} {path} {bearer}: {value}");
        }
    }
    // Pre-existing loopback-only writes stay open to every owner device on
    // loopback (disabling a peer: refused later only because it does not exist).
    for bearer in [paired.token.as_str(), ssh.token.as_str()] {
        let (_, value) = exchange("PATCH", "/v2/peers/peer-1", Some(bearer), &json!({"enabled": false}));
        assert_ne!(any_code(&value), "owner_local_only", "{value}");
        let (status, value) = exchange("PATCH", "/v2/settings", Some(bearer), &json!({"peers": {"enabled": false}}));
        assert_eq!(status, 200, "{value}");
    }
    let (status, value) = exchange("PATCH", "/v2/settings", Some(&ssh.token), &json!({"managementCorsOrigins": ["http://localhost:5173"]}));
    assert_eq!(status, 200, "SSH keeps loopback-only settings: {value}");
    REMOTE.with(|remote| remote.set(true));
    let (status, value) = exchange("PATCH", "/v2/settings", Some(&ssh.token), &json!({"managementCorsOrigins": []}));
    assert_eq!((status, code(&value)), (403, "loopback_only"), "{value}");
    REMOTE.with(|remote| remote.set(false));

    // The root credential file through the host file read.
    let config = crate::config::paths::config_path().unwrap();
    if !config.exists() {
        std::fs::write(&config, b"{}").unwrap();
    }
    let read = format!("/v2/fs/file?path={}", config.display());
    for bearer in refused {
        let (status, value) = exchange("GET", &read, Some(bearer), &json!({}));
        assert_eq!((status, code(&value)), (403, "owner_local_only"), "{value}");
    }
    for bearer in allowed {
        let (status, value) = exchange("GET", &read, Some(bearer), &json!({}));
        assert_eq!(status, 200, "{value}");
    }
    std::fs::write(instance.root.join("notes.txt"), b"ok").unwrap();
    let (status, _) = exchange("GET", &format!("/v2/fs/file?path={}", instance.root.join("notes.txt").display()), Some(&paired.token), &json!({}));
    assert_eq!(status, 200, "other files stay readable");
    // The workspace file read (a workspace rooted at home) uses the same check.
    let refuse = crate::management::v2::host_files::refuse_root_credential_file;
    let mut token = crate::management::client_tokens::VerifiedClientToken::test_token(&paired.token_id);
    token.issued_via = IssuedVia::Pairing;
    listeners::set_current_client_token(Some(token.clone()));
    assert_eq!(refuse(&config).unwrap_err().code, "owner_local_only");
    assert!(refuse(&instance.root.join("notes.txt")).is_ok());
    token.issued_via = IssuedVia::HostCli;
    listeners::set_current_client_token(Some(token));
    assert!(refuse(&config).is_ok());
    listeners::set_current_client_token(None);

    // Pairing codes: owner-local (the SSH desktop keeps creating them).
    for bearer in allowed {
        let (status, value) = exchange("POST", "/v2/pairing-codes", Some(bearer), &json!({}));
        assert_eq!(status, 201, "{value}");
    }
    for bearer in refused {
        let (status, value) = exchange("POST", "/v2/pairing-codes", Some(bearer), &json!({}));
        assert_eq!(status, 428, "{value}"); // r290 P10 (B6)
        local_only(&value, "pairingCode");
    }
    REMOTE.with(|remote| remote.set(true));
    let (status, value) = exchange("POST", "/v2/pairing-codes", Some(&ssh.token), &json!({}));
    assert_eq!((status, code(&value)), (403, "loopback_only"), "{value}");
    REMOTE.with(|remote| remote.set(false));
}

/// Owner's paired devices, limit 3 (device-scope): effective rights = the
/// user's rights ∩ the device scope, for owner and member tokens alike.
#[test]
fn device_scope_narrows_owner_and_member_tokens() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let host = crate::platform::host::current_host_name();
    let mut store = crate::session::model::CutexSessionStore::default();
    let mut record = crate::session::model::CutexSessionRecord::new(
        "cutex.scope-solo".to_string(), None, host, "/tmp".to_string(), None,
    )
    .unwrap();
    record.exposed_to_backend = true;
    record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
    store.sessions.insert("cutex.scope-solo".to_string(), record);
    crate::session::store::save_cutex_session_store(&store).unwrap();
    use crate::management::client_tokens::DeviceScope;
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::open_default().unwrap();
    let full = tokens.issue("owner-full").unwrap();
    users.snapshot().unwrap();
    let read = tokens.issue_scoped("owner-read", DeviceScope::Read).unwrap();
    let chat = tokens.issue_scoped("owner-chat", DeviceScope::Chat).unwrap();
    users.bind_token(&read.token_id, Some(OWNER), "root").unwrap();
    users.bind_token(&chat.token_id, Some(OWNER), "root").unwrap();
    let sender = users
        .create_user("Sender", None, Grant { standalone_agents: vec!["cutex.scope-solo".into()], send: true, ..Grant::default() }, "root")
        .unwrap();
    let member_read = tokens.issue_scoped("member-read", DeviceScope::Read).unwrap();
    users.bind_token(&member_read.token_id, Some(&sender.id), "root").unwrap();
    std::thread::sleep(Duration::from_millis(30));

    // Capabilities report the scope.
    let caps = |bearer: &str| exchange("GET", "/v2/capabilities", Some(bearer), &json!({})).1;
    assert_eq!(caps(ROOT)["user"]["scope"], "full");
    assert_eq!(caps(&full.token)["user"]["scope"], "full");
    let read_caps = caps(&read.token);
    assert_eq!((&read_caps["user"]["scope"], &read_caps["user"]["token"]["scope"], &read_caps["user"]["isOwner"]), (&json!("read"), &json!("read"), &json!(true)));
    assert_eq!(read_caps["features"]["deviceScope"], true);
    assert_eq!(caps(&member_read.token)["user"]["scope"], "read");

    let denied = |bearer: &str, method: &str, path: &str, body: &Value, required: &str| {
        let (status, value) = p2_exchange(method, path, bearer, body);
        assert_eq!((status, code(&value)), (403, "device_scope_denied"), "{method} {path} {body}: {value}");
        assert_eq!(value["error"]["details"]["required"], required, "{value}");
    };
    let passes = |bearer: &str, method: &str, path: &str, body: &Value| {
        let (status, value) = p2_exchange(method, path, bearer, body);
        assert_ne!(code(&value), "device_scope_denied", "{method} {path} {body}: {status} {value}");
        (status, value)
    };
    let cutex = |method: &str, params: Value| json!({"requestId": "r-1", "method": method, "params": params});
    let text = json!({"clientUserMessageId": "m", "origin": {"kind": "backend", "clientId": "c"}, "strategy": "queue", "input": [{"type": "text", "text": "hi"}]});
    let requests = "/v2/sessions/cutex.scope-solo/cutex/requests";
    let native = |method: &str| json!({"requestId": "r", "native": {"message": {"id": 1, "method": method, "params": {"threadId": "t"}}}});
    let native_path = "/v2/sessions/cutex.scope-solo/app-server/requests";

    // read: GETs pass (owner routes included), writes and talking do not.
    for path in ["/v2/users", "/v2/client-tokens", "/v2/users/owner/new-devices", "/v2/host"] {
        let (status, value) = passes(&read.token, "GET", path, &json!({}));
        assert_eq!(status, 200, "{path}: {value}");
    }
    denied(&read.token, "PATCH", "/v2/settings", &json!({"attachments": {"retentionDays": 3}}), "full");
    denied(&read.token, "POST", "/v2/users", &json!({"name": "x"}), "full");
    denied(&read.token, "PATCH", &format!("/v2/client-tokens/{}", read.token_id), &json!({"scope": "full"}), "full");
    denied(&read.token, "POST", "/v2/pairing-codes", &json!({}), "full");
    denied(&read.token, "POST", requests, &cutex("cutex/userInput/submit", text.clone()), "chat");
    denied(&read.token, "POST", native_path, &native("turn/interrupt"), "chat");
    denied(&read.token, "POST", "/v2/sessions/cutex.scope-solo/attachments", &json!({}), "chat");
    // Its own identity claim and signing itself out stay possible.
    let (status, _) = passes(&read.token, "GET", "/v2/identity/challenge", &json!({}));
    assert_eq!(status, 200);
    denied(&read.token, "DELETE", &format!("/v2/users/me/devices/{}", chat.token_id), &json!({}), "full");

    // chat: talking to agents, not approvals, settings or agent operations.
    let intake = OwnerIngressFixture::enter();
    let (status, value) = passes(&chat.token, "POST", requests, &cutex("cutex/userInput/submit", text.clone()));
    assert_eq!(status, 200, "{value}");
    let row = intake.dispatch(p2_context(), "cutex.scope-solo", "m", &value);
    assert_eq!(row["state"], "failed", "{row}");
    assert_eq!(row["outcome"]["code"], "session_offline", "{row}");
    let image = json!({"clientUserMessageId": "m", "origin": {"kind": "backend", "clientId": "c"}, "strategy": "queue", "input": [{"type": "localImage", "path": "/etc/hostname"}]});
    let (status, value) = p2_exchange("POST", requests, &chat.token, &cutex("cutex/userInput/submit", image));
    assert_eq!((status, code(&value)), (403, "attachment_not_owned"), "{value}");
    for method in ["cutex/session/retire", "cutex/session/delete", "cutex/ask/create", "cutex/ask/close", "cutex/runtime/online"] {
        denied(&chat.token, "POST", requests, &cutex(method, json!({})), "full");
    }
    for method in ["turn/start", "turn/steer", "thread/settings/update"] {
        denied(&chat.token, "POST", native_path, &native(method), "full");
    }
    denied(&chat.token, "PATCH", "/v2/settings", &json!({"attachments": {"retentionDays": 3}}), "full");
    denied(&chat.token, "POST", "/v2/human/agents", &json!({}), "full");
    denied(&chat.token, "POST", "/v2/terminals", &json!({}), "full");
    denied(&chat.token, "PATCH", "/v2/users/settings", &json!({"ownerRequiresApproval": true}), "full");
    // Server responses: questions and single command / file-change approvals
    // yes (owner decision 2026-12-24, audit56-1b F4); lasting rules,
    // permission requests and unknown requests no.
    let record_in = |generation: u64, id: i64, method: &str| crate::management::v2::server_requests::record_request("cutex.scope-solo", generation, json!({"id": id, "method": method, "params": {}})).unwrap();
    let record = |id: i64, method: &str| record_in(1, id, method);
    record(41, "item/tool/requestUserInput");
    record(44, "item/permissions/requestApproval");
    for id in [42, 45, 46, 47, 50, 51, 52, 53, 54] {
        record(id, "item/commandExecution/requestApproval");
    }
    for id in [43, 48, 49] {
        record(id, "item/fileChange/requestApproval");
    }
    let respond = |id: i64| json!({"responseId": format!("resp-{id}"), "native": {"message": {"id": id, "result": {}}}});
    let decide = |id: i64, decision: Value| json!({"responseId": format!("resp-{id}-{decision}"), "native": {"message": {"id": id, "result": {"decision": decision}}}});
    let responses = "/v2/sessions/cutex.scope-solo/app-server/server-request-responses";
    // Answers name their runtime generation (If-Match), as delivery claims by it.
    let answer_in = |bearer: &str, body: &Value, if_match: &str| {
        let (status, _, body) = exchange_with(p2_context(), "POST", responses, Some(bearer), body.to_string().into_bytes(), "application/json", if_match);
        (status, serde_json::from_slice::<Value>(&body).unwrap_or(Value::Null))
    };
    let generation = |generation: u64| format!("If-Match: \"cutex-runtime-generation:{generation}\"\r\n");
    let answer_denied_in = |bearer: &str, body: &Value, if_match: &str, required: &str| {
        let (status, value) = answer_in(bearer, body, if_match);
        assert_eq!((status, code(&value)), (403, "device_scope_denied"), "{body} {if_match}: {value}");
        assert_eq!(value["error"]["details"]["required"], required, "{value}");
    };
    let answer_passes_in = |bearer: &str, body: &Value, if_match: &str| {
        let (status, value) = answer_in(bearer, body, if_match);
        assert_ne!(code(&value), "device_scope_denied", "{body} {if_match}: {status} {value}");
        (status, value)
    };
    let answer_denied = |bearer: &str, body: &Value, required: &str| answer_denied_in(bearer, body, &generation(1), required);
    let answer_passes = |bearer: &str, body: &Value| answer_passes_in(bearer, body, &generation(1));
    let (status, value) = answer_passes(&chat.token, &respond(41));
    assert_ne!(status, 403, "{value}");
    // Lasting allow rules change the approval policy: still `full`.
    answer_denied(&chat.token, &decide(42, json!({"acceptWithExecpolicyAmendment": {"execpolicy_amendment": ["rm"]}})), "full");
    answer_denied(&chat.token, &decide(43, json!({"acceptWithClaudeRules": {"rules": ["Bash(rm:*)"]}})), "full");
    answer_denied(&chat.token, &decide(42, json!("approve-everything")), "full");
    answer_denied(&chat.token, &respond(42), "full");
    answer_denied(&chat.token, &decide(44, json!("accept")), "full");
    answer_denied(&chat.token, &decide(99, json!("accept")), "full");
    // Only `decision` in the result: another key (permissions, …) could grant more.
    let accept_with = |id: i64, extra: Value| {
        let mut body = decide(id, json!("accept"));
        body["responseId"] = json!(format!("resp-{id}-extra"));
        body["native"]["message"]["result"].as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
        body
    };
    answer_denied(&chat.token, &accept_with(42, json!({"permissions": {}})), "full");
    answer_denied(&chat.token, &accept_with(42, json!({"permissions": {"network": {"enabled": true}}, "scope": "session"})), "full");
    // The gate looks the request up in the answer's generation only: native ids
    // restart with every connection, and delivery claims by generation and id.
    record_in(1, 60, "item/commandExecution/requestApproval");
    record_in(2, 60, "item/permissions/requestApproval");
    record_in(1, 61, "item/permissions/requestApproval");
    record_in(2, 61, "item/commandExecution/requestApproval");
    answer_denied_in(&chat.token, &decide(60, json!("accept")), &generation(2), "full");
    answer_denied_in(&chat.token, &accept_with(60, json!({"permissions": {"network": {"enabled": true}}})), &generation(2), "full");
    answer_denied_in(&chat.token, &decide(61, json!("accept")), &generation(1), "full");
    answer_passes_in(&chat.token, &decide(60, json!("accept")), &generation(1));
    answer_passes_in(&chat.token, &decide(61, json!("accept")), &generation(2));
    answer_denied_in(&chat.token, &decide(46, json!("accept")), &generation(3), "full");
    answer_denied_in(&chat.token, &respond(41), &generation(2), "full"); // questions too
    // Without a valid If-Match the request is unknown (the handler refuses it too).
    answer_denied_in(&chat.token, &decide(46, json!("accept")), "", "full");
    answer_denied_in(&chat.token, &decide(46, json!("accept")), "If-Match: \"cutex-runtime-generation:x\"\r\n", "full");
    answer_denied(&read.token, &respond(41), "chat");
    answer_denied(&read.token, &decide(42, json!("accept")), "chat");
    // Changing approval settings stays `full`.
    denied(&chat.token, "POST", requests, &cutex("cutex/session/acpApproval/update", json!({"authority": "native"})), "full");
    denied(&chat.token, "PUT", "/v2/sessions/cutex.scope-solo/claude-permission-rules", &json!({"allow": ["Bash(ls:*)"]}), "full");
    denied(&chat.token, "POST", "/v2/approval-rules", &json!({}), "full");
    denied(&chat.token, "POST", "/v2/approvals/apr-0123abcd/approve", &json!({}), "full");
    // Single approvals pass: each request answered once, by a separate id.
    for (id, decision) in [(42, "accept"), (45, "acceptForSession"), (46, "decline"), (43, "cancel"), (48, "accept")] {
        let (status, value) = answer_passes(&chat.token, &decide(id, json!(decision)));
        assert_ne!(status, 403, "{id} {decision}: {value}");
    }
    let refused = json!({"responseId": "resp-49-error", "native": {"message": {"id": 49, "error": {"code": -32000, "message": "declined"}}}});
    let (status, value) = answer_passes(&chat.token, &refused);
    assert_ne!(status, 403, "{value}");
    // A full owner device answers every form, as before.
    let (status, value) = answer_passes(&full.token, &decide(44, json!("accept")));
    assert_ne!(status, 403, "{value}");
    let (status, value) = answer_passes(&full.token, &decide(47, json!({"acceptWithExecpolicyAmendment": {"execpolicy_amendment": ["ls"]}})));
    assert_ne!(status, 403, "{value}");

    // Members: the user's rights ∩ the scope (send granted, device read-only).
    denied(&member_read.token, "POST", requests, &cutex("cutex/userInput/submit", text.clone()), "chat");
    let (status, value) = passes(&member_read.token, "GET", "/v2/sessions/cutex.scope-solo", &json!({}));
    assert_ne!(status, 403, "{value}");
    // ... and the scope never widens the user: a full member token is still refused owner routes.
    let member_full = tokens.issue("member-full").unwrap();
    users.bind_token(&member_full.token_id, Some(&sender.id), "root").unwrap();
    std::thread::sleep(Duration::from_millis(30));
    let (status, value) = p2_exchange("GET", "/v2/users", &member_full.token, &json!({}));
    assert_eq!((status, code(&value)), (403, "owner_required"));
    // A sender, even on a full device, answers questions and single decisions only
    // (owner decision 2026-12-24): lasting rules and permission requests are the owner's.
    let sender_answers = |bearer: &str, body: &Value| {
        let (status, value) = answer_in(bearer, body, &generation(1));
        assert!(!matches!(code(&value), "device_scope_denied" | "send_not_granted" | "owner_required"), "{body}: {status} {value}");
    };
    let owner_only = |bearer: &str, body: &Value, if_match: &str| {
        let (status, value) = answer_in(bearer, body, if_match);
        assert_eq!((status, code(&value)), (403, "owner_required"), "{body} {if_match}: {value}");
    };
    for (id, decision) in [(50, "accept"), (45, "acceptForSession"), (46, "decline"), (43, "cancel")] {
        sender_answers(&member_full.token, &decide(id, json!(decision)));
    }
    sender_answers(&member_full.token, &respond(41));
    sender_answers(&member_full.token, &refused);
    for decision in [
        json!({"acceptWithExecpolicyAmendment": {"execpolicy_amendment": ["ls"]}}),
        json!({"applyNetworkPolicyAmendment": {"network_policy_amendment": {"host": "example.com", "action": "allow"}}}),
        json!("approve-everything"),
    ] {
        owner_only(&member_full.token, &decide(51, decision), &generation(1));
    }
    owner_only(&member_full.token, &decide(43, json!({"acceptWithClaudeRules": {"rules": ["Bash(ls:*)"]}})), &generation(1));
    owner_only(&member_full.token, &accept_with(51, json!({"permissions": {"network": {"enabled": true}}})), &generation(1));
    owner_only(&member_full.token, &decide(44, json!("accept")), &generation(1));
    owner_only(&member_full.token, &json!({"responseId": "resp-44-grant", "native": {"message": {"id": 44, "result": {"permissions": {"network": {"enabled": true}}, "scope": "session"}}}}), &generation(1));
    owner_only(&member_full.token, &decide(60, json!("accept")), &generation(2));
    owner_only(&member_full.token, &decide(50, json!("accept")), "");
    owner_only(&member_full.token, &decide(99, json!("accept")), &generation(1));
    // The owner's full device still answers every form (above: 44, 47).
    answer_denied(&member_read.token, &decide(52, json!("accept")), "chat");
    // A sender's chat device: single approvals like the owner's chat device, no lasting rules.
    let member_chat = tokens.issue_scoped("member-chat", DeviceScope::Chat).unwrap();
    users.bind_token(&member_chat.token_id, Some(&sender.id), "root").unwrap();
    std::thread::sleep(Duration::from_millis(30));
    answer_denied(&member_chat.token, &decide(53, json!({"acceptWithClaudeRules": {"rules": ["Bash(ls:*)"]}})), "full");
    let (status, value) = answer_passes(&member_chat.token, &decide(54, json!("accept")));
    assert!(!matches!(code(&value), "send_not_granted" | "owner_required"), "{status} {value}");

    // An owner principal changes the scope (PATCH); a narrowed device cannot.
    let patch = |bearer: &str, id: &str, body: Value| exchange("PATCH", &format!("/v2/client-tokens/{id}"), Some(bearer), &body);
    let (status, value) = patch(&full.token, &read.token_id, json!({"scope": "chat"}));
    assert_eq!((status, &value), (200, &json!({"tokenId": read.token_id, "ownerName": null, "scope": "chat"})), "{value}");
    crate::management::v2::schema_export::assert_valid("pair", "clientTokenRenamed", &value);
    let (status, value) = patch(ROOT, &read.token_id, json!({"scope": "admin"}));
    assert_eq!((status, code(&value)), (400, "invalid_scope"));
    let (status, value) = patch(ROOT, &read.token_id, json!({"name": "Phone", "scope": "read"}));
    assert_eq!((status, &value["ownerName"], &value["scope"]), (200, &json!("Phone"), &json!("read")));
    let (status, value) = patch(ROOT, "mct-0000000000000000", json!({"scope": "read"}));
    assert_eq!((status, code(&value)), (404, "client_token_not_found"));
    let (_, listed) = exchange("GET", "/v2/client-tokens", Some(ROOT), &json!({}));
    let scope_of = |id: &str| listed["tokens"].as_array().unwrap().iter().find(|t| t["tokenId"] == id).unwrap()["scope"].clone();
    assert_eq!((scope_of(&read.token_id), scope_of(&full.token_id), scope_of(&chat.token_id)), (json!("read"), json!("full"), json!("chat")));
    let (_, listing) = exchange("GET", "/v2/users", Some(ROOT), &json!({}));
    assert!(listing["tokens"].as_array().unwrap().iter().any(|t| t["tokenId"] == chat.token_id.as_str() && t["scope"] == "chat"));
    // Widened to full: the device may act again.
    patch(ROOT, &chat.token_id, json!({"scope": "full"}));
    std::thread::sleep(Duration::from_millis(30));
    let (status, value) = p2_exchange("POST", "/v2/users", &chat.token, &json!({"name": "Now allowed"}));
    assert_eq!(status, 201, "{value}");
    let audit = std::fs::read_to_string(users.dir().join("audit.jsonl")).unwrap();
    assert!(audit.contains("\"tokenScopeChanged\""));
}

/// Remote close of a desktop client (client-remote-close; cutex-desktop
/// docs/research/remote-close-desktop-20261019.md) through the production
/// dispatcher: presence for every principal (pending and narrowed included),
/// list visibility, the close matrix, events, outcomes and expiry.
#[test]
fn desktop_presence_and_remote_close() {
    use crate::management::client_tokens::DeviceScope;
    use crate::management::v2::clients_api::{self, CLOCK_OFFSET};
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    clients_api::with_registry(|registry| registry.clear());
    CLOCK_OFFSET.with(|offset| offset.set(0));
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::open_default().unwrap();
    let owner_device = tokens.issue("owner-laptop").unwrap();
    users.snapshot().unwrap(); // migrated: the first token is the owner's
    let owner_chat = tokens.issue_scoped("owner-phone", DeviceScope::Chat).unwrap();
    users.bind_token(&owner_chat.token_id, Some(OWNER), "root").unwrap();
    let alice = users.create_user("Alice", None, Grant::default(), "root").unwrap();
    let alice_desktop = tokens.issue("alice-desktop").unwrap();
    let alice_phone = tokens.issue_scoped("alice-phone", DeviceScope::Read).unwrap();
    users.bind_token(&alice_desktop.token_id, Some(&alice.id), "root").unwrap();
    users.bind_token(&alice_phone.token_id, Some(&alice.id), "root").unwrap();
    let bob = users.create_user("Bob", None, Grant::default(), "root").unwrap();
    let bob_desktop = tokens.issue("bob-desktop").unwrap();
    users.bind_token(&bob_desktop.token_id, Some(&bob.id), "root").unwrap();
    let pending = tokens.issue("pending-desktop").unwrap();
    std::thread::sleep(Duration::from_millis(30));
    let repository = crate::management::v2::repository::management_v2_repository().unwrap();
    let checkpoint = repository.checkpoint().unwrap();

    let present = |bearer: &str, instance: &str, device: &str, allow: bool| {
        exchange("POST", "/v2/clients/presence", Some(bearer), &json!({
            "installId": format!("install-{instance}"), "instanceId": instance, "appName": "cutex-desktop",
            "appVersion": "0.9.0", "deviceName": device, "platform": "linux", "allowRemoteClose": allow,
        }))
    };
    // Every principal reports presence: root, narrowed owner, user, read-only, pending.
    for (bearer, instance, device, allow) in [
        (ROOT, "i-host", "Host PC", true),
        (owner_chat.token.as_str(), "i-owner-phone", "Owner phone", true),
        (alice_desktop.token.as_str(), "i-alice", "Alice PC", true),
        (alice_phone.token.as_str(), "i-alice-phone", "Alice tablet", true),
        (bob_desktop.token.as_str(), "i-bob", "Bob PC", false),
        (pending.token.as_str(), "i-pending", "Guest PC", true),
    ] {
        let (status, value) = present(bearer, instance, device, allow);
        assert_eq!(status, 200, "{instance}: {value}");
        assert_eq!(value, json!({"instanceId": instance, "heartbeatSeconds": 60, "state": "online", "closeRequest": null}));
        crate::management::v2::schema_export::assert_valid("clients", "presenceResponse", &value);
    }
    let (status, value) = present(&bob_desktop.token, "i-alice", "Bob PC", true);
    assert_eq!((status, code(&value)), (409, "client_instance_conflict"), "{value}");
    let (status, value) = exchange("POST", "/v2/clients/presence", Some(ROOT), &json!({"instanceId": "x"}));
    assert_eq!((status, code(&value)), (400, "invalid_request"));
    let (status, _) = exchange("POST", "/v2/clients/presence", None, &json!({}));
    assert_eq!(status, 401);

    // List visibility.
    let list = |bearer: &str| {
        let (status, value) = exchange("GET", "/v2/clients", Some(bearer), &json!({}));
        assert_eq!(status, 200, "{value}");
        crate::management::v2::schema_export::assert_valid("clients", "clientList", &value);
        let mut ids: Vec<String> = value["clients"].as_array().unwrap().iter().map(|c| c["instanceId"].as_str().unwrap().to_string()).collect();
        ids.sort();
        (ids, value)
    };
    let (all, listed) = list(ROOT);
    assert_eq!(all, ["i-alice", "i-alice-phone", "i-bob", "i-host", "i-owner-phone", "i-pending"]);
    let host = listed["clients"].as_array().unwrap().iter().find(|c| c["instanceId"] == "i-host").unwrap();
    assert_eq!((&host["current"], &host["userId"], &host["tokenId"], &host["local"], &host["state"]), (&json!(true), &json!("owner"), &Value::Null, &json!(true), &json!("online")));
    assert_eq!(list(&owner_device.token).0.len(), 6, "an owner token with full scope sees all");
    assert_eq!(list(&owner_chat.token).0, ["i-host", "i-owner-phone"], "narrowed owner: the owner's own");
    assert_eq!(list(&alice_phone.token).0, ["i-alice", "i-alice-phone"]);
    assert_eq!(list(&bob_desktop.token).0, ["i-bob"]);
    assert_eq!(list(&pending.token).0, ["i-pending"], "pending: its own only");

    // Close matrix over HTTP.
    let close = |bearer: &str, instance: &str, body: Value| exchange("POST", &format!("/v2/clients/{instance}/close"), Some(bearer), &body);
    let refused = |bearer: &str, instance: &str, reason: &str| {
        let (status, value) = close(bearer, instance, json!({}));
        assert_eq!((status, code(&value), &value["error"]["details"]["reason"]), (403, "client_close_forbidden", &json!(reason)), "{instance}: {value}");
    };
    refused(&pending.token, "i-pending", "pending");
    refused(&owner_chat.token, "i-alice", "scope");
    refused(&alice_phone.token, "i-alice", "scope");
    refused(&bob_desktop.token, "i-alice", "otherUser");
    refused(&alice_desktop.token, "i-host", "otherUser");
    let (status, value) = close(ROOT, "i-unknown", json!({}));
    assert_eq!((status, code(&value)), (404, "client_not_found"));
    let (status, value) = close(ROOT, "i-bob", json!({}));
    assert_eq!((status, code(&value)), (409, "remote_close_disabled"));
    let (status, value) = close(ROOT, "i-alice", json!({"graceSeconds": 9999}));
    assert_eq!((status, code(&value)), (400, "invalid_request"));
    assert!(host_events(&checkpoint, clients_api::CLOSE_REQUESTED).is_empty(), "refusals publish nothing");
    // Same user from her full desktop; the owner (root) closes anything.
    let (status, value) = close(&alice_desktop.token, "i-alice-phone", json!({}));
    assert_eq!((status, &value), (202, &json!({"instanceId": "i-alice-phone", "state": "closeRequested"})));
    crate::management::v2::schema_export::assert_valid("clients", "closeAccepted", &value);
    let (status, _) = close(ROOT, "i-alice", json!({"graceSeconds": 30}));
    assert_eq!(status, 202);
    let (status, _) = close(&owner_device.token, "i-pending", json!({}));
    assert_eq!(status, 202);
    let requested = host_events(&checkpoint, clients_api::CLOSE_REQUESTED);
    assert_eq!(requested.len(), 3, "{requested:?}");
    assert_eq!(requested[0]["requestedBy"], json!({"deviceName": "Alice PC", "userId": alice.id, "local": true}));
    assert_eq!((&requested[0]["instanceId"], &requested[0]["graceSeconds"]), (&json!("i-alice-phone"), &json!(15)));
    assert_eq!((&requested[1]["requestedBy"]["deviceName"], &requested[1]["graceSeconds"]), (&json!("Host PC"), &json!(30)));
    // The owner token without a presence of its own: its token's name.
    assert_eq!(requested[2]["requestedBy"], json!({"deviceName": "owner-laptop", "userId": "owner", "local": true}));
    for event in &requested {
        crate::management::v2::schema_export::assert_valid("clients", "closeRequestedEvent", event);
    }
    let (_, listed) = list(ROOT);
    let state = |id: &str| listed["clients"].as_array().unwrap().iter().find(|c| c["instanceId"] == id).unwrap()["state"].clone();
    assert_eq!((state("i-alice"), state("i-host")), (json!("closeRequested"), json!("online")));
    // A pending device sees the request on its heartbeat (no event stream).
    let (_, beat) = present(&pending.token, "i-pending", "Guest PC", true);
    assert_eq!((&beat["state"], &beat["closeRequest"]["requestedBy"]["deviceName"]), (&json!("closeRequested"), &json!("owner-laptop")));
    crate::management::v2::schema_export::assert_valid("clients", "presenceResponse", &beat);

    // A member's event page carries its own user's client events only.
    // (After the checkpoint: the event log of the test process is shared.)
    let since = match &checkpoint.cursor {
        Some(cursor) => format!("streamId={}&after={cursor}", checkpoint.stream_id),
        None => format!("streamId={}", checkpoint.stream_id),
    };
    let (status, page) = p2_exchange("GET", &format!("/v2/events?cutexSessionId=cutex.host&limit=1000&{since}"), &alice_phone.token, &json!({}));
    assert_eq!(status, 200, "{page}");
    let seen: Vec<&str> = page["events"].as_array().unwrap().iter().map(|e| e["cutex"]["params"]["instanceId"].as_str().unwrap_or("")).collect();
    assert_eq!(seen, ["i-alice-phone", "i-alice"], "{page}");
    let (_, page) = p2_exchange("GET", &format!("/v2/events?limit=1000&{since}"), &bob_desktop.token, &json!({}));
    assert!(page["events"].as_array().unwrap().is_empty(), "{page}");

    // Outcomes: only the registering credential.
    let closing = |bearer: &str, instance: &str, outcome: &str| exchange("POST", &format!("/v2/clients/{instance}/closing"), Some(bearer), &json!({"outcome": outcome}));
    let (status, value) = closing(ROOT, "i-alice", "closing");
    assert_eq!((status, &value["error"]["details"]["reason"]), (403, &json!("notRegistrant")), "{value}");
    let (status, value) = closing(&alice_phone.token, "i-alice", "closing");
    assert_eq!((status, code(&value)), (403, "client_close_forbidden"), "same user, other device");
    let (status, value) = closing(&alice_desktop.token, "i-alice", "maybe");
    assert_eq!((status, code(&value)), (400, "invalid_request"));
    let (status, value) = closing(&alice_desktop.token, "i-unknown", "closing");
    assert_eq!((status, code(&value)), (404, "client_not_found"));
    let (status, value) = closing(&alice_phone.token, "i-alice-phone", "cancelled");
    assert_eq!((status, &value), (200, &json!({"instanceId": "i-alice-phone", "state": "cancelled"})));
    crate::management::v2::schema_export::assert_valid("clients", "closingResponse", &value);
    let (status, _) = closing(&alice_desktop.token, "i-alice", "closing");
    assert_eq!(status, 200);
    let changed = host_events(&checkpoint, clients_api::STATE_CHANGED);
    assert_eq!(changed, vec![json!({"instanceId": "i-alice-phone", "state": "cancelled"}), json!({"instanceId": "i-alice", "state": "closing"})]);
    for event in &changed {
        crate::management::v2::schema_export::assert_valid("clients", "stateChangedEvent", event);
    }
    let (_, listed) = list(ROOT);
    let state = |id: &str| listed["clients"].as_array().unwrap().iter().find(|c| c["instanceId"] == id).unwrap()["state"].clone();
    assert_eq!((state("i-alice"), state("i-alice-phone")), (json!("closing"), json!("cancelled")));
    let (status, value) = close(ROOT, "i-alice", json!({}));
    assert_eq!((status, &value["state"]), (202, &json!("closing")), "already closing: no new request");
    assert_eq!(host_events(&checkpoint, clients_api::CLOSE_REQUESTED).len(), 3);

    // Other methods on the family: the owner's / 405.
    let (status, value) = exchange("DELETE", "/v2/clients/i-host", Some(&alice_desktop.token), &json!({}));
    assert_eq!((status, code(&value)), (403, "owner_required"));
    let (status, value) = exchange("GET", "/v2/clients/i-host/close", Some(ROOT), &json!({}));
    assert_eq!((status, code(&value)), (405, "method_not_allowed"));

    // Expiry: 3 heartbeats (180 s) without presence.
    CLOCK_OFFSET.with(|offset| offset.set(120));
    let (status, _) = present(ROOT, "i-host", "Host PC", true);
    assert_eq!(status, 200);
    CLOCK_OFFSET.with(|offset| offset.set(clients_api::EXPIRE_SECONDS + 5));
    assert_eq!(list(ROOT).0, ["i-host"], "only the instance with a recent heartbeat remains");
    let (status, value) = close(ROOT, "i-alice", json!({}));
    assert_eq!((status, code(&value)), (404, "client_not_found"));
    CLOCK_OFFSET.with(|offset| offset.set(0));

    let audit = std::fs::read_to_string(users.dir().join("audit.jsonl")).unwrap();
    assert_eq!(audit.matches("\"clientCloseRequested\"").count(), 3);
    assert!(audit.contains("\"clientCloseRefused\"") && audit.contains("\"clientCloseOutcome\""));
    clients_api::with_registry(|registry| registry.clear());
}

/// user-home: every assigned principal reads and writes its own home page
/// (revisioned) and cover; pending devices are refused, a `read` device may
/// only read.
#[test]
fn own_home_page_and_cover_per_user() {
    use base64::Engine;
    use crate::management::client_tokens::DeviceScope;
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let tokens = ClientTokenStore::open_default().unwrap();
    let owner = tokens.issue("owner-desktop").unwrap();
    let users = UserStore::open_default().unwrap();
    users.snapshot().unwrap();
    let alice = users.create_user("Alice", None, Grant::default(), "root").unwrap();
    let bob = users.create_user("Bob", None, Grant::default(), "root").unwrap();
    let a = tokens.issue("alice-laptop").unwrap();
    let a_read = tokens.issue_scoped("alice-read", DeviceScope::Read).unwrap();
    let a_chat = tokens.issue_scoped("alice-chat", DeviceScope::Chat).unwrap();
    let b = tokens.issue("bob-laptop").unwrap();
    let pending = tokens.issue("stranger").unwrap();
    for token in [&a, &a_read, &a_chat] {
        users.bind_token(&token.token_id, Some(&alice.id), "root").unwrap();
    }
    users.bind_token(&b.token_id, Some(&bob.id), "root").unwrap();
    std::thread::sleep(Duration::from_millis(30));

    let caps = exchange("GET", "/v2/capabilities", Some(&a.token), &json!({})).1;
    assert!(caps["featureList"].as_array().unwrap().iter().any(|f| f == "user-home"));
    assert_eq!(caps["features"]["userHome"], true);
    assert!(caps["featureList"].as_array().unwrap().iter().any(|f| f == "user-home-page-pins"));
    assert_eq!(caps["features"]["userHomePagePins"], true);

    // Empty, then a roundtrip with unknown keys kept and coverEtag server-owned.
    let (status, value) = exchange("GET", "/v2/users/me/home", Some(&a.token), &json!({}));
    assert_eq!((status, &value), (200, &json!({"revision": 0, "home": null, "coverEtag": null, "updatedAt": null})));
    crate::management::v2::schema_export::assert_valid("users", "homeView", &value);
    let home = json!({
        "layout": "card",
        "blocks": [{"id": "pins", "visible": true}, {"id": "stats", "visible": false}],
        "bio": "Hello",
        "sidebarEntry": true,
        "showWhenEmpty": true,
        "homeHost": "host-a",
        "pins": [
            {"hostId": "host-a", "kind": "service", "key": "web", "title": "Web", "size": "m"},
            {"hostId": "host-a", "kind": "page", "key": "project-view:proj-1", "title": "Project"},
        ],
        "coverEtag": "ffffffffffffffff",
        "laterFeature": {"on": true},
    });
    crate::management::v2::schema_export::assert_valid("users", "homePut", &json!({"revision": 0, "home": home}));
    let (status, value) = exchange("PUT", "/v2/users/me/home", Some(&a.token), &json!({"revision": 0, "home": home}));
    assert_eq!((status, &value["revision"]), (200, &json!(1)), "{value}");
    assert_eq!((&value["home"]["laterFeature"], &value["home"]["coverEtag"]), (&json!({"on": true}), &Value::Null));
    crate::management::v2::schema_export::assert_valid("users", "homeView", &value);
    let (_, again) = exchange("GET", "/v2/users/me/home", Some(&a_read.token), &json!({}));
    assert_eq!(again, value, "another device of the same user reads the same");

    // Optimistic concurrency.
    let (status, value) = exchange("PUT", "/v2/users/me/home", Some(&a.token), &json!({"revision": 0, "home": {"layout": "gallery"}}));
    assert_eq!((status, code(&value), &value["error"]["details"]["revision"]), (409, "home_revision_conflict", &json!(1)), "{value}");

    // Shape and size.
    for (body, status_code, expected) in [
        (json!({"home": {}}), 400, "invalid_request"),
        (json!({"revision": -1, "home": {}}), 400, "invalid_request"),
        (json!({"revision": 1}), 400, "invalid_request"),
        (json!({"revision": 1, "home": {}, "extra": 1}), 400, "invalid_request"),
        (json!({"revision": 1, "home": []}), 400, "invalid_home"),
        (json!({"revision": 1, "home": {"bio": "x".repeat(201)}}), 400, "invalid_home"),
        (json!({"revision": 1, "home": {"pins": [{"hostId": "h", "kind": "folder", "key": "k"}]}}), 400, "invalid_home"),
        (json!({"revision": 1, "home": {"pins": [{"hostId": "h", "kind": "page", "key": "no-page-id"}]}}), 400, "invalid_home"),
        (json!({"revision": 1, "home": {"blocks": [{"id": "a", "visible": "yes"}]}}), 400, "invalid_home"),
        (json!({"revision": 1, "home": {"blob": "x".repeat(70 * 1024)}}), 413, "home_too_large"),
    ] {
        let (status, value) = exchange("PUT", "/v2/users/me/home", Some(&a.token), &body);
        assert_eq!((status, code(&value)), (status_code, expected), "{body}: {value}");
    }

    // Per-user isolation: Bob and the owner start empty and keep their own.
    let (_, value) = exchange("GET", "/v2/users/me/home", Some(&b.token), &json!({}));
    assert_eq!((&value["revision"], &value["home"]), (&json!(0), &Value::Null));
    let (status, value) = exchange("PUT", "/v2/users/me/home", Some(&owner.token), &json!({"revision": 0, "home": {"bio": "owner"}}));
    assert_eq!(status, 200, "{value}");
    let (_, value) = exchange("GET", "/v2/users/me/home", Some(ROOT), &json!({}));
    assert_eq!(value["home"]["bio"], "owner", "root credential = owner");
    let (_, value) = exchange("GET", "/v2/users/me/home", Some(&a.token), &json!({}));
    assert_eq!(value["home"]["bio"], "Hello");
    let (status, value) = exchange("POST", "/v2/users/me/home", Some(ROOT), &json!({}));
    assert_eq!((status, code(&value)), (405, "method_not_allowed"));
    let (status, value) = exchange("POST", "/v2/users/me/home", Some(&a.token), &json!({}));
    assert_eq!((status, code(&value)), (403, "owner_required"));

    // Pending devices are refused.
    for (method, path) in [("GET", "/v2/users/me/home"), ("PUT", "/v2/users/me/home"), ("GET", "/v2/users/me/home/cover"), ("DELETE", "/v2/users/me/home/cover")] {
        let (status, value) = exchange(method, path, Some(&pending.token), &json!({"revision": 0, "home": {}}));
        assert_eq!((status, code(&value)), (403, "access_pending"), "{method} {path}");
    }

    // Device scope: read only reads; chat may edit the own home page.
    for (method, path) in [("PUT", "/v2/users/me/home"), ("PUT", "/v2/users/me/home/cover"), ("DELETE", "/v2/users/me/home/cover")] {
        let (status, value) = exchange(method, path, Some(&a_read.token), &json!({"revision": 1, "home": {}}));
        assert_eq!((status, code(&value), &value["error"]["details"]["required"]), (403, "device_scope_denied", &json!("chat")), "{method} {path}");
    }
    let (status, value) = exchange("PUT", "/v2/users/me/home", Some(&a_chat.token), &json!({"revision": 1, "home": {"layout": "gallery"}}));
    assert_eq!((status, &value["revision"]), (200, &json!(2)), "{value}");

    // Cover: put, get (ETag), conditional get, size / type limits, delete.
    let cover_png = {
        let mut out = std::io::Cursor::new(Vec::new());
        image::DynamicImage::new_rgba8(1500, 500).write_to(&mut out, image::ImageFormat::Png).unwrap();
        out.into_inner()
    };
    let upload = |bytes: &[u8], content_type: &str| json!({"contentType": content_type, "data": base64::engine::general_purpose::STANDARD.encode(bytes)});
    let (status, value) = exchange("GET", "/v2/users/me/home/cover", Some(&a.token), &json!({}));
    assert_eq!((status, code(&value)), (404, "cover_not_found"));
    let (status, value) = exchange("PUT", "/v2/users/me/home/cover", Some(&a_chat.token), &upload(&cover_png, "image/png"));
    assert_eq!(status, 200, "{value}");
    crate::management::v2::schema_export::assert_valid("users", "homeView", &value);
    let etag = value["coverEtag"].as_str().unwrap().to_string();
    assert_eq!((&value["home"]["coverEtag"], &value["revision"]), (&json!(etag), &json!(2)), "cover keeps the revision");
    let (status, head, bytes) = exchange_raw("GET", "/v2/users/me/home/cover", Some(&a_read.token), &json!({}), "");
    assert_eq!(status, 200);
    assert!(head.contains("Content-Type: image/png") && head.contains(&format!("ETag: \"{etag}\"")), "{head}");
    assert_eq!(bytes, cover_png);
    assert_eq!(exchange_raw("GET", "/v2/users/me/home/cover", Some(&a.token), &json!({}), "If-None-Match: *\r\n").0, 200);
    let (status, _, bytes) = exchange_raw("GET", "/v2/users/me/home/cover", Some(&a.token), &json!({}), &format!("If-None-Match: \"{etag}\"\r\n"));
    assert_eq!((status, bytes.len()), (304, 0));
    let (status, value) = exchange("GET", "/v2/users/me/home/cover", Some(&b.token), &json!({}));
    assert_eq!((status, code(&value)), (404, "cover_not_found"), "covers are per user");
    let (_, value) = exchange("GET", "/v2/users/me/home", Some(&a.token), &json!({}));
    assert_eq!(value["home"]["coverEtag"], json!(etag));
    let (status, value) = exchange("PUT", "/v2/users/me/home/cover", Some(&a.token), &upload(&cover_png, "image/jpeg"));
    assert_eq!((status, code(&value)), (400, "invalid_cover"));
    let (status, value) = exchange("PUT", "/v2/users/me/home/cover", Some(&a.token), &upload(&vec![0u8; 2 * 1024 * 1024 + 1], "image/png"));
    assert_eq!((status, code(&value)), (413, "cover_too_large"));
    let (status, value) = exchange("DELETE", "/v2/users/me/home/cover", Some(&a.token), &json!({}));
    assert_eq!((status, &value["coverEtag"]), (200, &Value::Null));
    let (status, _) = exchange("GET", "/v2/users/me/home/cover", Some(&a.token), &json!({}));
    assert_eq!(status, 404);

    // Deleting a user drops its home page.
    users.bind_token(&b.token_id, None, "root").unwrap();
    exchange("PUT", "/v2/users/me/home", Some(&owner.token), &json!({"revision": 1, "home": null}));
    let homes = crate::management::user_home::HomeStore::open_default().unwrap();
    homes.put(&bob.id, 0, Some(serde_json::Map::new()), "root").unwrap();
    let (status, _) = exchange("DELETE", &format!("/v2/users/{}", bob.id), Some(&owner.token), &json!({}));
    assert_eq!(status, 200);
    assert_eq!(homes.get(&bob.id).unwrap().revision, 0);
    assert_eq!(homes.get(&alice.id).unwrap().revision, 2);
}
#[test]
fn relay_loopback_never_accepts_root_public_pairing_or_another_device_token() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let tokens = ClientTokenStore::open_default().unwrap();
    let (a, _) = tokens.issue_device("relay A", "A", "android").unwrap();
    let (b, _) = tokens.issue_device("relay B", "B", "android").unwrap();
    let host_cli = tokens.issue("host desktop").unwrap();
    struct ClearRelay;
    impl Drop for ClearRelay { fn drop(&mut self) { crate::management::relay::set_peer(None); } }
    let _clear = ClearRelay;
    crate::management::relay::set_peer(Some(crate::management::relay::RelayPeer {device_id: a.token_id.clone(), certificate_id: "a".repeat(64)}));
    // exchange_raw explicitly supplies remote=false and loopback peer. TLS
    // identity still forces remote permissions and owner-local refusal.
    for bearer in [None, Some(ROOT)] {
        let (status, _) = exchange("GET", "/v2/users/me", bearer, &json!({}));
        assert_eq!(status, 401);
    }
    for path in ["/", "/v2/pair", "/v2/pairing-codes", "/peer/v1/pair", "/v2/relay/certificates"] {
        let (status, value) = exchange("POST", path, Some(&a.token), &json!({}));
        assert_eq!((status, code(&value)), (403, "relay_path_forbidden"), "{path}: {value}");
    }
    assert_eq!(exchange("OPTIONS", "/v2", Some(&b.token), &json!({})).0, 403);
    for bearer in [&b.token, &host_cli.token] {
        let (status, value) = exchange("GET", "/v2/users/me", Some(bearer), &json!({}));
        assert_eq!((status, code(&value)), (403, "relay_device_mismatch"), "{value}");
    }
    let (status, value) = exchange("GET", "/v2/users/me", Some(&a.token), &json!({}));
    assert_eq!(status, 200, "{value}");
    // A same-device certificate cannot turn an owner device into owner-local.
    let (status, value) = exchange("DELETE", "/v2/users/owner-person", Some(&a.token), &json!({}));
    assert_eq!((status, code(&value)), (403, "owner_person_local_only"), "{value}");
    crate::management::relay::set_peer(None);
    // Ordinary loopback keeps its old root permissions/public health route.
    assert_eq!(exchange_raw("GET", "/", Some(ROOT), &json!({}), "").0, 200);
}
#[test]
fn round2_relay_read_chat_use_scoped_workspace_and_never_host_files() {
    use crate::management::client_tokens::DeviceScope;
    let _lock=crate::config::paths::test_home_env_lock();let instance=PrivateInstance::new();
    let work=instance.root.join("workspace");std::fs::create_dir_all(&work).unwrap();std::fs::write(work.join("ok.txt"),"workspace-ok").unwrap();
    let host=crate::platform::host::current_host_name();let mut sessions=crate::session::model::CutexSessionStore::default();
    let mut record=crate::session::model::CutexSessionRecord::new("cutex.relay-files".into(),None,host,work.to_string_lossy().into_owned(),None).unwrap();
    record.exposed_to_backend=true;record.registration_class=crate::agent_bus::model::AgentRegistrationClass::Persistent;sessions.sessions.insert(record.cutex_session_id.clone(),record);
    let mut broad=crate::session::model::CutexSessionRecord::new("cutex.relay-broad".into(),None,crate::platform::host::current_host_name(),instance.root.to_string_lossy().into_owned(),None).unwrap();broad.exposed_to_backend=true;broad.registration_class=crate::agent_bus::model::AgentRegistrationClass::Persistent;sessions.sessions.insert(broad.cutex_session_id.clone(),broad);
    crate::session::store::save_cutex_session_store(&sessions).unwrap();
    let tokens=ClientTokenStore::open_default().unwrap();let users=UserStore::beside(&tokens);
    let path=format!("/v2/fs/file?path={}",url::form_urlencoded::byte_serialize(work.join("ok.txt").to_string_lossy().as_bytes()).collect::<String>());
    for scope in [DeviceScope::Read,DeviceScope::Chat,DeviceScope::Full] {
        let(device,_)=tokens.issue_device_scoped("test","phone","android",scope).unwrap();users.bind_token(&device.token_id,Some(OWNER),"root").unwrap();
        crate::management::relay::set_peer(Some(crate::management::relay::RelayPeer{device_id:device.token_id.clone(),certificate_id:"a".repeat(64)}));
        let(status,value)=p2_exchange("GET",&path,&device.token,&json!({}));
        assert_eq!(status,if scope.is_full(){200}else{403},"{value}");
        if !scope.is_full(){assert_eq!(code(&value),"relay_workspace_only");assert_eq!(p2_exchange("GET","/v2/fs/dirs",&device.token,&json!({})).0,403);}
        if !scope.is_full(){let(status,value)=p2_exchange("GET","/v2/sessions/cutex.relay-broad/fs/dir",&device.token,&json!({}));assert_eq!((status,code(&value)),(403,"workspace_root_too_broad"));}
        let(status,value)=p2_exchange("GET","/v2/sessions/cutex.relay-files/fs/file?path=ok.txt",&device.token,&json!({}));assert_eq!(status,200,"{value}");
        crate::management::relay::set_peer(None);
        assert_eq!(p2_exchange("GET",&path,&device.token,&json!({})).0,200,"ordinary listener compatibility");
    }
}
#[test]
fn round2_secret_file_identity_protects_hardlinks_across_file_workspace_static() {
    let _lock=crate::config::paths::test_home_env_lock();let instance=PrivateInstance::new();
    let home=crate::config::paths::config_dir().unwrap();std::fs::create_dir_all(home.join("management-relay")).unwrap();
    std::fs::write(home.join("config.json"),serde_json::to_vec(&json!({"management_api_token":ROOT})).unwrap()).unwrap();std::fs::write(home.join("management-relay/identity.json"),"ca-fixture").unwrap();
    let outside=instance.root.join("safe");std::fs::create_dir_all(&outside).unwrap();
    let tokens=ClientTokenStore::open_default().unwrap();let(device,_)=tokens.issue_device("test","phone","android").unwrap();
    UserStore::beside(&tokens).bind_token(&device.token_id,Some(OWNER),"root").unwrap();
    let mut sessions=crate::session::model::CutexSessionStore::default();
    let mut record=crate::session::model::CutexSessionRecord::new("cutex.alias".into(),None,crate::platform::host::current_host_name(),outside.to_string_lossy().into_owned(),None).unwrap();record.exposed_to_backend=true;record.registration_class=crate::agent_bus::model::AgentRegistrationClass::Persistent;sessions.sessions.insert(record.cutex_session_id.clone(),record);crate::session::store::save_cutex_session_store(&sessions).unwrap();
    let resolved=crate::management::v2::workspace::ResolvedRoot::from_dir(crate::management::v2::workspace::Scope{kind:crate::management::v2::workspace::ScopeKind::Session,id:"fixture".into()},&outside).unwrap();
    for (secret,name) in [(home.join("config.json"),"config-alias.html"),(home.join("management-relay/identity.json"),"ca-alias.html")] {
        let alias=outside.join(name);std::fs::hard_link(secret,&alias).unwrap();
        let path=format!("/v2/fs/file?path={}",url::form_urlencoded::byte_serialize(alias.to_string_lossy().as_bytes()).collect::<String>());
        assert_eq!(exchange("GET",&path,Some(&device.token),&json!({})).0,403,"hardlink {name}");
        assert_eq!(p2_exchange("GET",&format!("/v2/sessions/cutex.alias/fs/file?path={name}"),&device.token,&json!({})).0,403,"workspace hardlink {name}");
        listeners::set_current_connection(Some(ConnectionInfo{remote:true,peer:"127.0.0.1:40000".parse().unwrap()}));
        assert!(crate::management::v2::workspace_fs::resolve_rel(&resolved,name).is_err());
        assert!(crate::services::static_files::resolve(&std::fs::canonicalize(&outside).unwrap(),&format!("/{name}")).is_none());
    }
}
#[test]
#[cfg(windows)]
fn round2_http_path_route_inventory_rejects_network_and_device_inputs() {
    let _lock=crate::config::paths::test_home_env_lock();let _instance=PrivateInstance::new();
    let tokens=ClientTokenStore::open_default().unwrap();let(dev,_)=tokens.issue_device("paths","paths","android").unwrap();UserStore::beside(&tokens).bind_token(&dev.token_id,Some(OWNER),"root").unwrap();
    for alias in [r"\\localhost\C$\missing-review-root",r"\\127.0.0.1\C$\missing-review-root",r"\\?\UNC\localhost\C$\fixture",r"\\?\C:\fixture",r"\\.\C:\fixture",r"C:\fixture::$DATA"] {
        let encoded=url::form_urlencoded::byte_serialize(alias.as_bytes()).collect::<String>();
        for endpoint in ["/v2/fs/file","/v2/fs/dirs"] {assert_eq!(exchange("GET",&format!("{endpoint}?path={encoded}"),Some(&dev.token),&json!({})).0,403,"{endpoint} {alias}");}
        assert_eq!(exchange("POST","/v2/services",Some(ROOT),&json!({"slug":"bad-root","runtime":"static","root":alias})).0,403);
        assert_eq!(exchange("GET",&format!("/v2/claude/skills/import?source={encoded}"),Some(ROOT),&json!({})).0,400);
        assert_eq!(exchange("POST","/v2/claude/skills/import",Some(ROOT),&json!({"source":alias,"names":["fixture"]})).0,400);
        assert_eq!(exchange("POST","/v2/codex/skills/archive",Some(ROOT),&json!({"requestId":uuid::Uuid::new_v4().to_string(),"path":alias})).0,403,"archive {alias}");
        assert!(!crate::management::v2::attachments::uploaded_by("cutex.test",&dev.token_id,alias));
        assert!(crate::management::v2::user_input::validate_user_input(&json!({"type":"localImage","path":alias})).is_err());
        let mut sessions=crate::session::store::load_cutex_session_store().unwrap();let mut record=crate::session::model::CutexSessionRecord::new("cutex.unc-root".into(),None,crate::platform::host::current_host_name(),alias.into(),None).unwrap();record.exposed_to_backend=true;record.registration_class=crate::agent_bus::model::AgentRegistrationClass::Persistent;sessions.sessions.insert(record.cutex_session_id.clone(),record);crate::session::store::save_cutex_session_store(&sessions).unwrap();
        for suffix in ["fs/dir","fs/file?path=x","fs/search?q=x","fs/watch","git/status","git/diff?path=x"] {assert_eq!(p2_exchange("GET",&format!("/v2/sessions/cutex.unc-root/{suffix}"),&dev.token,&json!({})).0,403,"{suffix} {alias}");}
    }
}
#[test]
fn relay_certificate_api_requires_owner_local_and_issues_only_registered_devices() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let tokens = ClientTokenStore::open_default().unwrap();
    let (device, _) = tokens.issue_device("phone", "phone", "android").unwrap();
    let users = UserStore::beside(&tokens);
    users.bind_token(&device.token_id, Some(OWNER), "root").unwrap();
    let (status, value) = exchange("POST", "/v2/relay/setup", Some(ROOT), &json!({"bind":"127.0.0.1:39483", "serverNames":["home.test"]}));
    assert_eq!(status, 201, "{value}");
    assert!(value["caPem"].as_str().unwrap().contains("BEGIN CERTIFICATE"));
    assert_eq!(value["serverCaSha256"].as_str().unwrap().len(), 64);
    assert!(!value.to_string().contains("PRIVATE KEY"));
    let key = rcgen::KeyPair::generate().unwrap();
    let csr = rcgen::CertificateParams::default().serialize_request(&key).unwrap().pem().unwrap();
    let (enroll_status,enrollment)=exchange("POST","/v2/relay-enrollment",Some(&device.token),&json!({"csrPem":csr,"deviceId":"untrusted-device-id"}));
    assert_eq!(enroll_status,200,"{enrollment}");assert_eq!(enrollment["deviceId"],device.token_id);
    let body = json!({"enrollmentId":enrollment["enrollmentId"],"csrSha256":enrollment["csrSha256"],"keySha256":enrollment["keySha256"],"confirm":true});
    let (status, value) = exchange("POST", "/v2/relay/certificates", Some(&device.token), &body);
    assert_eq!((status, code(&value)), (403, "owner_local_only"));
    REMOTE.with(|c| c.set(true));
    let host_cli = tokens.issue("owner desktop").unwrap();
    users.bind_token(&host_cli.token_id, Some(OWNER), "root").unwrap();
    let (status, value) = exchange("POST", "/v2/relay/certificates", Some(&host_cli.token), &body);
    REMOTE.with(|c| c.set(false));
    assert_eq!((status, code(&value)), (403, "owner_local_only"));
    let (status, value) = exchange("POST", "/v2/relay/certificates", Some(ROOT), &body);
    assert_eq!(status, 201, "{value}");
    assert_eq!(value["schema"], "cutex.relay-certificate.v1");
    assert_eq!(value["deviceId"], device.token_id);
    let cert_id = value["certificateId"].as_str().unwrap();
    let path = format!("/v2/relay/certificates/{cert_id}");
    let (_, records) = exchange("GET", "/v2/relay/certificates", Some(ROOT), &json!({}));
    assert_eq!(records["certificates"].as_array().unwrap().len(), 1);
    assert!(!records.to_string().contains("PRIVATE KEY"));
    assert_eq!(exchange_raw("DELETE", &format!("/v2/relay/certificates/{}",cert_id.to_ascii_uppercase()), Some(ROOT), &json!({}), "").0, 204);
    assert_eq!(exchange_raw("DELETE", &path, Some(ROOT), &json!({}), "").0, 204);
    let (_, records) = exchange("GET", "/v2/relay/certificates", Some(ROOT), &json!({}));
    assert_eq!(records["certificates"][0]["revoked"], true);
    assert_eq!(records["certificates"][0]["active"], false);
    let (status, value) = exchange("POST", "/v2/relay/certificates", Some(ROOT), &json!({"deviceId":"unknown", "csrPem": csr}));
    assert_eq!((status, code(&value)), (400, "relay_invalid_request"));
}

#[test]
fn review_relay_private_directory_never_reaches_non_owner_local_file_reads() {
    let _home_lock=crate::config::paths::test_home_env_lock();let _instance=PrivateInstance::new();
    let tokens=ClientTokenStore::open_default().unwrap();let users=UserStore::beside(&tokens);
    let dir=crate::config::paths::config_dir().unwrap().join("management-relay");std::fs::create_dir_all(&dir).unwrap();
    let file=dir.join("identity.json");std::fs::write(&file,b"private-ca-fixture").unwrap();
    for scope in crate::management::client_tokens::DeviceScope::ALL {
        let (token,_)=tokens.issue_device_scoped("phone","phone","android",scope).unwrap();
        users.bind_token(&token.token_id,Some(OWNER),"root").unwrap();
        for remote in [false,true] {
            REMOTE.with(|r|r.set(remote));
            let (status,value)=exchange("GET",&format!("/v2/fs/file?path={}",file.display()),Some(&token.token),&json!({}));
            REMOTE.with(|r|r.set(false));
            let expected=if scope.is_full(){"owner_local_only"}else{"credential_read_denied"};
            assert_eq!((status,code(&value)),(403,expected),"scope={scope:?} remote={remote}: {value}");
        }
    }
    let mut proof=crate::management::client_tokens::VerifiedClientToken::test_token("paired");proof.issued_via=crate::management::client_tokens::IssuedVia::Pairing;
    listeners::set_current_client_token(Some(proof));
    let meta=file.metadata().unwrap();
    assert!(crate::management::v2::workspace_fs::file_content_value(&file,"identity.json",&meta,1024).is_err());
    assert!(crate::management::v2::host_files::refuse_root_credential_file(&dir).is_err());
    assert!(crate::management::v2::host_files::refuse_private_tree(dir.parent().unwrap()).is_err());
    assert!(crate::artifacts::paths::forbidden_reason(&std::fs::canonicalize(&file).unwrap()).is_some());
    listeners::set_current_client_token(None);
    let (_,value)=exchange("GET",&format!("/v2/fs/file?path={}",file.display()),Some(ROOT),&json!({}));
    assert_eq!(value["content"],"private-ca-fixture","owner-local access remains possible");
}

#[test]
fn credential_locations_are_denied_for_read_chat_on_all_owner_token_transports() {
    use crate::management::client_tokens::DeviceScope;
    let home=crate::profiles::lifecycle::tests::TestHome::new();
    std::fs::write(home.root().join(crate::config::paths::PRIVATE_HOME_MARKER),b"").unwrap();
    let instance=PrivateInstance::new();
    let tokens=ClientTokenStore::open_default().unwrap();let users=UserStore::beside(&tokens);
    let secret=home.root().join(".ssh/id_ed25519");
    std::fs::create_dir_all(secret.parent().unwrap()).unwrap();std::fs::write(&secret,"synthetic credential").unwrap();
    let alias=instance.root.join("ordinary-alias.txt");std::fs::hard_link(&secret,&alias).unwrap();
    let config=crate::config::paths::config_dir().unwrap();
    let key=config.join("profile-keys/test.json");std::fs::create_dir_all(key.parent().unwrap()).unwrap();std::fs::write(&key,"synthetic credential").unwrap();
    let feature_key = config.join(crate::management::v2::feature_profiles::DIR)
        .join("fp-00000000-0000-4000-8000-000000000000.json");
    std::fs::create_dir_all(feature_key.parent().unwrap()).unwrap();
    std::fs::write(&feature_key, "synthetic credential").unwrap();
    let report=config.join("projects/p/memory/MEMORY.md");let artifact=config.join("runtime/artifacts/blobs/ab/hash");
    for file in [&report,&artifact] {std::fs::create_dir_all(file.parent().unwrap()).unwrap();std::fs::write(file,"ordinary preview").unwrap();}
    let mut runtime_cases = Vec::new();
    for relative in [
        "runtime/claude/sessions/s/claude-api-key.bound.json", "runtime/claude/sessions/s/rpc-token",
        "runtime/app-server/native/capability-token", "runtime/dsh/s/launch.json",
        "profiles/p/claude/.credentials.json", "profiles/p/claude/api_key",
        #[cfg(feature = "external-subagents")]
        "external-subagents/homes/example/codex/auth.json",
        #[cfg(feature = "external-subagents")]
        crate::store::domain::EXTERNAL_SUBAGENTS.path,
    ] {
        let file = config.join(relative); std::fs::create_dir_all(file.parent().unwrap()).unwrap(); std::fs::write(&file, "synthetic credential").unwrap(); runtime_cases.push(file);
    }
    for scope in DeviceScope::ALL {
        for paired in [false,true] {
            let token=if paired {tokens.issue_device_scoped("credential-device","fixture","other",scope).unwrap().0}
                else {tokens.issue_scoped("credential-cli",scope).unwrap()};
            users.bind_token(&token.token_id,Some(OWNER),"root").unwrap();
            for remote in [false,true] {
                let read=|file:&std::path::Path| {
                    REMOTE.with(|r|r.set(remote));
                    let out=exchange("GET",&format!("/v2/fs/file?path={}",file.display()),Some(&token.token),&json!({}));
                    REMOTE.with(|r|r.set(false));out
                };
                for file in [&secret,&alias,&key,&feature_key].into_iter().chain(runtime_cases.iter()) {
                    let (status,value)=read(file);
                    if scope.is_full() {assert_eq!(status,200,"{value}");assert_eq!(value["content"],"synthetic credential");}
                    else {assert_eq!((status,code(&value)),(403,"credential_read_denied"),"{scope:?} paired={paired} remote={remote}: {value}");assert!(value["error"]["message"].as_str().unwrap().contains("full owner token"));}
                }
                for file in [&report,&artifact] {let(status,value)=read(file);assert_eq!(status,200,"{value}");assert_eq!(value["content"],"ordinary preview");}
            }
        }
    }
}

#[test]
fn relay_enrollment_and_early_renewal_bind_csr_to_device_without_widening_read_scope() {
    use crate::management::client_tokens::DeviceScope;
    let _lock=crate::config::paths::test_home_env_lock();let _instance=PrivateInstance::new();
    let tokens=ClientTokenStore::open_default().unwrap();let users=UserStore::beside(&tokens);
    let(a,_)=tokens.issue_device_scoped("A","A","android",DeviceScope::Read).unwrap();
    let(b,_)=tokens.issue_device("B","B","android").unwrap();
    users.bind_token(&a.token_id,Some(OWNER),"root").unwrap();users.bind_token(&b.token_id,Some(OWNER),"root").unwrap();
    let(status,setup)=exchange("POST","/v2/relay/setup",Some(ROOT),&json!({"bind":"127.0.0.1:39485","serverNames":["renew.test"]}));assert_eq!(status,201,"{setup}");
    let key=rcgen::KeyPair::generate().unwrap();let csr=rcgen::CertificateParams::default().serialize_request(&key).unwrap().pem().unwrap();
    let(status,enrollment)=exchange("POST","/v2/relay-enrollment",Some(&a.token),&json!({"csrPem":csr,"deviceId":b.token_id}));assert_eq!(status,200,"{enrollment}");assert_eq!(enrollment["deviceId"],a.token_id);
    let (status, owner_list) = exchange("GET", "/v2/relay/enrollments", Some(ROOT), &json!({}));
    assert_eq!(status, 200, "{owner_list}");
    let row = owner_list["enrollments"].as_array().unwrap().iter()
        .find(|row| row["enrollmentId"] == enrollment["enrollmentId"]).unwrap();
    assert_eq!(row["deviceId"], a.token_id);
    assert_eq!(row["userId"], OWNER);
    assert_eq!(row["deviceScope"], "read");
    assert!(row["userName"].is_string() && row["requestedAt"].is_string());
    assert!(row.get("csrPem").is_none());
    assert!(enrollment.get("userId").is_none());
    assert_eq!(exchange("GET", "/v2/relay/enrollments", Some(&b.token), &json!({})).0, 403);
    let poll=format!("/v2/relay-enrollment/{}",enrollment["enrollmentId"].as_str().unwrap());assert_eq!(exchange("GET",&poll,Some(&b.token),&json!({})).0,403);
    let mut approve=json!({"enrollmentId":enrollment["enrollmentId"],"csrSha256":"wrong","keySha256":enrollment["keySha256"],"confirm":true});assert_eq!(exchange("POST","/v2/relay/certificates",Some(ROOT),&approve).0,400);
    approve["csrSha256"]=enrollment["csrSha256"].clone();let(status,issued)=exchange("POST","/v2/relay/certificates",Some(ROOT),&approve);assert_eq!(status,201,"{issued}");
    let(_,polled)=exchange("GET",&poll,Some(&a.token),&json!({}));assert_eq!(polled["certificate"]["certificateId"],issued["certificateId"]);
    assert_eq!(issued["origin"], "https://renew.test");
    assert!(issued.get("tailnet").is_none());
    assert_eq!(polled["certificate"], issued);
    struct Reset;impl Drop for Reset{fn drop(&mut self){crate::management::relay::set_peer(None);}}
    let _reset=Reset;let certificate_id=issued["certificateId"].as_str().unwrap().to_string();
    crate::management::relay::set_peer(Some(crate::management::relay::RelayPeer{device_id:a.token_id.clone(),certificate_id:certificate_id.clone()}));
    let(status,state)=exchange("GET","/v2/relay-certificate",Some(&a.token),&json!({}));assert_eq!(status,200,"{state}");assert_eq!(state["renewalRequired"],false);assert!(state["server"]["expiresAt"].is_string());
    let overview = "/v2/personal-assistants/overview";
    let (status, page) = exchange("GET", overview, Some(&a.token), &json!({}));
    assert_eq!(status, 200, "{page}");
    assert_eq!(page["awaitingOwner"], json!({"items":[],"nextCursor":null}));
    assert_eq!(exchange("GET", overview, Some(&b.token), &json!({})).0, 403);
    let new_key=rcgen::KeyPair::generate().unwrap();let new_csr=rcgen::CertificateParams::default().serialize_request(&new_key).unwrap().pem().unwrap();
    let(status,value)=exchange("POST","/v2/relay-certificate/renew",Some(&a.token),&json!({"csrPem":new_csr}));assert_eq!((status,code(&value)),(409,"relay_renewal_too_early"));
    let path=crate::config::paths::config_dir().unwrap().join("management-relay/certificates.json");let mut registry:Value=serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();registry["certificates"][0]["expiresAt"]=json!((chrono::Utc::now()+chrono::Duration::days(6)).to_rfc3339());crate::config::atomic::write_private_pretty_json_atomic(&path,&registry,"test aging").unwrap();
    let(status,renewed)=exchange("POST","/v2/relay-certificate/renew",Some(&a.token),&json!({"csrPem":new_csr}));assert_eq!(status,200,"{renewed}");assert_eq!(renewed["deviceId"],a.token_id);assert_ne!(renewed["certificateId"],issued["certificateId"]);
    let(status,retry)=exchange("POST","/v2/relay-certificate/renew",Some(&a.token),&json!({"csrPem":new_csr}));assert_eq!(status,200,"{retry}");assert_eq!(retry["certificateId"],renewed["certificateId"]);
    assert_eq!(renewed["origin"], issued["origin"]);
    assert!(renewed.get("tailnet").is_none());
    assert_eq!(retry, renewed);
    assert_eq!(tokens.list().unwrap().into_iter().find(|t|t.token_id==a.token_id).unwrap().scope,DeviceScope::Read);
    let(status,value)=exchange("POST","/v2/relay-certificate/renew",Some(&b.token),&json!({"csrPem":new_csr}));assert_eq!((status,code(&value)),(403,"relay_device_mismatch"));
    crate::management::relay::set_peer(None);assert_eq!(exchange("POST","/v2/relay-certificate/renew",Some(&a.token),&json!({"csrPem":new_csr})).0,403);
    let(status,rotated)=exchange("POST","/v2/relay/rotate-server",Some(ROOT),&json!({}));assert_eq!(status,201,"{rotated}");assert_eq!(rotated["serverCaSha256"],setup["serverCaSha256"]);assert!(!rotated.to_string().contains("PRIVATE KEY"));
}


#[test]
fn creator_path_refusal_has_a_stable_code_and_session_id_on_the_wire() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let mut ctx = context();
    ctx.explicit_launch_action = |_, _| Err(crate::agent_management::AgentManagementError::CreatorPathsChanged("cutex.refused".into()));
    let request = json!({"operation":"runtime_status","action_id":"path-refusal-test"});
    let (status, _, bytes) = exchange_with(ctx, "POST", "/v2/agent-management/explicit-launch", Some(ROOT), request.to_string().into_bytes(), "application/json", "");
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(status, 409, "{body}");
    assert_eq!(code(&body), "creator_paths_changed");
    assert_eq!(body["error"]["details"]["cutexSessionId"], "cutex.refused");
}

#[test]
fn artifact_raw_download_keeps_content_owner_and_device_access_rules() {
    use crate::management::client_tokens::DeviceScope;
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::open_default().unwrap();
    let user = users.create_user("Artifact member", None, Grant::default(), "root").unwrap();
    let token = tokens.issue("artifact-member").unwrap();
    users.bind_token(&token.token_id, Some(&user.id), "root").unwrap();
    let base = "/v2/artifact-store/af-00000000000000000000000000000000/versions/latest";
    for suffix in ["content", "raw"] {
        // r290 P1: artifact reads are scoped; an artifact outside the user's
        // visible projects / agents does not exist for it.
        let (status, body) = exchange("GET", &format!("{base}/{suffix}"), Some(&token.token), &json!({}));
        assert_eq!(status, 404, "{body}");
        assert_eq!(body["error"]["code"], "artifact_not_found");
        assert_eq!(exchange("GET", &format!("{base}/{suffix}"), None, &json!({})).0, 401);
        let owner = tokens.issue_scoped(&format!("artifact-owner-{suffix}"), DeviceScope::Read).unwrap();
        users.bind_token(&owner.token_id, Some(OWNER), "root").unwrap();
        assert_eq!(exchange("GET", &format!("{base}/{suffix}"), Some(&owner.token), &json!({})).0, 404);
    }
}

#[test]
fn artifact_raw_owner_read_device_downloads_twenty_mb_through_dispatcher() {
    use crate::artifacts::{store::{ArtifactStore, Content}, Scope as ArtifactScope};
    use crate::management::client_tokens::DeviceScope;
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::open_default().unwrap();
    let owner = tokens.issue_scoped("artifact-download-owner", DeviceScope::Read).unwrap();
    users.bind_token(&owner.token_id, Some(OWNER), "root").unwrap();
    let bytes = vec![0x5au8; 20 * 1024 * 1024];
    let sha = crate::asks::sha256_hex(&bytes);
    let mut new = crate::artifacts::store::tests::blob(&ArtifactScope::session("cutex.download"), "app.apk", "", crate::artifacts::Producer::owner());
    new.media_type = "application/vnd.android.package-archive".into();
    new.source_path = "app.apk".into();
    new.content = Content::Blob { bytes: bytes.clone(), sha256: sha.clone() };
    let outcome = ArtifactStore::open_default().unwrap().publish(new, 64 * 1024 * 1024, chrono::Utc::now()).unwrap();
    let path = format!("/v2/artifact-store/{}/versions/1/raw", outcome.artifact.artifact_id);
    let (status, headers, body) = exchange_raw("GET", &path, Some(&owner.token), &Value::Null, "");
    assert_eq!(status, 200, "{headers}");
    assert_eq!(body.len(), bytes.len());
    assert_eq!(crate::asks::sha256_hex(&body), sha);
    assert!(headers.contains(&format!("X-Cutex-Sha256: {sha}")));
    let (status, headers, body) = exchange_raw("HEAD", &path, Some(&owner.token), &Value::Null, "Range: bytes=0-1\r\n");
    assert_eq!(status, 200); assert!(body.is_empty()); assert!(headers.contains("Content-Length: 20971520"));
    let (status, _, body) = exchange_raw("GET", &path, Some(&owner.token), &Value::Null, "Range: bytes=7-15\r\n");
    assert_eq!(status, 206); assert_eq!(body, vec![0x5a; 9]);
    let user = users.create_user("Artifact denied", None, Grant::default(), "root").unwrap();
    let guest = tokens.issue("artifact-denied").unwrap(); users.bind_token(&guest.token_id, Some(&user.id), "root").unwrap();
    // r290 P1: not visible to a user without that agent: 404 (scoped read).
    let (status, body) = exchange("GET", &path, Some(&guest.token), &Value::Null);
    assert_eq!((status, code(&body)), (404, "artifact_not_found"), "{body}");
}

// PrivateInstance invokes the HTTP handler directly. Model the daemon's
// intake registration and drive a real worker pass AFTER checking the reply.
// Do not spawn a daemon thread that could outlive the private home.
struct OwnerIngressFixture {
    previous: bool,
    mirrored: std::sync::mpsc::Receiver<()>,
}

impl OwnerIngressFixture {
    fn enter() -> Self {
        use crate::management::v2::owner_ingress as ingress;
        let previous = ingress::running();
        let (done, mirrored) = std::sync::mpsc::sync_channel(1);
        ingress::NEXT_MIRROR_DONE.set(Some(done));
        ingress::set_running_for_test(true);
        Self { previous, mirrored }
    }

    fn dispatch(&self, ctx: ManagementRequestContext, sid: &str, id: &str, response: &Value) -> Value {
        use crate::management::v2::owner_ingress as ingress;
        let result = &response["cutex"]["result"];
        assert_eq!(result["disposition"], "held", "{response}");
        assert_eq!(result["heldBy"], "ownerIngress");
        assert_eq!(result["appServerAccepted"], false);
        // A real dispatcher yields while the HTTP mirror holds this identity.
        // Wait for that job to release it before driving our single pass.
        self.mirrored.recv_timeout(Duration::from_secs(5)).expect("HTTP ingress mirror did not finish");
        assert_eq!(ingress::find(sid, id).unwrap().unwrap()["state"], ingress::RECEIVED);
        assert!(ingress::pass(ctx).unwrap());
        ingress::find(sid, id).unwrap().unwrap()
    }
}

impl Drop for OwnerIngressFixture {
    fn drop(&mut self) {
        use crate::management::v2::owner_ingress as ingress;
        ingress::NEXT_MIRROR_DONE.set(None);
        ingress::set_running_for_test(self.previous);
    }
}

/// Owner powers on cutex requests (r289): a shared-access user with send
/// rights keeps its granted behaviour but never acts on the owner's state.
/// Callers in order: a scoped user's full device, the owner's chat device,
/// root. Returns each caller's bearer and whether it is the owner.
fn owner_power_callers(ids: &[&str]) -> Vec<(String, bool)> {
    use crate::management::client_tokens::DeviceScope;
    let users = UserStore::open_default().unwrap();
    let tokens = ClientTokenStore::open_default().unwrap();
    let sender = users.create_user("Owner-power sender", None, Grant {
        standalone_agents: ids.iter().map(|id| (*id).into()).collect(), send: true, ..Grant::default()
    }, "root").unwrap();
    let scoped = tokens.issue("owner-power-scoped-device").unwrap();
    users.bind_token(&scoped.token_id, Some(&sender.id), "root").unwrap();
    let owner = tokens.issue_scoped("owner-power-owner-chat", DeviceScope::Chat).unwrap();
    users.bind_token(&owner.token_id, Some(OWNER), "root").unwrap();
    vec![(scoped.token, false), (owner.token, true), (ROOT.to_string(), true)]
}

fn owner_power_sessions(instance: &PrivateInstance, ids: &[&str], class: crate::agent_bus::model::AgentRegistrationClass) {
    let mut sessions = crate::session::model::CutexSessionStore::default();
    for sid in ids {
        let mut record = crate::session::model::CutexSessionRecord::new((*sid).into(), Some(uuid::Uuid::new_v4().to_string()),
            crate::platform::host::current_host_name(), instance.root.to_string_lossy().into_owned(), None).unwrap();
        record.registration_class = class;
        record.exposed_to_backend = false;
        sessions.sessions.insert((*sid).into(), record);
    }
    crate::session::store::save_cutex_session_store(&sessions).unwrap();
}

/// A submit the runtime started (no native runtime in the fixture).
fn started_submit_context() -> ManagementRequestContext {
    let mut ctx = p2_context();
    ctx.handle_user_input = |_| {
        use crate::management::v2::user_input::{UserInputDisposition, UserInputSubmitExecution};
        Ok(UserInputSubmitExecution { disposition: UserInputDisposition::Started, app_server_accepted: true,
            native_request_id: Some(json!("owner-power-native")), native_method: Some("turn/start".into()),
            turn_id: Some("owner-power-turn".into()), queue: None,
            queue_paused: false, passive_notes: None, join_refusal: None, queued_reason: None })
    };
    ctx
}

fn owner_power_submit(ctx: ManagementRequestContext, sid: &str, bearer: &str, tag: &str, extra: Value) -> (u16, Value) {
    let intake = OwnerIngressFixture::enter();
    let mut params = json!({"clientUserMessageId": format!("owner-power-{tag}"),
        "origin": {"kind": "other", "clientId": "private-test"}, "strategy": "auto",
        "input": [{"type": "text", "text": "private fixture"}]});
    for (key, value) in extra.as_object().unwrap() { params[key] = value.clone(); }
    let body = json!({"requestId": format!("owner-power-req-{tag}"), "method": "cutex/userInput/submit", "params": params});
    let (status, _, bytes) = exchange_with(ctx, "POST", &format!("/v2/sessions/{sid}/cutex/requests"), Some(bearer),
        body.to_string().into_bytes(), "application/json", "");
    let reply: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    if reply["cutex"]["result"]["heldBy"] == "ownerIngress" {
        let row = intake.dispatch(ctx, sid, &format!("owner-power-{tag}"), &reply);
        assert_eq!(row["state"], "handedOff", "{row}");
        assert_eq!(row["outcome"]["disposition"], if tag.starts_with("bypass-") { "queued" } else { "started" }, "{row}");
    }
    (status, reply)
}

/// Item 1: an offline submit with `startIfOffline` goes out past the
/// owner's queue pause only for the owner; a scoped user's input waits.
#[test]
fn scoped_offline_submit_does_not_bypass_the_owners_queue_pause() {
    use crate::management::v2::user_input::{self, UserInputOrigin, UserInputOriginKind, UserInputStrategy, UserInputSubmitParams};
    let _home_lock = crate::config::paths::test_home_env_lock();
    let instance = PrivateInstance::new();
    let ids = ["cutex.owner-power-bypass-scoped", "cutex.owner-power-bypass-owner", "cutex.owner-power-bypass-root"];
    owner_power_sessions(&instance, &ids, crate::agent_bus::model::AgentRegistrationClass::Persistent);
    let callers = owner_power_callers(&ids);
    let queue = user_input::user_input_repository().unwrap();
    let mut ctx = p2_context();
    ctx.handle_user_input = |command| {
        use crate::management::v2::user_input::{QueueEnqueueDecision, UserInputDisposition, UserInputSubmitExecution};
        let decision = user_input::user_input_repository().unwrap().enqueue(&command.cutex_session_id, &command.thread_id,
            &command.management_request_id, &command.params).unwrap();
        let item = match decision { QueueEnqueueDecision::Queued(item) | QueueEnqueueDecision::Deduplicated(item) => item,
            _ => panic!("private input identity unexpectedly conflicted") };
        Ok(UserInputSubmitExecution { disposition: UserInputDisposition::Queued, app_server_accepted: false,
            native_request_id: None, native_method: None, turn_id: None, queue: Some(item), queue_paused: true, passive_notes: None,
            join_refusal: None, queued_reason: None })
    };
    ctx.online_session = |_, _, _| Err(crate::management::v2::user_input::UserInputExecutionError { stage: "route".into(),
        code: "fixture_no_runtime_effect".into(), message: "no runtime in the fixture".into(), retryable: false,
        outcome_unknown: false, details: json!({}) });
    for (n, (bearer, is_owner)) in callers.iter().enumerate() {
        let sid = ids[n];
        // The owner paused this agent's queue behind an earlier message.
        queue.enqueue(sid, "owner-power-thread", &format!("owner-earlier-{n}"), &UserInputSubmitParams {
                interrupt_send: None,
            client_user_message_id: format!("owner-earlier-{n}"),
            origin: UserInputOrigin { kind: UserInputOriginKind::Other, client_id: "private-test".into() },
            strategy: UserInputStrategy::Queue, input: vec![json!({"type": "text", "text": "earlier"})],
            expected_turn_id: None, join_delegation: None }).unwrap();
        assert!(matches!(queue.pause(sid, "owner_stop", None).unwrap(), user_input::QueuePauseDecision::Paused { .. }));
        let (status, response) = owner_power_submit(ctx, sid, bearer, &format!("bypass-{n}"), json!({"startIfOffline": true}));
        assert_eq!(status, 200, "{response}");
        let result = &response["cutex"]["result"];
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !matches!(super::super::super::offline_submit::start_outcome(sid), Some(super::super::super::offline_submit::StartOutcome::Failed { .. })) {
            assert!(std::time::Instant::now() < deadline, "background start did not settle");
            std::thread::sleep(Duration::from_millis(10));
        }
        let (_, items) = queue.list(sid).unwrap();
        let sent_id = format!("owner-power-bypass-{n}");
        let sent = items.iter().find(|item| item.client_user_message_id == sent_id).unwrap();
        assert_eq!(sent.bypass_pause, *is_owner, "caller {n}: {response}");
        assert!(items.iter().filter(|item| item.client_user_message_id != sent_id).all(|item| !item.bypass_pause));
        if *is_owner {
            assert_eq!(result["heldBy"], "ownerIngress", "{response}");
        } else {
            assert_eq!(result["paused"], true, "caller {n}: {response}");
        }
    }
}

/// Item 2: a started message lifts the owner's delegation pause and Stop
/// hold (and reopens the native gate) only when the owner sent it.
#[test]
fn scoped_message_does_not_lift_the_owners_pause_or_stop_hold() {
    use crate::asks::{control, store::{AskStore, RuntimeCommand}};
    let _home_lock = crate::config::paths::test_home_env_lock();
    let instance = PrivateInstance::new();
    let ids = ["cutex.owner-power-hold-scoped", "cutex.owner-power-hold-owner", "cutex.owner-power-hold-root"];
    owner_power_sessions(&instance, &ids, crate::agent_bus::model::AgentRegistrationClass::Persistent);
    let callers = owner_power_callers(&ids);
    let store = AskStore::open_default().unwrap();
    let is_gate = |command: &RuntimeCommand, sid: &str|
        matches!(command, RuntimeCommand::ResumeGate { cutex_session_id } if cutex_session_id == sid);
    for stop in [false, true] {
        for (n, (bearer, is_owner)) in callers.iter().enumerate() {
            let sid = ids[n];
            store.with_state(|state| {
                let now = chrono::Utc::now();
                if stop { control::owner_stop(state, sid, now); } else { control::owner_pause(state, sid, now); }
                state.commands.retain(|queued| !is_gate(&queued.command, sid));
            }).unwrap();
            let (status, response) = owner_power_submit(started_submit_context(), sid, bearer, &format!("hold-{stop}-{n}"), json!({}));
            assert_eq!(status, 200, "{response}");
            assert_eq!(response["cutex"]["result"]["disposition"], if *is_owner { "held" } else { "started" }, "{response}");
            let state = store.snapshot().unwrap();
            let gates = state.commands.iter().filter(|queued| is_gate(&queued.command, sid)).count();
            assert_eq!(state.pauses.contains_key(sid), !is_owner, "stop={stop} caller {n}: {response}");
            if *is_owner {
                assert!(gates > 0, "the owner's message reopens the native gate");
            } else {
                assert_eq!(state.pauses[sid].stop_hold, stop);
                assert_eq!(gates, 0, "a scoped message reopened the native gate");
            }
            store.with_state(|state| { state.pauses.remove(sid); }).unwrap();
        }
    }
}

/// Item 3: a message ends a pending quota continuation only when the owner
/// sent it.
#[test]
fn scoped_message_does_not_cancel_the_owners_quota_continuation() {
    use crate::management::v2::quota_continue;
    let _home_lock = crate::config::paths::test_home_env_lock();
    let instance = PrivateInstance::new();
    let ids = ["cutex.owner-power-quota-scoped", "cutex.owner-power-quota-owner", "cutex.owner-power-quota-root"];
    owner_power_sessions(&instance, &ids, crate::agent_bus::model::AgentRegistrationClass::Persistent);
    let callers = owner_power_callers(&ids);
    let store = quota_continue::Store::open_default().unwrap();
    for (n, (bearer, is_owner)) in callers.iter().enumerate() {
        let sid = ids[n];
        let now = chrono::Utc::now();
        assert!(store.with_state(|state| state.schedule(sid, now.timestamp() + 3600, None, Some("quota-turn".into()), 1, now)).unwrap());
        let (status, response) = owner_power_submit(started_submit_context(), sid, bearer, &format!("quota-{n}"), json!({}));
        assert_eq!(status, 200, "{response}");
        let pending = store.snapshot().unwrap().sessions.get(sid).and_then(|entry| entry.pending.clone());
        assert_eq!(pending.is_some(), !is_owner, "caller {n}: {response}");
    }
}

/// Item 4: only the owner addresses a hidden (unlisted) durable agent by
/// exact ID; a scoped user with a grant for it gets session_not_found.
#[test]
fn scoped_user_cannot_resolve_a_hidden_session() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let instance = PrivateInstance::new();
    let ids = ["cutex.owner-power-hidden-scoped", "cutex.owner-power-hidden-owner", "cutex.owner-power-hidden-root"];
    owner_power_sessions(&instance, &ids, crate::agent_bus::model::AgentRegistrationClass::LocalOnly);
    let callers = owner_power_callers(&ids);
    for (n, (bearer, is_owner)) in callers.iter().enumerate() {
        let (status, response) = owner_power_submit(started_submit_context(), ids[n], bearer, &format!("hidden-{n}"), json!({}));
        if *is_owner {
            assert_eq!(status, 200, "caller {n}: {response}");
            assert_eq!(response["cutex"]["result"]["heldBy"], "ownerIngress");
        } else {
            assert_eq!((status, any_code(&response)), (404, "session_not_found"), "caller {n}: {response}");
        }
    }
}

/// A shared-access user's explicit queue flush does not send items held by
/// the owner's queue pause; the owner and root still send past it.
#[test]
fn scoped_flush_does_not_send_items_held_by_the_owners_queue_pause() {
    use crate::management::v2::user_input::{self, UserInputOrigin, UserInputOriginKind, UserInputStrategy, UserInputSubmitParams};
    let _home_lock = crate::config::paths::test_home_env_lock();
    let instance = PrivateInstance::new();
    let ids = ["cutex.owner-power-flush-scoped", "cutex.owner-power-flush-owner", "cutex.owner-power-flush-root"];
    owner_power_sessions(&instance, &ids, crate::agent_bus::model::AgentRegistrationClass::Persistent);
    let callers = owner_power_callers(&ids);
    let queue = user_input::user_input_repository().unwrap();
    let mut ctx = p2_context();
    // "Sends" every queued item (no runtime in the fixture).
    ctx.flush_user_input_queue = |sid, _, explicit| {
        assert!(explicit, "an HTTP flush is explicit");
        let queue = user_input::user_input_repository().unwrap();
        let (_, items) = queue.list(sid).unwrap();
        for item in &items { queue.remove(sid, &item.queue_id, item.revision).unwrap().unwrap(); }
        Ok(items.len())
    };
    let flush = |sid: &str, bearer: &str, tag: &str| {
        let revision = queue.list(sid).unwrap().0;
        let body = json!({"requestId": format!("owner-power-flush-{tag}"), "method": "cutex/userInput/queue/flush",
            "params": {"expectedQueueRevision": revision}});
        let (status, _, bytes) = exchange_with(ctx, "POST", &format!("/v2/sessions/{sid}/cutex/requests"), Some(bearer),
            body.to_string().into_bytes(), "application/json", "");
        (status, serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null))
    };
    for (n, (bearer, is_owner)) in callers.iter().enumerate() {
        let sid = ids[n];
        queue.enqueue(sid, "owner-power-thread", &format!("owner-held-{n}"), &UserInputSubmitParams {
                interrupt_send: None,
            client_user_message_id: format!("owner-held-{n}"),
            origin: UserInputOrigin { kind: UserInputOriginKind::Other, client_id: "private-test".into() },
            strategy: UserInputStrategy::Queue, input: vec![json!({"type": "text", "text": "held"})],
            expected_turn_id: None, join_delegation: None }).unwrap();
        assert!(matches!(queue.pause(sid, "manual", None).unwrap(), user_input::QueuePauseDecision::Paused { .. }));
        let (status, response) = flush(sid, bearer, &format!("paused-{n}"));
        if *is_owner {
            assert_eq!(status, 200, "caller {n}: {response}");
            assert_eq!(response["cutex"]["result"]["affectedQueueIds"].as_array().unwrap().len(), 1, "{response}");
            assert!(queue.list(sid).unwrap().1.is_empty());
        } else {
            assert_eq!((status, any_code(&response)), (403, "owner_required"), "caller {n}: {response}");
            assert_eq!(response["error"]["details"]["reason"], "queue_paused", "{response}");
            assert_eq!(queue.list(sid).unwrap().1.len(), 1, "the held item was not sent");
            assert!(queue.pause_state(sid).unwrap().is_some(), "the owner's pause stays");
            // Without the owner's pause the shared-access flush still sends.
            queue.resume(sid).unwrap().unwrap();
            let (status, response) = flush(sid, bearer, &format!("resumed-{n}"));
            assert_eq!(status, 200, "{response}");
            assert_eq!(response["cutex"]["result"]["affectedQueueIds"].as_array().unwrap().len(), 1, "{response}");
            assert!(queue.list(sid).unwrap().1.is_empty());
        }
    }
}

// r290 P1
#[path = "access_project_roles_tests.rs"]
mod project_roles;

// r290 P6
#[test]
fn board_http_refuses_nonowner_before_loading_roster_or_runtime_data() {
    let _lock=crate::config::paths::test_home_env_lock();let _instance=PrivateInstance::new();
    assert_eq!(exchange("GET","/v2/board",None,&json!({})).0,401);
    let users=UserStore::open_default().unwrap();let tokens=ClientTokenStore::open_default().unwrap();
    let user=users.create_user("Board member",None,Grant::default(),"root").unwrap();let token=tokens.issue("board-member").unwrap();
    users.bind_token(&token.token_id,Some(&user.id),"root").unwrap();
    assert_eq!(exchange("GET","/v2/board",Some(&token.token),&json!({})).0,403);
    assert_eq!(exchange("POST","/v2/board",Some(ROOT),&json!({})).0,405);
}

// r290 P6: exercise HTTP headers and the cached read through the owner gate.
#[test]
fn board_http_owner_get_and_conditional_read_use_one_roster_snapshot() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static READS: AtomicUsize = AtomicUsize::new(0);
    let _lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    READS.store(0, Ordering::SeqCst);
    let mut ctx = p2_context();
    ctx.list_management_projects = |_| {
        READS.fetch_add(1, Ordering::SeqCst);
        Ok(crate::management::control_plane::HumanManagementProjectCollection {
            schema: crate::management::control_plane::HumanManagementProjectSchema::V1,
            projects: vec![], archived_projects: vec![], available_agents: vec![],
        })
    };
    let (status, headers, bytes) = exchange_with(ctx, "GET", "/v2/board", Some(ROOT), vec![], "application/json", "");
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&bytes));
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    crate::management::v2::schema_export::assert_valid("board", "snapshot", &body);
    let etag = body["etag"].as_str().unwrap();
    assert!(headers.contains(&format!("ETag: {etag}")));
    let mut denied = context();
    // Every data loader panics: a fresh conditional request must touch no stores.
    denied.list_management_projects = |_| panic!("cached board reloaded projects");
    let (status, headers, bytes) = exchange_with(denied, "GET", "/v2/board", Some(ROOT), vec![], "application/json", &format!("If-None-Match: W/{etag}\r\n"));
    assert_eq!(status, 304, "{headers}");
    assert!(bytes.is_empty());
    assert_eq!(READS.load(Ordering::SeqCst), 1);
}

// r290 P10 (B6 / B3 / a) ------------------------------------------------------

/// B6: a full-scope owner device may turn things off on a remote listener;
/// widening needs a fresh single-use confirm bound to the token and action
/// and is announced to every owner device; narrowed / member / pending
/// tokens stay refused; host relay configuration stays owner-local.
#[test]
fn owner_host_undo_requires_full_owner_and_remote_confirmation() {
    use crate::management::client_tokens::DeviceScope;
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let exchange = |path: &str, bearer: &str, body: &Value| {
        let (status, _, bytes) = exchange_with(
            p2_context(), "POST", path, Some(bearer), body.to_string().into_bytes(), "application/json", "",
        );
        (status, serde_json::from_slice::<Value>(&bytes).unwrap())
    };
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::open_default().unwrap();
    let (phone, _) = tokens.issue_device("undo-owner", "Phone", "android").unwrap();
    users.bind_token(&phone.token_id, Some(OWNER), "root").unwrap();
    let (chat, _) = tokens.issue_device_scoped("undo-chat", "Chat", "android", DeviceScope::Chat).unwrap();
    users.bind_token(&chat.token_id, Some(OWNER), "root").unwrap();
    let member = users.create_user("Undo Member", None, Grant::default(), "root").unwrap();
    let (member_phone, _) = tokens.issue_device("undo-member", "Member", "android").unwrap();
    users.bind_token(&member_phone.token_id, Some(&member.id), "root").unwrap();

    let store = crate::peers::store::Store::open().unwrap();
    let mut peer = crate::peers::tests::peer();
    peer.policy.inbound.assumed_caps.network_access = true;
    let id = peer.peer_id.clone();
    store.with(|state| {
        state.peers.insert(id.clone(), peer);
        Ok(())
    }).unwrap();
    let applied = crate::peers::policy::apply_own_host(&store, &id, false).unwrap();
    let undo = applied.view()["ownHostUndo"].clone();
    let path = format!("/v2/peers/{id}/revert-own-host");
    let body = json!({"epoch":undo["epoch"],"undoId":undo["undoId"],"actionId":"remote-undo"});

    struct ResetRemote;
    impl Drop for ResetRemote {
        fn drop(&mut self) { REMOTE.with(|remote| remote.set(false)); }
    }
    let _reset = ResetRemote;
    REMOTE.with(|remote| remote.set(true));
    for bearer in [&chat.token, &member_phone.token] {
        let (status, value) = exchange(&path, bearer, &body);
        assert_eq!(status, 403, "{value}");
    }
    let (status, first) = exchange(&path, &phone.token, &body);
    assert_eq!(status, 428, "{first}");
    assert_eq!(store.get(&id).unwrap().policy, applied.policy);
    let details = &first["details"];
    assert_eq!(details["action"], "peerOwnHostRevert", "{first}");
    let confirm = details["confirmToken"].as_str().unwrap();
    let (status, restored) = exchange(&format!("{path}?ownerConfirm={confirm}"), &phone.token, &body);
    assert_eq!(status, 201, "{restored}");
    assert_eq!(restored["revert"]["fields"]["assumedCaps"], "restored");
    assert!(store.get(&id).unwrap().policy.inbound.assumed_caps.network_access);
    assert_eq!(exchange(&path, &phone.token, &body), (201, restored));
}

#[test]
fn r290_p10_owner_device_turns_off_remotely_and_widens_only_after_confirm() {
    use crate::management::client_tokens::DeviceScope;
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    // These allowed mutations may refresh recovery state after preceding
    // tests; provide the fixture's empty registry rather than a deny-only callback.
    let exchange = |method: &str, path: &str, bearer: Option<&str>, body: &Value| {
        let (status, _, bytes) = exchange_with(p2_context(), method, path, bearer, body.to_string().into_bytes(), "application/json", "");
        (status, serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null))
    };
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::open_default().unwrap();
    users.snapshot().unwrap();
    let (phone, _) = tokens.issue_device("owner-phone", "Pixel", "android").unwrap();
    users.bind_token(&phone.token_id, Some(OWNER), "pairing-code").unwrap();
    let (tablet, _) = tokens.issue_device("owner-tablet", "Tab", "android").unwrap();
    users.bind_token(&tablet.token_id, Some(OWNER), "pairing-code").unwrap();
    let (chat, _) = tokens.issue_device_scoped("owner-chat", "Chat", "android", DeviceScope::Chat).unwrap();
    users.bind_token(&chat.token_id, Some(OWNER), "pairing-code").unwrap();
    let member = users.create_user("Member", None, Grant::default(), "root").unwrap();
    let (member_phone, _) = tokens.issue_device("member-phone", "M", "android").unwrap();
    users.bind_token(&member_phone.token_id, Some(&member.id), "root").unwrap();
    let (pending, _) = tokens.issue_device("pending", "P", "android").unwrap();
    let (status, setup) = exchange("POST", "/v2/relay/setup", Some(ROOT), &json!({"bind":"127.0.0.1:39491", "serverNames":["p10.test"]}));
    assert_eq!(status, 201, "{setup}");
    let repository = crate::management::v2::repository::management_v2_repository().unwrap();
    let checkpoint = repository.checkpoint().unwrap();
    struct Local;
    impl Drop for Local { fn drop(&mut self) { REMOTE.with(|r| r.set(false)); } }
    let _local = Local;
    REMOTE.with(|r| r.set(true));

    // Turning off: open to the full owner device on a remote listener.
    let off = json!({"peers": {"enabled": false}});
    let (status, value) = exchange("PATCH", "/v2/settings", Some(&phone.token), &off);
    assert_eq!(status, 200, "{value}");
    for (method, path, body) in [("PATCH", "/v2/peers/peer-1", json!({"enabled": false})), ("DELETE", "/v2/peers/peer-1", json!({}))] {
        let (_, value) = exchange(method, path, Some(&phone.token), &body);
        assert!(!["loopback_only", "owner_local_only", "owner_confirm_required"].contains(&any_code(&value)), "{method} {path}: {value}");
    }
    let revoke = format!("/v2/relay/certificates/{}", "a".repeat(64));
    assert_eq!(exchange_raw("DELETE", &revoke, Some(&phone.token), &json!({}), "").0, 204);
    let (status, value) = exchange("GET", "/v2/relay/certificates", Some(&phone.token), &json!({}));
    assert_eq!(status, 200, "{value}");
    // ... but not for narrowed, member or pending tokens.
    let (status, value) = exchange("PATCH", "/v2/settings", Some(&chat.token), &off);
    assert_eq!((status, code(&value)), (403, "device_scope_denied"), "{value}");
    assert_eq!(exchange_raw("DELETE", &revoke, Some(&chat.token), &json!({}), "").0, 403);
    for bearer in [&member_phone.token, &pending.token] {
        let (status, value) = exchange("PATCH", "/v2/settings", Some(bearer), &off);
        assert_eq!(status, 403, "{value}");
        assert_eq!(exchange_raw("DELETE", &revoke, Some(bearer), &json!({}), "").0, 403);
    }
    // Other remote writes keep their old rules.
    let (status, value) = exchange("PATCH", "/v2/settings", Some(&phone.token), &json!({"peers": {"enabled": false}, "managementCorsOrigins": []}));
    assert_eq!((status, code(&value)), (403, "loopback_only"), "{value}");
    let (_, value) = exchange("PATCH", "/v2/peers/peer-1", Some(&phone.token), &json!({"label": "x"}));
    assert_eq!(any_code(&value), "loopback_only", "{value}");
    let (status, value) = exchange("POST", "/v2/relay/tailnet", Some(&phone.token), &json!({"tailnetBind": null}));
    assert_eq!((status, code(&value)), (403, "owner_local_only"), "{value}");

    // Widening: 428 with a confirm token, then the confirmed repeat runs.
    let on = json!({"peers": {"enabled": true}});
    let (status, first) = exchange("PATCH", "/v2/settings", Some(&phone.token), &on);
    assert_eq!((status, code(&first)), (428, "owner_confirm_required"), "{first}");
    let details = &first["error"]["details"];
    assert_eq!(details["action"], "peersEnable");
    assert_eq!(details["ttlSeconds"], 120);
    assert!(details["summary"].as_str().is_some_and(|s| !s.is_empty()));
    let confirm = details["confirmToken"].as_str().unwrap().to_string();
    // Bound to the token and the action.
    let (status, value) = exchange("PATCH", &format!("/v2/settings?ownerConfirm={confirm}"), Some(&tablet.token), &on);
    assert_eq!((status, code(&value)), (428, "owner_confirm_required"), "{value}");
    let (status, value) = exchange("PATCH", &format!("/v2/users/settings?ownerConfirm={confirm}"), Some(&phone.token), &json!({"ownerRequiresApproval": false}));
    assert_eq!((status, code(&value)), (428, "owner_confirm_required"), "{value}");
    // The same action cannot consume a confirmation for a changed body or query.
    let changed = json!({"peers": {"enabled": true}, "archiveDeleteEmpty": false});
    let (status, value) = exchange("PATCH", &format!("/v2/settings?ownerConfirm={confirm}"), Some(&phone.token), &changed);
    assert_eq!((status, code(&value)), (428, "owner_confirm_required"), "{value}");
    let (status, value) = exchange("PATCH", &format!("/v2/settings?x=changed&ownerConfirm={confirm}"), Some(&phone.token), &on);
    assert_eq!((status, code(&value)), (428, "owner_confirm_required"), "{value}");
    let (status, value) = exchange("PATCH", &format!("/v2/settings?ownerConfirm={confirm}"), Some(&phone.token), &on);
    assert_eq!(status, 200, "{value}");
    // Single use.
    let (status, value) = exchange("PATCH", &format!("/v2/settings?ownerConfirm={confirm}"), Some(&phone.token), &on);
    assert_eq!((status, code(&value)), (428, "owner_confirm_required"), "{value}");
    let notices = host_events(&checkpoint, crate::management::users::OWNER_REMOTE_ACTION);
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert_eq!((&notices[0]["action"], &notices[0]["tokenId"], &notices[0]["connection"]), (&json!("peersEnable"), &json!(phone.token_id), &json!("remote")));
    assert_eq!(notices[0]["phase"], "confirmed");
    // Public pairing on: the same flow on the relay owner route.
    let (status, value) = exchange("POST", "/v2/relay/pairing", Some(&phone.token), &json!({"enabled": true}));
    assert_eq!((status, code(&value)), (428, "owner_confirm_required"), "{value}");
    assert_eq!(value["error"]["details"]["action"], "publicPairingOn");
    // Narrowed / member / pending devices never get a confirm.
    for bearer in [&chat.token, &member_phone.token, &pending.token] {
        let (status, value) = exchange("PATCH", "/v2/settings", Some(bearer), &on);
        assert_eq!(status, 403, "{value}");
    }
    REMOTE.with(|r| r.set(false));
    // Owner-local keeps today's behaviour: no confirm.
    let (status, value) = exchange("PATCH", "/v2/settings", Some(ROOT), &off);
    assert_eq!(status, 200, "{value}");
    let (status, value) = exchange("PATCH", "/v2/settings", Some(ROOT), &on);
    assert_eq!(status, 200, "{value}");
}

/// B6: the turning-off / widening lists are explicit and disjoint.
#[test]
fn r290_p10_owner_action_lists_are_explicit() {
    let off = crate::management::users::OWNER_TURN_OFF_ACTIONS;
    let widen = crate::management::users::OWNER_WIDENING_ACTIONS;
    assert!(off.iter().all(|a| !widen.contains(a)));
    for a in ["peerDisable", "peerRemove", "peersDisable", "publicPairingOff", "relayCertificateRevoke", "pairingInviteCancel"] {
        assert!(off.contains(&a), "{a}");
    }
    for a in ["pairingCode", "pairingInvite", "pairingInviteApprove", "relayCertificateApprove", "peerPair", "peerEnable", "peersEnable", "publicPairingOn", "disableOwnerApproval"] {
        assert!(widen.contains(&a), "{a}");
    }
    assert_eq!(crate::management::users::owner_confirm_param("/v2/settings?x=1&ownerConfirm=oc-abc"), Some("oc-abc"));
    assert_eq!(crate::management::users::owner_confirm_param("/v2/settings?ownerConfirm="), None);
    assert_eq!(crate::management::users::owner_confirm_param("/v2/settings"), None);
}

/// (a) Re-pairing with the old device token replaces it; another user's
/// token is never revoked by it.
#[test]
fn r290_p10_repair_with_previous_token_replaces_the_old_device() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::open_default().unwrap();
    users.snapshot().unwrap();
    let (old, _) = tokens.issue_device("phone", "Pixel", "android").unwrap();
    users.bind_token(&old.token_id, Some(OWNER), "pairing-code").unwrap();
    let member = users.create_user("Member", None, Grant::default(), "root").unwrap();
    let (other, _) = tokens.issue_device("member", "M", "android").unwrap();
    users.bind_token(&other.token_id, Some(&member.id), "root").unwrap();
    let pair = |previous: &str| {
        let (status, code_value) = exchange("POST", "/v2/pairing-codes", Some(ROOT), &json!({}));
        assert_eq!(status, 201, "{code_value}");
        let (status, paired) = exchange("POST", "/v2/pair", None, &json!({"code": code_value["code"], "deviceName": "Pixel", "platform": "android", "previousToken": previous}));
        assert_eq!(status, 200, "{paired}");
        crate::management::v2::schema_export::assert_valid("pair", "pairResponse", &paired);
        paired
    };
    let ids = || tokens.list().unwrap().into_iter().map(|t| t.token_id).collect::<Vec<_>>();
    // Another user's token: kept, nothing replaced.
    let paired = pair(&other.token);
    assert_eq!(paired["replacedTokenId"], Value::Null);
    assert!(ids().contains(&other.token_id));
    // The device's own previous token: revoked, the new one works.
    let paired = pair(&old.token);
    assert_eq!(paired["replacedTokenId"], json!(old.token_id));
    assert!(!ids().contains(&old.token_id));
    assert!(ids().contains(&paired["device"]["tokenId"].as_str().unwrap().to_string()));
    assert_eq!(exchange("GET", "/v2/users/me", Some(&old.token), &json!({})).0, 401);
    assert_eq!(exchange("GET", "/v2/users/me", Some(paired["token"].as_str().unwrap()), &json!({})).0, 200);
}

/// B3: device rows carry the relay certificate expiry, renewable-from and
/// grace end.
#[test]
fn r290_p10_device_rows_show_relay_certificate_expiry() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::beside(&tokens);
    let (device, _) = tokens.issue_device("phone", "phone", "android").unwrap();
    users.bind_token(&device.token_id, Some(OWNER), "root").unwrap();
    let (status, value) = exchange("GET", "/v2/users", Some(ROOT), &json!({}));
    assert_eq!(status, 200, "{value}");
    assert!(value["tokens"].as_array().unwrap().iter().all(|t| t["relayCertificate"].is_null()), "{value}");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let bind = listener.local_addr().unwrap().to_string();
    drop(listener);
    let (status, value) = exchange("POST", "/v2/relay/setup", Some(ROOT), &json!({"bind":bind, "serverNames":["rows.test"]}));
    assert_eq!(status, 201, "{value}");
    let key = rcgen::KeyPair::generate().unwrap();
    let csr = rcgen::CertificateParams::default().serialize_request(&key).unwrap().pem().unwrap();
    let (_, enrollment) = exchange("POST", "/v2/relay-enrollment", Some(&device.token), &json!({"csrPem": csr}));
    let (status, issued) = exchange("POST", "/v2/relay/certificates", Some(ROOT), &json!({"enrollmentId":enrollment["enrollmentId"],"csrSha256":enrollment["csrSha256"],"keySha256":enrollment["keySha256"],"confirm":true}));
    assert_eq!(status, 201, "{issued}");
    for path in ["/v2/users", "/v2/client-tokens"] {
        let (status, value) = exchange("GET", path, Some(ROOT), &json!({}));
        assert_eq!(status, 200, "{value}");
        if path == "/v2/users" {
            crate::management::v2::schema_export::assert_valid("users", "userList", &value);
        }
        let row = value["tokens"].as_array().unwrap().iter().find(|t| t["tokenId"] == device.token_id).unwrap().clone();
        let cert = &row["relayCertificate"];
        assert_eq!((&cert["certificateId"], &cert["expiresAt"], &cert["state"]), (&issued["certificateId"], &issued["expiresAt"], &json!("active")), "{row}");
        let expires = chrono::DateTime::parse_from_rfc3339(cert["expiresAt"].as_str().unwrap()).unwrap();
        let renewable = chrono::DateTime::parse_from_rfc3339(cert["renewableFrom"].as_str().unwrap()).unwrap();
        let grace = chrono::DateTime::parse_from_rfc3339(cert["graceUntil"].as_str().unwrap()).unwrap();
        assert_eq!(expires - renewable, chrono::Duration::days(15));
        assert_eq!(grace - expires, chrono::Duration::days(30));
    }
}

#[test]
fn attention_accepts_paired_owner_devices_at_narrowed_scope_only() {
    let _lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let users = UserStore::open_default().unwrap();
    let tokens = ClientTokenStore::open_default().unwrap();
    let member = users.create_user("Attention member", None, Grant::default(), "root").unwrap();
    let pair = |scope: &str, user: &str| {
        let (status, code) = exchange(
            "POST", "/v2/pairing-codes", Some(ROOT), &json!({"scope":scope,"userId":user}),
        );
        assert_eq!(status, 201, "{code}");
        let (status, device) = exchange(
            "POST", "/v2/pair", None, &json!({"code":code["code"],"deviceName":"Tablet","platform":"ios"}),
        );
        assert_eq!(status, 200, "{device}");
        device["token"].as_str().unwrap().to_string()
    };
    let read = pair("read", OWNER);
    let chat = pair("chat", OWNER);
    let member = pair("read", &member.id);
    let full_member = pair("full", &users.create_user("Full member", None, Grant::default(), "root").unwrap().id);
    let automation = tokens.issue_scoped("owner-automation", crate::management::client_tokens::DeviceScope::Chat).unwrap();
    users.bind_token(&automation.token_id, Some(OWNER), "root").unwrap();

    for (method, path) in [
        ("GET", "/v2/attention"), ("POST", "/v2/attention/read"), ("POST", "/v2/attention/dismiss"),
    ] {
        for token in [&read, &chat] {
            let (status, value) = exchange(method, path, Some(token), &json!({}));
            // The HTTP harness does not start the summary writer. Reaching its
            // unavailable response proves the authenticated request passed both gates.
            assert_eq!((status, code(&value)), (503, "attention_unavailable"), "{path}: {value}");
        }
        for token in [&member, &full_member, &automation.token] {
            let (status, value) = exchange(method, path, Some(token), &json!({}));
            assert_eq!(status, 403, "{path}: {value}");
        }
    }

    let (status, value) = exchange("POST", "/v2/summary/read", Some(&read), &json!({"agentId":"cutex.a"}));
    assert_eq!((status, code(&value)), (403, "device_scope_denied"), "{value}");
    let (status, value) = exchange("POST", "/v2/summary/read", Some(&chat), &json!({"agentId":"cutex.a"}));
    assert_eq!((status, code(&value)), (403, "device_scope_denied"), "{value}");
}
#[test]
fn member_scope_owner_http_and_metadata_only_director_updates_are_local() {
    use crate::agent_management::{AgentManagementInvocation, AgentManagementStore, ProjectId};
    use crate::management::v2::{member_scope, member_settings, repository::management_v2_repository};
    use crate::role_revision::CutexSessionId;
    use crate::session::{model::CutexSessionRecord, store::{load_cutex_session_store, save_cutex_session_store}};

    let _lock = crate::config::paths::test_home_env_lock();
    let instance = PrivateInstance::new();
    let director = "cutex.scope-chief";
    let member = "cutex.scope-worker";
    let project = ProjectId::new("scope-team").unwrap();
    let member_id = CutexSessionId::new(member).unwrap();
    let mut sessions = load_cutex_session_store().unwrap();
    for (id, name) in [(director, "Chief"), (member, "Worker")] {
        let mut row = CutexSessionRecord::new(id.to_owned(), None,
            crate::platform::host::current_host_name(), instance.root.display().to_string(), None).unwrap();
        row.formal_agent_name = Some(name.into());
        row.agent_enabled = true;
        row.current_runtime_agent_id = (id == director).then(|| "chief-runtime".into());
        sessions.sessions.insert(id.to_owned(), row);
    }
    save_cutex_session_store(&sessions).unwrap();
    let roster = AgentManagementStore::open_default().unwrap();
    roster.with_state(true, |mut state| {
        state.projects.insert(project.clone(), serde_json::from_value(json!({
            "project_id": project, "authorized_director_session": director,
            "authority_epoch":1, "updated_at":"2026-12-05T00:00:00Z"
        })).unwrap());
        state.agents.insert(member_id.clone(), serde_json::from_value(json!({
            "project_id":project, "cutex_session_id":member, "native_session_id":"native-worker",
            "created_at":"2026-12-05T00:00:00Z",
            "spec":{"name":"Worker","cwd":instance.root,"profile":"fake","runtime_backend":"codex",
                "model":"fake","reasoning":"medium","permissions":"full-access","approval_policy":"never",
                "sandbox_mode":"danger-full-access","groups":["default"]}
        })).unwrap());
        Ok((state, (), true))
    }).unwrap();

    let request = |action: &str, target: &str, scope: Value| member_settings::Forward {
        invocation: AgentManagementInvocation {
            caller_cutex_session: CutexSessionId::new(director).unwrap(),
            caller_runtime_agent_id: "chief-runtime".into(),
        },
        args: serde_json::from_value(json!({"action_id":action,"target":target,"scope":scope})).unwrap(),
    };
    let repo = management_v2_repository().unwrap();
    // Context panics on any runtime callback. Test once offline and once with
    // a busy occurrence reservation held by another thread.
    let offline = member_settings::invoke(request("scope-offline", "Worker", json!("  Validation  ")), context(), repo).unwrap();
    assert_eq!(offline["state"], "applied");
    assert_eq!(offline["effectiveWhen"], "immediate");
    let (ready, waiter) = std::sync::mpsc::sync_channel(0);
    let (release, released) = std::sync::mpsc::sync_channel(0);
    let busy = std::thread::spawn(move || {
        let lane = crate::management::v2::server::cutex_request_lock(member).unwrap();
        let _reservation = lane.reserve().unwrap();
        ready.send(()).unwrap();
        released.recv().unwrap();
    });
    waiter.recv().unwrap();
    let busy_result = member_settings::invoke(request("scope-busy", member, json!("Release")), context(), repo);
    release.send(()).unwrap();
    busy.join().unwrap();
    assert_eq!(busy_result.unwrap()["state"], "applied");
    let mut unauthorized = request("scope-unauthorized", member, json!("Forbidden"));
    unauthorized.invocation.caller_cutex_session = member_id.clone();
    sessions.sessions.get_mut(member).unwrap().current_runtime_agent_id = Some("worker-runtime".into());
    save_cutex_session_store(&sessions).unwrap();
    unauthorized.invocation.caller_runtime_agent_id = "worker-runtime".into();
    assert_eq!(member_settings::invoke(unauthorized, context(), repo).unwrap()["code"], "director_required");

    let path = member_scope::PATH;
    let (status, listing) = exchange("GET", path, Some(ROOT), &Value::Null);
    assert_eq!(status, 200, "{listing}");
    assert_eq!(listing["members"], json!([{"projectId":project, "sessionId":member, "scope":"Release"}]));
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::beside(&tokens);
    let (device, _) = tokens.issue_device_scoped("Scope reader", "Unit test", "android",
        crate::management::client_tokens::DeviceScope::Read).unwrap();
    users.bind_token(&device.token_id, Some(OWNER), "root").unwrap();
    assert_eq!(exchange("GET", path, Some(&device.token), &Value::Null), (200, listing));
    let clear = json!({"projectId":project, "sessionId":member, "scope":null});
    assert_eq!(exchange("POST", path, Some(&device.token), &clear).0, 403);
    let coworker = users.create_user("Project reader", None, Grant {
        projects: Projects::All, ..Grant::default()
    }, "root").unwrap();
    let coworker_device = tokens.issue("Scope coworker").unwrap();
    users.bind_token(&coworker_device.token_id, Some(&coworker.id), "root").unwrap();
    assert_eq!(exchange("GET", path, Some(&coworker_device.token), &Value::Null).0, 403);
    assert_eq!(exchange("POST", path, Some(&coworker_device.token), &clear).0, 403);
    assert_eq!(exchange("POST", path, Some(ROOT), &clear), (200, clear));
    assert_eq!(exchange("GET", path, Some(ROOT), &Value::Null).1["members"], json!([]));
    // An exact replay must not restore a scope after the owner clears it.
    assert_eq!(member_settings::invoke(request("scope-busy", member, json!("Release")), context(), repo).unwrap()["state"], "applied");
    assert_eq!(exchange("GET", path, Some(ROOT), &Value::Null).1["members"], json!([]));
}

include!("receipt_mirror_test_support.rs");

#[test]
fn queue_steer_http_publisher_failure_releases_retry_lane_before_cold_open() {
    isolated_mirror_test("queue_steer_http_publisher_failure_releases_retry_lane_before_cold_open", || {
        use crate::management::v2::{input_ledger as il, input_ledger_owner as owner,
            owner_ingress, queue_order, session_coordination, user_input};
        use std::sync::atomic::{AtomicUsize, Ordering};
        static ATTEMPTS: AtomicUsize = AtomicUsize::new(0);
        static OPENS: AtomicUsize = AtomicUsize::new(0);
        const SESSION: &str = "cutex.steer-publish-test";
        const ID: &str = "retry-input";

        il::set_enabled_override(Some(false));
        let instance = PrivateInstance::new();
        let ledger = il::tests::ledger_without_publisher();
        owner_ingress::set_running_for_test(true);
        let thread = uuid::Uuid::new_v4().to_string();
        let mut sessions = crate::session::model::CutexSessionStore::default();
        let mut record = crate::session::model::CutexSessionRecord::new(
            SESSION.into(), Some(thread.clone()), crate::platform::host::current_host_name(),
            instance.root.to_string_lossy().into_owned(), None,
        ).unwrap();
        record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
        sessions.sessions.insert(SESSION.into(), record);
        crate::session::store::save_cutex_session_store(&sessions).unwrap();
        let queue = user_input::user_input_repository().unwrap();
        let params = user_input::parse_user_input_submit_params(&json!({
            "clientUserMessageId":ID, "origin":{"kind":"other","clientId":"private-test"},
            "strategy":"queue", "input":[{"type":"text","text":"steer once"}],
        })).unwrap();
        queue.enqueue(SESSION, &thread, "enqueue", &params).unwrap();
        let item = queue.list(SESSION).unwrap().1.remove(0);
        ledger.transition(SESSION, ID, il::Expect::NEW,
            il::Next::waiting("explicitQueue").create(owner::new_input(params.strategy, &params.input))).unwrap();
        let body = json!({"requestId":"steer-once", "method":queue_order::STEER_METHOD,
            "params":{"queueId":item.queue_id, "expectedRevision":item.revision}
        }).to_string().into_bytes();
        let mut context = p2_context();
        context.steer_user_input_queue = |command, _, _| {
            if ATTEMPTS.fetch_add(1, Ordering::SeqCst) == 0 {
                return Err(queue_order::steer_unavailable("admissionBusy"));
            }
            let lane = session_coordination::session_lane(SESSION).unwrap();
            assert!(lane.held_by_current_thread());
            let _nested = lane.lock().unwrap();
            owner::native_sending(SESSION, &command.params, true);
            crate::app_server::pre_turn_notes::Report {
                admitted: vec!["valid-note".into()], ..Default::default()
            }.attach_to_input(SESSION, ID);
            assert_eq!(OPENS.load(Ordering::SeqCst), 0);
            Err(queue_order::steer_unavailable("turnFinishing"))
        };
        il::tests::on_cold_publish(|| {
            assert!(!session_coordination::thread_holds_lane());
            assert!(!crate::platform::lock_accounting::thread_holds_file_lock());
            assert!(!crate::management::v2::control_timing::admission::under_authority());
            let lane = session_coordination::session_lane(SESSION).unwrap();
            // Another thread can enter the same lane even while the cold
            // publisher is blocked here waiting for it to finish.
            std::thread::spawn(move || drop(lane.try_lock().unwrap())).join().unwrap();
            OPENS.fetch_add(1, Ordering::SeqCst);
        });
        let path = format!("/v2/sessions/{SESSION}/cutex/requests");
        let (status, _, bytes) = exchange_with(context, "POST", &path, Some(ROOT), body, "application/json", "");
        let response: Value = serde_json::from_slice(&bytes).unwrap();
        assert!(status >= 400, "{response}");
        assert_eq!(response["error"]["code"], "steer_unavailable", "{response}");
        assert_eq!(ATTEMPTS.load(Ordering::SeqCst), 2);
        assert_eq!(OPENS.load(Ordering::SeqCst), 1);
        let row = ledger.get(SESSION, &[ID.to_owned()]).unwrap().records.pop().unwrap();
        assert_eq!(row.reason.as_deref(), Some("turnFinishing"));
        assert_eq!(row.details["passiveNotes"]["admitted"], json!(["valid-note"]));
        assert_eq!(queue.list(SESSION).unwrap().1[0].revision, item.revision);
        assert!(!ledger.outbox_pending().unwrap());
    });
}

#[test]
fn external_command_limits_are_owner_only_atomic_and_effective_without_restart() {
    use crate::config::{external_command_limits, ExternalCommandLimits};
    use crate::management::client_tokens::DeviceScope;
    use crate::management::v2::schema_export::assert_valid;
    let _home = crate::config::paths::test_home_env_lock();
    let instance = PrivateInstance::new();
    let get = || exchange("GET", "/v2/settings", Some(ROOT), &Value::Null);
    let patch = |token: &str, value: Value| exchange("PATCH", "/v2/settings", Some(token), &value);
    let (code, initial) = get();
    assert_eq!(code, 200);
    assert_valid("external-command-limits", "settings", &initial);
    let defaults = ExternalCommandLimits::default();
    assert_eq!(initial["externalCommandLimits"], json!(defaults));
    assert_eq!(external_command_limits().unwrap(), defaults);
    let users = UserStore::open_default().unwrap();
    let guest = users
        .create_user("Limits guest", None, Grant::default(), "root")
        .unwrap();
    let tokens = ClientTokenStore::open_default().unwrap();
    let first = json!({"externalCommandLimits":{"perAgent":4,"timeoutSeconds":60}});
    assert_valid("external-command-limits", "patch", &first);
    for (name, scope, identity) in [
        ("guest", DeviceScope::Full, guest.id.as_str()),
        ("chat", DeviceScope::Chat, OWNER),
        ("read", DeviceScope::Read, OWNER),
    ] {
        let device = tokens.issue_scoped(name, scope).unwrap();
        users
            .bind_token(&device.token_id, Some(identity), "root")
            .unwrap();
        assert_eq!(patch(&device.token, first.clone()).0, 403);
        assert_eq!(external_command_limits().unwrap(), defaults);
    }
    let (code, saved) = patch(ROOT, first.clone());
    assert_eq!(code, 200, "{saved}");
    assert_valid("external-command-limits", "patchResult", &saved);
    assert_eq!(saved["changed"], true);
    assert_eq!(saved["restartRequired"], json!([]));
    let old = external_command_limits().unwrap();
    assert_eq!(
        old,
        ExternalCommandLimits {
            per_agent: 4,
            timeout_seconds: 60,
            ..defaults
        }
    );
    assert_eq!(saved["externalCommandLimits"], json!(old));
    assert_eq!(patch(ROOT, first).1["changed"], false);
    for invalid in [
        json!(null),
        json!({}),
        json!({"perHost":0}),
        json!({"perAgent":32,"timeoutSeconds":86401}),
        json!({"perAgent":true}),
        json!({"perHost":2,"extra":9}),
    ] {
        let body = json!({"externalCommandLimits":invalid, "archiveDeleteEmpty":!initial["archiveDeleteEmpty"].as_bool().unwrap()});
        assert_eq!(patch(ROOT, body).0, 400);
        assert_eq!(external_command_limits().unwrap(), old);
    }
    assert_eq!(get().1["archiveDeleteEmpty"], initial["archiveDeleteEmpty"]);
    let device = tokens.issue("limits owner").unwrap();
    users
        .bind_token(&device.token_id, Some(OWNER), "root")
        .unwrap();
    let (code, result) = patch(
        &device.token,
        json!({"externalCommandLimits":{"perHost":1}}),
    );
    assert_eq!(code, 200, "{result}");
    let lowered = ExternalCommandLimits { per_host: 1, ..old };
    assert_eq!(external_command_limits().unwrap(), lowered);
    assert_eq!(get().1["externalCommandLimits"], json!(lowered));
    assert_eq!(old.per_host, 8);
    assert_eq!(
        patch(ROOT, json!({"externalCommandLimits":defaults})).0,
        200
    );
    assert_eq!(external_command_limits().unwrap(), defaults);

    // A damaged host policy must never be mistaken for missing preferences.
    let path = crate::config::paths::config_path().unwrap();
    assert!(path.starts_with(&instance.root));
    let saved = std::fs::read(&path).unwrap();
    std::fs::write(&path, br#"{"external_command_limits":{"perAgent":0}}"#).unwrap();
    assert_eq!(external_command_limits().unwrap().per_agent, 1);
    assert_eq!(get().1["externalCommandLimits"]["perAgent"], 1);
    std::fs::write(&path, br#"{"external_command_limits":{"perAgent":false}}"#).unwrap();
    assert!(external_command_limits().is_err());
    assert_eq!(get().0, 503);
    std::fs::write(path, saved).unwrap();
}

#[test]
fn profile_key_check_full_owner_consent_and_no_secret_persistence() {
    use crate::management::client_tokens::DeviceScope;
    let _guard = crate::config::paths::test_home_env_lock();
    let instance = PrivateInstance::new();
    let users = UserStore::open_default().unwrap();
    let tokens = ClientTokenStore::open_default().unwrap();
    let user = users.create_user("Key check member", None, Grant::default(), "root").unwrap();
    let path = crate::management::v2::profiles_api::KEY_CHECK_PATH;
    let key = "sk-synthetic-secret-only-for-check";
    let mock = TcpListener::bind("127.0.0.1:0").unwrap();
    mock.set_nonblocking(true).unwrap();
    let base = format!("http://{}/v1",mock.local_addr().unwrap());
    let mut body = json!({"preset":"custom","apiKey":key,"baseUrl":base,"confirmSend":true});
    assert_eq!(exchange("POST",path,None,&body).0,401);
    for (label,scope,who) in [("read",DeviceScope::Read,OWNER),("chat",DeviceScope::Chat,OWNER),
        ("member",DeviceScope::Full,user.id.as_str())] {
        let token = tokens.issue_scoped(label,scope).unwrap();
        users.bind_token(&token.token_id,Some(who),"root").unwrap();
        assert_eq!(exchange("POST",path,Some(&token.token),&body).0,403);
    }
    assert_eq!(exchange("GET",path,Some(ROOT),&body).0,405);
    body["confirmSend"] = json!(false);
    assert_eq!(exchange("POST",path,Some(ROOT),&body).0,400);
    body.as_object_mut().unwrap().remove("confirmSend");
    assert_eq!(exchange("POST",path,Some(ROOT),&body).0,400);
    body["confirmSend"] = json!(true);
    assert_eq!(exchange("POST",path,Some(ROOT),&json!(["custom",key,base,true])).0,400);
    assert_eq!(exchange("POST",&format!("{path}?ignored"),Some(ROOT),&body).0,400);
    let mut malformed = body.clone();
    malformed["actionId"] = json!(key);
    malformed["requestId"] = json!(key);
    let (status,error) = exchange("POST",path,Some(ROOT),&malformed);
    assert_eq!(status,400);
    assert!(!error.to_string().contains(key));
    assert_eq!(mock.accept().unwrap_err().kind(),std::io::ErrorKind::WouldBlock);

    let full = tokens.issue("Owner check token").unwrap();
    users.bind_token(&full.token_id,Some(OWNER),"root").unwrap();
    // Even a confirmed full-owner draft cannot probe loopback or supply a
    // destination for a named preset. The mock doubles as a required proxy.
    assert_eq!(exchange("POST",path,Some(&full.token),&body).0,400);
    let mut config = crate::config::store::load_codez_config_checked().unwrap();
    config.proxy = Some(crate::profiles::model::ProxyConfig {
        enabled: true, url: Some(format!("http://{}",mock.local_addr().unwrap())), no_proxy: None,
    });
    crate::config::store::save_codez_config(&config).unwrap();
    body["baseUrl"] = json!("https://gateway.example/v1");
    body["preset"] = json!("openai");
    assert_eq!(exchange("POST",path,Some(&full.token),&body).0,400);
    body["preset"] = json!("custom");
    body["publicGatewayOnly"] = json!(true);
    let (status,error) = exchange("POST",path,Some(&full.token),&body);
    assert_eq!(status,400);
    assert_eq!(error["error"]["code"],"gateway_destination_restricted");
    assert!(!error.to_string().contains(key));

    // A recognized Chat-only URL has a local result without sending the key.
    body["baseUrl"] = json!("https://gateway.example/v1/chat/completions");
    let (status,response) = exchange("POST",path,Some(&full.token),&body);
    assert_eq!(status,200);
    assert_eq!(response["failureKind"],"gateway_not_responses_compatible");
    assert!(!response.to_string().contains(key));
    assert_eq!(mock.accept().unwrap_err().kind(),std::io::ErrorKind::WouldBlock);

    // Includes Management diagnostics, any idempotency database and its WAL.
    fn scan(path:&std::path::Path, key:&[u8]) {
        for item in std::fs::read_dir(path).unwrap() {
            let item = item.unwrap();
            let kind = item.file_type().unwrap();
            if kind.is_dir() { scan(&item.path(),key); }
            if kind.is_file() {
                assert!(!std::fs::read(item.path()).unwrap().windows(key.len()).any(|w|w==key));
            }
        }
    }
    scan(&instance.root,key.as_bytes());
}

#[test]
fn auth266_storage_failure_preserves_device_and_client_until_real_revocation() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let _instance = PrivateInstance::new();
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::open_default().unwrap();
    let (device, _) = tokens.issue_device("phone", "Phone", "android").unwrap();
    let client = tokens.issue("desktop").unwrap();
    let get = |bearer: &str| {
        REMOTE.with(|r| r.set(true));
        let reply = exchange("GET", "/v2/settings", Some(bearer), &json!({}));
        REMOTE.with(|r| r.set(false));
        reply
    };
    for issued in [&device, &client] {
        users.bind_token(&issued.token_id, Some(OWNER), "root").unwrap();
        let mut request = crate::http::server::SimpleHttpRequest {
            method: "GET".into(), path: "/v2/events/stream".into(),
            headers: [("authorization".into(), format!("Bearer {}", issued.token))].into(),
            body: vec![],
        };
        let token = crate::management::client_tokens::authenticate_management_request_with(
            &mut request, Some(ROOT), &tokens,
        ).unwrap();
        let mut watch = listeners::RevocationWatch::new(Some(token));
        for path in [tokens.tokens_path(), users.path()] {
            // Force a recheck without sleeping or revoking the tested bearer.
            let other = tokens.issue("other").unwrap();
            assert!(tokens.revoke(&other.token_id).unwrap());
            let saved = path.with_extension("saved");
            std::fs::rename(&path, &saved).unwrap();
            std::fs::create_dir(&path).unwrap();
            let (status, reply) = get(&issued.token);
            let expected = if path == tokens.tokens_path() { "client_tokens_unavailable" } else { "users_unavailable" };
            assert_eq!((status, code(&reply)), (503, expected));
            assert_eq!(reply["error"]["retryable"], true);
            assert!(!reply.to_string().contains(&issued.token));
            assert!(watch.revoked().is_err());
            if path == tokens.tokens_path() {
                // A second read can also fail between the watch and the frame.
                let mut out = Vec::new();
                assert!(listeners::write_revoked_frame(&mut out, &issued.token_id).is_err());
                assert!(out.is_empty());
            }
            std::fs::remove_dir(&path).unwrap();
            std::fs::rename(saved, path).unwrap();
            assert_eq!(watch.revoked().unwrap(), None);
            assert_eq!(get(&issued.token).0, 200);
        }
        assert!(tokens.revoke(&issued.token_id).unwrap());
        assert_eq!(get(&issued.token).0, 401);
        let id = watch.revoked().unwrap().unwrap();
        assert_eq!(id, issued.token_id);
        let mut out = Vec::new();
        listeners::write_revoked_frame(&mut out, &id).unwrap();
        assert!(out.starts_with(b"event: cutex/device/revoked\n"));
    }
}

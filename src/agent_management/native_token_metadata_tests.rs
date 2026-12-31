// Synthetic native login files through the real review/execution/upgrade paths.
use super::*;
use crate::launch::stock::{StockBundle, VerifiedFile};
use crate::session::model::CutexSessionStore;
use std::path::{Path, PathBuf};

struct Fixture {
    path: PathBuf,
    auth: PathBuf,
    id: CutexSessionId,
    provider: AgentManagementProvider,
    _home: AutomaticStartHome,
}

fn private_dir(path: &Path) {
    #[cfg(unix)] use std::os::unix::fs::PermissionsExt;
    // The auth review checks the config and profiles ancestors as well.
    crate::profiles::materialize::create_private_dir_all(path).unwrap();
    #[cfg(unix)] std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
    #[cfg(windows)] crate::platform::private_fs::secure_directory(path).unwrap();
}

fn write(path: &Path, value: &[u8]) {
    crate::config::atomic::write_private_bytes_atomic(path, value).unwrap();
}

fn bundle(home: &Path, bin: &Path) -> StockBundle {
    private_dir(home);
    private_dir(bin);
    let file = |name: &str, bytes: &[u8]| {
        let path = bin.join(name);
        write(&path, bytes);
        VerifiedFile { sha256: file_sha256(&path).unwrap(), path: path.canonicalize().unwrap() }
    };
    write(&home.join("config.toml"), b"model='gpt-5.6-sol'\n");
    let bundle = StockBundle {
        version: 4, upstream_commit: "synthetic".into(), native_patch_commit: None,
        executable: file(if cfg!(windows) {"codex-app-server.exe"} else {"codex-app-server"}, b"synthetic-server"), cli: None,
        code_mode_host: file(if cfg!(windows) {"codex-code-mode-host.exe"} else {"codex-code-mode-host"}, b"synthetic-host"),
        facade: file("cutex-mcp", b"synthetic-facade"), schema: file("schema.json", b"{}"),
        shared_config: VerifiedFile { path: home.join("config.toml").canonicalize().unwrap(),
            sha256: file_sha256(&home.join("config.toml")).unwrap() },
        launch_config_sha256: None,
    };
    // The executable is fixture data. Configuration validation can probe the
    // selected bundle before a test installs its explicit capability result.
    // Cache the baseline so Windows never tries to execute a text .exe file.
    crate::profiles::model_variants::store_tests::set_context_support(&bundle, false);
    bundle
}

impl Fixture {
    fn new() -> Self {
        Self::in_home(AutomaticStartHome::new())
    }

    fn in_home(home: AutomaticStartHome) -> Self {
        private_dir(&home.root);
        let config = crate::config::paths::config_dir().unwrap();
        let profile_id = uuid::Uuid::new_v4().to_string();
        let profile = config.join("profiles").join(&profile_id);
        private_dir(&profile);
        let auth = profile.join("auth.json");
        write(&auth, &serde_json::to_vec(&crate::launch::chatgpt_auth_file::metadata_tests::auth()).unwrap());
        write(&profile.join("config.toml"), b"cutex_provider_mode='selected_profile_v2'\nmodel='gpt-5.6-sol'\nmodel_reasoning_effort='max'\n");
        write(&crate::config::paths::accounts_path().unwrap(), &serde_json::to_vec(&json!({
            "version":3,"active_account_id":null,"accounts":[{"id":profile_id,"name":"synthetic-metadata",
                "email":null,"plan_type":null,"last_used_at":null}]})).unwrap());
        let native_id = uuid::Uuid::new_v4().to_string();
        let native_home = crate::config::paths::runtime_dir().unwrap().join("light/agents").join(&native_id);
        private_dir(&native_home);
        let native_home = native_home.canonicalize().unwrap();
        let current_bundle = bundle(&native_home, &config.join("old-bin"));
        let manifest = native_home.join("bundle.json");
        write(&manifest, &serde_json::to_vec(&current_bundle).unwrap());
        private_dir(&native_home.join("sessions"));
        write(&native_home.join("sessions").join(format!("rollout-{native_id}.jsonl")),
            format!("{}\n",json!({"type":"session_meta","payload":{"id":native_id}})).as_bytes());
        let mut record = CutexSessionRecord::new(format!("cutex.{native_id}"), Some(native_id.clone()),
            crate::platform::host::current_host_name(), home.root.to_string_lossy().into_owned(),
            Some("synthetic-metadata".into())).unwrap();
        record.agent_enabled = true;
        record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
        record.formal_agent_name = Some("synthetic-metadata".into());
        record.permission_defaults = Some("danger-full-access".into());
        record.sandbox_mode = Some("danger-full-access".into());
        record.approval_policy = Some("never".into());
        record.explicit_launch = Some(ExplicitLaunchContract {
            version:4, migration_action_id:None, native_id, native_home: native_home.clone(),
            bundle_sha256:file_sha256(&manifest).unwrap(), bundle_manifest:manifest.canonicalize().unwrap(),
        });
        let id = CutexSessionId::new(record.cutex_session_id.clone()).unwrap();
        let mut sessions = CutexSessionStore::default();
        sessions.sessions.insert(record.cutex_session_id.clone(), record);
        let path = crate::session::store::cutex_sessions_path().unwrap();
        crate::session::store::save_cutex_session_store_to_path(&path,&sessions).unwrap();
        let selected_home = config.join("runtime/light/template");
        let selected = bundle(&selected_home,&config.join("new-bin"));
        let selected_manifest = selected_home.join("bundle.json");
        write(&selected_manifest,&serde_json::to_vec(&selected).unwrap());
        write(&config.join("runtime/light/deployment.json"),&serde_json::to_vec(&json!({
            "native_home":selected_home.canonicalize().unwrap(),"bundle_manifest":selected_manifest.canonicalize().unwrap()})).unwrap());
        let provider = AgentManagementProvider::open_default().unwrap();
        Self { path, auth, id, provider, _home:home }
    }

    fn change_auth(&self, change: impl FnOnce(&mut serde_json::Value)) {
        // Preserve the inode/custody, as native's selected-file refresh does.
        let mut auth = crate::launch::chatgpt_auth_file::metadata_tests::auth();
        change(&mut auth);
        std::fs::write(&self.auth, serde_json::to_vec(&auth).unwrap()).unwrap();
    }
}

mod owner_admission {
    use super::*;
    use crate::management::v2::server::{pa_runtime_admission_error, retry_owner_online_admission};

    // An ordinary WAL writer permits readers. Exclusive locking reproduces
    // SQLITE_BUSY on the separate zero-timeout read connection deterministically.
    fn writer(store: &crate::personal_assistants::Store) -> rusqlite::Connection {
        let db = store.connection().unwrap();
        db.execute_batch("PRAGMA locking_mode=EXCLUSIVE; BEGIN EXCLUSIVE;
            UPDATE pa_assistants SET body=body WHERE 0;").unwrap();
        db
    }

    struct Runtime {
        store: crate::personal_assistants::Store,
        locked: Option<rusqlite::Connection>,
        contend_after_claim: bool,
        spawns: usize,
        cleanups: usize,
    }
    impl StockRuntimeExecutor for Runtime {
        fn publication(&mut self, receipt: &StockRuntimeReceipt) -> anyhow::Result<StockPublication> {
            if receipt.stage == StockRuntimeStage::Claimed && std::mem::take(&mut self.contend_after_claim) {
                self.locked = Some(writer(&self.store));
            }
            Ok(StockPublication { path: "fixture-lease".into(), device: 1, inode: 1 })
        }
        fn published_owner_absent(&mut self, _: &StockRuntimeReceipt) -> anyhow::Result<bool> {
            panic!("fresh launch")
        }
        fn stop(&mut self, _: &CutexSessionRecord) -> anyhow::Result<()> { panic!("unexpected stop") }
        fn spawn(&mut self, _: &CutexSessionRecord, _: &StockBundle, _: &StockRuntimeReceipt)
            -> anyhow::Result<CutexAppServerRuntimeBinding> {
            self.spawns += 1;
            Ok(binding(4242))
        }
        fn connect(&mut self, _: &CutexSessionRecord, receipt: &StockRuntimeReceipt) -> anyhow::Result<()> {
            // Register the synthetic child through the real session store.
            with_locked_session_rows(&crate::session::store::cutex_sessions_path()?, |rows| {
                let row = rows.session_mut(receipt.review.subject.cutex_session_id.as_str()).unwrap();
                row.current_runtime_agent_id = Some(receipt.runtime_agent_id.clone());
                row.runtime_generation = receipt.expected_generation;
                rows.commit().map(drop)
            })
        }
        fn cleanup_owned(&mut self) -> anyhow::Result<()> {
            self.cleanups += 1;
            Ok(())
        }
        fn retain_owner(&mut self) {}
    }

    #[test]
    fn new_agent_online_recovers_from_pa_writer_before_and_after_claim() {
        let home = AutomaticStartHome::new();
        private_dir(&home.root);
        // This store is opened before Fixture::in_home creates the profile.
        #[cfg(unix)]
        private_dir(&crate::config::paths::runtime_dir().unwrap());
        let store = crate::personal_assistants::Store::open_default().unwrap();
        let mut runtime = Runtime {
            locked: Some(writer(&store)), store, contend_after_claim: true, spawns: 0, cleanups: 0,
        };
        let f = Fixture::in_home(home);
        let id = f.id.as_str();
        let lane = crate::management::v2::user_input::session_input_lock(id).unwrap();
        let _request = lane.reserve().unwrap();
        let mut attempts = 0;
        let receipt = retry_owner_online_admission(id, || {
            attempts += 1;
            crate::agent_management::with_fence_first(Some(id), None, || {
                let review = f.provider.review_stock_runtime(&f.path, &f.id, false).unwrap();
                let action = AgentActionId::new(format!("owner-online-{attempts}")).unwrap();
                f.provider.execute_stock_runtime(&HumanManagementPrincipal::authenticated(), &f.path,
                    &action, &review, &mut runtime)
            }).map_err(|error| {
                let expected = if attempts == 1 { "stock_preclaim" } else { "stock_spawn_preflight" };
                assert!(format!("{error:#}").contains(expected), "{error:#}");
                let refusal = pa_runtime_admission_error(&error).unwrap();
                assert!(refusal.retryable, "{error:#}");
                drop(runtime.locked.take().unwrap());
                refusal
            })
        }).unwrap();
        assert_eq!((attempts, runtime.cleanups, runtime.spawns), (3, 1, 1));
        assert_eq!(receipt.stage, StockRuntimeStage::Ready);
        let row = crate::session::store::shared_session_row(id).unwrap().unwrap();
        assert!(row.app_server_launch_claim_id.is_none());
        assert_eq!(row.current_runtime_agent_id.as_ref(), Some(&receipt.runtime_agent_id));
    }

    #[test]
    fn owner_online_retries_only_definite_admission_and_preserves_new_intent() {
        let f = Fixture::new();
        let id = f.id.as_str();
        for (code, reason, retryable, unknown, edit, expected) in [
            ("admission_busy", "pa_lifecycle_busy", true, false, false, 4),
            ("admission_busy", "hostBusy", true, false, false, 4),
            ("admission_busy", "pa_lifecycle_busy", true, false, true, 1),
            ("admission_busy", "pa_lifecycle_busy", false, false, false, 1),
            ("admission_busy", "pa_lifecycle_busy", true, true, false, 1),
            ("admission_busy", "other", true, false, false, 1),
            ("runtime_mutation_failed", "stock_claim_rollback_incomplete", false, false, false, 1),
        ] {
            let mut attempts = 0;
            let error = retry_owner_online_admission::<()>(id, || {
                attempts += 1;
                if edit {
                    with_locked_session_rows(&f.path, |rows| {
                        rows.session_mut(id).unwrap().updated_at = "2030-01-01T00:00:01Z".into();
                        rows.commit().map(drop)
                    }).unwrap();
                }
                Err(crate::management::v2::user_input::UserInputExecutionError {
                    stage: "runtime".into(), code: code.into(), message: "fixture".into(),
                    retryable, details: json!({"reason": reason}), outcome_unknown: unknown,
                })
            }).unwrap_err();
            assert_eq!(error.code, code);
            assert_eq!(attempts, expected, "{reason}");
            assert_eq!(error.details["reason"], reason);
            if code == "admission_busy" {
                assert_eq!(error.details["attempts"], expected);
            } else {
                assert!(error.details.get("attempts").is_none());
            }
        }
    }
}

#[derive(Default)]
struct BeforeSpawn { reached: bool }
impl StockRuntimeExecutor for BeforeSpawn {
    fn publication(&mut self, _: &StockRuntimeReceipt) -> anyhow::Result<StockPublication> {
        self.reached = true;
        anyhow::bail!("synthetic-before-spawn")
    }
    fn published_owner_absent(&mut self, _: &StockRuntimeReceipt) -> anyhow::Result<bool> { panic!("no process") }
    fn stop(&mut self, _: &CutexSessionRecord) -> anyhow::Result<()> { panic!("no process") }
    fn spawn(&mut self, _: &CutexSessionRecord, _: &StockBundle, _: &StockRuntimeReceipt)
        -> anyhow::Result<CutexAppServerRuntimeBinding> { panic!("no process") }
    fn connect(&mut self, _: &CutexSessionRecord, _: &StockRuntimeReceipt) -> anyhow::Result<()> { panic!("no process") }
    fn cleanup_owned(&mut self) -> anyhow::Result<()> { panic!("no process") }
    fn retain_owner(&mut self) { panic!("no process") }
}

#[test]
fn native_login_metadata_normal_online_review_and_execution_recheck() {
    let f = Fixture::new();
    let review = f.provider.review_stock_runtime(&f.path,&f.id,false).unwrap();
    f.change_auth(|value| { value["tokens"]["access_token"] = json!("synthetic-rotated"); });
    let mut runtime = BeforeSpawn::default();
    let error = f.provider.execute_stock_runtime(&HumanManagementPrincipal::authenticated(),&f.path,
        &AgentActionId::new("synthetic-metadata-online").unwrap(),&review,&mut runtime).unwrap_err();
    assert!(runtime.reached, "{error:#}");
    assert!(format!("{error:#}").contains("synthetic-before-spawn"));
    let auth: serde_json::Value = serde_json::from_slice(&std::fs::read(&f.auth).unwrap()).unwrap();
    assert_eq!(auth["tokens"]["login_owner_id"],"fixture-login");
    assert_eq!(auth["tokens"]["oauth_provenance"]["client_id"],"fixture-client");
}

#[test]
fn native_login_metadata_execution_still_rejects_auth_changed_after_review() {
    let f = Fixture::new();
    let review = f.provider.review_stock_runtime(&f.path,&f.id,false).unwrap();
    f.change_auth(|value| { value["tokens"]["oauth_provenance"]["issuer"] = json!(false); });
    let mut runtime = BeforeSpawn::default();
    let error = f.provider.execute_stock_runtime(&HumanManagementPrincipal::authenticated(),&f.path,
        &AgentActionId::new("synthetic-invalid-metadata").unwrap(),&review,&mut runtime).unwrap_err();
    assert!(!runtime.reached);
    assert!(format!("{error:#}").contains("invalid native OAuth provenance metadata"),"{error:#}");
}

#[test]
fn native_login_metadata_runtime_package_review_apply_preserves_auth() {
    let f = Fixture::new();
    let review = f.provider.review_runtime_package_upgrade(&f.path,&f.id).unwrap();
    let before = std::fs::read(&f.auth).unwrap();
    f.provider.apply_runtime_package_upgrade(&HumanManagementPrincipal::authenticated(),&f.path,
        &AgentActionId::new("synthetic-metadata-upgrade").unwrap(),&review).unwrap();
    assert_eq!(std::fs::read(&f.auth).unwrap(),before);
    f.provider.review_stock_runtime(&f.path,&f.id,false).unwrap();
}

#[test]
fn native_login_metadata_import_materialize_preserves_native_bytes() {
    let f = Fixture::new();
    let snapshot = crate::profiles::import::import_snapshot(f.auth.to_str().unwrap(), None).unwrap();
    let account = crate::profiles::model::StoredAccount::from_import("synthetic-copy".into(), &snapshot,
        crate::profiles::model::RuntimeConfig::Host);
    crate::profiles::materialize::materialize_imported_account_files(&account,&snapshot).unwrap();
    let files = crate::profiles::materialize::materialized_account_files(&account).unwrap();
    assert_eq!(std::fs::read(&files.auth_path).unwrap(),std::fs::read(&f.auth).unwrap());
    crate::launch::selected_profile::Config::parse("cutex_provider_mode='selected_profile_v2'\nmodel='gpt-5.6-sol'\nmodel_reasoning_effort='max'\n")
        .unwrap().review(&account.id,files.auth_path,None,None).unwrap();
}

#[test]
fn p13_old_pin_refuses_start_but_upgrade_review_apply_succeeds() {
    for settings in ["model_context_window=400000\n", "model_auto_compact_percent=75\n", "model_context_window=400000\nmodel_auto_compact_percent=75\n"] {
        let f=Fixture::new();
        let config=f.auth.parent().unwrap().join("config.toml");
        let mut raw=std::fs::read_to_string(&config).unwrap();
        raw.push_str("model_context_settings_v1=true\n");
        raw.push_str(settings);
        write(&config,raw.as_bytes());
        let sessions=crate::session::store::load_cutex_session_store().unwrap();
        let record=&sessions.sessions[f.id.as_str()];
        let old=StockBundle::load(record.explicit_launch.as_ref().unwrap()).unwrap();
        crate::profiles::model_variants::store_tests::set_context_support(&old,false);
        let deployment=crate::launch::local_deployment::LocalDeployment::selected().unwrap().unwrap();
        let selected:StockBundle=serde_json::from_slice(&std::fs::read(&deployment.bundle_manifest).unwrap()).unwrap();
        crate::profiles::model_variants::store_tests::set_context_support(&selected,true);
        let projection=crate::launch::stock::current_configuration(record).unwrap().selected_projection.unwrap();
        let native_home=&record.explicit_launch.as_ref().unwrap().native_home;
        let error=crate::profiles::model_variants::projection_for_runtime(&projection,&old,native_home).unwrap_err();
        assert!(error.to_string().contains("modelContextSettingsV2"),"{error:#}");
        let review=f.provider.review_runtime_package_upgrade(&f.path,&f.id).unwrap();
        // A newly invalid target model/effort configuration must still reject
        // both review and apply, leaving the original pin available to repair.
        let invalid=raw.replace("model_reasoning_effort='max'", "model_reasoning_effort='invalid-effort'");
        write(&config,invalid.as_bytes());
        let error=f.provider.review_runtime_package_upgrade(&f.path,&f.id).unwrap_err();
        assert!(format!("{error:#}").contains("reasoning"),"{error:#}");
        assert!(f.provider.apply_runtime_package_upgrade(&HumanManagementPrincipal::authenticated(),&f.path,
            &AgentActionId::new("private-p13-invalid-effort").unwrap(),&review).is_err());
        assert_eq!(crate::session::store::load_cutex_session_store().unwrap().sessions[f.id.as_str()].explicit_launch,
            record.explicit_launch);
        write(&config,raw.as_bytes());
        f.provider.apply_runtime_package_upgrade(&HumanManagementPrincipal::authenticated(),&f.path,
            &AgentActionId::new("private-p13-upgrade").unwrap(),&review).unwrap();
        let sessions=crate::session::store::load_cutex_session_store().unwrap();
        let record=&sessions.sessions[f.id.as_str()];
        let new=StockBundle::load(record.explicit_launch.as_ref().unwrap()).unwrap();
        let projection=crate::launch::stock::current_configuration(record).unwrap().selected_projection.unwrap();
        assert!(crate::profiles::model_variants::projection_for_runtime(&projection,&new,native_home).is_ok());
        assert_eq!(record.explicit_launch.as_ref().unwrap(),&review.target_contract);
        assert_eq!(std::fs::read_to_string(&config).unwrap(),raw,"upgrade never rewrites Profile limits");
    }
}

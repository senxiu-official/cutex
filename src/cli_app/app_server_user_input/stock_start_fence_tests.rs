#[cfg(any(target_os = "linux", windows))]
#[test]
fn cold_stock_capability_probe_allows_other_owner_input() {
    stock_probe_allows_owner_input(
        "cold_stock_capability_probe_allows_other_owner_input",
        StockProbeCase::Retention,
    );
}

#[cfg(any(target_os = "linux", windows))]
#[test]
fn cold_stock_catalog_probe_allows_other_owner_input() {
    stock_probe_allows_owner_input(
        "cold_stock_catalog_probe_allows_other_owner_input",
        StockProbeCase::Catalog,
    );
}

#[cfg(any(target_os = "linux", windows))]
#[test]
fn cold_stock_catalog_rechecks_deployment_after_reacquire() {
    stock_probe_allows_owner_input(
        "cold_stock_catalog_rechecks_deployment_after_reacquire",
        StockProbeCase::ReplaceDeployment,
    );
}

#[cfg(any(target_os = "linux", windows))]
#[test]
fn cold_stock_context_probe_allows_other_owner_input() {
    stock_probe_allows_owner_input(
        "cold_stock_context_probe_allows_other_owner_input",
        StockProbeCase::ModelContext,
    );
}

#[cfg(any(target_os = "linux", windows))]
#[test]
fn cold_stock_package_catalog_allows_other_owner_input() {
    stock_probe_allows_owner_input(
        "cold_stock_package_catalog_allows_other_owner_input",
        StockProbeCase::PackageCatalog,
    );
}

#[cfg(any(target_os = "linux", windows))]
#[derive(Clone, Copy)]
enum StockProbeCase {
    Retention,
    Catalog,
    ReplaceDeployment,
    ModelContext,
    PackageCatalog,
}

#[cfg(any(target_os = "linux", windows))]
struct StockFenceFixture {
    root: std::path::PathBuf,
    home: std::path::PathBuf,
    path: std::path::PathBuf,
    id: cutex::role_revision::CutexSessionId,
}

#[cfg(any(target_os = "linux", windows))]
impl StockFenceFixture {
    fn seed(case: StockProbeCase) -> Self {
        use base64::Engine;
        use cutex::agent_management::{
            file_sha256, AgentActionId, AgentManagementProvider, ExplicitLaunchActionReceipt,
            ExplicitLaunchContract, StockRuntimeReceipt, StockRuntimeStage,
        };
        use cutex::launch::stock::{StockBundle, VerifiedFile};
        use cutex::session::model::CutexSessionRecord;
        #[cfg(unix)]
        use std::os::unix::fs::PermissionsExt;
        use std::path::Path;

        let root = std::path::PathBuf::from(std::env::var_os("CUTEX_TEST_PRIVATE_HOME").unwrap());
        let cold_catalog = matches!(
            case,
            StockProbeCase::Catalog
                | StockProbeCase::ReplaceDeployment
                | StockProbeCase::PackageCatalog
        );
        let cold_context = matches!(case, StockProbeCase::ModelContext);
        let config = cutex::config::paths::config_dir().unwrap();
        let directory = |path: &Path| {
            // Auth custody checks every ancestor, including config/profiles.
            cutex::profiles::materialize::create_private_dir_all(path).unwrap();
            #[cfg(unix)]
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
            #[cfg(windows)]
            cutex::platform::private_fs::secure_directory(path).unwrap();
        };
        let write = |path: &Path, bytes: &[u8]| {
            cutex::config::atomic::write_private_bytes_atomic(path, bytes).unwrap()
        };
        let verified = |name: &str, bytes: &[u8]| {
            let path = root.join(name);
            write(&path, bytes);
            VerifiedFile {
                sha256: file_sha256(&path).unwrap(),
                path: path.canonicalize().unwrap(),
            }
        };
        let account = uuid::Uuid::new_v4().to_string();
        let profile = config.join("profiles").join(&account);
        directory(&profile);
        let claims = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(br#"{"https://api.openai.com/auth":{"chatgpt_user_id":"fixture-user"}}"#);
        write(
            &profile.join("auth.json"),
            &serde_json::to_vec(&json!({"auth_mode":"chatgpt",
        "tokens":{"id_token":format!("header.{claims}.signature"),"access_token":"fixture",
            "refresh_token":"fixture","account_id":"fixture-account"}}))
            .unwrap(),
        );
        write(&profile.join("config.toml"), b"cutex_provider_mode='selected_profile_v2'\nmodel='gpt-5.6-sol'\nmodel_reasoning_effort='max'\n");
        write(
            &cutex::config::paths::accounts_path().unwrap(),
            &serde_json::to_vec(&json!({
        "version":3,"active_account_id":null,"accounts":[{"id":account,"name":"fixture",
            "email":null,"plan_type":null,"last_used_at":null}]}))
            .unwrap(),
        );
        let thread = uuid::Uuid::new_v4().to_string();
        let home = cutex::config::paths::runtime_dir()
            .unwrap()
            .join("light/agents")
            .join(&thread);
        directory(&home);
        directory(&home.join("sessions"));
        let home = home.canonicalize().unwrap();
        write(
            &home
                .join("sessions")
                .join(format!("rollout-{thread}.jsonl")),
            format!(
                "{}\n",
                json!({"type":"session_meta","payload":{"id":thread}})
            )
            .as_bytes(),
        );
        #[cfg(unix)]
        let (server_name, server_script) = (
            "codex-app-server",
            br#"#!/bin/sh
[ "$1" != --run-gated-fixture ] || { touch "$CODEX_HOME/gate-executed"; exit 0; }
[ "$1" != --model-variants-capability ] || {
    if [ -e "$CODEX_HOME/test-context-probe" ]; then
        touch "$CODEX_HOME/context-entered"
        while [ ! -e "$CODEX_HOME/context-release" ]; do sleep 0.02; done
    fi
    printf '{"modelContextSettingsV2":false}'
    exit 0
}
[ "$1" = --thread-retention-capability ] || exit 2
touch "$CODEX_HOME/probe-entered"
while [ ! -e "$CODEX_HOME/probe-release" ]; do sleep 0.02; done
printf '{"threadRetentionVersion":1}'
"#
            .as_slice(),
        );
        #[cfg(windows)]
        let (server_name, server_script) = ("codex-app-server.cmd", br#"@echo off
if "%CODEX_HOME:~0,4%"=="\\?\" set "CODEX_HOME=%CODEX_HOME:~4%"
if "%~1"=="--model-variants-capability" goto context
if not "%~1"=="--thread-retention-capability" exit /b 2
type nul >"%CODEX_HOME%\probe-entered"
powershell.exe -NoProfile -NonInteractive -Command "while (-not (Test-Path -LiteralPath (Join-Path $env:CODEX_HOME 'probe-release'))) { Start-Sleep -Milliseconds 20 }"
echo {"threadRetentionVersion":1}
exit /b 0
:context
if not exist "%CODEX_HOME%\test-context-probe" goto report
type nul >"%CODEX_HOME%\context-entered"
powershell.exe -NoProfile -NonInteractive -Command "while (-not (Test-Path -LiteralPath (Join-Path $env:CODEX_HOME 'context-release'))) { Start-Sleep -Milliseconds 20 }"
:report
echo {"modelContextSettingsV2":false}
exit /b 0
"#.as_slice());
        #[cfg(windows)]
        let server_script = std::str::from_utf8(server_script)
            .unwrap()
            .replace('\n', "\r\n");
        #[cfg(windows)]
        let server_script = server_script.as_bytes();
        let executable = verified(server_name, server_script);
        #[cfg(unix)]
        std::fs::set_permissions(&executable.path, std::fs::Permissions::from_mode(0o700)).unwrap();
        const MODELS: &[u8] = br#"{"models":[{"slug":"gpt-5.6-sol","default_reasoning_level":"max","supported_reasoning_levels":[{"effort":"max"}]}]}"#;
        let cli = cold_catalog.then(|| {
        #[cfg(unix)]
        let cli = verified("codex", br#"#!/bin/sh
[ "$*" = "debug models --bundled" ] || exit 2
touch "$CODEX_HOME/catalog-entered"
while [ ! -e "$CODEX_HOME/catalog-release" ]; do sleep 0.02; done
printf '{"models":[{"slug":"gpt-5.6-sol","default_reasoning_level":"max","supported_reasoning_levels":[{"effort":"max"}]}]}'
"#);
        #[cfg(windows)]
        let cli_script = r#"@echo off
if not "%*"=="debug models --bundled" exit /b 2
if "%CODEX_HOME:~0,4%"=="\\?\" set "CODEX_HOME=%CODEX_HOME:~4%"
type nul >"%CODEX_HOME%\catalog-entered"
powershell.exe -NoProfile -NonInteractive -Command "while (-not (Test-Path -LiteralPath (Join-Path $env:CODEX_HOME 'catalog-release'))) { Start-Sleep -Milliseconds 20 }"
echo {"models":[{"slug":"gpt-5.6-sol","default_reasoning_level":"max","supported_reasoning_levels":[{"effort":"max"}]}]}
exit /b 0
"#.replace('\n', "\r\n");
        #[cfg(windows)]
        let cli = verified("codex.cmd", cli_script.as_bytes());
        #[cfg(unix)]
        std::fs::set_permissions(&cli.path, std::fs::Permissions::from_mode(0o700)).unwrap();
        cli
    });
        let shared_path = home.join("config.toml");
        write(&shared_path, b"model='gpt-5.6-sol'\n");
        let bundle = StockBundle {
            version: 4,
            upstream_commit: "fixture".into(),
            native_patch_commit: None,
            executable,
            cli,
            code_mode_host: verified(
                if cfg!(windows) {
                    "codex-code-mode-host.exe"
                } else {
                    "codex-code-mode-host"
                },
                b"fixture",
            ),
            facade: verified("cutex-mcp", b"fixture"),
            schema: verified("schema.json", b"{}"),
            shared_config: VerifiedFile {
                sha256: file_sha256(&shared_path).unwrap(),
                path: shared_path,
            },
            launch_config_sha256: None,
        };
        let manifest = home.join("bundle.json");
        write(&manifest, &serde_json::to_vec(&bundle).unwrap());
        let cache = home.join(cutex::profiles::native_models::NATIVE_MODELS_CACHE_FILE);
        let select_deployment = || {
            write(
                &config.join("runtime/light/deployment.json"),
                &serde_json::to_vec(&json!({
                    "native_home":home,"bundle_manifest":manifest
                }))
                .unwrap(),
            );
        };
        if cold_catalog {
            select_deployment();
            // The prior reviewed launch used the same rows from the disk cache.
            write(&cache, MODELS);
        }
        let mut record = CutexSessionRecord::new(
            format!("cutex.{thread}"),
            Some(thread.clone()),
            current_host_name(),
            root.display().to_string(),
            Some("fixture".into()),
        )
        .unwrap();
        record.agent_enabled = true;
        record.registration_class = cutex::agent_bus::model::AgentRegistrationClass::Persistent;
        record.formal_agent_name = Some("fixture".into());
        record.profile = Some("fixture".into());
        record.permission_defaults = Some("danger-full-access".into());
        record.sandbox_mode = Some("danger-full-access".into());
        record.approval_policy = Some("never".into());
        record.runtime_generation = 1;
        if cold_catalog {
            record.reasoning_resolution = Some(cutex::profiles::reasoning::SessionEffort {
                requested_model: "gpt-5.6-sol".into(),
                resolved_model: None,
                resolution: cutex::profiles::reasoning::resolve(
                    Some("max"),
                    None,
                    None,
                    None,
                    None,
                )
                .unwrap(),
            });
        }
        record.explicit_launch = Some(ExplicitLaunchContract {
            version: 4,
            migration_action_id: None,
            native_id: thread,
            native_home: home.clone(),
            bundle_sha256: file_sha256(&manifest).unwrap(),
            bundle_manifest: manifest.clone(),
        });
        let id =
            cutex::role_revision::CutexSessionId::new(record.cutex_session_id.clone()).unwrap();
        let path = cutex::session::store::cutex_sessions_path().unwrap();
        cutex::session::store::with_locked_session_rows(&path, |rows| {
            rows.insert_session(id.as_str(), record);
            rows.commit().map(drop)
        })
        .unwrap();

        let provider = AgentManagementProvider::open_default().unwrap();
        let mut review = provider.review_stock_runtime(&path, &id, false).unwrap();
        review.subject.runtime_generation = 0;
        let prior = StockRuntimeReceipt {
            action_id: AgentActionId::new("fixture-owner-start").unwrap(),
            review,
            stage: StockRuntimeStage::Ready,
            claim_id: "fixture-claim".into(),
            runtime_agent_id: "fixture-previous-runtime".into(),
            expected_generation: 1,
            launch_cwd: None,
            binding: None,
            publication: None,
            error: None,
            updated_at: chrono::Utc::now().to_rfc3339(),
        };
        let mut sessions = cutex::session::store::load_cutex_session_store().unwrap();
        sessions.explicit_launch_receipts.insert(
            prior.action_id.to_string(),
            ExplicitLaunchActionReceipt::Runtime(prior),
        );
        cutex::session::store::save_cutex_session_store(&sessions).unwrap();
        if cold_catalog {
            std::fs::remove_file(cache).unwrap();
        }
        if cold_context {
            write(&home.join("test-context-probe"), b"cold context");
            select_deployment();
        }
        if cold_catalog || cold_context {
            write(&home.join("probe-release"), b"release retention");
        }
        Self {
            root,
            home,
            path,
            id,
        }
    }
}

#[cfg(any(target_os = "linux", windows))]
fn stock_probe_allows_owner_input(name: &str, case: StockProbeCase) {
    use cutex::agent_management::{
        AgentActionId, AgentManagementProvider, StockPublication, StockRuntimeExecutor,
        StockRuntimeReceipt,
    };
    use cutex::launch::{command::LaunchCommand, stock::StockBundle, thread_retention};
    use cutex::session::model::{CutexAppServerRuntimeBinding, CutexSessionRecord};
    use std::time::{Duration, Instant};

    if test_runs_in_private_home(name) {
        return;
    }
    let replace_deployment = matches!(case, StockProbeCase::ReplaceDeployment);
    let StockFenceFixture {
        root,
        home,
        path,
        id,
    } = StockFenceFixture::seed(case);
    let native =
        crate::cli_app::asks_runtime::disposal_dispatch_tests::NativeProbe::connect(&root, false);
    let target = id.as_str().to_owned();

    struct ProbeExecutor(crate::cli_app::stock_lifecycle::StockExecutor);
    impl StockRuntimeExecutor for ProbeExecutor {
        fn publication(
            &mut self,
            receipt: &StockRuntimeReceipt,
        ) -> anyhow::Result<StockPublication> {
            self.0.publication(receipt)
        }
        fn published_owner_absent(&mut self, _: &StockRuntimeReceipt) -> anyhow::Result<bool> {
            panic!("new claim has no previous owner")
        }
        fn stop(&mut self, _: &CutexSessionRecord) -> anyhow::Result<()> {
            panic!("start does not stop a runtime")
        }
        fn spawn(
            &mut self,
            _: &CutexSessionRecord,
            bundle: &StockBundle,
            receipt: &StockRuntimeReceipt,
        ) -> anyhow::Result<CutexAppServerRuntimeBinding> {
            thread_retention::apply(
                LaunchCommand::new("native"),
                bundle,
                &receipt.review.contract.native_home,
            )?;
            anyhow::bail!("fixture reached end of capability probe")
        }
        fn connect(
            &mut self,
            _: &CutexSessionRecord,
            _: &StockRuntimeReceipt,
        ) -> anyhow::Result<()> {
            panic!("probe fixture does not start a child")
        }
        fn cleanup_owned(&mut self) -> anyhow::Result<()> {
            self.0.cleanup_owned()
        }
        fn retain_owner(&mut self) {
            panic!("probe fixture has no child")
        }
    }
    let startup = std::thread::spawn(move || {
        let provider = AgentManagementProvider::open_default().unwrap();
        let action = AgentActionId::new("asks-wake:fixture:cold-capability").unwrap();
        let result = if matches!(case, StockProbeCase::PackageCatalog) {
            provider
                .review_runtime_package_upgrade(&path, &id)
                .map(drop)
        } else {
            provider
                .execute_reviewed_relaunch(
                    &path,
                    &id,
                    "fixture-requester",
                    &action,
                    &mut ProbeExecutor(Default::default()),
                )
                .map(drop)
        };
        (std::thread::current().id(), result)
    });
    let probe = match case {
        StockProbeCase::Retention => "probe",
        StockProbeCase::Catalog
        | StockProbeCase::ReplaceDeployment
        | StockProbeCase::PackageCatalog => "catalog",
        StockProbeCase::ModelContext => "context",
    };
    let entered_path = home.join(format!("{probe}-entered"));
    let deadline = Instant::now() + Duration::from_secs(5);
    while !entered_path.exists() && !startup.is_finished() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    let entered = entered_path.exists();
    let entered_at = Instant::now();
    let session = &native.record.cutex_session_id;
    let owner_result = entered.then(|| {
        submit_v2_with_repository(
            auto_command(session, "owner-during-cold-probe"),
            user_input_repository().unwrap(),
            |_, _| Some(None),
            no_history,
            send_user_input_native_request,
            no_flush,
        )
    });
    let probe_running = !startup.is_finished();
    let native_submits = native.submits.load(std::sync::atomic::Ordering::SeqCst);
    // Give the before/after snapshots the same cold-probe window.
    std::thread::sleep(Duration::from_millis(1200).saturating_sub(entered_at.elapsed()));
    let replacement_fence = (replace_deployment && entered).then(hold_host_fence);
    cutex::config::atomic::write_private_bytes_atomic(
        &home.join(format!("{probe}-release")),
        b"release",
    )
    .unwrap();
    if let Some((release, holder)) = replacement_fence {
        // Wait until the subprocess was read and the launch reached the
        // authority acquire. Replace the manifest with the same bytes so
        // the evidence must reject the changed file identity.
        let thread = format!("{:?}", startup.thread().id());
        let deadline = Instant::now() + Duration::from_secs(5);
        let waited = loop {
            let usage = cutex::platform::lock_accounting::snapshot();
            if usage["active"].as_array().unwrap().iter().any(|sample| {
                sample["lock"] == "authority"
                    && sample["thread"] == thread
                    && sample["phase"] == "waiting"
            }) {
                break true;
            }
            if startup.is_finished() || Instant::now() >= deadline {
                break false;
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        let manifest = home.join("bundle.json");
        let original = std::fs::read(&manifest).unwrap();
        cutex::config::atomic::write_private_bytes_atomic(&manifest, &original).unwrap();
        release.send(()).unwrap();
        holder.join().unwrap();
        assert!(
            waited,
            "catalog preparation finished before the manifest changed"
        );
    }
    let (thread, launch_result) = startup.join().unwrap();
    let usage = cutex::platform::lock_accounting::snapshot();
    let max_hold = usage["recent"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|sample| sample["lock"] == "authority" && sample["thread"] == format!("{thread:?}"))
        .filter_map(|sample| sample["holdNs"].as_u64())
        .max()
        .expect("startup authority lock sampled");
    eprintln!(
        "cold stock {probe}: max startup authority hold {} us, native submits {native_submits}",
        max_hold / 1000
    );
    let failure = launch_result.unwrap_err();
    let expected_error = if replace_deployment {
        let store = cutex::session::store::load_cutex_session_store().unwrap();
        assert!(store.sessions[&target].app_server_launch_claim_id.is_none());
        assert!(!store
            .explicit_launch_receipts
            .contains_key("asks-wake:fixture:cold-capability"));
        "stock native catalog deployment changed"
    } else if matches!(case, StockProbeCase::PackageCatalog) {
        "agent already uses the selected runtime package"
    } else {
        "fixture reached end of capability probe"
    };
    assert!(
        format!("{failure:#}").contains(expected_error),
        "{failure:#}"
    );
    assert!(
        entered && probe_running,
        "owner submit overlapped the blocked capability subprocess"
    );
    let result = owner_result.unwrap().unwrap();
    assert_eq!(
        (
            result.disposition,
            result.queued_reason,
            result.app_server_accepted
        ),
        (UserInputDisposition::Started, None, true)
    );
    assert_eq!(native_submits, 1);
}

#[cfg(target_os = "linux")]
#[test]
fn gated_stock_child_is_reaped_when_fence_reacquire_expires() {
    use cutex::agent_management::{
        AgentActionId, AgentManagementProvider, ExplicitLaunchActionReceipt, StockPublication,
        StockRuntimeExecutor, StockRuntimeReceipt, StockRuntimeStage,
    };
    use cutex::launch::{command::LaunchCommand, stock::StockBundle};
    use cutex::session::model::{
        CutexAppServerRuntimeBinding, CutexAppServerTransport, CutexSessionRecord,
    };
    use std::{
        sync::mpsc,
        time::{Duration, Instant},
    };

    const NAME: &str = "gated_stock_child_is_reaped_when_fence_reacquire_expires";
    if test_runs_in_private_home(NAME) {
        return;
    }
    let StockFenceFixture {
        root,
        home,
        path,
        id,
    } = StockFenceFixture::seed(StockProbeCase::Retention);
    struct GatedExecutor {
        stock: crate::cli_app::stock_lifecycle::StockExecutor,
        log: std::path::PathBuf,
        staged: mpsc::SyncSender<u32>,
        allow_return: mpsc::Receiver<()>,
    }
    impl StockRuntimeExecutor for GatedExecutor {
        fn publication(
            &mut self,
            receipt: &StockRuntimeReceipt,
        ) -> anyhow::Result<StockPublication> {
            self.stock.publication(receipt)
        }
        fn published_owner_absent(&mut self, _: &StockRuntimeReceipt) -> anyhow::Result<bool> {
            panic!("new claim has no previous owner")
        }
        fn stop(&mut self, _: &CutexSessionRecord) -> anyhow::Result<()> {
            panic!("start does not stop a runtime")
        }
        fn spawn(
            &mut self,
            record: &CutexSessionRecord,
            bundle: &StockBundle,
            receipt: &StockRuntimeReceipt,
        ) -> anyhow::Result<CutexAppServerRuntimeBinding> {
            let launch = LaunchCommand::new(bundle.executable.path.to_str().unwrap())
                .arg("--run-gated-fixture")
                .env(
                    "CODEX_HOME",
                    receipt.review.contract.native_home.to_str().unwrap(),
                )
                .env("PATH", "/usr/bin:/bin");
            let pid = self
                .stock
                .stage_owned_child(&launch, &record.cwd, &self.log, None)?;
            self.staged.send(pid)?;
            self.allow_return.recv_timeout(Duration::from_secs(18))?;
            // This endpoint is never opened. The real child stays behind the
            // production gate, regardless of the length of the fixture home.
            Ok(CutexAppServerRuntimeBinding {
                transport: CutexAppServerTransport::UnixSocket,
                endpoint: format!("unix://{}/app.sock", record.cwd),
                pid,
                runtime_dir: record.cwd.clone(),
                launched_profile: None,
                launched_profile_id: None,
                launch_profile_source: None,
                linux_scope: false,
                auth_token_path: None,
                diagnostic_journal_path: self.log.display().to_string(),
                schema_version: "fixture".into(),
                schema_sha256: bundle.schema.sha256.as_str().into(),
                started_at: cutex::platform::process::process_started_at(pid)?.to_rfc3339(),
            })
        }
        fn connect(
            &mut self,
            _: &CutexSessionRecord,
            _: &StockRuntimeReceipt,
        ) -> anyhow::Result<()> {
            panic!("the gate must not open after fence reacquire expires")
        }
        fn cleanup_owned(&mut self) -> anyhow::Result<()> {
            self.stock.cleanup_owned()
        }
        fn retain_owner(&mut self) {
            panic!("no child is published")
        }
    }
    let (staged, stage) = mpsc::sync_channel(1);
    let (allow, allow_return) = mpsc::channel();
    let (done, outcome) = mpsc::sync_channel(1);
    let action = AgentActionId::new("asks-wake:fixture:gated-reacquire").unwrap();
    let startup_path = path.clone();
    let startup_id = id.clone();
    let startup_action = action.clone();
    let startup = std::thread::spawn(move || {
        let lane =
            cutex::management::v2::user_input::session_input_lock(startup_id.as_str()).unwrap();
        let _lane = lane.reserve().unwrap();
        let provider = AgentManagementProvider::open_default().unwrap();
        let mut executor = GatedExecutor {
            stock: Default::default(),
            log: root.join("gated.stderr"),
            staged,
            allow_return,
        };
        let result = provider.execute_reviewed_relaunch(
            &startup_path,
            &startup_id,
            "fixture-requester",
            &startup_action,
            &mut executor,
        );
        done.send(result).unwrap();
    });
    let pid = stage
        .recv_timeout(Duration::from_secs(5))
        .expect("owned child reaches the closed gate");
    assert!(cutex::platform::process::process_is_running(pid));
    let (release, holder) = hold_host_fence();
    let started = Instant::now();
    allow.send(()).unwrap();
    // The production reacquire budget is 10 seconds. The start must return
    // Deferred and reap its child while the other thread still owns the fence.
    let result = outcome.recv_timeout(Duration::from_secs(14));
    let still_running = cutex::platform::process::process_is_running(pid);
    release.send(()).unwrap();
    holder.join().unwrap();
    startup.join().unwrap();
    let error = result
        .expect("lane holder must not block on the authority fence")
        .unwrap_err();
    assert!(
        cutex::asks::pause_admission::is_deferred(&error),
        "{error:#}"
    );
    assert!(!still_running, "unpublished owned child was not reaped");
    assert!(
        !home.join("gate-executed").exists(),
        "unpublished child executed native code"
    );
    let sessions = cutex::session::store::load_cutex_session_store().unwrap();
    let record = &sessions.sessions[id.as_str()];
    let ExplicitLaunchActionReceipt::Runtime(receipt) =
        &sessions.explicit_launch_receipts[action.as_str()]
    else {
        panic!("expected held launch receipt")
    };
    assert_eq!(receipt.stage, StockRuntimeStage::Claimed);
    assert_eq!(
        record.app_server_launch_claim_id.as_deref(),
        Some(receipt.claim_id.as_str())
    );
    assert_eq!(record.runtime_generation, 1);
    assert!(
        receipt.binding.is_none()
            && record.app_server_runtime.is_none()
            && record.runtime_pid.is_none()
    );
    crate::cli_app::stock_publication::lease(&receipt.claim_id, receipt.publication.as_ref())
        .expect("cleanup leaves the exact publication lease available");
    eprintln!(
        "gated stock child cleaned after {:?} of bounded lane reacquire",
        started.elapsed()
    );
}

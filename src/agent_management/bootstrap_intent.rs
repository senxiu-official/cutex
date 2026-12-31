//! One-action Human bundle selection, separate from Director create authority.
//! This is not a bearer credential and never grants a project role.
use super::*;
use crate::launch::stock::{StockBundle, StockConfiguration};
use crate::profiles::native_models::{PreparedStockCatalog, StockCatalogRead};
use crate::role_revision::{CutexSessionId, Sha256};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[cfg(feature = "stock-launch-test-hook")]
pub fn bootstrap_test_fault(variable: &str, action: &AgentActionId) -> bool {
    let Ok(private) = crate::config::env::var("CUTEX_TEST_PRIVATE_HOME") else {
        return false;
    };
    let path = std::path::Path::new(&private);
    path.is_absolute()
        && std::env::var("HOME").as_deref() == Ok(private.as_str())
        && path.join(".cutex-test-private-home").is_file()
        && crate::config::env::var(variable).as_deref() == Ok(action.as_str())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BootstrapAdoptionReceipt {
    pub intent_sha256: Sha256,
    pub native_id: String,
    pub cutex_session_id: CutexSessionId,
    pub revision: u64,
}

/// Only the authorized provider create path can construct this borrowed permit.
/// No deserializer, public constructor, root credential or model authority.
pub struct BootstrapExecutionPermit<'a> {
    pub(super) provider: &'a AgentManagementProvider,
    pub(super) intent: &'a BootstrapIntentReview,
}

impl BootstrapExecutionPermit<'_> {
    pub fn review(&self) -> &BootstrapIntentReview {
        self.intent
    }

    pub fn adopt(&self, path: &std::path::Path, native: &str) -> anyhow::Result<CutexSessionId> {
        let _runtime_reference = crate::runtime::reference_guard::acquire_shared()?;
        use crate::session::service::*;
        use crate::session::store::*;
        prepare_session_store_for_adoption(path, true, self.provider)?;
        let prepared = self.provider.prepare_bootstrap_catalog(self.intent.spec()?)?;
        let catalog = StockCatalogRead::Locked(prepared.as_ref());
        self.intent.validate_evidence(catalog)?;
        self.intent
            .validate_authority(&self.provider.store().snapshot()?)?;
        // The intent's Director is an authority witness, not necessarily the
        // action actor (operators can create too). Use the original action seed.
        let creator = self.provider.store().snapshot()?.actions
            .get(&self.intent.request.action_id).and_then(|action| action.created_by.clone());
        let spec = self.intent.spec()?;
        let digest = super::store::request_sha256(self.intent)?;
        let key = format!("bootstrap-adopt:{}", digest.as_str());
        let contract = ExplicitLaunchContract {
            version: 2,
            migration_action_id: None,
            native_id: native.to_owned(),
            native_home: self.intent.native_home.clone(),
            bundle_manifest: self.intent.bundle_manifest.clone(),
            bundle_sha256: self.intent.bundle_sha256.clone(),
        };
        contract.validate()?;
        let temp_root_id = crate::management::v2::storage_directories::temp_root_for_adoption()?;
        with_locked_session_store(path, |sessions| {
            if let Some(prior) = crate::session::receipt_retention::explicit_launch_receipt(sessions, &key)? {
                let ExplicitLaunchActionReceipt::Bootstrap(prior) = prior else {
                    anyhow::bail!("bootstrap adoption action conflict")
                };
                // Replay is keyed by the native thread id; the owner may have
                // fixed the name/profile/cwd before retrying.
                anyhow::ensure!(prior.native_id == native, "bootstrap adoption replay conflict");
                let record = sessions
                    .sessions
                    .get(prior.cutex_session_id.as_str())
                    .ok_or_else(|| anyhow::anyhow!("bootstrap adopted identity missing"))?;
                anyhow::ensure!(
                    record.codex_session_id.as_deref() == Some(native)
                        && !crate::agent_management::agent_execution_blocked(&record)
                        && record.agent_enabled,
                    "bootstrap adopted binding changed"
                );
                return Ok(prior.cutex_session_id.clone());
            }
            anyhow::ensure!(
                !sessions
                    .sessions
                    .values()
                    .any(|s| s.codex_session_id.as_deref() == Some(native)),
                "bootstrap native identity already mapped without same-action receipt"
            );
            // This permit already pins the reviewed v2 home. Applying the
            // managed defaults must not adopt a second home from the current
            // default deployment and then overwrite the resulting v4 pin.
            let (session_key, _) = set_adoption_defaults(
                sessions,
                native,
                CutexSessionEnsureSeed {
                    host_id: crate::platform::host::current_host_name(),
                    cwd: spec.cwd.clone(),
                    profile: spec.profile.clone(),
                },
                &CutexSessionAdoptOptions {
                    display_name: Some(&spec.name),
                    managed_cwd: Some(spec.cwd.clone()),
                    groups: spec.groups.clone(),
                    expose_to_im: spec.expose_to_im,
                    pin: spec.pin,
                    model_defaults: Some(spec.model.clone()),
                    reasoning_defaults: Some(spec.reasoning.clone()),
                },
            )?;
            let adopted = finish_adoption(sessions, native, session_key)?;
            let record = sessions
                .sessions
                .get_mut(&adopted.key)
                .ok_or_else(|| anyhow::anyhow!("bootstrap adoption missing"))?;
            record.stamp_created_by_at_creation(creator.as_ref())?;
            record.memory_injection = spec.memory_injection;
            record.runtime_temp_root_id = temp_root_id;
            record.formal_agent_name = Some(spec.name.clone());
            // Existing Bus routing metadata, explicitly included in review;
            // this is not Cutex Project membership or an identity inference.
            record.agent_groups = self.intent.runtime_groups.clone();
            record.profile = spec.profile.clone();
            record.runtime_backend = crate::session::model::CutexSessionRuntimeBackend::Host;
            record.permission_defaults = Some(spec.permissions.clone());
            record.approval_policy = Some(spec.approval_policy.clone());
            record.sandbox_mode = Some(spec.sandbox_mode.clone());
            record.model_defaults = Some(spec.model.clone());
            record.reasoning_defaults = Some(spec.reasoning.clone());
            record.explicit_launch = Some(contract.clone());
            let id = CutexSessionId::new(adopted.key)
                .map_err(|_| anyhow::anyhow!("invalid adopted durable ID"))?;
            let receipt = BootstrapAdoptionReceipt {
                intent_sha256: digest,
                native_id: native.to_owned(),
                cutex_session_id: id.clone(),
                revision: record.revision,
            };
            crate::launch::stock::validate_native_with_catalog(
                &sessions.sessions[id.as_str()],
                sessions,
                &contract,
                catalog,
            )?;
            sessions
                .explicit_launch_receipts
                .insert(key, ExplicitLaunchActionReceipt::Bootstrap(receipt));
            save_locked_session_store(path, sessions)?;
            Ok(id)
        })
    }

    pub fn online(
        &self,
        path: &std::path::Path,
        id: &CutexSessionId,
        runtime: &mut dyn StockRuntimeExecutor,
    ) -> anyhow::Result<StockRuntimeReceipt> {
        let _runtime_reference = crate::runtime::reference_guard::acquire_shared()?;
        let prepared = self.provider.prepare_bootstrap_catalog(self.intent.spec()?)?;
        let catalog = StockCatalogRead::Locked(prepared.as_ref());
        self.intent.validate_evidence(catalog)?;
        self.intent
            .validate_authority(&self.provider.store().snapshot()?)?;
        let action = AgentActionId::new(format!(
            "bootstrap-runtime:{}",
            super::store::request_sha256(self.intent)?.as_str()
        ))?;
        let sessions = crate::session::store::load_cutex_session_store_from_path(path)?;
        let intent_digest = super::store::request_sha256(self.intent)?;
        let Some(ExplicitLaunchActionReceipt::Bootstrap(adopted)) =
            crate::session::receipt_retention::explicit_launch_receipt(
                &sessions,
                &format!("bootstrap-adopt:{}", intent_digest.as_str()),
            )?
        else {
            anyhow::bail!("bootstrap adoption receipt missing; no launch permitted")
        };
        let record = sessions
            .sessions
            .get(id.as_str())
            .ok_or_else(|| anyhow::anyhow!("bootstrap adopted record missing"))?;
        anyhow::ensure!(
            adopted.intent_sha256 == intent_digest
                && &adopted.cutex_session_id == id
                && record.codex_session_id.as_deref() == Some(adopted.native_id.as_str())
                && record
                    .explicit_launch
                    .as_ref()
                    .is_some_and(|contract| contract.native_id == adopted.native_id
                        && contract.version == 2
                        && contract.native_home == self.intent.native_home
                        && contract.bundle_manifest == self.intent.bundle_manifest
                        && contract.bundle_sha256 == self.intent.bundle_sha256),
            "bootstrap adoption/intent binding changed; no launch permitted"
        );
        let review = match crate::session::receipt_retention::explicit_launch_receipt(&sessions, action.as_str())? {
            Some(ExplicitLaunchActionReceipt::Runtime(prior)) => {
                anyhow::ensure!(
                    &prior.review.subject.cutex_session_id == id
                        && prior.review.configuration == self.intent.configuration
                        && prior.review.job_mcp == self.intent.job_mcp,
                    "bootstrap runtime receipt conflict"
                );
                prior.review.clone()
            }
            Some(_) => anyhow::bail!("bootstrap runtime action conflict"),
            None => {
                let mut review = self
                    .provider
                    .review_stock_runtime_locked(path, id, false)?;
                review.job_mcp = self.intent.job_mcp.clone();
                review
            }
        };
        anyhow::ensure!(
            review.configuration == self.intent.configuration,
            "bootstrap runtime configuration changed"
        );
        let reconnect = matches!(
            sessions.explicit_launch_receipts.get(action.as_str()),
            Some(ExplicitLaunchActionReceipt::Runtime(prior))
                if prior.stage == StockRuntimeStage::Ready
        );
        let receipt = self
            .provider
            .execute_stock_runtime_locked(path, &action, &review, runtime)?;
        if reconnect {
            // Receipt replay is immutable, but a new Cutex process must attach
            // its connection to the SAME still-current owner. No spawn/stop or
            // new generation is permitted by this recovery step.
            let fence = || -> anyhow::Result<crate::session::model::CutexSessionRecord> {
                let current = crate::session::store::load_cutex_session_store_from_path(path)?
                    .sessions
                    .remove(id.as_str())
                    .ok_or_else(|| anyhow::anyhow!("captured successor missing"))?;
                anyhow::ensure!(
                    !crate::agent_management::agent_execution_blocked(&current)
                        && current.agent_enabled
                        && current.app_server_launch_claim_id.is_none()
                        && current.app_server_runtime == receipt.binding
                        && current.runtime_pid == receipt.binding.as_ref().map(|b| b.pid)
                        && current.runtime_generation == receipt.expected_generation
                        && current.current_runtime_agent_id.as_deref()
                            == Some(&receipt.runtime_agent_id)
                        && current.codex_session_id.as_deref()
                            == Some(review.contract.native_id.as_str()),
                    "captured successor occurrence changed; no reconnect"
                );
                Ok(current)
            };
            runtime.connect(&fence()?, &receipt)?;
            runtime.retain_owner();
            fence()?;
        }
        Ok(receipt)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BootstrapIntentReview {
    pub version: u32,
    pub request: AgentManagementRequest,
    pub director: CutexSessionId,
    pub authority_sha256: Sha256,
    pub store_revision: u64,
    pub native_home: PathBuf,
    pub bundle_manifest: PathBuf,
    pub bundle_sha256: Sha256,
    pub configuration: StockConfiguration,
    pub runtime_groups: Vec<String>,
    pub expires_at_unix: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_mcp: Option<crate::launch::job_mcp::ReviewedJobMcp>,
}

impl BootstrapIntentReview {
    pub(crate) fn spec(&self) -> anyhow::Result<&ManagedAgentSpec> {
        anyhow::ensure!(
            matches!(self.version, 1 | 2),
            "unsupported bootstrap intent version"
        );
        // Structural only: a recorded legacy `director_rotate` intent must
        // still load (r219: decode-only); execution refuses it separately.
        self.request.validate_recorded()?;
        if self.version == 1 {
            anyhow::ensure!(
                matches!(
                    &self.request.operation,
                    AgentOperation::Create {
                        start_mode: AgentStartMode::BootstrapOnly,
                        frozen_message: None,
                        ..
                    }
                ),
                "version1 supports neutral Create only"
            );
        }
        let spec = self.request.operation.bootstrap_spec().ok_or_else(|| {
            anyhow::anyhow!("reviewed bootstrap requires create/replace")
        })?;
        let intent = self
            .request
            .operation
            .bootstrap_intent()
            .ok_or_else(|| anyhow::anyhow!("reviewed bootstrap intent reference missing"))?;
        anyhow::ensure!(
            intent == &self.request.action_id,
            "bootstrap requires exact intent reference"
        );
        anyhow::ensure!(
            self.request.project_id.is_some(),
            "bootstrap requires exact project"
        );
        Ok(spec)
    }

    pub(crate) fn validate_evidence(&self, catalog: StockCatalogRead<'_>) -> anyhow::Result<()> {
        let spec = self.spec()?;
        anyhow::ensure!(
            self.runtime_groups
                == crate::agent_bus::groups::normalize_registered_agent_groups(
                    spec.groups.clone(),
                    None,
                    &spec.cwd
                ),
            "bootstrap reviewed runtime groups changed"
        );
        anyhow::ensure!(
            crate::config::paths::host_codex_home_dir()?.canonicalize()? == self.native_home,
            "bootstrap home is not authoritative native home"
        );
        self.configuration.validate_auth_home(&self.native_home)?;
        self.configuration
            .validate_job_requirement(self.job_mcp.is_some())?;
        let bundle = StockBundle::load_references(
            &self.native_home,
            &self.bundle_manifest,
            &self.bundle_sha256,
        )?;
        if let Some(job) = &self.job_mcp {
            job.validate(&bundle)?;
        }
        anyhow::ensure!(
            bundle.soon_ingress(),
            "bootstrap requires a compatible local runtime bundle"
        );
        anyhow::ensure!(
            crate::launch::stock::bootstrap_configuration_with_catalog(spec, catalog)? == self.configuration,
            "bootstrap reviewed configuration changed"
        );
        Ok(())
    }

    pub(crate) fn validate_authority(&self, state: &AgentManagementSnapshot) -> anyhow::Result<()> {
        let project = self
            .request
            .project_id
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("bootstrap project missing"))?;
        let authority = state
            .projects
            .get(project)
            .ok_or_else(|| anyhow::anyhow!("bootstrap project missing"))?;
        anyhow::ensure!(
            authority.authorized_director_session == self.director
                && super::store::request_sha256(authority)? == self.authority_sha256,
            "bootstrap project authority changed"
        );
        Ok(())
    }
}

impl AgentManagementProvider {
    pub(crate) fn prepare_bootstrap_catalog(&self, spec: &ManagedAgentSpec) -> anyhow::Result<Option<PreparedStockCatalog>> {
        self.prepare_stock_probes(
            |catalog| crate::launch::stock::bootstrap_configuration_with_catalog(spec, catalog).map(drop),
            || Ok(true),
        )
    }

    pub(crate) fn authorize_bootstrap_intent(
        &self,
        review: &BootstrapIntentReview,
    ) -> anyhow::Result<BootstrapIntentReview> {
        let _runtime_reference = crate::runtime::reference_guard::acquire_shared()?;
        let _locks = self.entry_locks(None, true, "bootstrap authorization")?.register(self.store());
        let state = self.store().snapshot()?;
        if let Some(prior) = state.bootstrap_intents.get(&review.request.action_id) {
            anyhow::ensure!(prior == review, "bootstrap intent action conflict");
            return Ok(prior.clone());
        }
        // A new intent gets the full request checks (r219: refuses `director_rotate`).
        review.request.validate()?;
        let prepared = self.prepare_bootstrap_catalog(review.spec()?)?;
        review.validate_evidence(StockCatalogRead::Locked(prepared.as_ref()))?;
        review.validate_authority(&state)?;
        anyhow::ensure!(
            review.expires_at_unix > chrono::Utc::now().timestamp(),
            "bootstrap intent expired"
        );
        anyhow::ensure!(
            state.store_revision == review.store_revision,
            "bootstrap intent review stale"
        );
        anyhow::ensure!(
            !state.actions.contains_key(&review.request.action_id),
            "bootstrap action already started"
        );
        self.store()
            .with_state(true, |mut current| {
                if current.store_revision != review.store_revision {
                    return Err(AgentManagementError::Conflict(
                        "bootstrap_intent_review_stale",
                    ));
                }
                current.schema = AgentManagementStoreSchema::V2;
                current
                    .bootstrap_intents
                    .insert(review.request.action_id.clone(), review.clone());
                Ok((current, review.clone(), true))
            })
            .map_err(Into::into)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::paths;
    use crate::profiles::lifecycle::tests::TestHome;
    use crate::session::store::load_cutex_session_store_from_path;
    use serde_json::json;
    use std::fs;
    use std::path::Path;

    fn write_verified(path: &Path, bytes: &str) -> serde_json::Value {
        fs::write(path, bytes).unwrap();
        let path = path.canonicalize().unwrap();
        json!({"sha256": file_sha256(&path).unwrap(), "path": path})
    }

    #[test]
    fn reviewed_bootstrap_keeps_its_explicit_home_with_a_selected_deployment() {
        let home = TestHome::new();
        let host = crate::platform::host::current_host_name();
        let native_home = paths::host_codex_home_dir().unwrap();
        fs::create_dir_all(native_home.join("sessions")).unwrap();
        let native_home = native_home.canonicalize().unwrap();
        let native = uuid::Uuid::new_v4().to_string();
        fs::write(
            native_home.join("sessions").join(format!("rollout-2026-10-09T00-00-00-{native}.jsonl")),
            format!("{}\n", json!({"type":"session_meta", "payload":{"id": native}})),
        ).unwrap();
        let bundle = home.root().join("bundle");
        fs::create_dir(&bundle).unwrap();
        let companion = if cfg!(windows) { "codex-code-mode-host.exe" } else { "codex-code-mode-host" };
        let bundle_bytes = serde_json::to_vec(&json!({
            "version": 4, "upstream_commit": "fixture",
            "executable": write_verified(&bundle.join("codex-app-server"), "app server"),
            "code_mode_host": write_verified(&bundle.join(companion), "companion"),
            "facade": write_verified(&bundle.join("cutex-mcp"), "facade"),
            "schema": write_verified(&bundle.join("schema.json"), "{}"),
            "shared_config": write_verified(&native_home.join("config.toml"), "model = \"fixture\"\n"),
        })).unwrap();
        let manifest = bundle.join("bundle.json");
        fs::write(&manifest, bundle_bytes).unwrap();
        let manifest = manifest.canonicalize().unwrap();
        let default_dir = paths::runtime_dir().unwrap().join("light");
        fs::create_dir_all(&default_dir).unwrap();
        fs::write(default_dir.join("deployment.json"), serde_json::to_vec(&json!({
            "native_home": native_home,
            "bundle_manifest": bundle.join("unused-default.json"),
        })).unwrap()).unwrap();

        let account_id = uuid::Uuid::new_v4().to_string();
        fs::write(paths::accounts_path().unwrap(), serde_json::to_vec(&json!({
            "version": crate::profiles::model::STORE_VERSION,
            "active_account_id": null,
            "accounts": [{"id": account_id, "name": "fixture", "email": null, "plan_type": null, "last_used_at": null}],
        })).unwrap()).unwrap();
        let profile = crate::profiles::materialize::materialized_profiles_dir().unwrap().join(account_id);
        fs::create_dir_all(&profile).unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        fs::write(profile.join("config.toml"), format!(
            "model = \"fixture\"\nmodel_provider = \"fixture\"\n\
             [model_providers.fixture]\nname = \"fixture\"\nbase_url = \"http://{}\"\n\
             wire_api = \"responses\"\nrequires_openai_auth = false\nsupports_websockets = false\n",
            listener.local_addr().unwrap(),
        )).unwrap();
        let spec = ManagedAgentSpec {
            memory_injection: true,
            name: "Reviewed bootstrap".into(),
            cwd: home.root().to_string_lossy().into_owned(),
            profile: Some("fixture".into()),
            runtime_backend: "host".into(),
            model: "fixture".into(),
            reasoning: "medium".into(),
            permissions: "danger-full-access".into(),
            approval_policy: "never".into(),
            sandbox_mode: "danger-full-access".into(),
            groups: vec!["test".into()],
            expose_to_im: false,
            pin: false,
        };
        let configuration = crate::launch::stock::bootstrap_configuration_with_catalog(
            &spec, StockCatalogRead::Direct,
        ).unwrap();
        let groups = crate::agent_bus::groups::normalize_registered_agent_groups(
            spec.groups.clone(), None, &spec.cwd,
        );
        let provider = AgentManagementProvider::open(home.root().join("provider")).unwrap();
        let project_id = ProjectId::new("bootstrap-fixture").unwrap();
        let director = CutexSessionId::new("cutex.bootstrap-director").unwrap();
        let authority = ProjectAuthority {
            project_id: project_id.clone(),
            authorized_director_session: director.clone(),
            authority_epoch: 1,
            updated_at: super::super::store::now(),
        };
        provider.store().with_state(true, |mut state| {
            state.schema = AgentManagementStoreSchema::V2;
            state.projects.insert(project_id.clone(), authority.clone());
            Ok((state, (), true))
        }).unwrap();
        let action = AgentActionId::new("reviewed-bootstrap-fixture").unwrap();
        let review = BootstrapIntentReview {
            version: 2,
            request: AgentManagementRequest {
                schema: AgentManagementSchema::V1,
                action_id: action.clone(),
                project_id: Some(project_id),
                operation: AgentOperation::Create {
                    spec, bootstrap_intent: Some(action),
                    start_mode: AgentStartMode::BootstrapOnly, frozen_message: None,
                },
            },
            director,
            authority_sha256: super::super::store::request_sha256(&authority).unwrap(),
            store_revision: provider.store().snapshot().unwrap().store_revision,
            native_home,
            bundle_sha256: file_sha256(&manifest).unwrap(),
            bundle_manifest: manifest,
            configuration,
            runtime_groups: groups,
            expires_at_unix: chrono::Utc::now().timestamp() + 60,
            job_mcp: None,
        };
        let path = home.root().join("sessions.json");
        let id = {
            let _locks = provider.fence_locks("test reviewed adoption").unwrap().register(provider.store());
            let permit = BootstrapExecutionPermit { provider: &provider, intent: &review };
            let id = permit.adopt(&path, &native).unwrap();
            assert_eq!(permit.adopt(&path, &native).unwrap(), id);
            id
        };
        let sessions = load_cutex_session_store_from_path(&path).unwrap();
        let record = &sessions.sessions[id.as_str()];
        assert_eq!(record.host_id, host);
        let contract = record.explicit_launch.as_ref().unwrap();
        assert_eq!(contract.version, 2);
        assert_eq!(contract.native_home, review.native_home);
        assert!(!default_dir.join("agents").join(native).exists());
    }
}

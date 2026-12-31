//! Same-action stock execution journal. No implicit downgrade or new identity.
use super::*;
use super::runtime_package::zero_sha256;
use crate::launch::stock::{
    current_configuration, current_configuration_with_catalog, fresh_effort_resolution_with_catalog,
    validate_native_with_catalog, StockBundle, StockConfiguration,
};
use crate::management::control_plane::HumanManagementPrincipal;
use crate::profiles::native_models::{
    stock_catalog_boundary_error, PreparedStockCatalog, StockCatalogRead, StockCatalogRequired,
};
use crate::role_revision::CutexSessionId;
use crate::session::model::{CutexAppServerRuntimeBinding, CutexSessionRecord};
use crate::session::store::{
    load_cutex_session_store_from_path, session_record_at, with_locked_session_rows,
};
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StockRuntimeReview {
    #[serde(default, skip_serializing_if = "RuntimeReviewDigestVersion::is_legacy")]
    pub digest_version: RuntimeReviewDigestVersion,
    pub subject: ExplicitLaunchSubject,
    pub contract: ExplicitLaunchContract,
    pub configuration: StockConfiguration,
    pub restart: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_mcp: Option<crate::launch::job_mcp::ReviewedJobMcp>,
    #[serde(
        default,
        skip_serializing_if = "crate::launch::stock::CanonicalBytePolicy::is_default"
    )]
    pub receiver_canonical_byte_limit: crate::launch::stock::CanonicalBytePolicy,
}

/// Version 1 is the historical typed full-record serialization. Never upgrade
/// an incoming/persisted review at execution. Version 2 excludes only telemetry.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u8", into = "u8")]
pub enum RuntimeReviewDigestVersion {
    #[default]
    FullRecordV1,
    SemanticV2,
}
impl TryFrom<u8> for RuntimeReviewDigestVersion {
    type Error = &'static str;
    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::FullRecordV1),
            2 => Ok(Self::SemanticV2),
            _ => Err("unsupported runtime review digest version"),
        }
    }
}
impl From<RuntimeReviewDigestVersion> for u8 {
    fn from(value: RuntimeReviewDigestVersion) -> Self {
        match value {
            RuntimeReviewDigestVersion::FullRecordV1 => 1,
            RuntimeReviewDigestVersion::SemanticV2 => 2,
        }
    }
}
impl RuntimeReviewDigestVersion {
    fn is_legacy(&self) -> bool {
        *self == Self::FullRecordV1
    }
    pub(super) fn digest(
        &self,
        record: &CutexSessionRecord,
    ) -> anyhow::Result<crate::role_revision::Sha256> {
        match self {
            Self::FullRecordV1 => Ok(super::store::request_sha256(record)?),
            Self::SemanticV2 => {
                let mut value = serde_json::to_value(record)?;
                let object = value
                    .as_object_mut()
                    .expect("serialized session record object");
                object.remove("last_seen_at");
                object.remove("updated_at");
                Ok(super::store::request_sha256(&value)?)
            }
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StockRuntimeStage {
    Prepared,
    Claimed,
    Spawned,
    Ready,
    /// The launch's creator and child were proven gone and its claim was
    /// cleared automatically. Terminal: replaying the action fails clearly
    /// and a fresh start may proceed.
    Abandoned,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StockRuntimeReceipt {
    /// Actual launch cwd for this occurrence, independent of next-launch edits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launch_cwd: Option<String>,
    pub action_id: AgentActionId,
    pub review: StockRuntimeReview,
    pub stage: StockRuntimeStage,
    pub claim_id: String,
    pub runtime_agent_id: String,
    pub expected_generation: u64,
    pub binding: Option<CutexAppServerRuntimeBinding>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication: Option<StockPublication>,
    pub error: Option<String>,
    pub updated_at: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StockPublication {
    pub path: std::path::PathBuf,
    pub device: u64,
    pub inode: u64,
}

pub trait StockRuntimeExecutor {
    /// Reserve capacity before a stop or a new publication claim.
    fn try_reserve_startup(&mut self) -> Result<(), crate::app_server::startup::NativeStartupCapacity> {
        Ok(())
    }
    /// Hold the exact kernel lease through child publication. On replay, a busy,
    /// missing or replaced lease cannot establish absence and must reject.
    fn publication(&mut self, receipt: &StockRuntimeReceipt) -> anyhow::Result<StockPublication>;
    /// Exact published occurrence only; false means still alive. Unknowns reject.
    fn published_owner_absent(&mut self, receipt: &StockRuntimeReceipt) -> anyhow::Result<bool>;
    fn stop(&mut self, record: &CutexSessionRecord) -> anyhow::Result<()>;
    /// Stage an owned child behind its exec gate. The publication lease is
    /// held, but the host fence may be released. Only connect may release the gate.
    fn spawn(
        &mut self,
        record: &CutexSessionRecord,
        bundle: &StockBundle,
        receipt: &StockRuntimeReceipt,
    ) -> anyhow::Result<CutexAppServerRuntimeBinding>;
    fn connect(
        &mut self,
        record: &CutexSessionRecord,
        receipt: &StockRuntimeReceipt,
    ) -> anyhow::Result<()>;
    /// Must only stop the child created by this invocation, never another owner.
    fn cleanup_owned(&mut self) -> anyhow::Result<()>;
    /// Hold the claim's publication lease through readiness where the child
    /// does not inherit it (Windows), so a free lease proves that no creator
    /// will finish a Spawned launch (`clear_dead_launch_claim_with_creator`).
    /// A lease another creator holds refuses this one.
    fn hold_creator_lease(&mut self, _receipt: &StockRuntimeReceipt) -> anyhow::Result<()> {
        Ok(())
    }
    fn retain_owner(&mut self);
}

/// A fresh automatic-start hold. Owner runtime operations do not use this gate.
#[derive(Debug)]
pub struct AutomaticRuntimeStartPaused;
impl std::fmt::Display for AutomaticRuntimeStartPaused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("agent_paused: automatic runtime start deferred")
    }
}
impl std::error::Error for AutomaticRuntimeStartPaused {}

/// Automatic work must never undo an explicit owner stop. Owner Run bypasses
/// this automatic-only guard, just as it bypasses the automatic pause check.
#[derive(Debug)]
pub struct AutomaticRuntimeStartOwnerStopped;
impl std::fmt::Display for AutomaticRuntimeStartOwnerStopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ownerStopped: explicit online is required")
    }
}
impl std::error::Error for AutomaticRuntimeStartOwnerStopped {}

thread_local! {
    static AUTOMATIC_START: std::cell::RefCell<Option<(AgentManagementStore, CutexSessionId)>> = const { std::cell::RefCell::new(None) };
}

/// Recheck an automatic start after unlocked preparation and before writing
/// its runtime claim. An explicit owner start has no automatic context.
pub fn recheck_automatic_runtime_start(id: &str) -> anyhow::Result<()> {
    AUTOMATIC_START.with(|active| {
        let active = active.borrow();
        let Some((store, target)) = active.as_ref() else { return Ok(()) };
        anyhow::ensure!(target.as_str() == id, "automatic start target changed");
        require_stock_fence()?;
        automatic_start_unpaused(store, target)
    })
}

fn automatic_start_unpaused(store: &AgentManagementStore, id: &CutexSessionId) -> anyhow::Result<()> {
    let roster = store.directory_snapshot_shared()?;
    let asks = crate::asks::store::AskStore::open_default()?;
    asks.try_runtime_start_controls(id.as_str(), |state| {
        if state.owner_offline.contains(id.as_str()) {
            Err(AutomaticRuntimeStartOwnerStopped.into())
        } else if state.pauses.contains_key(id.as_str())
            || crate::asks::pause_admission::is_paused_in(state, &roster, id.as_str()) {
            Err(AutomaticRuntimeStartPaused.into())
        } else {
            Ok(())
        }
    })?.ok_or(crate::asks::pause_admission::Deferred)?
}

impl AgentManagementProvider {
    /// Trusted daemon automatic-wake entry only, never an HTTP parameter or
    /// an owner/maintenance restriction. Lifecycle adapters must recheck the
    /// pause state under authority after unlocked preparation and before they
    /// commit their launch claim. A held lifecycle lock defers without
    /// running the callback. Caller first owns the session lane and management
    /// lifecycle barrier, in the same order as owner online. Do not wrap the
    /// outer online function (which takes that barrier), or another provider
    /// entry recursively.
    pub fn with_automatic_runtime_start<T>(
        &self,
        id: &CutexSessionId,
        start: impl FnOnce() -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        let _runtime_reference = crate::runtime::reference_guard::acquire_shared()?;
        let _execution=super::provider::provider_execution_lock().try_lock()
            .map_err(|error|match error {
                std::sync::TryLockError::WouldBlock=>anyhow::Error::new(crate::asks::pause_admission::Deferred),
                std::sync::TryLockError::Poisoned(_)=>anyhow::anyhow!("stock execution lock unavailable"),
            })?;
        let Some(mutation)=self.store().try_lock_delivery_mutations()? else {
            return Err(crate::asks::pause_admission::Deferred.into());
        };
        // Register the fence for lifecycle effects that run after durable
        // intent. Each effect compares its claim again before publication.
        let _hold = super::host_hold::HostHold::enter(self.store(), Some(_execution), mutation);
        self.require_automatic_runtime_start_unpaused(id)?;
        let previous = AUTOMATIC_START.with(|active| active.replace(Some((self.store().clone(), id.clone()))));
        struct Restore(Option<(AgentManagementStore, CutexSessionId)>);
        impl Drop for Restore {
            fn drop(&mut self) {
                AUTOMATIC_START.with(|active| { active.replace(self.0.take()); });
            }
        }
        let _restore = Restore(previous);
        start()
    }

    /// Caller already owns this provider's mutation fence. This is a fresh
    /// read against that exact protected roster; never recursively call gate()
    /// (which would attempt to acquire the same fence again).
    fn require_automatic_runtime_start_unpaused(&self,id:&CutexSessionId)->anyhow::Result<()> {
        automatic_start_unpaused(self.store(), id)
    }

    pub fn review_stock_runtime(
        &self,
        path: &Path,
        id: &CutexSessionId,
        restart: bool,
    ) -> anyhow::Result<StockRuntimeReview> {
        let _runtime_reference = crate::runtime::reference_guard::acquire_shared()?;
        // r271.1: only tries the fence when the caller holds a lane.
        let _locks = self.fence_locks("runtime review")?.register(self.store());
        self.review_stock_runtime_locked(path, id, restart)
    }

    /// Caller holds the provider mutation lock.
    pub(crate) fn review_stock_runtime_locked(
        &self,
        path: &Path,
        id: &CutexSessionId,
        restart: bool,
    ) -> anyhow::Result<StockRuntimeReview> {
        let state = self.store().snapshot()?;
        let project = super::archive::runtime_guard(&state, id)
            .map_err(|e| anyhow::anyhow!("explicit stock runtime/project guard: {e}"))?;
        let sessions = load_cutex_session_store_from_path(path)?;
        let record = sessions
            .sessions
            .get(id.as_str())
            .ok_or_else(|| anyhow::anyhow!("stock durable record missing"))?;
        active(record, id)?;
        anyhow::ensure!(
            record.app_server_launch_claim_id.is_none(),
            "stock launch unresolved; replay original action"
        );
        if !restart {
            anyhow::ensure!(
                !crate::session::archive::record_has_runtime_claim(record),
                "stock start requires offline; explicitly review restart"
            );
        }
        let contract = record
            .explicit_launch
            .clone()
            .ok_or_else(|| anyhow::anyhow!("explicit stock activation required"))?;
        let prepared = self.prepare_stock_catalog(path, id, record)?;
        let sessions = if prepared.is_some() {
            stock_launch_evidence_at(path, record, None, false)?
        } else {
            sessions
        };
        let record = sessions.sessions.get(id.as_str()).ok_or_else(|| anyhow::anyhow!("stock durable record missing"))?;
        let catalog = StockCatalogRead::Locked(prepared.as_ref());
        let check = || -> anyhow::Result<_> {
            sanitize_shared_projection_marker(&contract)?;
            StockBundle::load(&contract)?;
            validate_native_with_catalog(record, &sessions, &contract, catalog)?;
            current_configuration_with_catalog(record, catalog)
        };
        let configuration = if super::host_hold::host_fence_registered() {
            self.prepare_stock_effect("stock runtime review", check, || {
                Ok(session_record_at(path, id.as_str())?.as_ref() == Some(record))
            })?
        } else {
            check()?
        };
        let formal_name = record
            .formal_agent_name
            .clone()
            .or_else(|| state.agents.get(id).map(|a| a.spec.name.clone()))
            .or_else(|| record.is_owned_session().then(|| crate::session::metadata::cutex_session_display_name(record)))
            .ok_or_else(|| anyhow::anyhow!("formal Agent name unavailable"))?;
        Ok(StockRuntimeReview {
            digest_version: RuntimeReviewDigestVersion::SemanticV2,
            subject: ExplicitLaunchSubject {
                cutex_session_id: id.clone(),
                formal_name,
                // Informational only: execute re-reads the record under its
                // locks instead of comparing digests.
                durable_sha256: zero_sha256()?,
                authority_sha256: zero_sha256()?,
                current_project_id: project,
                revision: record.revision,
                runtime_generation: record.runtime_generation,
            },
            contract,
            configuration,
            restart,
            job_mcp: None,
            receiver_canonical_byte_limit: Default::default(),
        })
    }

    pub fn execute_stock_runtime(
        &self,
        _principal: &HumanManagementPrincipal,
        path: &Path,
        action_id: &AgentActionId,
        review: &StockRuntimeReview,
        runtime: &mut dyn StockRuntimeExecutor,
    ) -> anyhow::Result<StockRuntimeReceipt> {
        crate::personal_assistants::lifecycle::preflight_runtime_start(review.subject.cutex_session_id.as_str())?;
        let _notice_actor = crate::agent_bus::operation_notices::ActorScope::enter(crate::agent_bus::operation_notices::Actor::Owner);
        let _runtime_reference = crate::runtime::reference_guard::acquire_shared()?;
        // r271 (051 §2): fence-first when the owner route opted in.
        let lane = super::fence_first::fence_first_session_lane(Some(review.subject.cutex_session_id.as_str()))?;
        let _locks = self.entry_locks(lane.as_deref(), true, "start")?.register(self.store());
        self.execute_stock_runtime_locked(path, action_id, review, runtime)
    }

    /// Caller holds execution then mutation locks. Only the root wrapper and
    /// sealed, provider-authorized bootstrap permit may enter this helper.
    pub(crate) fn execute_stock_runtime_locked(
        &self,
        path: &Path,
        action_id: &AgentActionId,
        review: &StockRuntimeReview,
        runtime: &mut dyn StockRuntimeExecutor,
    ) -> anyhow::Result<StockRuntimeReceipt> {
        self.execute_stock_runtime_inner(path, action_id, review, runtime, None, None, None)
    }

    /// Reviewed relaunch (owner approval 2026-10-14): an offline
    /// explicit-launch agent whose latest launch the owner reviewed and which
    /// ran Ready is started again for a delegation of its creator or its
    /// project's Director (`requester`; policy in `asks::wake::decide`). The
    /// launch reuses that receipt's review: the run is pinned to its exact
    /// contract and configuration (no fresh, broader review), rechecked here
    /// under the provider locks and again by every execution step. The new
    /// receipt's action id names the requester; the returned id is the
    /// owner's reviewed action it reused.
    pub fn execute_reviewed_relaunch(
        &self,
        path: &Path,
        id: &CutexSessionId,
        requester: &str,
        action_id: &AgentActionId,
        runtime: &mut dyn StockRuntimeExecutor,
    ) -> anyhow::Result<(StockRuntimeReceipt, AgentActionId)> {
        let _runtime_reference = crate::runtime::reference_guard::acquire_shared()?;
        // This entry is automatic provenance (unlike explicit owner Run and
        // maintenance). Reuse the exact provider guard across the fresh pause
        // check and every claim/spawn; never recursively take a pause fence.
        let _execution = super::provider::provider_execution_lock()
            .try_lock()
            .map_err(|error|match error {
                std::sync::TryLockError::WouldBlock=>anyhow::Error::new(crate::asks::pause_admission::Deferred),
                std::sync::TryLockError::Poisoned(_)=>anyhow::anyhow!("stock execution lock unavailable"),
            })?;
        let Some(mutation)=self.store().try_lock_delivery_mutations()? else {
            return Err(crate::asks::pause_admission::Deferred.into());
        };
        // The provider stages the gated child and waits for readiness outside
        // the fence, then revalidates the claim before each publication.
        let _hold = super::host_hold::HostHold::enter(self.store(), Some(_execution), mutation);
        self.require_automatic_runtime_start_unpaused(id)?;
        let sessions = load_cutex_session_store_from_path(path)?;
        let record = sessions
            .sessions
            .get(id.as_str())
            .ok_or_else(|| anyhow::anyhow!("stock durable record missing"))?;
        anyhow::ensure!(
            !crate::session::archive::record_has_runtime_claim(record),
            "reviewed relaunch requires an offline runtime"
        );
        let prepared = self.prepare_stock_catalog(path, id, record)?;
        let sessions = if prepared.is_some() {
            self.require_automatic_runtime_start_unpaused(id)?;
            stock_launch_evidence_at(path, record, None, true)?
        } else {
            sessions
        };
        let record = sessions.sessions.get(id.as_str()).ok_or_else(|| anyhow::anyhow!("stock durable record missing"))?;
        let catalog = StockCatalogRead::Locked(prepared.as_ref());
        let configuration = match current_configuration_with_catalog(record, catalog) {
            Err(error) if stock_catalog_boundary_error(&error) => return Err(error),
            configuration => configuration,
        };
        let prior = reviewed_relaunch_receipt_with(&sessions, record, |_| configuration).ok_or_else(|| {
            anyhow::Error::new(crate::schedules::runtime::RuntimeOnlineFailure::OwnerReviewRequired).context(format!(
                "no reviewed launch of {} matches its current configuration; the owner has to start it",
                id.as_str()
            ))
        })?;
        let mut review = prior.review.clone();
        review.restart = false;
        // Name the owner's original action, also for a relaunch on a relaunch.
        let reviewed_action = original_owner_reviewed_action(&sessions, prior).clone();
        eprintln!(
            "agent-management: reviewed relaunch of {} for {requester} (action {}) on the owner's reviewed action {}",
            id.as_str(),
            action_id.as_str(),
            reviewed_action.as_str()
        );
        let pinned = review.clone();
        let receipt =
            self.execute_stock_runtime_inner(path, action_id, &review, runtime, None, Some(&pinned), Some(catalog))?;
        Ok((receipt, reviewed_action))
    }

    #[cfg(target_os = "linux")]
    pub(super) fn execute_stock_runtime_maintenance_locked(
        &self,
        path: &Path,
        action_id: &AgentActionId,
        review: &StockRuntimeReview,
        runtime: &mut dyn StockRuntimeExecutor,
        permit: &super::migration::MaintenancePermit<'_>,
    ) -> anyhow::Result<StockRuntimeReceipt> {
        self.execute_stock_runtime_inner(path, action_id, review, runtime, Some(permit), None, None)
    }

    /// Resolve only the subprocess the locked configuration read actually
    /// needs. Releasing the fence never borrows a session-store transaction
    /// or a profile lock. The caller rereads the store before preparing/using
    /// a receipt and every later catalog read verifies its deployment.
    pub(super) fn prepare_stock_catalog(
        &self,
        path: &Path,
        id: &CutexSessionId,
        record: &CutexSessionRecord,
    ) -> anyhow::Result<Option<PreparedStockCatalog>> {
        self.prepare_stock_candidate(path, id, record, |catalog| {
            current_configuration_with_catalog(record, catalog).map(drop)
        })
    }

    pub(super) fn prepare_stock_candidate(
        &self,
        path: &Path,
        id: &CutexSessionId,
        record: &CutexSessionRecord,
        check: impl FnMut(StockCatalogRead<'_>) -> anyhow::Result<()>,
    ) -> anyhow::Result<Option<PreparedStockCatalog>> {
        self.prepare_stock_probes(check, || {
            Ok(session_record_at(path, id.as_str())?.as_ref() == Some(record))
        })
    }

    /// Run the probe after the configuration read has released all of its
    /// own locks, before any transaction opens or writes a launch receipt.
    pub(crate) fn prepare_stock_probes(
        &self,
        mut check: impl FnMut(StockCatalogRead<'_>) -> anyhow::Result<()>,
        confirm: impl Fn() -> anyhow::Result<bool>,
    ) -> anyhow::Result<Option<PreparedStockCatalog>> {
        let registered = super::host_hold::host_fence_registered();
        let mut prepare = || {
            // Even a warm configuration lookup reads and verifies files.
            // Context support, the cache writer's version and the bundled
            // model list may require separate preparations.
            let mut prepared = None;
            for _ in 0..3 {
                let Err(error) = check(StockCatalogRead::Locked(prepared.as_ref())) else {
                    return Ok(prepared);
                };
                let Some(required) = error.downcast_ref::<StockCatalogRequired>() else {
                    return Ok(prepared);
                };
                if !registered {
                    return Err(crate::asks::pause_admission::Deferred.into());
                }
                required.prepare(prepared.get_or_insert_with(PreparedStockCatalog::default))?;
            }
            Ok(prepared)
        };
        if registered {
            self.prepare_stock_effect("stock configuration preparation", prepare, confirm)
        } else {
            prepare()
        }
    }

    pub(crate) fn prepare_stock_effect<T>(
        &self,
        name: &str,
        prepare: impl FnOnce() -> anyhow::Result<T>,
        confirm: impl FnOnce() -> anyhow::Result<bool>,
    ) -> anyhow::Result<T> {
        require_stock_fence()?;
        let authority_revision = self.store().directory_snapshot_shared()?.store_revision;
        let result = super::host_hold::outside_host_fence(name, prepare);
        require_stock_fence()?;
        let result = result??;
        if self.store().directory_snapshot_shared()?.store_revision != authority_revision || !confirm()? {
            return Err(crate::asks::pause_admission::Deferred.into());
        }
        Ok(result)
    }

    fn execute_stock_runtime_inner(
        &self,
        path: &Path,
        action_id: &AgentActionId,
        review: &StockRuntimeReview,
        runtime: &mut dyn StockRuntimeExecutor,
        #[cfg(target_os = "linux")] maintenance: Option<&super::migration::MaintenancePermit<'_>>,
        #[cfg(not(target_os = "linux"))] _maintenance: Option<&()>,
        pinned: Option<&StockRuntimeReview>,
        inherited_catalog: Option<StockCatalogRead<'_>>,
    ) -> anyhow::Result<StockRuntimeReceipt> {
        // r219: no Task Service admission fence or Director seat snapshot.
        // Prepared below records the transition before external work;
        // deliveries defer that owner.
        let mut operation = || -> anyhow::Result<_> {
            // W4-stock review 2: held from the receipt read below until Ready
            // is committed or the failure settled (readiness wait included),
            // in whichever process runs this start or exact replay, so the
            // launch-claim sweep never stops a runtime this launch may still
            // bring up. Only tried, never awaited (it may run under the host
            // fence): busy is a retryable hostBusy, nothing done.
            let _launch_lock = super::launch_lock::try_session_launch_lock(path, &review.subject.cutex_session_id)?
                .ok_or_else(|| super::launch_lock::session_launch_busy(&review.subject.cutex_session_id))?;
            let _account_admission = crate::profiles::cleanup_admission::admit([review.configuration.profile_id.clone()])?;
            review.configuration.validate_job_requirement(review.job_mcp.is_some())?;
            let id = &review.subject.cutex_session_id;
            let mut sessions = match session_record_at(path, id.as_str())? {
                Some(record) => stock_launch_evidence_at(path, &record, Some(action_id), true)?,
                // An exact saved action may still replay after its session was
                // removed. Keep that exceptional path's receipt semantics.
                None => load_cutex_session_store_from_path(path)?,
            };
            let prior = crate::session::receipt_retention::explicit_launch_receipt(&sessions, action_id.as_str())?;
            let prepared = if inherited_catalog.is_none()
                && !matches!(prior, Some(ExplicitLaunchActionReceipt::Runtime(previous)) if previous.stage == StockRuntimeStage::Ready)
            {
                match sessions.sessions.get(id.as_str()) {
                    Some(record) => self.prepare_stock_catalog(path, id, record)?,
                    None => None,
                }
            } else {
                None
            };
            if let Some(record) = sessions.sessions.get(id.as_str()).filter(|_| prepared.is_some()) {
                sessions = stock_launch_evidence_at(path, record, Some(action_id), true)?;
            }
            let catalog = inherited_catalog.unwrap_or(StockCatalogRead::Locked(prepared.as_ref()));
            // Ordinary starts are not fenced on a digest of the reviewed record:
            // a fresh action is rebased onto the record as it is now (under the
            // execution lock), and later steps compare against that.
            #[cfg(target_os = "linux")]
            let rebase = maintenance.is_none();
            #[cfg(not(target_os = "linux"))]
            let rebase = true;
            let mut receipt =
                if let Some(previous) = crate::session::receipt_retention::explicit_launch_receipt(&sessions, action_id.as_str())? {
                    let ExplicitLaunchActionReceipt::Runtime(previous) = previous else {
                        anyhow::bail!("explicit_launch_action_conflict")
                    };
                    anyhow::ensure!(
                        if rebase {
                            previous.review.subject.cutex_session_id == review.subject.cutex_session_id
                                && previous.review.restart == review.restart
                        } else {
                            &previous.review == review
                        },
                        "explicit_launch_action_conflict"
                    );
                    if previous.stage == StockRuntimeStage::Ready {
                        return Ok(previous.clone());
                    }
                    anyhow::ensure!(
                        previous.stage != StockRuntimeStage::Abandoned,
                        "launch action was abandoned after its owner exited; start the agent again"
                    );
                    previous.clone()
                } else {
                    let record = sessions
                        .sessions
                        .get(id.as_str())
                        .ok_or_else(|| anyhow::anyhow!("stock durable record missing"))?;
                    let review = if rebase {
                        let mut current = review.clone();
                        current.subject.revision = record.revision;
                        current.subject.runtime_generation = record.runtime_generation;
                        if let Some(contract) = &record.explicit_launch {
                            current.contract = contract.clone();
                        }
                        current.configuration = current_configuration_with_catalog(record, catalog)?;
                        current
                    } else {
                        anyhow::ensure!(
                            review.digest_version.digest(record)? == review.subject.durable_sha256
                                && record.revision == review.subject.revision
                                && record.runtime_generation == review.subject.runtime_generation,
                            "stock confirmation stale"
                        );
                        review.clone()
                    };
                    StockRuntimeReceipt {
                        launch_cwd: Some(crate::session::service::cutex_session_launch_cwd(record).into()),
                        action_id: action_id.clone(),
                        review,
                        stage: StockRuntimeStage::Prepared,
                        claim_id: uuid::Uuid::new_v4().to_string(),
                        runtime_agent_id: format!("stock.{}", uuid::Uuid::new_v4()),
                        expected_generation: record
                            .runtime_generation
                            .checked_add(1)
                            .filter(|g| *g <= crate::management::v2::model::MAX_SAFE_SEQUENCE)
                            .ok_or_else(|| anyhow::anyhow!("runtime generation exhausted"))?,
                        binding: None,
                        publication: None,
                        error: None,
                        updated_at: chrono::Utc::now().to_rfc3339(),
                    }
                };
            if let Some(pinned) = pinned {
                // Reviewed relaunch: the rebased review must be the owner's
                // reviewed one, never a newer configuration.
                anyhow::ensure!(
                    receipt.review.contract == pinned.contract
                        && receipt.review.configuration == pinned.configuration
                        && receipt.review.job_mcp.is_none()
                        && pinned.job_mcp.is_none(),
                    "stock configuration changed since the owner's reviewed launch; the owner has to start it"
                );
            }
            let rebased_review = receipt.review.clone();
            let review = if rebase { &rebased_review } else { review };
            let state = self.store().snapshot()?;
            #[cfg(target_os="linux")]
            let maintenance_validated=if let Some(permit)=maintenance {
                permit.validate(path,action_id,review,&state)?;
                true
            } else {false};
            #[cfg(not(target_os="linux"))]
            let maintenance_validated=false;
            if !maintenance_validated {
                super::archive::runtime_guard(&state, id)?;
            }
            let record = sessions
                .sessions
                .get(id.as_str())
                .ok_or_else(|| anyhow::anyhow!("stock durable record missing"))?;
            active(record, id)?;
            anyhow::ensure!(
                record.explicit_launch.as_ref() == Some(&review.contract),
                "stock launch requirement changed"
            );
            anyhow::ensure!(
                current_configuration_with_catalog(record, catalog)? == review.configuration,
                "stock configuration changed; fresh review required"
            );
            let verify_authority = || -> anyhow::Result<_> {
                let authority = self.store().snapshot_shared()?;
                #[cfg(target_os = "linux")]
                if let Some(permit) = maintenance {
                    permit.validate(path, action_id, review, &authority)?;
                }
                if !maintenance_validated {
                    super::archive::runtime_guard(&authority, id)?;
                }
                self.check_automatic_online()?;
                if pinned.is_some() {
                    self.require_automatic_runtime_start_unpaused(id)?;
                }
                Ok(authority)
            };
            let verify_bundle = || -> anyhow::Result<StockBundle> {
                sanitize_shared_projection_marker(&review.contract)?;
                let bundle = StockBundle::load(&review.contract)?;
                if let Some(job) = &review.job_mcp {
                    job.validate(&bundle)?;
                } else {
                    anyhow::ensure!(!sessions.explicit_launch_receipts.values().any(|r| matches!(r,
                        ExplicitLaunchActionReceipt::Runtime(r) if r.review.subject.cutex_session_id == *id && r.review.job_mcp.is_some())),
                        "previously reviewed Job MCP cannot be silently omitted; provide an explicit descriptor");
                }
                anyhow::ensure!(bundle.common_ingress() || review.receiver_canonical_byte_limit.is_default(),
                    "unchanged stock is registration-only; receiver ingress policy unsupported");
                validate_native_with_catalog(record, &sessions, &review.contract, catalog)?;
                Ok(bundle)
            };
            let had_fence = super::host_hold::host_fence_registered();
            // Native files and digests do not need the authority fence. The
            // indexed witness includes the target, native identity, and all
            // receipts that can affect this launch, including an exact replay.
            let bundle = super::host_hold::verify_claim_outside_host_fence(
                "stock bundle verification",
                || {
                    let current = stock_launch_evidence_at(path, record, Some(action_id), true)?;
                    Ok((current.sessions.len(),
                        current.explicit_launch_receipts.iter().map(|(key, receipt)| (key.clone(), receipt.clone())).collect::<Vec<_>>(),
                        current.explicit_launch_tombstones.iter().map(|(key, receipt)| (key.clone(), receipt.clone())).collect::<Vec<_>>()))
                },
                verify_bundle,
            )?;
            if had_fence {
                require_stock_fence()?;
                verify_authority()?;
            }
            let published_owner_absent = if receipt.stage == StockRuntimeStage::Spawned
                && record.runtime_generation == review.subject.runtime_generation
            {
                let had_fence = super::host_hold::host_fence_registered();
                let absent = super::host_hold::verify_claim_outside_host_fence(
                    "published stock owner absence",
                    || session_record_at(path, id.as_str()),
                    || runtime.published_owner_absent(&receipt),
                )?;
                if had_fence {
                    require_stock_fence()?;
                    verify_authority()?;
                }
                absent
            } else {
                false
            };
            if published_owner_absent {
                // A committed gate may lose its creator before release. Same
                // lease + exact process absence permits only this unregistered
                // occurrence to return to Claimed under the original action.
                with_locked_session_rows(path, |rows| {
                    let current = rows.session_mut(id.as_str()).ok_or_else(|| anyhow::anyhow!("stock record missing"))?;
                    anyhow::ensure!(current.app_server_launch_claim_id.as_deref() == Some(&receipt.claim_id)
                        && current.app_server_runtime == receipt.binding
                        && current.runtime_generation == review.subject.runtime_generation
                        && current.revision == review.subject.revision
                        && current.explicit_launch.as_ref() == Some(&review.contract),
                        "published recovery occurrence changed");
                    current.app_server_runtime = None;
                    current.runtime_pid = None;
                    receipt.binding = None;
                    receipt.stage = StockRuntimeStage::Claimed;
                    rows.insert_receipt::<crate::session::store::ExplicitLaunchReceipts>(action_id.to_string(), ExplicitLaunchActionReceipt::Runtime(receipt.clone()));
                    rows.commit().map(drop)
                })?;
            }
            if matches!(receipt.stage, StockRuntimeStage::Prepared | StockRuntimeStage::Claimed)
                && runtime.try_reserve_startup().is_err()
            {
                use crate::app_server::startup::{NativeStartupBackoff, NativeStartupCapacity};
                let had_fence = super::host_hold::host_fence_registered();
                let launch_scope = stock_launch_scope(&*self.store().snapshot_shared()?, id)?;
                super::host_hold::verify_claim_outside_host_fence(
                    "stock Native startup capacity",
                    || {
                        let evidence = stock_launch_evidence_at(path, record, Some(action_id), true)?;
                        Ok((
                            session_record_at(path, id.as_str())?,
                            evidence.explicit_launch_receipts.get(action_id.as_str()).cloned(),
                        ))
                    },
                    || {
                        let mut backoff = NativeStartupBackoff::new();
                        while backoff.wait() {
                            if runtime.try_reserve_startup().is_ok() {
                                return Ok(());
                            }
                        }
                        Err(NativeStartupCapacity.into())
                    },
                )?;
                if had_fence {
                    require_stock_fence()?;
                }
                let authority = verify_authority()?;
                anyhow::ensure!(
                    stock_launch_scope(&authority, id)? == launch_scope,
                    "stock project authority changed while waiting for Native startup capacity"
                );
            }
            let mut fresh_claim = None;
            if receipt.stage == StockRuntimeStage::Prepared {
                self.check_automatic_online()?;
                if !rebase {
                    anyhow::ensure!(
                        review.digest_version.digest(record)? == review.subject.durable_sha256,
                        "stock prepared outcome uncertain; no repeated destructive stop"
                    );
                }
                #[cfg(target_os="linux")]
                if let Some(permit) = maintenance {
                    permit.validate(path,action_id,review,&state)?;
                }
                save_receipt(path, &receipt)?;
                // Reobserve after potentially expensive evidence validation.
                // Compare to the ORIGINAL review, never mint a replacement CAS.
                if let Some(job) = &review.job_mcp { job.validate(&bundle)?; }
                let before_execution = session_record_at(path, id.as_str())?
                    .ok_or_else(|| anyhow::anyhow!("stock durable record missing"))?;
                anyhow::ensure!((rebase || review.digest_version.digest(&before_execution)? == review.subject.durable_sha256)
                    && before_execution.revision == review.subject.revision
                    && before_execution.runtime_generation == review.subject.runtime_generation
                    && current_configuration_with_catalog(&before_execution, catalog)? == review.configuration,
                    "stock confirmation stale before execution; owner unchanged");
                let claim_started = std::time::Instant::now();
                crate::store::sqlite_contention::runtime_phase(
                    super::creator_paths::before_start(&before_execution), "stock_preclaim", claim_started,
                )?;
                if review.restart {
                    crate::session::runtime_stop::RequestedStop::run(
                        &before_execution.cutex_session_id, before_execution.runtime_generation,
                        || runtime.stop(&before_execution), |_| true)?;
                }
                receipt.publication = Some(runtime.publication(&receipt)?);
                let claimed = with_locked_session_rows(path, |rows| {
                    if let Some(job) = &review.job_mcp { job.validate(&bundle)?; }
                    let current = rows
                        .session_mut(id.as_str())
                        .ok_or_else(|| anyhow::anyhow!("stock durable record missing"))?;
                    active(current, id)?;
                    anyhow::ensure!(
                        current.revision == review.subject.revision,
                        "stock durable configuration changed after stop; stopped-not-started"
                    );
                    anyhow::ensure!(
                        current.explicit_launch.as_ref() == Some(&review.contract)
                            && current_configuration_with_catalog(current, catalog)? == review.configuration,
                        "stock configuration changed after stop; stopped-not-started"
                    );
                    anyhow::ensure!(
                        !crate::session::archive::record_has_runtime_claim(current),
                        "stock owner remains; no duplicate launch"
                    );
                    anyhow::ensure!(
                        current.runtime_generation == review.subject.runtime_generation,
                        "stock runtime generation changed after stop"
                    );
                    let claim_time = StockClaimTime {
                        prior: current.updated_at.clone(),
                        claimed: chrono::Utc::now().to_rfc3339(),
                    };
                    current.app_server_launch_claim_id = Some(receipt.claim_id.clone());
                    current.updated_at.clone_from(&claim_time.claimed);
                    receipt.stage = StockRuntimeStage::Claimed;
                    rows.insert_receipt::<crate::session::store::ExplicitLaunchReceipts>(
                        action_id.to_string(),
                        ExplicitLaunchActionReceipt::Runtime(receipt.clone()),
                    );
                    rows.commit()?;
                    Ok(claim_time)
                });
                fresh_claim = Some(crate::store::sqlite_contention::runtime_phase(
                    claimed, "stock_claim", claim_started,
                )?);
            }
            if receipt.stage == StockRuntimeStage::Claimed {
                let spawn_started = std::time::Instant::now();
                self.check_automatic_online()?;
                anyhow::ensure!(receipt.publication.is_some(), "publication_missing: legacy uncertain claim has no absence proof; no automatic retry");
                runtime.publication(&receipt)?;
                let current = session_record_at(path, id.as_str())?
                    .ok_or_else(|| anyhow::anyhow!("stock durable record missing"))?;
                anyhow::ensure!(current.app_server_launch_claim_id.as_deref() == Some(&receipt.claim_id)
                    && current.app_server_runtime.is_none() && current.runtime_pid.is_none()
                    && current.runtime_generation == review.subject.runtime_generation
                    && current.revision == review.subject.revision,
                    "publication conflict: claim/configuration or runtime changed; no spawn");
                let had_fence = super::host_hold::host_fence_registered();
                if let Err(error) = crate::store::sqlite_contention::runtime_phase(
                    super::creator_paths::before_start(&current), "stock_spawn_preflight", spawn_started,
                ) {
                    if crate::personal_assistants::lifecycle::is_runtime_read_busy(&error) {
                        return Err(settle_stock_pa_busy(path, &receipt, fresh_claim.as_ref(), had_fence,
                            || runtime.cleanup_owned(), error));
                    }
                    return Err(error);
                }
                // Claim and publication lease are durable. The child stays
                // gated while filesystem, capability and process setup run
                // outside the authority fence. No native code starts here.
                let launch_scope = stock_launch_scope(&*self.store().snapshot_shared()?, id)?;
                let staged = match super::host_hold::outside_host_fence("stock gated spawn", || -> anyhow::Result<_> {
                    let stamp = bundle.executable.launch_stamp()?;
                    bundle.executable.validate()?;
                    bundle.executable.require_launch_stamp(&stamp)?;
                    let binding = runtime.spawn(&current, &bundle, &receipt)?;
                    bundle.executable.require_launch_stamp(&stamp)?;
                    Ok((binding, stamp))
                }) {
                    Ok(staged) => staged,
                    Err(error) => return Err(discard_staged_child(runtime, error.into())),
                };
                let recheck = || -> anyhow::Result<()> {
                    if had_fence {
                        require_stock_fence()?;
                    }
                    let authority = verify_authority()?;
                    anyhow::ensure!(
                        stock_launch_scope(&authority, id)? == launch_scope,
                        "stock project authority changed during gated spawn"
                    );
                    let observed = session_record_at(path, id.as_str())?
                        .ok_or_else(|| anyhow::anyhow!("stock durable record missing"))?;
                    active(&observed, id)?;
                    anyhow::ensure!(
                        observed.app_server_launch_claim_id.as_deref() == Some(&receipt.claim_id)
                            && observed.app_server_runtime.is_none() && observed.runtime_pid.is_none()
                            && observed.runtime_generation == review.subject.runtime_generation
                            && observed.revision == review.subject.revision
                            && observed.explicit_launch.as_ref() == Some(&review.contract),
                        "stock claim changed during gated spawn"
                    );
                    super::creator_paths::before_start(&observed)?;
                    Ok(())
                };
                let rechecked = retry_stock_spawn_recheck(had_fence, recheck);
                if let Err(error) = crate::store::sqlite_contention::runtime_phase(rechecked, "stock_spawn_recheck", spawn_started) {
                    if crate::personal_assistants::lifecycle::is_runtime_read_busy(&error) {
                        return Err(settle_stock_pa_busy(path, &receipt, fresh_claim.as_ref(), had_fence,
                            || runtime.cleanup_owned(), error));
                    }
                    return Err(discard_staged_child(runtime, error));
                }
                let (binding, stamp) = match crate::store::sqlite_contention::runtime_phase(staged, "stock_spawn", spawn_started) {
                    Ok(staged) => staged,
                    Err(error) => {
                        receipt.error = Some(format!("spawn failed: {error:#}; claim retained"));
                        if let Err(save_error) = save_receipt(path, &receipt) {
                            return Err(discard_staged_child(runtime, save_error));
                        }
                        return Err(discard_staged_child(runtime, error));
                    }
                };
                if let Err(error) = bundle.executable.require_launch_stamp(&stamp) {
                    return Err(discard_staged_child(runtime, error));
                }
                receipt.binding = Some(binding.clone());
                receipt.stage = StockRuntimeStage::Spawned;
                #[cfg(feature = "stock-launch-test-hook")]
                if crate::config::env::var("CUTEX_STOCK_TEST_CREATOR_DEATH_ACTION").ok().as_deref() == Some(action_id.as_str()) {
                    eprintln!("private precommit creator death; owned child PID {}", binding.pid);
                    unsafe { libc::_exit(86); }
                }
                let finalize_started = std::time::Instant::now();
                let persisted = with_locked_session_rows(path, |rows| {
                    if let Some(job) = &review.job_mcp { job.validate(&bundle)?; }
                    #[cfg(feature = "stock-launch-test-hook")]
                    { static FAILED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
                    if crate::config::env::var("CUTEX_STOCK_TEST_COMMIT_FAIL_ACTION")
                        .ok()
                        .as_deref()
                        == Some(action_id.as_str()) && !FAILED.swap(true, std::sync::atomic::Ordering::SeqCst)
                    {
                        anyhow::bail!(
                            "private injected precommit failure; owned child PID {}",
                            binding.pid
                        );
                    }
                    }
                    let current = rows
                        .session_mut(id.as_str())
                        .ok_or_else(|| anyhow::anyhow!("stock durable record missing"))?;
                    active(current, id)?;
                    anyhow::ensure!(
                        current.revision == review.subject.revision,
                        "stock durable configuration changed during spawn"
                    );
                    anyhow::ensure!(
                        current.app_server_launch_claim_id.as_deref() == Some(&receipt.claim_id)
                            && current.app_server_runtime.is_none()
                            && current.runtime_pid.is_none()
                            && current.runtime_generation == review.subject.runtime_generation
                            && current.explicit_launch.as_ref() == Some(&review.contract)
                            && current_configuration_with_catalog(current, catalog)? == review.configuration,
                        "stock claim/configuration changed during spawn"
                    );
                    current.provider_family = Some(review.configuration.conversation_family());
                    current.runtime_pid = Some(binding.pid);
                    current.app_server_runtime = Some(binding.clone());
                    rows.insert_receipt::<crate::session::store::ExplicitLaunchReceipts>(
                        action_id.to_string(),
                        ExplicitLaunchActionReceipt::Runtime(receipt.clone()),
                    );
                    rows.commit().map(drop)
                });
                if let Err(error) = crate::store::sqlite_contention::runtime_phase(persisted, "stock_finalize_binding", finalize_started) {
                    return Err(discard_staged_child(runtime,
                        error.context("spawned child commit uncertain, claim retained")));
                }
                #[cfg(feature = "stock-launch-test-hook")]
                if crate::config::env::var("CUTEX_STOCK_TEST_PUBLISHED_DEATH_ACTION").ok().as_deref() == Some(action_id.as_str()) {
                    eprintln!("private published creator death; owned child PID {}", binding.pid);
                    unsafe { libc::_exit(87); }
                }
            }
            anyhow::ensure!(
                receipt.stage == StockRuntimeStage::Spawned,
                "stock claim has no committed child; outcome uncertain, no duplicate spawn"
            );
            let current = session_record_at(path, id.as_str())?
                .ok_or_else(|| anyhow::anyhow!("stock durable record missing"))?;
            anyhow::ensure!(
                current.app_server_launch_claim_id.as_deref() == Some(&receipt.claim_id)
                    && current.app_server_runtime == receipt.binding,
                "stock owner changed before registration"
            );
            // A lost response reuses this exact binding/runtime/generation; no spawn.
            // r273 (051 step 3): the claim and the binding are committed, so
            // the readiness wait runs outside the host fence when this entry
            // registered it; the Ready commit below compares the claim, the
            // binding, the generation and the revision it registered.
            runtime.hold_creator_lease(&receipt)?;
            let releases = super::host_hold::host_fence_releases();
            let connected = super::host_hold::outside_host_fence("stock runtime readiness", || {
                runtime.connect(&current, &receipt)
            })?;
            if super::host_hold::host_fence_releases() != releases {
                if maintenance_validated {
                    // The frozen approval and exact maintenance receipt
                    // must still authorize any result of a resumed start.
                    if let Err(error) = require_stock_fence().and_then(|()| verify_authority()) {
                        return abandon_unready_spawn(path, id, receipt, runtime, error);
                    }
                } else if connected.is_ok() && rebase {
                    // An archive or project move may have landed in the window.
                    if let Err(error) = super::archive::runtime_guard(&self.store().snapshot()?, id) {
                        return abandon_unready_spawn(path, id, receipt, runtime,
                            anyhow::anyhow!("agent changed while its runtime came online: {error}"));
                    }
                }
            }
            if let Err(error) = connected {
                if rebase || crate::personal_assistants::write_check::is_verification_failure(&error) {
                    // Ordinary start: never leave a live, unready child holding
                    // the claim (every later start would see launch_in_progress).
                    return abandon_unready_spawn(path, id, receipt, runtime, error);
                }
                runtime.retain_owner();
                receipt.error = Some(format!(
                    "readiness incomplete: {error:#}; replay exact action"
                ));
                save_receipt(path, &receipt)?;
                return Ok(receipt);
            }
            runtime.retain_owner();
            #[cfg(feature = "stock-launch-test-hook")]
            stock_test_readiness_faults(path, &review);
            let refused = retry_stock_ready_commit(|| with_locked_session_rows(path, |rows| {
                let current = rows
                    .session_mut(id.as_str())
                    .ok_or_else(|| anyhow::anyhow!("stock durable record missing"))?;
                let mut refusal = ready_commit_refusal(current, &receipt, review, catalog);
                if refusal.is_none() {
                    if let Some(job) = &review.job_mcp {
                        if let Err(error) = job.validate(&bundle) {
                            eprintln!("stock runtime {}: reviewed Job MCP check failed during readiness: {error:#}", id.as_str());
                            refusal = Some(ReadyRefusal::Other("reviewed Job MCP changed during readiness".into()));
                        }
                    }
                }
                if refusal.is_none() {
                    match fresh_effort_resolution_with_catalog(current, catalog) {
                        Ok(Some(resolution)) if resolution.resolution.value != review.configuration.reasoning => {
                            refusal = Some(ReadyRefusal::Other("stock reasoning configuration changed during readiness (mismatched: reasoning)".into()));
                        }
                        Ok(Some(resolution)) => current.reasoning_resolution = Some(resolution),
                        Ok(None) => {}
                        Err(error) => {
                            eprintln!("stock runtime {}: reasoning configuration unreadable during readiness: {error:#}", id.as_str());
                            refusal = Some(ReadyRefusal::Other("stock reasoning configuration unreadable during readiness".into()));
                        }
                    }
                }
                if refusal.is_some() {
                    // Nothing is committed: the occurrence is stopped below.
                    return Ok(refusal);
                }
                current.app_server_launch_claim_id = None;
                current.updated_at = chrono::Utc::now().to_rfc3339();
                receipt.stage = StockRuntimeStage::Ready;
                receipt.error = None;
                receipt.updated_at = chrono::Utc::now().to_rfc3339();
                stock_runtime_notice(rows, &receipt, false);
                rows.insert_receipt::<crate::session::store::ExplicitLaunchReceipts>(
                    action_id.to_string(),
                    ExplicitLaunchActionReceipt::Runtime(receipt.clone()),
                );
                rows.commit()?;
                Ok(None)
            }))?;
            if let Some(refusal) = refused {
                // r350 EVA (maid-dev, rover-chief-codex-1): a refused Ready
                // commit used to return with the claim and the live child kept,
                // so the receipt stayed Spawned and every later start saw
                // launch_in_progress. Stop this exact occurrence and release
                // its claim instead; the refusal names the mismatched fields.
                eprintln!(
                    "stock runtime {} action {}: Ready commit refused: {refusal}",
                    id.as_str(),
                    action_id.as_str()
                );
                return abandon_unready_spawn(path, id, receipt, runtime, anyhow::anyhow!(refusal));
            }
            Ok(receipt)
        };
        operation()
    }
}

/// Why the Ready commit refused: a launch configuration mismatch may be a
/// transient catalog read and is checked once more; anything else is final.
#[derive(Debug, PartialEq)]
enum ReadyRefusal {
    Configuration(String),
    Other(String),
}

impl ReadyRefusal {
    fn into_text(self) -> String {
        match self {
            Self::Configuration(text) | Self::Other(text) => text,
        }
    }
}

// A transient catalog read can disagree while a child is already registered.
// Reopen the row transaction once, without sleeping, spawning or connecting
// again. Only the explicit pre-write configuration mismatch is retryable.
// Every check, including the launch claim and generation, runs again under
// the store lock. A refusal that stands is returned for the abandonment.
fn retry_stock_ready_commit(
    mut verify: impl FnMut() -> anyhow::Result<Option<ReadyRefusal>>,
) -> anyhow::Result<Option<String>> {
    match verify()? {
        Some(ReadyRefusal::Configuration(_)) => Ok(verify()?.map(ReadyRefusal::into_text)),
        refusal => Ok(refusal.map(ReadyRefusal::into_text)),
    }
}

/// Most mismatched field names one refusal lists; the rest are counted.
const READY_REFUSAL_FIELD_LIMIT: usize = 12;

/// Why the Ready commit must not publish this occurrence, or `None`. The text
/// names the mismatched fields only: their values include account digests,
/// credential file identities and paths.
fn ready_commit_refusal(
    current: &CutexSessionRecord,
    receipt: &StockRuntimeReceipt,
    review: &StockRuntimeReview,
    catalog: StockCatalogRead<'_>,
) -> Option<ReadyRefusal> {
    if current.revision != review.subject.revision {
        return Some(ReadyRefusal::Other(format!(
            "stock durable configuration changed during readiness (revision: reviewed {}, current {})",
            review.subject.revision, current.revision
        )));
    }
    let registration = registration_differences(current, receipt);
    if !registration.is_empty() {
        return Some(ReadyRefusal::Other(format!(
            "stock registration readback mismatch (mismatched: {})",
            field_list(&registration)
        )));
    }
    let mut changed = Vec::new();
    match current_configuration_with_catalog(current, catalog) {
        Ok(configuration) => changed.extend(configuration_differences(&review.configuration, &configuration)),
        Err(error) => {
            // The detail may name paths or digests: the daemon log only.
            eprintln!("stock runtime {}: configuration unreadable during readiness: {error:#}", current.cutex_session_id);
            return Some(ReadyRefusal::Other("stock configuration unreadable during readiness".into()));
        }
    }
    match current.explicit_launch.as_ref() {
        Some(contract) => changed.extend(named_differences("contract", &review.contract, contract)),
        None => changed.push("contract".into()),
    }
    (!changed.is_empty()).then(|| {
        ReadyRefusal::Configuration(format!("stock config changed during readiness (mismatched: {})", field_list(&changed)))
    })
}

/// The registration fields of the durable record that no longer describe
/// this receipt's occurrence.
fn registration_differences(current: &CutexSessionRecord, receipt: &StockRuntimeReceipt) -> Vec<String> {
    let mut fields = Vec::new();
    if current.app_server_launch_claim_id.as_deref() != Some(receipt.claim_id.as_str()) {
        fields.push("app_server_launch_claim_id");
    }
    if current.app_server_runtime != receipt.binding {
        fields.push("app_server_runtime");
    }
    if current.current_runtime_agent_id.as_deref() != Some(receipt.runtime_agent_id.as_str()) {
        fields.push("current_runtime_agent_id");
    }
    if current.runtime_generation != receipt.expected_generation {
        fields.push("runtime_generation");
    }
    if current.runtime_pid != receipt.binding.as_ref().map(|binding| binding.pid) {
        fields.push("runtime_pid");
    }
    fields.into_iter().map(String::from).collect()
}

/// Reviewed versus current launch configuration, by field name.
fn configuration_differences(reviewed: &StockConfiguration, current: &StockConfiguration) -> Vec<String> {
    let mut fields = named_differences("configuration", reviewed, current);
    // Review-only fields are not serialized but take part in equality.
    if reviewed.effort_fallback != current.effort_fallback {
        fields.push("configuration.effort_fallback".into());
    }
    if reviewed.reasoning_resolution != current.reasoning_resolution {
        fields.push("configuration.reasoning_resolution".into());
    }
    if fields.is_empty() && reviewed != current {
        fields.push("configuration".into());
    }
    fields
}

fn named_differences<T: Serialize>(prefix: &str, reviewed: &T, current: &T) -> Vec<String> {
    let mut fields = Vec::new();
    match (serde_json::to_value(reviewed), serde_json::to_value(current)) {
        (Ok(reviewed), Ok(current)) => json_differences(prefix, &reviewed, &current, &mut fields),
        _ => fields.push(format!("{prefix} (not comparable)")),
    }
    fields
}

fn json_differences(path: &str, reviewed: &serde_json::Value, current: &serde_json::Value, out: &mut Vec<String>) {
    use serde_json::Value;
    match (reviewed, current) {
        (Value::Object(reviewed), Value::Object(current)) => {
            let keys: std::collections::BTreeSet<&String> = reviewed.keys().chain(current.keys()).collect();
            for key in keys {
                let child = format!("{path}.{key}");
                match (reviewed.get(key), current.get(key)) {
                    (Some(reviewed), Some(current)) => json_differences(&child, reviewed, current, out),
                    _ => out.push(child),
                }
            }
        }
        (Value::Array(reviewed_items), Value::Array(current_items)) if reviewed_items.len() == current_items.len() => {
            for (index, (reviewed, current)) in reviewed_items.iter().zip(current_items).enumerate() {
                json_differences(&format!("{path}[{index}]"), reviewed, current, out);
            }
        }
        (reviewed, current) if reviewed == current => {}
        _ => out.push(path.to_string()),
    }
}

fn field_list(fields: &[String]) -> String {
    let mut listed = fields.iter().take(READY_REFUSAL_FIELD_LIMIT).cloned().collect::<Vec<_>>().join(", ");
    if fields.len() > READY_REFUSAL_FIELD_LIMIT {
        listed.push_str(&format!(" and {} more", fields.len() - READY_REFUSAL_FIELD_LIMIT));
    }
    listed
}

/// Private fault injection (feature `stock-launch-test-hook` only), keyed by
/// the durable session ID because online requests choose their own action IDs:
/// `CUTEX_STOCK_TEST_READY_CHANGE_SESSION` turns on the durable record's
/// sandbox network access once without a revision change (one session row,
/// as a writer outside the review would), so the Ready commit sees a changed
/// launch configuration;
/// `CUTEX_STOCK_TEST_READINESS_DEATH_SESSION` exits the creator after the
/// child was released and found ready, before the Ready commit.
#[cfg(feature = "stock-launch-test-hook")]
fn stock_test_readiness_faults(path: &Path, review: &StockRuntimeReview) {
    let session = review.subject.cutex_session_id.as_str();
    static CHANGED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    if crate::config::env::var("CUTEX_STOCK_TEST_READY_CHANGE_SESSION").ok().as_deref() == Some(session)
        && !CHANGED.swap(true, std::sync::atomic::Ordering::SeqCst)
    {
        let changed = with_locked_session_rows(path, |rows| {
            let record = rows.session_mut(session).ok_or_else(|| anyhow::anyhow!("stock durable record missing"))?;
            record.sandbox_network_access = Some(!record.sandbox_network_access.unwrap_or(false));
            rows.commit().map(drop)
        });
        eprintln!("private readiness fault: sandbox network access changed for {session}: {changed:?}");
    }
    if crate::config::env::var("CUTEX_STOCK_TEST_READINESS_DEATH_SESSION").ok().as_deref() == Some(session) {
        eprintln!("private readiness fault: creator exits before the Ready commit of {session}");
        unsafe { libc::_exit(88); }
    }
}

fn retry_stock_spawn_recheck(
    had_fence: bool,
    recheck: impl Fn() -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    match recheck() {
        Err(error) if crate::personal_assistants::lifecycle::is_runtime_read_busy(&error) => {
            // The session lane retains the gated child and its claim.
            // Borrowed file locks cannot be released by outside_host_fence.
            let backoff = super::host_hold::outside_host_fence("stock PA lifecycle recheck", || {
                if !crate::platform::lock_accounting::thread_holds_file_lock() {
                    crate::checked_operation!(
                        RetrySleep,
                        std::thread::sleep(std::time::Duration::from_millis(25))
                    );
                }
            });
            if let Err(failure) = backoff {
                return Err(error.context(format!("host authority could not be restored for stock recheck: {failure}")));
            }
            if had_fence && !super::host_hold::host_fence_registered() {
                return Err(error.context("host authority could not be restored for stock recheck"));
            }
            recheck()
        }
        result => result,
    }
}

fn require_stock_fence() -> anyhow::Result<()> {
    if !super::host_hold::host_fence_registered() {
        return Err(crate::asks::pause_admission::Deferred.into());
    }
    Ok(())
}

/// Gated preparation reads project-scoped MCP settings. The membership and
/// its project authority must still be the same when the child is published.
fn stock_launch_scope(
    state: &AgentManagementSnapshot,
    id: &CutexSessionId,
) -> anyhow::Result<crate::role_revision::Sha256> {
    let project = super::archive::runtime_guard(state, id)?;
    let scope = project.as_ref().map(|project| (
        state.projects.get(project),
        state.project_states.get(project),
        state.project_tombstones.get(project),
    ));
    Ok(super::store::request_sha256(&(project.as_ref(), state.current_project_memberships.get(id), scope))?)
}

fn discard_staged_child(runtime: &mut dyn StockRuntimeExecutor, error: anyhow::Error) -> anyhow::Error {
    match super::host_hold::outside_host_fence("discard gated stock child", || runtime.cleanup_owned()) {
        Ok(Ok(())) => error,
        Ok(Err(cleanup)) => error.context(format!("gated child cleanup failed: {cleanup:#}")),
        Err(cleanup) => error.context(format!("gated child cleanup fence failed: {cleanup}")),
    }
}

struct StockClaimTime {
    prior: String,
    claimed: String,
}

fn settle_stock_pa_busy(
    path: &Path,
    receipt: &StockRuntimeReceipt,
    claim_time: Option<&StockClaimTime>,
    had_fence: bool,
    cleanup_owned: impl FnOnce() -> anyhow::Result<()>,
    error: anyhow::Error,
) -> anyhow::Error {
    use crate::personal_assistants::lifecycle::RuntimeReadBusyUnsettled;
    let detail = format!("{error:#}");
    let settled = (|| -> anyhow::Result<bool> {
        super::host_hold::outside_host_fence("discard stock child after PA contention", cleanup_owned)??;
        if had_fence {
            require_stock_fence()?;
        }
        let mut abandoned = receipt.clone();
        abandoned.stage = StockRuntimeStage::Abandoned;
        abandoned.updated_at = chrono::Utc::now().to_rfc3339();
        abandoned.error = Some(detail);
        use crate::session::store::ExplicitLaunchReceipts;
        with_locked_session_rows(path, |rows| {
            anyhow::ensure!(matches!(rows.receipt::<ExplicitLaunchReceipts>(receipt.action_id.as_str()),
                Some(ExplicitLaunchActionReceipt::Runtime(saved)) if saved == receipt
                    && saved.stage == StockRuntimeStage::Claimed && saved.binding.is_none()),
                "unpublished stock receipt changed");
            let current = rows.session_mut(receipt.review.subject.cutex_session_id.as_str())
                .ok_or_else(|| anyhow::anyhow!("stock durable record missing"))?;
            anyhow::ensure!(
                current.app_server_launch_claim_id.as_deref() == Some(receipt.claim_id.as_str())
                    && current.app_server_runtime.is_none() && current.runtime_pid.is_none()
                    && current.runtime_generation == receipt.review.subject.runtime_generation,
                "stock claim changed before PA contention cleanup"
            );
            let restorable = claim_time.filter(|time| {
                !receipt.review.restart
                    && current.updated_at == time.claimed
                    && current.revision == receipt.review.subject.revision
                    && current.explicit_launch.as_ref() == Some(&receipt.review.contract)
            });
            if let Some(time) = restorable {
                current.updated_at.clone_from(&time.prior);
            }
            current.app_server_launch_claim_id = None;
            rows.insert_receipt::<ExplicitLaunchReceipts>(
                receipt.action_id.to_string(), ExplicitLaunchActionReceipt::Runtime(abandoned),
            );
            rows.commit()?;
            Ok(restorable.is_some())
        })
    })();
    match settled {
        Ok(true) => error,
        Ok(false) => error.context(RuntimeReadBusyUnsettled(
            "stock claim released but the original offline intent could not be restored".into(),
        )),
        Err(cleanup) => error.context(RuntimeReadBusyUnsettled(
            format!("could not release unpublished stock claim: {cleanup:#}"),
        )),
    }
}

/// Readiness failed after the child was spawned and its binding committed
/// (2026-10-13: native `thread/resume` refused an unreadable history). Stop
/// that exact occurrence (the executor's stop verifies PID + start time and
/// clears the claim, binding and runtime fields) and mark the action
/// Abandoned, so the next start begins clean. When the stop itself fails the
/// child is retained and the receipt keeps the error; the next start's claim
/// cleanup ([`AgentManagementProvider::clear_dead_launch_claim`]) retries it.
pub(super) fn abandon_unready_spawn(
    path: &Path,
    id: &CutexSessionId,
    mut receipt: StockRuntimeReceipt,
    runtime: &mut dyn StockRuntimeExecutor,
    error: anyhow::Error,
) -> anyhow::Result<StockRuntimeReceipt> {
    let detail = format!("{error:#}");
    let stopped = (|| -> anyhow::Result<()> {
        let current = session_record_at(path, id.as_str())?
            .ok_or_else(|| anyhow::anyhow!("stock durable record missing"))?;
        anyhow::ensure!(
            current.app_server_launch_claim_id.as_deref() == Some(&receipt.claim_id)
                && current.app_server_runtime == receipt.binding,
            "stock owner changed after the readiness failure; nothing stopped"
        );
        // A stop waits for process exit: never under the host fence (the
        // debug lock accounting refuses RuntimeStop while it is held). The
        // stop re-reads the occurrence under its session lane; the claim
        // release below runs with the fence back.
        super::host_hold::outside_host_fence("stop unready stock runtime", || runtime.stop(&current))?
    })();
    if let Err(stop_error) = stopped {
        runtime.retain_owner();
        receipt.error = Some(format!(
            "readiness incomplete: {detail}; stopping the spawned runtime failed: {stop_error:#}; the next start retries the stop"
        ));
        receipt.updated_at = chrono::Utc::now().to_rfc3339();
        save_receipt(path, &receipt)?;
        return Ok(receipt);
    }
    // The owned child is stopped: reap it (never signals another process).
    let _ = runtime.cleanup_owned();
    with_locked_session_rows(path, |rows| {
        if let Some(current) = rows.session_mut(id.as_str()) {
            if current.app_server_launch_claim_id.as_deref() == Some(&receipt.claim_id) {
                current.app_server_launch_claim_id = None;
                current.updated_at = chrono::Utc::now().to_rfc3339();
            }
        }
        receipt.stage = StockRuntimeStage::Abandoned;
        receipt.error = Some(format!(
            "readiness failed: {detail}; the spawned runtime was stopped and its launch claim released; start the agent again"
        ));
        receipt.updated_at = chrono::Utc::now().to_rfc3339();
        stock_runtime_notice(rows, &receipt, true);
        rows.insert_receipt::<crate::session::store::ExplicitLaunchReceipts>(
            receipt.action_id.to_string(),
            ExplicitLaunchActionReceipt::Runtime(receipt.clone()),
        );
        rows.commit().map(drop)
    })?;
    Ok(receipt)
}

fn stock_runtime_notice(rows: &mut crate::session::store::SessionRows<'_>, receipt: &StockRuntimeReceipt, failed: bool) {
    use crate::agent_bus::operation_notices::{Actor, Change, Fact, SuppressStockRuntimeNotice};
    if SuppressStockRuntimeNotice::active() {
        return;
    }
    if let Some(actor) = Actor::current() {
        let change = match (receipt.review.restart, failed) {
            (true, false) => Change::Restarted,
            (false, false) => Change::Online,
            (true, true) => Change::RestartFailed,
            (false, true) => Change::OnlineFailed,
        };
        rows.operation_fact(Fact::member(format!("runtime:{}", receipt.action_id), chrono::Utc::now().timestamp(),
            Some(receipt.expected_generation), actor, change, receipt.review.subject.cutex_session_id.as_str().into(),
            receipt.review.subject.current_project_id.as_ref().map(|project| project.as_str().into())));
    }
}

/// The owner's reviewed launch an offline explicit-launch agent may be
/// started again on (`reviewed_relaunch`, owner approval 2026-10-14):
/// the latest runtime receipt of the agent (highest `expected_generation`,
/// then `updated_at`) is `Ready` without error and without a Job MCP review,
/// its contract is the agent's current `explicit_launch` and its
/// configuration equals [`current_configuration`] now (the same comparison
/// every execution step makes). `None` otherwise: never launched, a newer
/// failed / abandoned / pending launch, a changed profile / model /
/// permission / contract, an archived record, an open launch claim, or a
/// receipt removed by session store retention
/// (`crate::session::receipt_retention`; the newest Ready receipt is
/// normally kept, older ones are pruned after
/// `sessionStore.receiptRetentionDays`, default 7). Then only the owner can
/// start it.
pub fn reviewed_relaunch_receipt<'a>(
    store: &'a crate::session::model::CutexSessionStore,
    record: &CutexSessionRecord,
) -> Option<&'a StockRuntimeReceipt> {
    reviewed_relaunch_receipt_with(store, record, current_configuration)
}

/// Action-id prefix of a reviewed relaunch (the only explicit-launch start
/// an agent, not the owner, causes): `asks-wake:<requester>:<uuid>`.
pub const REVIEWED_RELAUNCH_ACTION_PREFIX: &str = "asks-wake:";

/// Whether a runtime launch receipt was started by the owner (every start
/// except a reviewed relaunch).
pub fn owner_initiated_runtime_receipt(receipt: &StockRuntimeReceipt) -> bool {
    !receipt.action_id.as_str().starts_with(REVIEWED_RELAUNCH_ACTION_PREFIX)
}

/// The agent's latest runtime launch receipt (highest `expected_generation`,
/// then `updated_at`), whatever its stage.
pub fn latest_runtime_receipt<'a>(
    store: &'a crate::session::model::CutexSessionStore,
    cutex_session_id: &str,
) -> Option<&'a StockRuntimeReceipt> {
    store
        .explicit_launch_receipts
        .values()
        .filter_map(|receipt| match receipt {
            ExplicitLaunchActionReceipt::Runtime(receipt)
                if receipt.review.subject.cutex_session_id.as_str() == cutex_session_id =>
            {
                Some(receipt)
            }
            _ => None,
        })
        .max_by_key(|receipt| {
            (
                receipt.expected_generation,
                chrono::DateTime::parse_from_rfc3339(&receipt.updated_at).ok(),
            )
        })
}

/// The owner's action a reviewed relaunch on `prior` rests on: `prior`
/// itself when the owner started it; for a relaunch on an earlier relaunch,
/// the latest owner-started Ready receipt of the agent with the same
/// contract and configuration (a relaunch copies that review). Falls back to
/// `prior` when retention pruned it.
pub fn original_owner_reviewed_action<'a>(
    store: &'a crate::session::model::CutexSessionStore,
    prior: &'a StockRuntimeReceipt,
) -> &'a AgentActionId {
    if owner_initiated_runtime_receipt(prior) {
        return &prior.action_id;
    }
    store
        .explicit_launch_receipts
        .values()
        .filter_map(|receipt| match receipt {
            ExplicitLaunchActionReceipt::Runtime(receipt)
                if receipt.review.subject.cutex_session_id == prior.review.subject.cutex_session_id
                    && owner_initiated_runtime_receipt(receipt)
                    && receipt.stage == StockRuntimeStage::Ready
                    && receipt.error.is_none()
                    && receipt.review.contract == prior.review.contract
                    && receipt.review.configuration == prior.review.configuration =>
            {
                Some(receipt)
            }
            _ => None,
        })
        .max_by_key(|receipt| {
            (
                receipt.expected_generation,
                chrono::DateTime::parse_from_rfc3339(&receipt.updated_at).ok(),
            )
        })
        .map_or(&prior.action_id, |receipt| &receipt.action_id)
}

pub(crate) fn reviewed_relaunch_receipt_with<'a>(
    store: &'a crate::session::model::CutexSessionStore,
    record: &CutexSessionRecord,
    configuration: impl FnOnce(&CutexSessionRecord) -> anyhow::Result<StockConfiguration>,
) -> Option<&'a StockRuntimeReceipt> {
    let contract = record.explicit_launch.as_ref()?;
    if crate::agent_management::agent_execution_blocked(&record) || record.app_server_launch_claim_id.is_some() {
        return None;
    }
    let latest = latest_runtime_receipt(store, &record.cutex_session_id)?;
    let eligible = latest.stage == StockRuntimeStage::Ready
        && latest.error.is_none()
        && latest.review.job_mcp.is_none()
        && &latest.review.contract == contract
        && configuration(record).is_ok_and(|current| current == latest.review.configuration);
    eligible.then_some(latest)
}

pub(super) fn stock_launch_evidence_at(
    path: &Path,
    record: &CutexSessionRecord,
    action: Option<&AgentActionId>,
    runtime_receipts: bool,
) -> anyhow::Result<crate::session::model::CutexSessionStore> {
    let migration = record.explicit_launch.as_ref()
        .and_then(|contract| contract.migration_action_id.as_ref());
    let actions: Vec<_> = action.into_iter().chain(migration).map(AgentActionId::as_str).collect();
    crate::session::store::stock_evidence_at(
        path, record, &actions, runtime_receipts.then_some("runtime"),
    )
}

fn save_receipt(path: &Path, receipt: &StockRuntimeReceipt) -> anyhow::Result<()> {
    crate::session::store::update_receipt_row::<crate::session::store::ExplicitLaunchReceipts>(
        path,
        receipt.action_id.as_str(),
        Some(ExplicitLaunchActionReceipt::Runtime(receipt.clone())),
    )
    .map(drop)
}

/// Native reads config.toml at process startup, and 0.156.1 reports the
/// legacy Cutex projection marker as an unrecognized user setting. The agent
/// config is user-editable state whose manifest hash is historical evidence,
/// never a launch gate, so remove the marker in place before validation.
/// Unknown projection versions fail closed; a marker-less config is untouched.
pub(super) fn sanitize_shared_projection_marker(
    contract: &ExplicitLaunchContract,
) -> anyhow::Result<()> {
    contract.validate()?;
    let bundle: StockBundle = serde_json::from_slice(&std::fs::read(&contract.bundle_manifest)?)
        .map_err(|error| anyhow::anyhow!("invalid stock bundle manifest: {error}"))?;
    let config = &bundle.shared_config.path;
    anyhow::ensure!(
        config.canonicalize()? == contract.native_home.canonicalize()?.join("config.toml"),
        "shared config must live in the native home"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let permissions = std::fs::metadata(&contract.native_home)?.permissions();
        anyhow::ensure!(
            permissions.mode() & 0o077 == 0,
            "native home must remain private before projection update"
        );
    }
    let raw = std::fs::read_to_string(config)?;
    if let Some(projected) = crate::launch::stock::remove_projection_marker(&raw)? {
        crate::config::atomic::write_private_bytes_atomic(config, projected.as_bytes())?;
    }
    Ok(())
}

fn active(record: &CutexSessionRecord, id: &CutexSessionId) -> anyhow::Result<()> {
    anyhow::ensure!(
        record.cutex_session_id == id.as_str()
            && !crate::agent_management::agent_execution_blocked(&record)
            && (record.is_owned_session() || (record.agent_enabled
            && record.registration_class == crate::agent_bus::model::AgentRegistrationClass::Persistent)),
        "active Cutex agent or owned session runtime required"
    );
    Ok(())
}
/// Called by the owned-child adapter only after exact process stop proof.
pub fn commit_stock_runtime_stop(path: &Path, expected: &CutexSessionRecord) -> anyhow::Result<()> {
    with_locked_session_rows(path, |rows| {
        let current = rows
            .session(&expected.cutex_session_id)
            .ok_or_else(|| anyhow::anyhow!("stock record missing after stop"))?;
        anyhow::ensure!(
            current.app_server_runtime == expected.app_server_runtime
                && current.runtime_generation == expected.runtime_generation
                && current.current_runtime_agent_id == expected.current_runtime_agent_id
                && current.codex_session_id == expected.codex_session_id,
            "stock stopped, but current occurrence changed; no clear"
        );
        if expected.app_server_runtime.is_some() {
            rows.insert_receipt::<crate::session::store::NativeStopReceipts>(expected.cutex_session_id.clone(), crate::session::model::NativeStopReceipt {
                native_id: expected.codex_session_id.clone(), generation: expected.runtime_generation,
                binding: expected.app_server_runtime.clone(),
            });
        }
        if let Some(record) = rows.session_mut(&expected.cutex_session_id) {
            crate::session::runtime_reconciliation::clear_runtime_fields(record, false);
        }
        rows.commit().map(drop)
    })
}

#[cfg(test)]
mod review_digest_tests {
    use super::*;
    use serde_json::json;

    fn record() -> CutexSessionRecord {
        CutexSessionRecord::new(
            "cutex.digest-test".into(),
            Some(uuid::Uuid::new_v4().to_string()),
            "private".into(),
            "/private".into(),
            Some("alpha".into()),
        )
        .unwrap()
    }
    fn review(record: &CutexSessionRecord) -> StockRuntimeReview {
        serde_json::from_value(json!({
            "subject":{"cutex_session_id":record.cutex_session_id,"formal_name":"Explicit formal name","durable_sha256":RuntimeReviewDigestVersion::FullRecordV1.digest(record).unwrap(),"authority_sha256":"a".repeat(64),"current_project_id":null,"revision":record.revision,"runtime_generation":record.runtime_generation},
            "contract":{"version":2,"native_id":record.codex_session_id,"native_home":"/private","bundle_manifest":"/private/manifest","bundle_sha256":"b".repeat(64)},
            "configuration":{"profile_name":"alpha","profile_id":"private-profile","inherited":false,"profile_sha256":"c".repeat(64),"account_sha256":"d".repeat(64),"model":"private-model","reasoning":null,"model_provider":"private","provider":{"name":"private","base_url":"http://127.0.0.1:1/v1","wire_api":"responses","requires_openai_auth":false,"supports_websockets":false},"sandbox":"read-only","approval":"on-request"},
            "restart":true
        })).unwrap()
    }

    fn binding(pid: u32) -> crate::session::model::CutexAppServerRuntimeBinding {
        serde_json::from_value(json!({
            "transport":"unix_socket","endpoint":"unix:///private/native.sock","pid":pid,
            "runtime_dir":"/private/runtime","diagnostic_journal_path":"/private/journal",
            "schema_version":"stock","schema_sha256":"e".repeat(64),"started_at":"2026-11-04T00:00:00Z"
        }))
        .unwrap()
    }

    #[test]
    fn readiness_retries_only_a_precommit_mismatch() {
        // Some(None): committed; Some(Some(refusal)): refused; None: store error.
        let config = || Some(Some(ReadyRefusal::Configuration("config".into())));
        let other = || Some(Some(ReadyRefusal::Other("registration".into())));
        for (first, second, expected, calls_expected) in [
            (Some(None), None, Some(None), 1),
            (config(), Some(None), Some(None), 2),
            (config(), config(), Some(Some("config")), 2),
            (config(), other(), Some(Some("registration")), 2),
            (other(), Some(None), Some(Some("registration")), 1),
            (None, Some(None), None, 1),
            (config(), None, None, 2),
        ] {
            let mut calls = 0;
            let mut steps = [first, second].into_iter();
            let outcome = retry_stock_ready_commit(|| {
                calls += 1;
                steps.next().flatten().ok_or_else(|| anyhow::anyhow!("store unavailable"))
            });
            assert_eq!(calls, calls_expected);
            match expected {
                None => assert_eq!(outcome.unwrap_err().to_string(), "store unavailable"),
                Some(expected) => assert_eq!(outcome.unwrap().as_deref(), expected),
            }
        }
    }

    #[test]
    fn stock_spawn_recheck_retries_only_pa_runtime_read_busy_once() {
        use std::cell::Cell;

        let sqlite_error = |store, phase, code| {
            crate::store::sqlite_contention::context::<()>(
                Err(rusqlite::Error::SqliteFailure(rusqlite::ffi::Error::new(code), None).into()),
                store, phase, "autocommit", 0,
            )
        };
        let pa_busy = || sqlite_error("personal_assistants", "read_runtime_lifecycle", rusqlite::ffi::SQLITE_BUSY);
        for second_error in [None, Some("stock claim changed during gated spawn")] {
            let calls = Cell::new(0);
            let result = retry_stock_spawn_recheck(false, || {
                calls.set(calls.get() + 1);
                if calls.get() == 1 {
                    return pa_busy();
                }
                second_error.map_or(Ok(()), |message| Err(anyhow::anyhow!(message)))
            });
            assert_eq!(calls.get(), 2);
            assert_eq!(result.err().map(|error| error.to_string()).as_deref(), second_error);
        }

        for (store, phase, code, expected_calls) in [
            ("personal_assistants", "read_runtime_lifecycle", rusqlite::ffi::SQLITE_BUSY, 2),
            ("personal_assistants", "read_runtime_lifecycle", rusqlite::ffi::SQLITE_LOCKED, 1),
            ("personal_assistants", "different_phase", rusqlite::ffi::SQLITE_BUSY, 1),
            ("sessions", "read_runtime_lifecycle", rusqlite::ffi::SQLITE_BUSY, 1),
        ] {
            let calls = Cell::new(0);
            let error = retry_stock_spawn_recheck(false, || {
                calls.set(calls.get() + 1);
                sqlite_error(store, phase, code)
            }).unwrap_err();
            assert_eq!(calls.get(), expected_calls, "{error:#}");
            assert!(crate::store::sqlite_contention::describe(&error).unwrap().contains(&format!("sqlite_code={code}")));
        }
    }

    #[test]
    fn stock_spawn_recheck_releases_and_restores_authority_before_retry() {
        let _home = AutomaticStartHome::new();
        let provider = AgentManagementProvider::open_default().unwrap();
        let store = provider.store();
        let _hold = super::super::host_hold::HostHold::enter(store, None, store.lock_mutations().unwrap());
        let releases = super::super::host_hold::host_fence_releases();
        let calls = std::cell::Cell::new(0);
        retry_stock_spawn_recheck(true, || {
            require_stock_fence()?;
            calls.set(calls.get() + 1);
            if calls.get() == 1 {
                return crate::store::sqlite_contention::context(
                    Err(rusqlite::Error::SqliteFailure(rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY), None).into()),
                    "personal_assistants", "read_runtime_lifecycle", "autocommit", 0,
                );
            }
            assert_eq!(super::super::host_hold::host_fence_releases(), releases + 1);
            Ok(())
        }).unwrap();
        assert_eq!(calls.get(), 2);
    }

    #[test]
    fn stock_spawn_recheck_persistent_pa_busy_releases_claim_before_retryable_refusal() {
        let home = AutomaticStartHome::new();
        for (cleanup_fails, owner_edit) in [(false, false), (true, false), (false, true)] {
            let path = home.root.join(format!("rollback-{cleanup_fails}-{owner_edit}/cutex-sessions.json"));
            let mut record = record();
            let mut review = review(&record);
            review.restart = false;
            record.explicit_launch = Some(review.contract.clone());
            let time = StockClaimTime {
                prior: record.updated_at.clone(),
                claimed: "2030-01-01T00:00:00Z".into(),
            };
            record.updated_at = if owner_edit { "2030-01-01T00:00:01Z".into() } else { time.claimed.clone() };
            let receipt = StockRuntimeReceipt {
                action_id: AgentActionId::new("kit-first").unwrap(),
                review,
                stage: StockRuntimeStage::Claimed,
                claim_id: "first-claim".into(),
                runtime_agent_id: "stock.kit-first".into(),
                expected_generation: record.runtime_generation + 1,
                binding: None,
                publication: None,
                error: None,
                updated_at: time.claimed.clone(),
                launch_cwd: None,
            };
            record.app_server_launch_claim_id = Some(receipt.claim_id.clone());
            let key = record.cutex_session_id.clone();
            with_locked_session_rows(&path, |rows| {
                rows.insert_session(key.clone(), record.clone());
                rows.insert_receipt::<crate::session::store::ExplicitLaunchReceipts>(
                    receipt.action_id.to_string(), ExplicitLaunchActionReceipt::Runtime(receipt.clone()),
                );
                rows.commit().map(drop)
            }).unwrap();
            let started = std::time::Instant::now();
            let calls = std::cell::Cell::new(0);
            let busy = retry_stock_spawn_recheck(false, || {
                if calls.replace(calls.get() + 1) == 1 {
                    assert!(started.elapsed() >= std::time::Duration::from_millis(25));
                }
                crate::store::sqlite_contention::context(
                    Err(rusqlite::Error::SqliteFailure(rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY_RECOVERY), None).into()),
                    "personal_assistants", "read_runtime_lifecycle", "autocommit", 0,
                )
            }).unwrap_err();
            let error = settle_stock_pa_busy(&path, &receipt, Some(&time), false, || {
                anyhow::ensure!(!cleanup_fails, "private gated child stop failed");
                Ok(())
            }, busy);
            assert_eq!(calls.get(), 2);
            let refusal = crate::management::v2::server::pa_runtime_admission_error(&error).unwrap();
            assert!(refusal.details["sqliteContention"].as_str().unwrap().contains("sqlite_extended_code=261"));
            let store = load_cutex_session_store_from_path(&path).unwrap();
            let current = &store.sessions[&key];
            let Some(ExplicitLaunchActionReceipt::Runtime(saved)) = store.explicit_launch_receipts.get(receipt.action_id.as_str()) else {
                panic!("stock receipt missing");
            };
            if cleanup_fails || owner_edit {
                assert_eq!(refusal.code, "runtime_mutation_failed");
                assert!(!refusal.retryable);
                assert_eq!(current.updated_at, record.updated_at);
                assert_eq!(current.app_server_launch_claim_id.is_some(), cleanup_fails);
                assert_eq!(saved.stage, if cleanup_fails { StockRuntimeStage::Claimed } else { StockRuntimeStage::Abandoned });
            } else {
                assert_eq!(refusal.code, "admission_busy");
                assert!(refusal.retryable);
                assert!(!crate::session::archive::record_has_runtime_claim(current));
                assert_eq!(current.updated_at, time.prior);
                assert_eq!(current.runtime_generation, record.runtime_generation);
                assert_eq!(saved.stage, StockRuntimeStage::Abandoned);
            }
        }
    }

    #[test]
    fn first_stock_start_records_online_without_notifying_the_new_agent() {
        if crate::test_support::test_runs_in_private_home(
            "agent_management::stock_runtime::review_digest_tests::first_stock_start_records_online_without_notifying_the_new_agent",
        ) {
            return;
        }
        use crate::agent_bus::operation_notices::{Actor, ActorScope};
        let _actor = ActorScope::enter(Actor::Owner);
        let mut new_agent = record();
        new_agent.agent_enabled = true;
        let mut reviewed = review(&new_agent);
        reviewed.restart = false;
        let receipt = StockRuntimeReceipt {
            action_id: AgentActionId::new("owner-create-first-start").unwrap(),
            review: reviewed,
            stage: StockRuntimeStage::Ready,
            claim_id: "first-start".into(),
            runtime_agent_id: "stock.first-start".into(),
            expected_generation: 1,
            binding: Some(binding(4242)),
            publication: None,
            error: None,
            updated_at: "2026-12-10T00:00:00Z".into(),
            launch_cwd: None,
        };
        let path = crate::session::store::cutex_sessions_path().unwrap();
        with_locked_session_rows(&path, |rows| {
            rows.insert_session(new_agent.cutex_session_id.clone(), new_agent.clone());
            stock_runtime_notice(rows, &receipt, false);
            rows.commit().map(drop)
        }).unwrap();

        let db = rusqlite::Connection::open(crate::config::paths::config_dir().unwrap()
            .join("cutex-sessions.sqlite3")).unwrap();
        let updated = db.execute("UPDATE operation_notice_facts SET fact=json_set(fact,'$.at',?) WHERE
            id='runtime:owner-create-first-start' AND json_extract(fact,'$.change')='online'",
            [chrono::Utc::now().timestamp() - 31]).unwrap();
        assert_eq!(updated, 1);
        let bus = crate::management::v2::agent_bus_state::agent_bus_message_repository().unwrap();
        assert_eq!(crate::agent_bus::operation_notices::drain(bus).unwrap(), 0);
        assert!(bus.pending_v2().unwrap().is_empty());
    }

    #[test]
    fn failed_pa_hook_verification_abandons_only_the_claimed_occurrence_and_reports_stop_failure() {
        let _home=crate::profiles::lifecycle::tests::TestHome::new();
        struct Runtime {stopped:bool,cleaned:bool,retained:bool,fail:bool}
        impl StockRuntimeExecutor for Runtime {
            fn publication(&mut self,_:&StockRuntimeReceipt)->anyhow::Result<StockPublication>{panic!("no spawn")}
            fn published_owner_absent(&mut self,_:&StockRuntimeReceipt)->anyhow::Result<bool>{panic!("no probe")}
            fn spawn(&mut self,_:&CutexSessionRecord,_:&StockBundle,_:&StockRuntimeReceipt)->anyhow::Result<CutexAppServerRuntimeBinding>{panic!("no spawn")}
            fn connect(&mut self,_:&CutexSessionRecord,_:&StockRuntimeReceipt)->anyhow::Result<()>{panic!("no reconnect")}
            fn stop(&mut self,record:&CutexSessionRecord)->anyhow::Result<()> {
                assert_eq!(record.app_server_launch_claim_id.as_deref(),Some("pa-claim"));
                assert_eq!(record.app_server_runtime.as_ref().unwrap().pid,4242);
                if self.fail {anyhow::bail!("fixture stop refused")}
                self.stopped=true;Ok(())
            }
            fn cleanup_owned(&mut self)->anyhow::Result<()>{self.cleaned=true;Ok(())}
            fn retain_owner(&mut self){self.retained=true;}
        }
        for fail in [false,true] {
            let path=crate::session::store::cutex_sessions_path().unwrap();let mut record=record();
            record.app_server_launch_claim_id=Some("pa-claim".into());record.app_server_runtime=Some(binding(4242));
            let receipt=StockRuntimeReceipt {action_id:AgentActionId::new(if fail {"failed-stop"}else{"stopped"}).unwrap(),review:review(&record),stage:StockRuntimeStage::Spawned,claim_id:"pa-claim".into(),runtime_agent_id:"stock.pa".into(),expected_generation:1,binding:record.app_server_runtime.clone(),publication:None,error:None,updated_at:"2026-11-27T00:00:00Z".into(),launch_cwd:None};
            let mut sessions=crate::session::store::load_cutex_session_store_from_path(&path).unwrap();sessions.sessions.insert(record.cutex_session_id.clone(),record.clone());crate::session::store::save_cutex_session_store_to_path(&path,&sessions).unwrap();
            let mut runtime=Runtime{stopped:false,cleaned:false,retained:false,fail};
            let result=abandon_unready_spawn(&path,&CutexSessionId::new(record.cutex_session_id.as_str()).unwrap(),receipt,&mut runtime,crate::personal_assistants::Fault("assistant_write_check_unsupported").into()).unwrap();
            if fail {assert_eq!(result.stage,StockRuntimeStage::Spawned);assert!(runtime.retained && !runtime.stopped && !runtime.cleaned);assert!(result.error.unwrap().contains("stopping the spawned runtime failed"));}
            else{assert_eq!(result.stage,StockRuntimeStage::Abandoned);assert!(runtime.stopped && runtime.cleaned && !runtime.retained);}
        }
    }

    /// 2026-11-04 EVA: s7-activity's start was Abandoned (agent bus 10060
    /// during readiness), so every exact retry of its create refused. A start
    /// that provably left nothing running now gets a fresh attempt; one still
    /// bound or in progress is resumed as before.
    #[test]
    fn a_start_that_left_nothing_running_gets_a_fresh_attempt() {
        use super::super::runtime_permit::current_runtime_attempt;
        let mut record = record();
        let reviewed = review(&record);
        let base = "managed-runtime:create-1";
        let receipt = |action: &str, stage: StockRuntimeStage| StockRuntimeReceipt {
            launch_cwd: None,
            action_id: AgentActionId::new(action).unwrap(),
            review: reviewed.clone(),
            stage,
            claim_id: format!("{action}-claim"),
            runtime_agent_id: format!("stock.{action}"),
            expected_generation: 1,
            binding: Some(binding(4242)),
            publication: None,
            error: None,
            updated_at: "2026-11-04T05:35:40Z".into(),
        };
        let store = |receipts: Vec<StockRuntimeReceipt>| {
            let mut store = crate::session::model::CutexSessionStore::default();
            for receipt in receipts {
                store.explicit_launch_receipts.insert(receipt.action_id.to_string(), ExplicitLaunchActionReceipt::Runtime(receipt));
            }
            store
        };
        let attempt = |store: &crate::session::model::CutexSessionStore, record: &CutexSessionRecord| {
            let (id, prior) = current_runtime_attempt(base, store, Some(record)).unwrap();
            (id.as_str().to_string(), prior.map(|prior| prior.stage.clone()))
        };
        // Nothing yet: the first attempt.
        assert_eq!(attempt(&store(vec![]), &record), (base.to_string(), None));
        // Ready and still bound: the same attempt (a reconnect, not a start).
        let ready = store(vec![receipt(base, StockRuntimeStage::Ready)]);
        record.app_server_runtime = Some(binding(4242));
        assert_eq!(attempt(&ready, &record), (base.to_string(), Some(StockRuntimeStage::Ready)));
        // Ready but stopped or replaced since: fresh.
        record.app_server_runtime = None;
        assert_eq!(attempt(&ready, &record), (format!("{base}:2"), None));
        record.app_server_runtime = Some(binding(5151));
        assert_eq!(attempt(&ready, &record), (format!("{base}:2"), None));
        // A claim in flight keeps the current attempt.
        record.app_server_launch_claim_id = Some("claim".into());
        assert_eq!(attempt(&ready, &record).0, base);
        record.app_server_launch_claim_id = None;
        // Abandoned: fresh, whatever the record says.
        let abandoned = store(vec![receipt(base, StockRuntimeStage::Abandoned)]);
        assert_eq!(attempt(&abandoned, &record), (format!("{base}:2"), None));
        // A later attempt in progress is resumed as is; abandoned again: the next.
        let second = format!("{base}:2");
        let resumed = store(vec![receipt(base, StockRuntimeStage::Abandoned), receipt(&second, StockRuntimeStage::Spawned)]);
        assert_eq!(attempt(&resumed, &record), (second.clone(), Some(StockRuntimeStage::Spawned)));
        let again = store(vec![receipt(base, StockRuntimeStage::Abandoned), receipt(&second, StockRuntimeStage::Abandoned)]);
        assert_eq!(attempt(&again, &record), (format!("{base}:3"), None));
    }

    #[test]
    fn ordinary_owner_admission_does_not_require_managed_identity() {
        let mut record = record();
        let id = CutexSessionId::new(record.cutex_session_id.clone()).unwrap();
        assert!(active(&record, &id).is_err());
        record.explicit_launch = Some(review(&record).contract);
        record.agent_enabled = false;
        record.formal_agent_name = None;
        record.registration_class = crate::agent_bus::model::AgentRegistrationClass::LocalOnly;
        active(&record, &id).unwrap();
        assert!(!crate::session::metadata::cutex_session_is_managed(&record));
        record.formal_agent_name = Some("unexpected identity".into());
        assert!(active(&record, &id).is_err());
    }

    #[test]
    fn runtime_review_digest_v2_excludes_only_two_observations() {
        let base = record();
        let old = RuntimeReviewDigestVersion::FullRecordV1
            .digest(&base)
            .unwrap();
        assert_eq!(old, super::super::store::request_sha256(&base).unwrap());
        let expected = RuntimeReviewDigestVersion::SemanticV2
            .digest(&base)
            .unwrap();
        let mut refreshed = base.clone();
        refreshed.last_seen_at = Some("2030-01-01T00:00:00Z".into());
        refreshed.updated_at = "2030-01-01T00:00:00Z".into();
        assert_eq!(
            RuntimeReviewDigestVersion::SemanticV2
                .digest(&refreshed)
                .unwrap(),
            expected
        );
        assert_ne!(
            RuntimeReviewDigestVersion::FullRecordV1
                .digest(&refreshed)
                .unwrap(),
            old
        );
        // Exact serialized input contains all other present fields, including
        // future fields: no handwritten allowlist can silently omit one.
        let mut semantic = serde_json::to_value(&base).unwrap();
        semantic.as_object_mut().unwrap().remove("last_seen_at");
        semantic.as_object_mut().unwrap().remove("updated_at");
        assert_eq!(
            super::super::store::request_sha256(&semantic).unwrap(),
            expected
        );
        for (field, value) in [
            ("revision", json!(base.revision + 1)),
            ("runtime_generation", json!(1)),
            ("cutex_session_id", json!("cutex.other")),
            ("codex_session_id", json!(uuid::Uuid::new_v4().to_string())),
            ("profile", json!("beta")),
            ("formal_agent_name", json!("different formal name")),
            ("managed_cwd", json!("/different")),
            ("model_defaults", json!("different-model")),
            ("permission_defaults", json!("full-access")),
            ("approval_policy", json!("never")),
            ("app_server_launch_claim_id", json!("different-claim")),
            ("runtime_pid", json!(42)),
            ("current_runtime_agent_id", json!("stock.other")),
            ("lifecycle", json!("retired")),
            ("agent_enabled", json!(!base.agent_enabled)),
            ("agent_groups", json!(["different-group"])),
            ("default_cli_args", json!(["--different"])),
            (
                "app_server_runtime",
                json!({"transport":"unix_socket","endpoint":"unix:///private/s","pid":42,"runtime_dir":"/private","auth_token_path":null,"diagnostic_journal_path":"/private/j","schema_version":"private","schema_sha256":"e".repeat(64),"started_at":"2030-01-01T00:00:00Z"}),
            ),
        ] {
            let mut value_record = serde_json::to_value(&base).unwrap();
            value_record[field] = value;
            let changed: CutexSessionRecord = serde_json::from_value(value_record).unwrap();
            assert_ne!(
                RuntimeReviewDigestVersion::SemanticV2
                    .digest(&changed)
                    .unwrap(),
                expected,
                "{field}"
            );
        }
    }

    #[test]
    fn runtime_review_version_legacy_wire_and_unknown_versions() {
        let legacy = review(&record());
        assert_eq!(
            legacy.digest_version,
            RuntimeReviewDigestVersion::FullRecordV1
        );
        let bytes = serde_json::to_vec(&legacy).unwrap();
        assert!(!String::from_utf8_lossy(&bytes).contains("digest_version"));
        assert_eq!(
            serde_json::to_vec(&serde_json::from_slice::<StockRuntimeReview>(&bytes).unwrap())
                .unwrap(),
            bytes
        );
        for version in [0, 3, 255, 256] {
            let mut raw = serde_json::to_value(&legacy).unwrap();
            raw["digest_version"] = json!(version);
            assert!(serde_json::from_value::<StockRuntimeReview>(raw).is_err());
        }
        let mut new = legacy.clone();
        new.digest_version = RuntimeReviewDigestVersion::SemanticV2;
        assert_eq!(serde_json::to_value(&new).unwrap()["digest_version"], 2);
        assert_ne!(new, legacy);
    }

    #[test]
    fn persisted_prepared_runtime_receipt_defers_native_transition() {
        // r219: the Task Service admission fence is gone. The persisted
        // Prepared receipt alone defers old-owner delivery until Ready.
        let root = std::env::temp_dir().join(format!("runtime-admission-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        let path = root.join("sessions.json");
        let mut record = record();
        let review = review(&record);
        record.explicit_launch = Some(review.contract.clone());
        let action = AgentActionId::new("gated-connect").unwrap();
        let receipt = StockRuntimeReceipt {
            launch_cwd: Some(record.cwd.clone()),
            action_id: action.clone(), review, stage: StockRuntimeStage::Prepared,
            claim_id: "gated-claim".into(), runtime_agent_id: "stock.gated".into(),
            expected_generation: 1, binding: None, publication: None, error: None,
            updated_at: "2030-01-01T00:00:00Z".into(),
        };
        let mut store = crate::session::model::CutexSessionStore::default();
        store.sessions.insert(record.cutex_session_id.clone(), record.clone());
        assert!(!native_runtime_transition_pending(&store, &record));
        crate::session::store::save_cutex_session_store_to_path(&path, &store).unwrap();
        save_receipt(&path, &receipt).unwrap();
        let pending = load_cutex_session_store_from_path(&path).unwrap();
        assert!(
            native_runtime_transition_pending(&pending, &record),
            "persisted intent must defer old-owner delivery"
        );
        let mut ready = pending;
        if let ExplicitLaunchActionReceipt::Runtime(receipt) = ready.explicit_launch_receipts.get_mut(action.as_str()).unwrap() {
            receipt.stage = StockRuntimeStage::Ready;
        }
        assert!(!native_runtime_transition_pending(&ready, &record), "Ready releases delivery guard");
        // A still-held claim must defer even if a historical Ready receipt exists.
        let mut claimed = record.clone();
        claimed.app_server_launch_claim_id = Some("gated-claim".into());
        assert!(native_runtime_transition_pending(&ready, &claimed));
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Owner approval 2026-10-14: the reviewed-relaunch evidence is the
    /// agent's latest runtime receipt, Ready, error- and Job-MCP-free, with
    /// the current contract and configuration.
    #[test]
    fn reviewed_relaunch_needs_the_latest_matching_ready_receipt() {
        let mut record = record();
        let reviewed = review(&record);
        record.explicit_launch = Some(reviewed.contract.clone());
        let same = |_: &CutexSessionRecord| Ok(reviewed.configuration.clone());
        let receipt = |action: &str, generation: u64, stage: StockRuntimeStage, at: &str| StockRuntimeReceipt {
            launch_cwd: None,
            action_id: AgentActionId::new(action).unwrap(),
            review: reviewed.clone(),
            stage,
            claim_id: format!("{action}-claim"),
            runtime_agent_id: format!("stock.{action}"),
            expected_generation: generation,
            binding: None,
            publication: None,
            error: None,
            updated_at: at.into(),
        };
        let with = |receipts: Vec<StockRuntimeReceipt>| {
            let mut store = crate::session::model::CutexSessionStore::default();
            store.sessions.insert(record.cutex_session_id.clone(), record.clone());
            for receipt in receipts {
                store.explicit_launch_receipts.insert(
                    receipt.action_id.to_string(),
                    ExplicitLaunchActionReceipt::Runtime(receipt),
                );
            }
            store
        };
        let ready = receipt("owner-start", 1, StockRuntimeStage::Ready, "2030-01-01T00:00:00Z");
        // Never launched, or the receipt was pruned by retention.
        assert!(reviewed_relaunch_receipt_with(&with(vec![]), &record, same).is_none());
        // Eligible.
        let store = with(vec![ready.clone()]);
        assert_eq!(
            reviewed_relaunch_receipt_with(&store, &record, same).map(|r| r.action_id.as_str()),
            Some("owner-start")
        );
        // Configuration changed (profile, model, permissions...).
        let mut changed = reviewed.configuration.clone();
        changed.model = "different".into();
        assert!(reviewed_relaunch_receipt_with(&store, &record, |_| Ok(changed.clone())).is_none());
        assert!(reviewed_relaunch_receipt_with(&store, &record, |_| anyhow::bail!("profile gone")).is_none());
        // Contract changed (another native / bundle).
        let mut moved = record.clone();
        let mut contract = reviewed.contract.clone();
        contract.bundle_sha256 = crate::role_revision::Sha256::new("e".repeat(64)).unwrap();
        moved.explicit_launch = Some(contract);
        assert!(reviewed_relaunch_receipt_with(&store, &moved, same).is_none());
        // Open launch claim, archived record, not explicit launch.
        let mut claimed = record.clone();
        claimed.app_server_launch_claim_id = Some("claim".into());
        assert!(reviewed_relaunch_receipt_with(&store, &claimed, same).is_none());
        let mut plain = record.clone();
        plain.explicit_launch = None;
        assert!(reviewed_relaunch_receipt_with(&store, &plain, same).is_none());
        // A newer failed / abandoned / pending launch hides an older Ready one.
        for stage in [StockRuntimeStage::Abandoned, StockRuntimeStage::Prepared, StockRuntimeStage::Spawned] {
            let newer = receipt("later", 2, stage, "2030-01-02T00:00:00Z");
            assert!(reviewed_relaunch_receipt_with(&with(vec![ready.clone(), newer]), &record, same).is_none());
        }
        let same_generation = receipt("retry", 1, StockRuntimeStage::Abandoned, "2030-01-02T00:00:00Z");
        assert!(reviewed_relaunch_receipt_with(&with(vec![ready.clone(), same_generation]), &record, same).is_none());
        // Older failures do not matter.
        let older = receipt("earlier", 0, StockRuntimeStage::Abandoned, "2029-12-31T00:00:00Z");
        assert!(reviewed_relaunch_receipt_with(&with(vec![ready.clone(), older]), &record, same).is_some());
        // Ready with an error (readiness incomplete). (A Job MCP review is
        // refused the same way; its fixture needs a live Job daemon.)
        let mut errored = ready.clone();
        errored.error = Some("readiness incomplete".into());
        assert!(reviewed_relaunch_receipt_with(&with(vec![errored]), &record, same).is_none());
        // Another agent's receipt is no evidence.
        let mut foreign = ready.clone();
        foreign.review.subject.cutex_session_id = CutexSessionId::new("cutex.other").unwrap();
        assert!(reviewed_relaunch_receipt_with(&with(vec![foreign]), &record, same).is_none());
    }

    /// A relaunch on an earlier relaunch still names the owner's original
    /// reviewed action (lead request 2026-10-14); a relaunch receipt is not
    /// owner-initiated; the latest receipt is found by generation.
    #[test]
    fn reviewed_relaunch_names_the_original_owner_action() {
        let mut record = record();
        let reviewed = review(&record);
        record.explicit_launch = Some(reviewed.contract.clone());
        let receipt = |action: &str, generation: u64, at: &str| StockRuntimeReceipt {
            launch_cwd: None,
            action_id: AgentActionId::new(action).unwrap(),
            review: reviewed.clone(),
            stage: StockRuntimeStage::Ready,
            claim_id: format!("{action}-claim"),
            runtime_agent_id: format!("stock.{generation}"),
            expected_generation: generation,
            binding: None,
            publication: None,
            error: None,
            updated_at: at.into(),
        };
        let owner = receipt("api-runtime-owner", 1, "2030-01-01T00:00:00Z");
        let first = receipt("asks-wake:cutex.director:one", 2, "2030-01-02T00:00:00Z");
        let second = receipt("asks-wake:cutex.director:two", 3, "2030-01-03T00:00:00Z");
        assert!(owner_initiated_runtime_receipt(&owner));
        assert!(!owner_initiated_runtime_receipt(&first));
        let mut store = crate::session::model::CutexSessionStore::default();
        store.sessions.insert(record.cutex_session_id.clone(), record.clone());
        for receipt in [&owner, &first, &second] {
            store.explicit_launch_receipts.insert(
                receipt.action_id.to_string(),
                ExplicitLaunchActionReceipt::Runtime(receipt.clone()),
            );
        }
        let latest = latest_runtime_receipt(&store, &record.cutex_session_id).unwrap();
        assert_eq!(latest.action_id.as_str(), "asks-wake:cutex.director:two");
        assert_eq!(original_owner_reviewed_action(&store, latest).as_str(), "api-runtime-owner");
        assert_eq!(original_owner_reviewed_action(&store, &owner).as_str(), "api-runtime-owner");
        // Owner receipt pruned by retention: the relaunch's own id.
        store.explicit_launch_receipts.remove("api-runtime-owner");
        let latest = latest_runtime_receipt(&store, &record.cutex_session_id).unwrap();
        assert_eq!(original_owner_reviewed_action(&store, latest).as_str(), "asks-wake:cutex.director:two");
    }

    /// Startup cleanup of owner-stop marks (lead request 2026-10-14): drop
    /// a mark only when the agent is gone, online, or the owner started it
    /// since (online intent, and for an explicit-launch agent an
    /// owner-started Ready latest receipt); keep every other; idempotent.
    #[test]
    fn stale_owner_marks_keep_valid_marks() {
        use crate::asks::wake::{stale_owner_marks, StaleOwnerMark};
        let plain = |id: &str| {
            CutexSessionRecord::new(id.into(), Some(uuid::Uuid::new_v4().to_string()), "p".into(), "/p".into(), None).unwrap()
        };
        let mut explicit = record();
        let reviewed = review(&explicit);
        explicit.explicit_launch = Some(reviewed.contract.clone());
        let mut relaunched = explicit.clone();
        relaunched.cutex_session_id = "cutex.relaunched".into();
        let receipt = |action: &str, subject: &str| {
            let mut review = reviewed.clone();
            review.subject.cutex_session_id = CutexSessionId::new(subject).unwrap();
            StockRuntimeReceipt {
                launch_cwd: None,
                action_id: AgentActionId::new(action).unwrap(),
                review,
                stage: StockRuntimeStage::Ready,
                claim_id: "claim".into(),
                runtime_agent_id: "stock.x".into(),
                expected_generation: 1,
                binding: None,
                publication: None,
                error: None,
                updated_at: "2030-01-01T00:00:00Z".into(),
            }
        };
        let mut sessions = crate::session::model::CutexSessionStore::default();
        for record in [plain("cutex.online"), plain("cutex.plain-started"), plain("cutex.plain-stopped"), explicit.clone(), relaunched.clone()] {
            sessions.sessions.insert(record.cutex_session_id.clone(), record);
        }
        for receipt in [receipt("api-runtime-owner", &explicit.cutex_session_id), receipt("asks-wake:cutex.d:1", "cutex.relaunched")] {
            sessions.explicit_launch_receipts.insert(receipt.action_id.to_string(), ExplicitLaunchActionReceipt::Runtime(receipt));
        }
        let mut intents = crate::session::runtime_intent::IntentState::default();
        for id in ["cutex.plain-started", explicit.cutex_session_id.as_str(), "cutex.relaunched"] {
            intents.intents.insert(id.into(), Default::default());
        }
        let mut state = crate::asks::store::AskState::default();
        for id in ["cutex.gone", "cutex.online", "cutex.plain-started", "cutex.plain-stopped", explicit.cutex_session_id.as_str(), "cutex.relaunched"] {
            state.owner_offline.insert(id.into());
        }
        let online = |record: &CutexSessionRecord| record.cutex_session_id == "cutex.online";
        let mut stale = stale_owner_marks(&state, &sessions, &intents, &online);
        stale.sort_by(|a, b| a.0.cmp(&b.0));
        let mut expected = vec![
            ("cutex.gone".to_string(), StaleOwnerMark::Removed),
            ("cutex.online".to_string(), StaleOwnerMark::Online),
            ("cutex.plain-started".to_string(), StaleOwnerMark::OwnerStarted),
            (explicit.cutex_session_id.clone(), StaleOwnerMark::OwnerStarted),
        ];
        expected.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(stale, expected);
        for (id, _) in &stale {
            state.owner_offline.remove(id);
        }
        // Still valid: offline with no later owner start, or only a relaunch.
        assert_eq!(
            state.owner_offline.iter().map(String::as_str).collect::<Vec<_>>(),
            ["cutex.plain-stopped", "cutex.relaunched"]
        );
        assert!(stale_owner_marks(&state, &sessions, &intents, &online).is_empty(), "idempotent");
    }

    struct NeverRuntime;
    impl StockRuntimeExecutor for NeverRuntime {
        fn publication(&mut self, _: &StockRuntimeReceipt) -> anyhow::Result<StockPublication> {
            panic!("unexpected runtime")
        }
        fn published_owner_absent(&mut self, _: &StockRuntimeReceipt) -> anyhow::Result<bool> {
            panic!("unexpected runtime")
        }
        fn stop(&mut self, _: &CutexSessionRecord) -> anyhow::Result<()> {
            panic!("unexpected runtime")
        }
        fn spawn(
            &mut self,
            _: &CutexSessionRecord,
            _: &StockBundle,
            _: &StockRuntimeReceipt,
        ) -> anyhow::Result<CutexAppServerRuntimeBinding> {
            panic!("unexpected runtime")
        }
        fn connect(
            &mut self,
            _: &CutexSessionRecord,
            _: &StockRuntimeReceipt,
        ) -> anyhow::Result<()> {
            panic!("unexpected runtime")
        }
        fn cleanup_owned(&mut self) -> anyhow::Result<()> {
            panic!("unexpected runtime")
        }
        fn retain_owner(&mut self) {
            panic!("unexpected runtime")
        }
    }

    /// These entry tests use default AskStore paths, so hold the same HOME
    /// lock as other environment fixtures and keep a marked profile-local home.
    struct AutomaticStartHome {
        root: std::path::PathBuf,
        previous: [Option<std::ffi::OsString>; 3],
        _guard: std::sync::MutexGuard<'static, ()>,
    }
    impl AutomaticStartHome {
        fn new() -> Self {
            let guard = crate::config::paths::test_home_env_lock();
            let root = crate::config::paths::real_user_home().unwrap()
                .join(format!(".cutex-test-auto-start-{}", uuid::Uuid::new_v4().simple()));
            crate::profiles::materialize::create_private_dir_all(&root).unwrap();
            std::fs::write(root.join(crate::config::paths::PRIVATE_HOME_MARKER), b"test").unwrap();
            let previous = [std::env::var_os("HOME"), std::env::var_os("CUTEX_TEST_PRIVATE_HOME"), std::env::var_os("TETHYS_UNE_TEST_PRIVATE_HOME")];
            unsafe {
                std::env::set_var("HOME", &root);
                std::env::remove_var("TETHYS_UNE_TEST_PRIVATE_HOME"); std::env::set_var("CUTEX_TEST_PRIVATE_HOME", &root);
            }
            Self { root, previous, _guard: guard }
        }
    }
    impl Drop for AutomaticStartHome {
        fn drop(&mut self) {
            for (name, previous) in ["HOME", "CUTEX_TEST_PRIVATE_HOME", "TETHYS_UNE_TEST_PRIVATE_HOME"].into_iter().zip(self.previous.iter()) {
                unsafe { match previous {
                    Some(value) => std::env::set_var(name, value),
                    None => std::env::remove_var(name),
                }}
            }
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    #[cfg(any(target_os = "linux", windows))]
    mod native_token_metadata_tests {
        include!("native_token_metadata_tests.rs");
    }

    fn schedule_stop_at_start_fence(explicit: bool) {
        let home = AutomaticStartHome::new();
        let provider = AgentManagementProvider::open_default().unwrap();
        let asks = crate::asks::store::AskStore::open_default().unwrap();
        let id = CutexSessionId::new(format!("cutex.{}", uuid::Uuid::new_v4())).unwrap();
        {
            let _fence = provider.store().lock_mutations().unwrap();
            provider.require_automatic_runtime_start_unpaused(&id).unwrap();
            // Owner stop commits after a successful scheduling preflight.
            asks.with_state(|state| { state.owner_offline.insert(id.as_str().to_owned()); }).unwrap();
        }
        let before = asks.snapshot().unwrap();
        let missing = home.root.join("never-created.json");
        let until = std::time::Instant::now() + std::time::Duration::from_secs(3);
        let error = loop {
            let result = if explicit {
                provider.execute_reviewed_relaunch(&missing, &id, "owner-schedule:test",
                    &AgentActionId::new("schedule-stop-race").unwrap(), &mut NeverRuntime).map(|_| ())
            } else {
                provider.with_automatic_runtime_start(&id, || -> anyhow::Result<()> {
                    panic!("an owner stop must prevent the automatic runtime effect")
                })
            };
            let error = result.unwrap_err();
            if error.is::<crate::asks::pause_admission::Deferred>() && std::time::Instant::now() < until {
                std::thread::sleep(std::time::Duration::from_millis(5));
                continue;
            }
            break error;
        };
        assert!(error.is::<AutomaticRuntimeStartOwnerStopped>(), "{error:#}");
        assert!(!missing.exists());
        assert_eq!(asks.snapshot().unwrap(), before, "held work creates no launch or admission");
    }

    #[test]
    fn schedule_automatic_start_rechecks_owner_stop_under_start_fence() {
        if crate::test_support::test_runs_in_private_home(
            "agent_management::stock_runtime::review_digest_tests::schedule_automatic_start_rechecks_owner_stop_under_start_fence",
        ) {
            return;
        }
        schedule_stop_at_start_fence(false);
    }
    #[test]
    fn automatic_start_rechecks_owner_stop_after_unlocked_preparation() {
        // Only the owner stop injected below should compete for start authority.
        if crate::test_support::test_runs_in_private_home(
            "agent_management::stock_runtime::review_digest_tests::automatic_start_rechecks_owner_stop_after_unlocked_preparation",
        ) {
            return;
        }
        let _home = AutomaticStartHome::new();
        let provider = AgentManagementProvider::open_default().unwrap();
        let asks = crate::asks::store::AskStore::open_default().unwrap();
        let id = CutexSessionId::new(format!("cutex.{}", uuid::Uuid::new_v4())).unwrap();

        let result = provider.with_automatic_runtime_start(&id, || {
            super::super::host_hold::outside_host_fence("test start preparation", || {
                let _authority = provider.store().try_lock_delivery_mutations().unwrap().unwrap();
                asks.with_state(|state| {
                    state.owner_offline.insert(id.as_str().to_owned());
                }).unwrap();
            })?;
            recheck_automatic_runtime_start(id.as_str())
        });

        let error = result.unwrap_err();
        assert!(error.is::<AutomaticRuntimeStartOwnerStopped>(), "{error:#}");
    }

    #[test]
    fn schedule_explicit_relaunch_rechecks_owner_stop_under_start_fence() {
        if crate::test_support::test_runs_in_private_home(
            "agent_management::stock_runtime::review_digest_tests::schedule_explicit_relaunch_rechecks_owner_stop_under_start_fence",
        ) {
            return;
        }
        schedule_stop_at_start_fence(true);
    }

    #[test]
    fn automatic_start_rechecks_pause_after_preflight_before_callback_or_relaunch() {
        let _home = AutomaticStartHome::new();
        let provider = AgentManagementProvider::open_default().unwrap();
        let asks = crate::asks::store::AskStore::open_default().unwrap();
        let id = CutexSessionId::new(format!("cutex.{}", uuid::Uuid::new_v4())).unwrap();
        // The scheduling/asks-runtime preflight passed. A real pause commits
        // before the provider is entered; it must be read again at that entry.
        let snapshot = provider.store().snapshot().unwrap();
        assert!(!asks.inspect(|state| crate::asks::pause_admission::is_paused_in(state, &snapshot, id.as_str())).unwrap());
        {
            let _fence = provider.store().lock_mutations().unwrap();
            asks.with_state(|state| crate::asks::agent_pause::pause(state, id.as_str(), "owner", None, chrono::Utc::now())).unwrap();
            let error = provider.require_automatic_runtime_start_unpaused(&id).unwrap_err();
            assert!(error.is::<AutomaticRuntimeStartPaused>(), "{error:#}");
        }
        let before = asks.snapshot().unwrap();
        let error = provider.with_automatic_runtime_start(&id, || -> anyhow::Result<()> { panic!("paused automatic launch callback") }).unwrap_err();
        assert!(error.is::<AutomaticRuntimeStartPaused>() || error.is::<crate::asks::pause_admission::Deferred>(), "{error:#}");
        // A missing session file proves this gate precedes even receipt lookup,
        // as well as all NeverRuntime calls and any lifecycle side effects.
        let missing = _home.root.join("never-created.json");
        let error = provider.execute_reviewed_relaunch(&missing, &id, "cutex.director",
            &AgentActionId::new("asks-wake:cutex.director:paused").unwrap(), &mut NeverRuntime).unwrap_err();
        assert!(error.is::<AutomaticRuntimeStartPaused>() || error.is::<crate::asks::pause_admission::Deferred>(), "{error:#}");
        assert!(!missing.exists());
        assert_eq!(asks.snapshot().unwrap(), before, "a hold creates no admission/claim");
        {
            let _fence = provider.store().lock_mutations().unwrap();
            // A project join after the cached pause membership is also a hold.
            // This checks the provider's protected current roster, without a
            // preceding reconciliation write to AskStore.
            provider.store().with_state(true, |mut roster| {
                roster.current_project_memberships.insert(id.clone(), serde_json::from_value(json!({
                    "cutex_session_id":id,"project_id":"automatic-project","revision":1,
                    "updated_at":"2026-10-27T00:00:00Z"
                })).unwrap());
                Ok((roster, (), true))
            }).unwrap();
            asks.with_state(|state| {
                crate::asks::agent_pause::resume(state, id.as_str());
                let ctx = crate::asks::routing_policy::RoutingContext { project_id:"automatic-project".into(),
                    authority_epoch:0,current_director:None,actor:crate::asks::routing_policy::RoutingActor::Owner,operator_may_route:false };
                crate::asks::project_control::pause(state,&ctx,&crate::asks::project_control::PauseRequest{
                    action_id:"provider-project-pause".into(),expected_epoch:0,mode:crate::asks::project_control::Mode::AfterTurn,
                    scope:crate::asks::project_control::Scope::Members, note: None },&crate::asks::project_control::Membership{
                        revision:0,members:Default::default(),excluded:Default::default()},"private-host",chrono::Utc::now()).unwrap();
                assert!(!crate::asks::agent_pause::is_paused(state, id.as_str()));
            }).unwrap();
            let before = asks.snapshot().unwrap();
            let error = provider.require_automatic_runtime_start_unpaused(&id).unwrap_err();
            assert!(error.is::<AutomaticRuntimeStartPaused>(), "{error:#}");
            assert_eq!(asks.snapshot().unwrap(), before, "fresh membership gate is read-only");
        }
    }

    #[test]
    fn automatic_start_defers_without_callback_when_provider_fences_are_busy() {
        let _home = AutomaticStartHome::new();
        let provider = AgentManagementProvider::open_default().unwrap();
        let id = CutexSessionId::new("cutex.auto-contention").unwrap();
        let asks = crate::asks::store::AskStore::open_default().unwrap();
        let before = asks.snapshot().unwrap();
        {
            let _execution = super::super::provider::provider_execution_lock().lock().unwrap();
            let error = provider.with_automatic_runtime_start(&id, || -> anyhow::Result<()> { panic!("busy provider callback") }).unwrap_err();
            assert!(error.is::<crate::asks::pause_admission::Deferred>(), "{error:#}");
        }
        {
            let _mutation = provider.store().lock_mutations().unwrap();
            let error = provider.with_automatic_runtime_start(&id, || -> anyhow::Result<()> { panic!("busy authority callback") }).unwrap_err();
            assert!(error.is::<crate::asks::pause_admission::Deferred>(), "{error:#}");
        }
        assert_eq!(asks.snapshot().unwrap(), before);
    }
    /// Without matching reviewed-launch evidence the relaunch refuses before
    /// any runtime step and writes nothing.
    #[test]
    fn reviewed_relaunch_without_evidence_refuses_without_side_effects() {
        let _home = AutomaticStartHome::new();
        let root = std::env::temp_dir().join(format!("reviewed-relaunch-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        let provider = AgentManagementProvider::open(root.join("management")).unwrap();
        let mut record = record();
        let reviewed = review(&record);
        record.explicit_launch = Some(reviewed.contract.clone());
        let id = CutexSessionId::new(record.cutex_session_id.clone()).unwrap();
        let path = root.join("sessions.json");
        let mut store = crate::session::model::CutexSessionStore::default();
        store.sessions.insert(record.cutex_session_id.clone(), record.clone());
        // A Ready receipt exists, but the record's configuration cannot be
        // shown to match it (here: no such profile on this host).
        store.explicit_launch_receipts.insert(
            "owner-start".into(),
            ExplicitLaunchActionReceipt::Runtime(StockRuntimeReceipt {
                launch_cwd: None,
                action_id: AgentActionId::new("owner-start").unwrap(),
                review: reviewed,
                stage: StockRuntimeStage::Ready,
                claim_id: "claim".into(),
                runtime_agent_id: "stock.owner".into(),
                expected_generation: 1,
                binding: None,
                publication: None,
                error: None,
                updated_at: "2030-01-01T00:00:00Z".into(),
            }),
        );
        crate::session::store::save_cutex_session_store_to_path(&path, &store).unwrap();
        let before = crate::session::store::session_store_json_bytes(&path).unwrap();
        let action = AgentActionId::new("asks-wake:cutex.director:test").unwrap();
        // Other provider tests may hold the global lifecycle barrier. Only
        // Deferred proves no callback/claim happened and permits this retry;
        // keep the original action and never retry another error/outcome.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let error = loop {
            match provider.execute_reviewed_relaunch(&path, &id, "cutex.director", &action, &mut NeverRuntime) {
                Err(error) if error.is::<crate::asks::pause_admission::Deferred>()
                    && std::time::Instant::now() < deadline => std::thread::yield_now(),
                result => break result.unwrap_err(),
            }
        };
        assert!(format!("{error:#}").contains("owner_start_required"), "{error:#}");
        assert_eq!(crate::session::store::session_store_json_bytes(&path).unwrap(), before);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn runtime_review_completed_legacy_replay_keeps_bytes_by_action_id() {
        let _home = AutomaticStartHome::new();
        let root = std::env::temp_dir().join(format!("runtime-review-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        let provider = AgentManagementProvider::open(root.join("management")).unwrap();
        let review = review(&record());
        let action = AgentActionId::new("legacy-completed").unwrap();
        let receipt = StockRuntimeReceipt {
            launch_cwd: None,
            action_id: action.clone(),
            review: review.clone(),
            stage: StockRuntimeStage::Ready,
            claim_id: "old-claim".into(),
            runtime_agent_id: "stock.old".into(),
            expected_generation: 1,
            binding: None,
            publication: None,
            error: None,
            updated_at: "2030-01-01T00:00:00Z".into(),
        };
        let mut store = crate::session::model::CutexSessionStore::default();
        store.explicit_launch_receipts.insert(
            action.to_string(),
            ExplicitLaunchActionReceipt::Runtime(receipt.clone()),
        );
        let path = root.join("sessions.json");
        crate::session::store::save_cutex_session_store_to_path(&path, &store).unwrap();
        let original = crate::session::store::session_store_json_bytes(&path).unwrap();
        // Owner maintenance/replay is deliberately not subject to the new
        // automatic-provenance gate, even when an agent is paused.
        crate::asks::store::AskStore::open_default().unwrap().with_state(|state|
            crate::asks::agent_pause::pause(state, review.subject.cutex_session_id.as_str(), "owner", None, chrono::Utc::now())).unwrap();
        let owner_replay = provider.execute_stock_runtime(
            &HumanManagementPrincipal::authenticated(), &path, &action, &review, &mut NeverRuntime).unwrap();
        assert_eq!(serde_json::to_vec(&owner_replay).unwrap(), serde_json::to_vec(&receipt).unwrap());
        {
            let _execution = super::super::provider::provider_execution_lock()
                .lock()
                .unwrap();
            let _mutation = provider.store().lock_mutations().unwrap();
            let got = provider
                .execute_stock_runtime_locked(&path, &action, &review, &mut NeverRuntime)
                .unwrap();
            assert_eq!(
                serde_json::to_vec(&got).unwrap(),
                serde_json::to_vec(&receipt).unwrap()
            );
            for field in [
                "digest_version",
                "configuration",
                "subject",
                "selected_projection",
            ] {
                let mut changed = review.clone();
                match field {
                    "digest_version" => {
                        changed.digest_version = RuntimeReviewDigestVersion::SemanticV2
                    }
                    "configuration" => changed.configuration.model = "different".into(),
                    "selected_projection" => {
                        changed.configuration.selected_projection = Some(serde_json::from_value(json!({
                            "version":2,"route":"chatgpt_file",
                            "auth":{"path":"/private/auth.json","parent_device":1,"parent_inode":2,"owner":3,"account":"a".repeat(64),"api_file":null},
                            "settings":{},"catalog":null,"requires_job":false
                        })).unwrap());
                    }
                    _ => {
                        changed.subject.authority_sha256 =
                            crate::role_revision::Sha256::new("f".repeat(64)).unwrap()
                    }
                }
                // The action id is the idempotency key: a completed action
                // replays its stored receipt unchanged.
                let replay = provider
                    .execute_stock_runtime_locked(
                        &path,
                        &action,
                        &changed,
                        &mut NeverRuntime,
                    )
                    .unwrap();
                assert_eq!(
                    serde_json::to_vec(&replay).unwrap(),
                    serde_json::to_vec(&receipt).unwrap()
                );
            }
        }
        assert_eq!(crate::session::store::session_store_json_bytes(&path).unwrap(), original);
        std::fs::remove_dir_all(root).unwrap();
    }
}

/// A persisted startup/restart intent suppresses delivery to the old owner while
/// external stop/connect runs without holding the global Task Service lock.
pub fn native_runtime_transition_pending(
    store: &crate::session::model::CutexSessionStore,
    record: &CutexSessionRecord,
) -> bool {
    record.explicit_launch.is_some() && (record.app_server_launch_claim_id.is_some()
        || store.explicit_launch_receipts.values().any(|r| matches!(r,
            ExplicitLaunchActionReceipt::Runtime(r)
                if r.stage == StockRuntimeStage::Prepared
                    && r.review.subject.cutex_session_id.as_str() == record.cutex_session_id
                    && r.review.subject.runtime_generation == record.runtime_generation)))
}

#[cfg(test)]
mod shared_projection_marker_tests {
    use super::*;

    fn marker_fixture(header: &str) -> (std::path::PathBuf, ExplicitLaunchContract) {
        let root = std::env::temp_dir().join(format!("projection-marker-{}", uuid::Uuid::new_v4()));
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            std::fs::DirBuilder::new().recursive(true).mode(0o700).create(&root).unwrap();
        }
        #[cfg(not(unix))]
        std::fs::create_dir_all(&root).unwrap();
        let config = root.join("config.toml");
        std::fs::write(&config, format!("{header}\nmodel='gpt-5'\n")).unwrap();
        let bundle = serde_json::json!({
            "version": 4,
            "upstream_commit": "test-upstream",
            "executable": {"path": root.join("absent-codex"), "sha256": "0".repeat(64)},
            "cli": {"path": root.join("absent-cli"), "sha256": "1".repeat(64)},
            "code_mode_host": {"path": root.join("absent-host"), "sha256": "2".repeat(64)},
            "facade": {"path": root.join("absent-facade"), "sha256": "3".repeat(64)},
            "schema": {"path": root.join("absent-schema"), "sha256": "4".repeat(64)},
            "shared_config": {"path": &config, "sha256": "5".repeat(64)},
        });
        let manifest = root.join("bundle.json");
        std::fs::write(&manifest, serde_json::to_vec(&bundle).unwrap()).unwrap();
        let contract = ExplicitLaunchContract {
            version: 4,
            migration_action_id: None,
            native_id: uuid::Uuid::new_v4().to_string(),
            native_home: root.canonicalize().unwrap(),
            bundle_manifest: manifest.canonicalize().unwrap(),
            bundle_sha256: file_sha256(&manifest).unwrap(),
        };
        (root, contract)
    }

    #[test]
    fn launch_review_removes_legacy_marker_and_is_idempotent() {
        let (root, contract) = marker_fixture("cutex_projection_version=2");
        sanitize_shared_projection_marker(&contract).unwrap();
        let raw = std::fs::read_to_string(root.join("config.toml")).unwrap();
        assert!(!raw.contains("cutex_projection_version"));
        assert_eq!(
            toml::from_str::<toml::Value>(&raw).unwrap()["model"].as_str(),
            Some("gpt-5")
        );
        // A clean config is left byte-identical, and a second pass is a no-op.
        sanitize_shared_projection_marker(&contract).unwrap();
        assert_eq!(std::fs::read_to_string(root.join("config.toml")).unwrap(), raw);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn marker_less_config_and_unknown_marker_versions_fail_closed() {
        let (root, contract) = marker_fixture("model_reasoning_effort='medium'");
        let before = std::fs::read_to_string(root.join("config.toml")).unwrap();
        sanitize_shared_projection_marker(&contract).unwrap();
        assert_eq!(std::fs::read_to_string(root.join("config.toml")).unwrap(), before);
        std::fs::remove_dir_all(root).unwrap();

        let (root, contract) = marker_fixture("cutex_projection_version=999");
        assert!(sanitize_shared_projection_marker(&contract).is_err());
        assert!(std::fs::read_to_string(root.join("config.toml")).unwrap().contains("999"));
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
mod ready_refusal_tests {
    use super::*;
    use serde_json::json;

    fn configuration() -> StockConfiguration {
        serde_json::from_value(json!({
            "profile_name":"alpha","profile_id":"private-profile","inherited":false,
            "profile_sha256":"c".repeat(64),"account_sha256":"d".repeat(64),"model":"private-model","reasoning":"high",
            "model_provider":"private","provider":{"name":"private","base_url":"http://127.0.0.1:1/v1","wire_api":"responses",
            "requires_openai_auth":false,"supports_websockets":false},"sandbox":"read-only","approval":"on-request",
            "writable_roots":["/private/a"]
        }))
        .unwrap()
    }

    #[test]
    fn configuration_refusal_names_each_changed_field_without_values() {
        let reviewed = configuration();
        assert!(configuration_differences(&reviewed, &reviewed.clone()).is_empty());
        let mut current = reviewed.clone();
        current.account_sha256 = crate::role_revision::Sha256::new("e".repeat(64)).unwrap();
        current.provider.base_url = "http://127.0.0.1:2/v1".into();
        current.writable_roots.push("/private/b".into());
        current.network_access = true;
        let fields = configuration_differences(&reviewed, &current);
        assert_eq!(fields, [
            "configuration.account_sha256",
            "configuration.network_access",
            "configuration.provider.base_url",
            "configuration.writable_roots",
        ]);
        let text = field_list(&fields);
        assert!(!text.contains(&"e".repeat(64)) && !text.contains("127.0.0.1"), "{text}");
        // Review-only fields take part in equality without being serialized.
        let mut current = reviewed.clone();
        current.effort_fallback = Some(serde_json::from_value(json!({"model":"private-model","requested":"xhigh","used":"high","reason":"not_offered_by_model"})).unwrap());
        assert_eq!(configuration_differences(&reviewed, &current), ["configuration.effort_fallback"]);
    }

    #[test]
    fn field_lists_are_bounded() {
        let fields: Vec<String> = (0..15).map(|index| format!("configuration.f{index:02}")).collect();
        let text = field_list(&fields);
        assert!(text.ends_with("configuration.f11 and 3 more"), "{text}");
        assert!(!text.contains("f12"));
    }

    #[test]
    fn registration_refusal_names_the_fields_that_left_the_occurrence() {
        let binding: CutexAppServerRuntimeBinding = serde_json::from_value(json!({
            "transport":"unix_socket","endpoint":"unix:///private/sock","pid":4242,"runtime_dir":"/private",
            "launched_profile":"alpha","diagnostic_journal_path":"/private/journal","schema_version":"stock",
            "schema_sha256":"e".repeat(64),"started_at":"2026-12-25T00:00:00Z"
        }))
        .unwrap();
        let mut record = CutexSessionRecord::new("cutex.ready-refusal".into(), None, "private".into(), "/private".into(), None).unwrap();
        let receipt: StockRuntimeReceipt = serde_json::from_value(json!({
            "action_id":"ready-refusal","stage":"spawned","claim_id":"claim","runtime_agent_id":"stock.ready","expected_generation":3,
            "binding":binding,"publication":null,"error":null,"updated_at":"2026-12-25T00:00:00Z",
            "review":{
                "subject":{"cutex_session_id":record.cutex_session_id,"formal_name":"Ready refusal","durable_sha256":"a".repeat(64),
                    "authority_sha256":"b".repeat(64),"current_project_id":null,"revision":0,"runtime_generation":2},
                "contract":{"version":2,"native_id":uuid::Uuid::new_v4().to_string(),"native_home":"/private","bundle_manifest":"/private/manifest","bundle_sha256":"c".repeat(64)},
                "configuration":configuration(),"restart":false
            }
        }))
        .unwrap();
        record.app_server_launch_claim_id = Some("claim".into());
        record.app_server_runtime = Some(binding.clone());
        record.current_runtime_agent_id = Some("stock.ready".into());
        record.runtime_generation = 3;
        record.runtime_pid = Some(4242);
        assert!(registration_differences(&record, &receipt).is_empty());
        record.current_runtime_agent_id = None;
        record.runtime_pid = Some(1);
        assert_eq!(registration_differences(&record, &receipt), ["current_runtime_agent_id", "runtime_pid"]);
        // The durable revision is reported first, with both numbers.
        record.revision = 7;
        let refusal = ready_commit_refusal(&record, &receipt, &receipt.review, StockCatalogRead::Direct).unwrap().into_text();
        assert_eq!(refusal, "stock durable configuration changed during readiness (revision: reviewed 0, current 7)");
        record.revision = 0;
        let refusal = ready_commit_refusal(&record, &receipt, &receipt.review, StockCatalogRead::Direct).unwrap().into_text();
        assert_eq!(refusal, "stock registration readback mismatch (mismatched: current_runtime_agent_id, runtime_pid)");
    }
}

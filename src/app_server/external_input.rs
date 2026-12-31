//! U+S6 generic trusted-controller adapter. No Bus ACK, business routing or tools.
//! Transport uncertainty never means absence; retry uses the same envelope/key.
use anyhow::{ensure, Context};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::time::Duration;

pub mod overlength;
pub mod automatic_batch;
pub mod size;
pub mod view;

use super::client::{AppServerClient, AppServerClientOptions, AppServerEndpoint, AppServerEvent};
use crate::agent_management::{ExplicitLaunchActionReceipt, StockRuntimeStage};
use crate::launch::stock::{ExternalInputBinding, StockBundle};
use crate::session::model::CutexAppServerRuntimeBinding;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ImageCapability {
    Supported,
    ModelUnsupported,
    RuntimeUnsupported,
    Unknown,
}

impl ImageCapability {
    pub fn reason_code(self) -> Option<&'static str> {
        match self {
            Self::Supported => None,
            Self::ModelUnsupported => Some("unsupported-model"),
            Self::RuntimeUnsupported => Some("runtime-no-images"),
            Self::Unknown => Some("image-capability-unknown"),
        }
    }

    /// The adapter only advertises image transport for its bound multimodal backend.
    pub fn from_adapter_initialize(initialize: Option<&serde_json::Value>) -> Self {
        match initialize {
            Some(value) if value["externalInputImagesV1"] == true => Self::Supported,
            Some(_) => Self::RuntimeUnsupported,
            None => Self::Unknown,
        }
    }
}

fn classify_image_capability(
    transport: bool,
    model: Option<&str>,
    mut list: impl FnMut(serde_json::Value) -> Option<serde_json::Value>,
) -> ImageCapability {
    use ImageCapability::*;
    if !transport {
        return RuntimeUnsupported;
    }
    let Some(model) = model.filter(|name| !name.trim().is_empty()) else {
        return Unknown;
    };
    let mut cursor = serde_json::Value::Null;
    let mut seen = std::collections::HashSet::new();
    loop {
        let Some(page) = list(serde_json::json!({"cursor":cursor,"limit":100})) else {
            return Unknown;
        };
        let Some(models) = page["data"].as_array() else {
            return Unknown;
        };
        if let Some(row) = models.iter().find(|row| row["model"].as_str() == Some(model)) {
            let Some(modalities) = row["inputModalities"].as_array() else {
                return Unknown;
            };
            if modalities.iter().any(|modality| modality == "image") {
                return Supported;
            }
            return if !modalities.is_empty() && modalities.iter().all(|value| value.is_string()) {
                ModelUnsupported
            } else {
                Unknown
            };
        }
        let Some(next) = page["nextCursor"].as_str().filter(|next| !next.is_empty()) else {
            return Unknown;
        };
        if !seen.insert(next.to_owned()) {
            return Unknown;
        }
        cursor = serde_json::json!(next);
    }
}

#[derive(Clone,Debug,PartialEq,Eq,Serialize,Deserialize)]
#[serde(rename_all="camelCase", deny_unknown_fields)]
pub struct ExternalImageOrigin {pub kind:String, pub session_id:String, pub message_id:String}
#[derive(Clone,Debug,PartialEq,Eq,Serialize,Deserialize)]
#[serde(rename_all="camelCase", deny_unknown_fields)]
pub struct ExternalImage {
    pub attachment_ref:String, pub mime:String, pub size:u64, pub sha256:String, pub local_path:PathBuf,
    pub origin:ExternalImageOrigin,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceKind {
    Agent,
    Service,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Source {
    pub kind: SourceKind,
    pub id: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Delivery {
    AfterTurn,
    Passive,
    Soon,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Message {
    #[serde(default,skip_serializing_if="Vec::is_empty")]
    pub images: Vec<ExternalImage>,
    pub id: String,
    pub source: Source,
    #[serde(rename = "type")]
    pub event_type: String,
    pub delivery: Delivery,
    pub text: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Envelope {
    pub version: u32,
    pub owner_id: String,
    pub thread_id: String,
    pub runtime_generation: u64,
    pub message: Message,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view: Option<view::StructuredView>,
    pub semantic_sha256: String,
}
fn bounded(value: &str, max: usize) -> anyhow::Result<()> {
    ensure!(
        !value.is_empty() && value.len() <= max,
        "invalid ExternalInput byte length"
    );
    Ok(())
}
fn digest_hex(value: &str) -> anyhow::Result<()> {
    ensure!(
        value.len() == 64
            && value
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
        "invalid ExternalInput digest"
    );
    Ok(())
}
fn valid_attempt(value: &Option<String>) -> bool {
    value.as_ref().is_none_or(|s| {
        uuid::Uuid::parse_str(s).is_ok_and(|id| !id.is_nil() && id.to_string() == *s)
    })
}
fn framed(domain: &[u8], fields: &[&str]) -> Sha256 {
    let mut hash = Sha256::new();
    hash.update(domain);
    for field in fields {
        hash.update((field.len() as u64).to_be_bytes());
        hash.update(field.as_bytes());
    }
    hash
}
impl Envelope {
    pub fn digest(&self) -> String {
        if self.version == 3 {
            let mut h = framed(b"codex:external-input:v3\0",&[
                &self.owner_id,&self.thread_id,&self.message.id,
                match self.message.source.kind {SourceKind::Agent=>"agent",SourceKind::Service=>"service"},
                &self.message.source.id,&self.message.event_type,
                match self.message.delivery {Delivery::AfterTurn=>"after_turn",Delivery::Passive=>"passive",Delivery::Soon=>"soon"}, &self.message.text]);
            fn append(h:&mut Sha256,s:&str){h.update((s.len() as u64).to_be_bytes());h.update(s.as_bytes());}
            let view=match &self.view {Some(v)=>match v.canonical_json(){Ok(v)=>v,Err(_)=>return String::new()},None=>"null".into()};
            append(&mut h,&view);
            h.update((self.message.images.len() as u64).to_be_bytes());
            for image in &self.message.images {
                for value in [&image.attachment_ref,&image.mime,&image.size.to_string(),&image.sha256,
                    &image.origin.kind,&image.origin.session_id,&image.origin.message_id] {append(&mut h,value);}
            }
            return format!("{:x}",h.finalize());
        }
        if self.version == 2 {
            // Invalid views have no digest; validate reports the precise error
            // before comparison. Do not truncate or normalize invalid data.
            return view::semantic_digest(
                [
                    &self.owner_id,
                    &self.thread_id,
                    &self.message.id,
                    match self.message.source.kind {
                        SourceKind::Agent => "agent",
                        SourceKind::Service => "service",
                    },
                    &self.message.source.id,
                    &self.message.event_type,
                    match self.message.delivery {
                        Delivery::AfterTurn => "after_turn",
                        Delivery::Passive => "passive",
                        Delivery::Soon => "soon",
                    },
                    &self.message.text,
                ],
                self.view.as_ref(),
            )
            .unwrap_or_default();
        }
        format!(
            "{:x}",
            framed(
                b"codex:external-input:v1\0",
                &[
                    &self.owner_id,
                    &self.thread_id,
                    &self.message.id,
                    match self.message.source.kind {
                        SourceKind::Agent => "agent",
                        SourceKind::Service => "service",
                    },
                    &self.message.source.id,
                    &self.message.event_type,
                    match self.message.delivery {
                        Delivery::AfterTurn => "after_turn",
                        Delivery::Passive => "passive",
                        Delivery::Soon => "soon",
                    },
                    &self.message.text
                ]
            )
            .finalize()
        )
    }
    pub fn validate(&self) -> anyhow::Result<()> {
        bounded(&self.message.text, 65536)?;
        self.validate_shape()
    }
    /// Everything [`Self::validate`] checks except the text transport cap:
    /// a too long text is fitted (moved to a document) before it is frozen.
    pub fn validate_shape(&self) -> anyhow::Result<()> {
        ensure!(
            matches!(self.version, 1 | 2 | 3),
            "unsupported ExternalInput version"
        );
        ensure!(
            self.version >= 2 || self.view.is_none(),
            "v1 cannot carry structured view"
        );
        ensure!((self.version==3) == !self.message.images.is_empty(),"image envelope version mismatch");
        if self.version==3 {
            ensure!(self.message.source.kind==SourceKind::Agent && self.message.delivery!=Delivery::Soon && self.message.images.len()<=8,"invalid image envelope");
            let mut seen=std::collections::HashSet::new();
            for image in &self.message.images {
                let id=image.attachment_ref.strip_prefix("cutex:attachment/").context("invalid image reference")?;
                ensure!(uuid::Uuid::parse_str(id).is_ok_and(|u|u.to_string()==id) && seen.insert(id),"invalid image reference");
                digest_hex(&image.sha256)?;
                ensure!(image.size>0 && image.size<=8*1024*1024 && image.local_path.is_absolute() &&
                    matches!(image.mime.as_str(),"image/png"|"image/gif"|"image/jpeg"|"image/webp") &&
                    image.origin.kind=="owner" && image.origin.session_id==self.message.source.id,"invalid image metadata");
                bounded(&image.origin.message_id,256)?;
            }
        }
        if let Some(view) = &self.view {
            view.canonical_json()?;
        }
        for field in [
            &self.owner_id,
            &self.thread_id,
            &self.message.id,
            &self.message.source.id,
            &self.message.event_type,
        ] {
            bounded(field, 256)?;
        }
        ensure!(
            self.semantic_sha256 == self.digest(),
            "ExternalInput semantic conflict"
        );
        Ok(())
    }
    pub fn key(&self) -> MessageKey {
        MessageKey {
            message_id: self.message.id.clone(),
            semantic_sha256: self.semantic_sha256.clone(),
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MessageKey {
    pub message_id: String,
    pub semantic_sha256: String,
}
impl MessageKey {
    fn validate(&self) -> anyhow::Result<()> {
        bounded(&self.message_id, 256)?;
        digest_hex(&self.semantic_sha256)
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Receipt {
    pub schema: String,
    pub receipt_id: String,
    pub owner_id: String,
    pub thread_id: String,
    pub message_id: String,
    pub semantic_sha256: String,
    pub response_item_id: String,
    pub turn_id: String,
    pub ordinal: u64,
}
impl Receipt {
    pub fn digest_id(&self) -> String {
        let mut hash = framed(
            b"codex:external-input-receipt:v1\0",
            &[
                &self.owner_id,
                &self.thread_id,
                &self.message_id,
                &self.semantic_sha256,
                &self.response_item_id,
                &self.turn_id,
            ],
        );
        hash.update(self.ordinal.to_be_bytes());
        format!("eir1_{:x}", hash.finalize())
    }
    pub(crate) fn validate(
        &self,
        binding: &ExternalInputBinding,
        key: &MessageKey,
    ) -> anyhow::Result<()> {
        ensure!(
            self.schema == "codex.external-input-receipt.v1"
                && self.ordinal > 0
                && self.owner_id == binding.owner_id
                && self.thread_id == binding.thread_id
                && self.message_id == key.message_id
                && self.response_item_id == key.message_id
                && self.semantic_sha256 == key.semantic_sha256
                && self.receipt_id == self.digest_id(),
            "ExternalInput receipt conflict"
        );
        bounded(&self.turn_id, 256)
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryState {
    Unknown,
    Pending,
    ContextPersisted,
    Conflict,
    RetryableError,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProcessingState {
    None,
    Pending,
    Claimed,
    OutputObserved,
    Held,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HoldReason {
    #[serde(rename="attachmentUnavailable")]
    AttachmentUnavailable,
    CanonicalSizePolicy,
    PlanMode,
    Interrupted,
    RequestUncertain,
    NoOutput,
    ContextMissing,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProcessingStatus {
    pub state: ProcessingState,
    pub attempt_id: Option<String>,
    pub reason: Option<HoldReason>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Status {
    pub message_id: String,
    pub semantic_sha256: String,
    pub delivery_state: DeliveryState,
    pub receipt: Option<Receipt>,
    pub processing: ProcessingStatus,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Response {
    pub version: u32,
    pub owner_id: String,
    pub thread_id: String,
    pub runtime_generation: u64,
    pub statuses: Vec<Status>,
}
impl Response {
    pub fn validate(
        &self,
        binding: &ExternalInputBinding,
        keys: &[MessageKey],
    ) -> anyhow::Result<()> {
        ensure!(
            self.version == 1
                && self.owner_id == binding.owner_id
                && self.thread_id == binding.thread_id
                && self.runtime_generation == binding.runtime_generation
                && self.statuses.len() == keys.len(),
            "ExternalInput response occurrence/count mismatch"
        );
        for (status, key) in self.statuses.iter().zip(keys) {
            ensure!(
                status.message_id == key.message_id
                    && status.semantic_sha256 == key.semantic_sha256,
                "ExternalInput response key/order mismatch"
            );
            match (&status.delivery_state, &status.receipt) {
                (DeliveryState::ContextPersisted, Some(r)) => r.validate(binding, key)?,
                (DeliveryState::ContextPersisted, None) => anyhow::bail!("A4 missing receipt"),
                (_, Some(_)) => anyhow::bail!("non-A4 has receipt"),
                (_, None) => {}
            }
            let p = &status.processing;
            ensure!(valid_attempt(&p.attempt_id), "invalid processing attempt");
            ensure!(
                match p.state {
                    ProcessingState::None => p.attempt_id.is_none() && p.reason.is_none(),
                    ProcessingState::Pending => p.reason.is_none(),
                    ProcessingState::Claimed | ProcessingState::OutputObserved =>
                        p.attempt_id.is_some() && p.reason.is_none(),
                    ProcessingState::Held =>
                        p.reason.is_some()
                            && (!matches!(
                                p.reason,
                                Some(HoldReason::RequestUncertain | HoldReason::NoOutput)
                            ) || p.attempt_id.is_some()),
                },
                // Report the shape only. Never include input, attempt or receipt IDs.
                "invalid ExternalInput processing state (delivery={:?}, state={:?}, reason={:?}, attempt_present={})",
                status.delivery_state, p.state, p.reason, p.attempt_id.is_some()
            );
        }
        Ok(())
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Retry {
    pub message_id: String,
    pub semantic_sha256: String,
    pub expected_attempt_id: Option<String>,
    pub retry_id: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RetryDisposition {
    Released,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RetryResponse {
    pub version: u32,
    pub owner_id: String,
    pub thread_id: String,
    pub runtime_generation: u64,
    pub message_id: String,
    pub semantic_sha256: String,
    pub expected_attempt_id: Option<String>,
    pub retry_id: String,
    pub disposition: RetryDisposition,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StatusChanged {
    pub thread_id: String,
    pub message_id: String,
}

/// N1 admission option value (cute-codex `feat/ask-hooks`,
/// `docs/fork/ask-hooks.md`).
pub const EXCLUSIVE_TURN_ADMISSION: &str = "exclusive_turn";

/// Outcome of an N1 exclusive submission.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExclusiveSubmit {
    /// Accepted: a dedicated turn was reserved for the item and its id is
    /// returned at once (the receipt with the same turn id follows).
    Started { turn_id: String, status: Status },
    /// A replayed known message without a bound turn (queued normally).
    Replayed(Status),
    /// Refused, nothing queued: `active_turn`, `pending_obligation`,
    /// `pending_turn_trigger`, `gate_closed`, `plan_mode`, `server_draining`.
    Busy { reason: String },
}

/// The `busy` reason of an N1 refusal (`error.data.externalInputError =
/// "busy"`), if this error is one.
pub fn busy_refusal_reason(error: &anyhow::Error) -> Option<String> {
    error.chain().find_map(|cause| {
        match cause.downcast_ref::<super::client::AppServerClientError>()? {
            super::client::AppServerClientError::Rpc(rpc) => {
                let data = rpc.data.as_ref()?;
                (data.get("externalInputError").and_then(serde_json::Value::as_str) == Some("busy")).then(|| {
                    data.get("reason")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("active_turn")
                        .to_string()
                })
            }
            _ => None,
        }
    })
}

/// No credentials or caller-chosen endpoint. Obtained only from a current Ready
/// receipt in the caller's explicitly selected store. A socket is not a writer.
pub struct ExternalInputClient {
    #[cfg(test)]
    test_loopback: bool,
    path: PathBuf,
    binding: ExternalInputBinding,
    runtime: CutexAppServerRuntimeBinding,
    client: AppServerClient,
    artifacts: PinnedArtifacts,
}

/// Scoped to one owned connection, not a persistent authority/cache. Hash once
/// between matching file-identity snapshots; every occurrence fence checks them
/// again. Replacement/write/chmod, including same-length writes, invalidates it.
struct PinnedArtifacts {
    contract: crate::agent_management::ExplicitLaunchContract,
    bundle: StockBundle,
    stamps: Vec<(PathBuf, Vec<i128>)>,
}
impl PinnedArtifacts {
    fn stamps(
        contract: &crate::agent_management::ExplicitLaunchContract,
        bundle: &StockBundle,
    ) -> anyhow::Result<Vec<(PathBuf, Vec<i128>)>> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            [
                &contract.bundle_manifest,
                &bundle.executable.path,
                &bundle.code_mode_host.path,
                &bundle.facade.path,
                &bundle.schema.path,
            ]
            .into_iter()
            .chain(bundle.cli.as_ref().map(|c| &c.path))
            .map(|path| {
                ensure!(
                    path.canonicalize()? == *path,
                    "ingress artifact path changed/symlinked"
                );
                let m = std::fs::symlink_metadata(path)?;
                ensure!(m.is_file(), "ingress artifact is not regular");
                Ok((
                    path.clone(),
                    vec![
                        m.dev() as i128,
                        m.ino() as i128,
                        m.len() as i128,
                        m.mtime() as i128,
                        m.mtime_nsec() as i128,
                        m.ctime() as i128,
                        m.ctime_nsec() as i128,
                        m.mode() as i128,
                        m.uid() as i128,
                        m.gid() as i128,
                    ],
                ))
            })
            .collect()
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
            [&contract.bundle_manifest, &bundle.executable.path, &bundle.code_mode_host.path,
                &bundle.facade.path, &bundle.schema.path]
                .into_iter().chain(bundle.cli.as_ref().map(|c| &c.path)).map(|path| {
                    crate::launch::stock::canonical(path)?;
                    let file = std::fs::OpenOptions::new().read(true).custom_flags(0x00200000).open(path)?;
                    let m = file.metadata()?;
                    ensure!(m.is_file() && m.file_attributes() & 0x400 == 0, "ingress artifact is not regular");
                    let identity = crate::platform::private_fs::identity(&file)?;
                    Ok((path.clone(), vec![identity.volume as i128,
                        i128::from_le_bytes(identity.file_id), m.len() as i128,
                        m.last_write_time() as i128, m.creation_time() as i128,
                        m.file_attributes() as i128]))
                }).collect()
        }
        #[cfg(not(any(unix, windows)))]
        anyhow::bail!("native artifact identity unsupported on this platform")
    }
    fn load(contract: crate::agent_management::ExplicitLaunchContract) -> anyhow::Result<Self> {
        let proposed: StockBundle =
            serde_json::from_slice(&std::fs::read(&contract.bundle_manifest)?)?;
        let before = Self::stamps(&contract, &proposed)?;
        let bundle = StockBundle::load_running(&contract)?;
        ensure!(
            bundle == proposed && before == Self::stamps(&contract, &bundle)?,
            "ingress artifacts changed during verification"
        );
        Ok(Self {
            contract,
            bundle,
            stamps: before,
        })
    }
    fn check(&self) -> anyhow::Result<()> {
        ensure!(
            self.stamps == Self::stamps(&self.contract, &self.bundle)?,
            "ingress verified artifact changed; reconnect/review required"
        );
        Ok(())
    }
}
/// Every fence (twice per ingress RPC, twice per idle hint drain) checks the
/// current durable occurrence. It reads the cached session store: parsing
/// the whole store per fence kept each bridge worker re-reading a 30 MB file
/// every poll (Linux host, r213, 2026-10-09).
fn occurrence(
    path: &Path,
    owner: &str,
    generation: u64,
    artifacts: &PinnedArtifacts,
) -> anyhow::Result<(ExternalInputBinding, CutexAppServerRuntimeBinding)> {
    crate::session::store::with_cutex_session_store_at(path, |store| {
        occurrence_in(store, owner, generation, artifacts)
    })?
}
fn occurrence_in(
    store: &crate::session::model::CutexSessionStore,
    owner: &str,
    generation: u64,
    artifacts: &PinnedArtifacts,
) -> anyhow::Result<(ExternalInputBinding, CutexAppServerRuntimeBinding)> {
    let record = store.sessions.get(owner).context("ingress owner absent")?;
    ensure!(
        record.cutex_session_id == owner
            && !crate::agent_management::agent_execution_blocked(&record)
            && record.runtime_generation == generation
            && record.app_server_launch_claim_id.is_none(),
        "ingress owner stale/archived/not ready"
    );
    let contract = record
        .explicit_launch
        .as_ref()
        .context("ingress explicit launch missing")?;
    ensure!(
        *contract == artifacts.contract,
        "ingress launch contract changed"
    );
    crate::platform::lock_accounting::check_slow_operation(
        crate::platform::lock_accounting::SlowOperation::RuntimeVerify,
    );
    artifacts.check()?;
    let bundle = &artifacts.bundle;
    ensure!(
        bundle.common_ingress(),
        "unchanged stock is registration-only; common ingress unavailable"
    );
    ensure!(
        record.codex_session_id.as_deref() == Some(&contract.native_id),
        "ingress native identity changed"
    );
    ensure!(
        store
            .sessions
            .values()
            .filter(|r| r.codex_session_id.as_deref() == Some(&contract.native_id))
            .count()
            == 1,
        "ingress native identity ambiguous"
    );
    let runtime = record
        .app_server_runtime
        .as_ref()
        .context("ingress runtime offline")?;
    ensure!(
        runtime.schema_sha256 == bundle.schema.sha256.as_str(),
        "ingress runtime schema mismatch"
    );
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        // Exact recorded owned PID only; no discovery or process-argument scan.
        ensure!(
            runtime.pid > 1
                && crate::platform::process::process_executable(runtime.pid)?
                    == bundle.executable.path,
            "ingress native owner absent/changed"
        );
        let actual = crate::platform::process::process_started_at(runtime.pid)?;
        let expected = chrono::DateTime::parse_from_rfc3339(&runtime.started_at)?;
        ensure!(
            actual.timestamp() == expected.timestamp(),
            "ingress native process occurrence changed"
        );
    }
    #[cfg(windows)]
    ensure!(crate::platform::process::process_started_at(runtime.pid)?
        == chrono::DateTime::parse_from_rfc3339(&runtime.started_at)?,
        "ingress native process occurrence changed");
    let mut receipts = store
        .explicit_launch_receipts
        .values()
        .filter_map(|value| match value {
            ExplicitLaunchActionReceipt::Runtime(r)
                if r.stage == StockRuntimeStage::Ready
                    && r.review.subject.cutex_session_id.as_str() == owner
                    && r.review.contract == *contract
                    && r.expected_generation == generation
                    && r.binding.as_ref() == Some(runtime)
                    && record.current_runtime_agent_id.as_deref() == Some(&r.runtime_agent_id) =>
            {
                Some(r)
            }
            _ => None,
        });
    let ready = receipts
        .next()
        .context("ingress authoritative Ready receipt missing")?;
    ensure!(
        receipts.next().is_none(),
        "ingress Ready occurrence ambiguous"
    );
    let binding = ExternalInputBinding::from_review(ready);
    crate::management::v2::stock_temp::ingress_directory(
        Path::new(&runtime.runtime_dir), ready,
    )?;
    Ok((binding, runtime.clone()))
}
const STATUS_CHANGED: &str = "thread/externalInput/statusChanged";

pub const TURN_NOTICE_METHOD: &str = "thread/externalInput/turnNotice";

pub fn supports_turn_notice(capabilities: &serde_json::Value) -> bool {
    capabilities["externalInputTurnNotice"].as_u64() == Some(1)
}

pub fn send_turn_notice(
    binding: &ExternalInputBinding,
    turn: &str,
    notice: &str,
    text: &str,
    request: impl FnOnce(serde_json::Value) -> anyhow::Result<serde_json::Value>,
) -> anyhow::Result<bool> {
    let reply = request(serde_json::json!({
        "version": 1, "ownerId": binding.owner_id, "threadId": binding.thread_id,
        "runtimeGeneration": binding.runtime_generation, "turnId": turn, "noticeId": notice,
        "text": text,
    }))?;
    ensure!(reply["version"] == 1 && reply["ownerId"] == binding.owner_id
         && reply["threadId"] == binding.thread_id
         && reply["runtimeGeneration"] == binding.runtime_generation && reply["turnId"] == turn,
        "project pause notice response binding changed");
    reply["accepted"].as_bool().context("invalid project pause notice receipt")
}

impl ExternalInputClient {
    /// Persistent RPC-only control connection. The managed runtime owner still
    /// processes the authoritative event/approval stream; this connection must
    /// drain its duplicate subscription even between scheduler ticks.
    /// Unlike `connect`, this does not support `next_hint` / `drain_hints`.
    pub fn connect_rpc_only(path: &Path, owner: &str, generation: u64) -> anyhow::Result<Self> {
        Self::connect_with_control_drain(path, owner, generation, true)
    }

    pub fn connect(path: &Path, owner: &str, generation: u64) -> anyhow::Result<Self> {
        Self::connect_with_control_drain(path, owner, generation, false)
    }

    fn connect_with_control_drain(path: &Path, owner: &str, generation: u64, control: bool) -> anyhow::Result<Self> {
        let contract = crate::session::store::with_cutex_session_store_at(path, |store| {
            let record = store.sessions.get(owner).context("ingress owner absent")?;
            ensure!(
                record.runtime_generation == generation && record.app_server_launch_claim_id.is_none(),
                "ingress owner stale/archived/not ready"
            );
            record.app_server_runtime.as_ref().context("ingress runtime offline")?;
            record.explicit_launch.clone().context("ingress explicit launch absent")
        })??;
        let artifacts = PinnedArtifacts::load(contract)?;
        let (binding, runtime) = occurrence(path, owner, generation, &artifacts)?;
        let endpoint = super::runtime::endpoint_from_runtime_binding(&runtime)?;
        match &endpoint {
            #[cfg(unix)]
            AppServerEndpoint::UnixSocket { .. } => {}
            #[cfg(windows)]
            AppServerEndpoint::LoopbackWebSocket { url, bearer_token: Some(token) }
                if !token.is_empty() && url::Url::parse(url)?.host_str()
                    .is_some_and(|host| matches!(host, "127.0.0.1" | "::1")) => {},
            _ => anyhow::bail!("ingress requires an authenticated private endpoint"),
        }
        let options = AppServerClientOptions::new(endpoint);
        let client = if control {
            AppServerClient::connect_rpc_only(options)?
        } else {
            AppServerClient::connect_with_hints(options, STATUS_CHANGED)?
        };
        crate::launch::stock::validate_ingress_capability(
            artifacts.bundle.common_ingress(),
            client.initialize_response(),
        )?;
        ensure!(
            client
                .initialize_response()
                .get("externalInputVersion")
                .and_then(serde_json::Value::as_u64)
                == Some(1),
            "ingress capability unavailable/mismatched"
        );
        let result = Self {
            #[cfg(test)]
            test_loopback: false,
            path: path.into(),
            binding,
            runtime,
            client,
            artifacts,
        };
        result.fence()?;
        crate::memory::idle_note::transport::install(&result.client.handle(), owner, &result.binding.thread_id, generation);
        Ok(result)
    }
    pub fn binding(&self) -> &ExternalInputBinding {
        &self.binding
    }
    pub(crate) fn require_presentation_capability(&self) -> anyhow::Result<()> {
        ensure!(
            self.client
                .initialize_response()
                .get("presentationVersion")
                .and_then(serde_json::Value::as_u64)
                == Some(1),
            "durable presentation capability unavailable; no input fallback"
        );
        self.fence()
    }
    pub(crate) fn fence(&self) -> anyhow::Result<()> {
        // Dispatch regressions supply a real private RPC peer without a
        // reviewed release bundle. Only that test constructor skips custody.
        #[cfg(test)]
        if self.test_loopback { return Ok(()); }
        ensure!(
            occurrence(
                &self.path,
                &self.binding.owner_id,
                self.binding.runtime_generation,
                &self.artifacts
            )? == (self.binding.clone(), self.runtime.clone()),
            "ingress occurrence changed; reconcile exact key on current owner"
        );
        Ok(())
    }

    /// Take the filesystem/process evidence before the business commit
    /// fences. The commit still verifies the same durable session generation
    /// and receipt set, and checks retirement against current authority.
    pub(crate) fn prepare_commit_fence(&self) -> anyhow::Result<impl FnOnce(&crate::agent_management::AgentManagementSnapshot) -> anyhow::Result<()>> {
        #[cfg(test)]
        let skip = self.test_loopback;
        #[cfg(not(test))]
        let skip = false;
        let prepared = if skip {
            None
        } else {
            Some(prepare_occurrence_revision(&self.path, |sessions| {
                let found = crate::platform::lock_accounting::checked_operation!(RuntimeVerify,
                    occurrence_in(sessions, &self.binding.owner_id,
                        self.binding.runtime_generation, &self.artifacts))?;
                ensure!(found == (self.binding.clone(), self.runtime.clone()),
                    "ingress occurrence changed; reconcile exact key on current owner");
                Ok(sessions.sessions[&self.binding.owner_id].clone())
            })?)
        };
        Ok(move |roster: &crate::agent_management::AgentManagementSnapshot| {
            if let Some((check, row)) = prepared {
                check()?;
                crate::agent_management::ensure_agent_not_permanently_retired_in(roster, &row)?;
            }
            Ok(())
        })
    }
    fn params(&self) -> serde_json::Value {
        serde_json::json!({"version":1,"ownerId":self.binding.owner_id,"threadId":self.binding.thread_id,
            "runtimeGeneration":self.binding.runtime_generation})
    }
    pub(crate) fn request(
        &self,
        method: &str,
        params: serde_json::Value,
    ) -> anyhow::Result<serde_json::Value> {
        self.fence()?;
        #[cfg(feature = "stock-launch-test-hook")]
        let lost_key = if method == "thread/externalInput/submit" {
            params
                .get("message")
                .and_then(|m| m.get("id"))
                .and_then(|v| v.as_str())
                .map(str::to_string)
        } else {
            None
        };
        let result = self.client.handle().request(method, params);
        // Even an error/lost reply is fenced; never commit a stale response.
        self.fence()?;
        #[cfg(feature = "stock-launch-test-hook")]
        if result.is_ok() {
            if let Some(key) = lost_key {
                let selected = crate::config::env::var("CUTEX_NATIVE_TEST_LOST_SUBMIT").ok();
                let first_owned = selected.as_deref() == Some("first")
                    && crate::config::env::var("CUTEX_NATIVE_TEST_LOST_OWNER")
                        .ok()
                        .as_deref()
                        == Some(self.binding.owner_id.as_str());
                if selected.as_deref() == Some(&key) || first_owned {
                    let private = PathBuf::from(crate::config::env::var("CUTEX_TEST_PRIVATE_HOME")?);
                    ensure!(
                        private.is_absolute() && private.join(".cutex-test-private-home").is_file(),
                        "lost reply hook requires private fixture"
                    );
                    static LOST: std::sync::OnceLock<
                        std::sync::Mutex<std::collections::HashSet<String>>,
                    > = std::sync::OnceLock::new();
                    let once = if first_owned {
                        self.binding.owner_id.clone()
                    } else {
                        key.clone()
                    };
                    if LOST
                        .get_or_init(Default::default)
                        .lock()
                        .map_err(|_| anyhow::anyhow!("fault hook poisoned"))?
                        .insert(once)
                    {
                        use std::io::Write;
                        let mut evidence = std::fs::OpenOptions::new()
                            .write(true)
                            .create_new(true)
                            .open(private.join("lost-native-submit"))?;
                        evidence.write_all(key.as_bytes())?;
                        anyhow::bail!(
                            "private fault: native submit reply discarded; reconcile exact key"
                        );
                    }
                }
            }
        }
        result.context("native ingress RPC outcome: reconcile the same key; never infer absence from a transport error")
    }
    pub fn submit(&self, envelope: &Envelope) -> anyhow::Result<Response> {
        envelope.validate()?;
        ensure!(
            envelope.version == 1 || self.supports_structured_view(),
            "native structured view v2 unsupported; retain frozen item, no downgrade"
        );
        self.require_delivery(&envelope.message.delivery)?;
        ensure!(
            envelope.owner_id == self.binding.owner_id
                && envelope.thread_id == self.binding.thread_id
                && envelope.runtime_generation == self.binding.runtime_generation,
            "ingress envelope occurrence mismatch"
        );
        let response: Response = serde_json::from_value(self.request(
            "thread/externalInput/submit",
            serde_json::to_value(envelope)?,
        )?)?;
        response.validate(&self.binding, &[envelope.key()])?;
        Ok(response)
    }
    pub(crate) fn require_delivery(&self, delivery: &Delivery) -> anyhow::Result<()> {
        // `soon` needs a Soon-family bundle and, when the runtime lists its
        // deliveries, that list to include it.
        ensure!(
            *delivery != Delivery::Soon
                || crate::agent_bus::busy_delivery::native_soon(self.artifacts.bundle.soon_ingress(), self.client.initialize_response()),
            "native ingress does not support soon; explicit compatible activation required"
        );
        Ok(())
    }
    /// The runtime takes `soon` (read at the running turn's next step).
    pub fn supports_soon(&self) -> bool {
        self.require_delivery(&Delivery::Soon).is_ok()
    }
    /// Whether the native thread runs a turn now (`thread/read` status
    /// `active`), r217h1 wake timing.
    pub(crate) fn thread_busy(&self) -> anyhow::Result<bool> {
        let read = self.request(
            "thread/read",
            serde_json::json!({"threadId": self.binding.thread_id}),
        )?;
        let status = read
            .pointer("/thread/status/type")
            .and_then(serde_json::Value::as_str)
            .context("thread/read without status")?;
        Ok(status == "active")
    }
    /// The `initialize` response of this connection (capability detection).
    pub fn initialize_response(&self) -> &serde_json::Value {
        self.client.initialize_response()
    }
    /// N1/N2 (cute-codex ask hooks): `initialize` reports
    /// `externalInputControlVersion >= 1` (exclusive admission, resume,
    /// gate-preserving interrupt). Older servers omit it and reject the
    /// `admission` field.
    pub fn supports_exclusive_turn(&self) -> bool {
        self.initialize_response()
            .get("externalInputControlVersion")
            .and_then(serde_json::Value::as_u64)
            .is_some_and(|version| version >= 1)
    }
    pub fn supports_gate_control(&self) -> bool {
        self.supports_exclusive_turn()
    }
    pub fn image_capability(&self, model: Option<&str>) -> ImageCapability {
        classify_image_capability(self.supports_image_input(), model, |params| {
            self.request("model/list", params).ok()
        })
    }
    pub fn supports_image_input(&self) -> bool {
        self.supports_structured_view() && self.initialize_response()["externalInputImagesV1"] == true
    }
    /// The runtime takes v2 envelopes (structured view) when initialize advertises version 2.
    pub fn supports_structured_view(&self) -> bool {
        structured_view_supported(self.initialize_response())
    }
    pub fn supports_delegation_source(&self) -> bool {
        self.initialize_response()["externalInputDelegationSourceV1"] == true
    }
    /// N1 exclusive admission: reserve a dedicated turn for this item now,
    /// or refuse with a typed `busy` reason (nothing queued). The turn id is
    /// returned synchronously; the receipt follows via status.
    pub fn submit_exclusive(&self, envelope: &Envelope) -> anyhow::Result<ExclusiveSubmit> {
        self.submit_exclusive_with(envelope, false)
    }
    pub fn supports_stop_answer(&self) -> bool {
        self.initialize_response().get("externalInputStopAnswer").and_then(serde_json::Value::as_u64)
            .is_some_and(|v| v >= 1)
    }
    pub fn submit_stop_answer(&self, envelope: &Envelope) -> anyhow::Result<ExclusiveSubmit> {
        ensure!(self.supports_stop_answer(), "stop_answer_unavailable");
        self.submit_exclusive_with(envelope, true)
    }
    fn submit_exclusive_with(&self, envelope: &Envelope, stop_answer: bool) -> anyhow::Result<ExclusiveSubmit> {
        ensure!(self.supports_exclusive_turn(), "native exclusive admission (N1) unavailable");
        envelope.validate()?;
        if envelope.version==3 {
            ensure!(self.supports_image_input() && envelope.message.delivery==Delivery::AfterTurn,"exclusive image admission unavailable");
        } else { exclusive_envelope_allowed(envelope, self.supports_structured_view())?; }
        ensure!(
            envelope.owner_id == self.binding.owner_id
                && envelope.thread_id == self.binding.thread_id
                && envelope.runtime_generation == self.binding.runtime_generation,
            "ingress envelope occurrence mismatch"
        );
        let mut params = serde_json::to_value(envelope)?;
        params["admission"] = serde_json::Value::from(EXCLUSIVE_TURN_ADMISSION);
        if stop_answer { params["admission"] = serde_json::Value::from("stop_answer"); }
        let mut raw = match self.request("thread/externalInput/submit", params) {
            Ok(raw) => raw,
            Err(error) => match busy_refusal_reason(&error) {
                Some(reason) => return Ok(ExclusiveSubmit::Busy { reason }),
                None => return Err(error),
            },
        };
        let turn_id = raw
            .as_object_mut()
            .and_then(|object| object.remove("turnId"))
            .and_then(|value| value.as_str().map(str::to_string));
        let response: Response = serde_json::from_value(raw)?;
        response.validate(&self.binding, &[envelope.key()])?;
        let status = response.statuses.into_iter().next().context("exclusive submit without status")?;
        if turn_id.is_none() && status.processing.state == ProcessingState::Held {
            return Ok(ExclusiveSubmit::Replayed(status));
        }
        let turn_id = turn_id.or_else(|| status.receipt.as_ref().map(|receipt| receipt.turn_id.clone()));
        Ok(match turn_id {
            Some(turn_id) => ExclusiveSubmit::Started { turn_id, status },
            None => ExclusiveSubmit::Replayed(status),
        })
    }
    /// r276 agent pause: cute-codex holds the bound thread's next tool call
    /// (`initialize.toolGateVersion` 1, `thread/toolGate/set`).
    pub fn supports_tool_gate(&self) -> bool {
        self.initialize_response()
            .get("toolGateVersion")
            .and_then(serde_json::Value::as_u64)
            .is_some_and(|version| version >= 1)
    }
    pub fn supports_automatic_turn_gate(&self) -> bool {
        self.initialize_response().get("toolGateVersion")
            .and_then(serde_json::Value::as_u64).is_some_and(|v| v >= 2)
    }
    pub fn set_tool_gate(&self, held: bool) -> anyhow::Result<serde_json::Value> {
        ensure!(!self.supports_automatic_turn_gate(), "use a revision-fenced bound gate update");
        ensure!(self.supports_tool_gate(), "native tool gate unavailable");
        let mut params = self.params();
        params["held"] = serde_json::Value::from(held);
        self.request("thread/toolGate/set", params)
    }
    /// Read the occurrence-local revision BEFORE checking host intent. A
    /// subsequent acknowledged hold invalidates every older in-flight open.
    pub fn inspect_bound_gates(&self) -> anyhow::Result<(String, bool)> {
        ensure!(self.supports_automatic_turn_gate(), "automatic turn gate unavailable");
        let mut params = self.params();
        params["held"] = true.into();
        params["inspectOnly"] = true.into();
        let reply = self.gate_request(params)?;
        let token = reply["gateRevision"].as_str().context("missing gate revision")?;
        ensure!(uuid::Uuid::parse_str(token).is_ok(), "invalid gate revision");
        Ok((token.to_owned(), reply["held"].as_bool().context("missing tool gate state")?))
    }
    pub fn set_bound_gates(&self, held: bool, automatic: bool, revision: &str) -> anyhow::Result<()> {
        ensure!(self.supports_automatic_turn_gate(), "automatic turn gate unavailable");
        let mut params = self.params();
        params["held"] = held.into();
        params["automaticTurnsHeld"] = automatic.into();
        params["expectedGateRevision"] = revision.into();
        let reply = self.gate_request(params)?;
        ensure!(reply["held"] == held && reply["automaticTurnsHeld"] == automatic &&
            reply["gateRevision"].as_str().is_some_and(|r| r != revision && uuid::Uuid::parse_str(r).is_ok()),
            "native gate acknowledgement mismatch");
        Ok(())
    }
    fn gate_request(&self, params: serde_json::Value) -> anyhow::Result<serde_json::Value> {
        self.fence()?;
        let result = self.client.handle().request_with_timeout("thread/toolGate/set", params, Duration::from_secs(2));
        self.fence()?;
        let reply = result?;
        ensure!(reply["threadId"] == self.binding.thread_id, "native gate thread mismatch");
        Ok(reply)
    }
    /// N2: reopen the native external-input gate without a human turn.
    pub fn resume_gate(&self) -> anyhow::Result<serde_json::Value> {
        ensure!(self.supports_gate_control(), "native gate control (N2) unavailable");
        self.request("thread/externalInput/resume", self.params())
    }
    /// N2: interrupt the named active turn without closing the gate
    /// (requester stop). Its claimed items end `held(request_uncertain)`.
    pub fn interrupt_keep_gate(&self, turn_id: &str) -> anyhow::Result<serde_json::Value> {
        ensure!(self.supports_gate_control(), "n2_unavailable: native gate control (N2) unavailable");
        let mut params = self.params();
        params["turnId"] = serde_json::Value::from(turn_id);
        self.request("thread/externalInput/interrupt", params)
    }
    pub fn turn_notice(&self, turn: &str, notice: &str, text: &str) -> anyhow::Result<bool> {
        if !supports_turn_notice(self.initialize_response()) {
            return Ok(false);
        }
        self.fence()?;
        send_turn_notice(&self.binding, turn, notice, text, |params| {
            Ok(self.client.handle().request_with_timeout(
                TURN_NOTICE_METHOD, params, Duration::from_secs(2),
            )?)
        })
    }

    pub fn status(&self, keys: &[MessageKey]) -> anyhow::Result<Response> {
        ensure!(
            !keys.is_empty() && keys.len() <= 100,
            "ingress status requires 1..100 keys"
        );
        for key in keys {
            key.validate()?;
        }
        let mut params = self.params();
        params["messages"] = serde_json::to_value(keys)?;
        let response: Response =
            serde_json::from_value(self.request("thread/externalInput/status", params)?)?;
        response.validate(&self.binding, keys)?;
        Ok(response)
    }
    /// Calling controller must have an explicit retry decision. Never automatic,
    /// never exposed to model tools; native validates historical attempt CAS.
    pub fn retry(&self, retry: &Retry) -> anyhow::Result<RetryResponse> {
        bounded(&retry.message_id, 256)?;
        bounded(&retry.retry_id, 256)?;
        digest_hex(&retry.semantic_sha256)?;
        ensure!(
            valid_attempt(&retry.expected_attempt_id),
            "invalid retry attempt"
        );
        let mut params = self.params();
        params
            .as_object_mut()
            .unwrap()
            .extend(serde_json::to_value(retry)?.as_object().unwrap().clone());
        let r: RetryResponse =
            serde_json::from_value(self.request("thread/externalInput/retry", params)?)?;
        ensure!(
            r.version == 1
                && r.owner_id == self.binding.owner_id
                && r.thread_id == self.binding.thread_id
                && r.runtime_generation == self.binding.runtime_generation
                && r.message_id == retry.message_id
                && r.semantic_sha256 == retry.semantic_sha256
                && r.expected_attempt_id == retry.expected_attempt_id
                && r.retry_id == retry.retry_id,
            "ingress retry receipt mismatch"
        );
        Ok(r)
    }
    /// Hints only. No hidden status polling, ACK or wake. Other native events are
    /// left to the normal owner; this control connection never answers approvals.
    pub fn next_hint(&self, timeout: Duration) -> anyhow::Result<Option<StatusChanged>> {
        self.fence()?;
        let event = self.client.recv_event_timeout(timeout)?;
        self.fence()?;
        match event {
            Some(AppServerEvent::Notification(n))
                if n.method == STATUS_CHANGED =>
            {
                let hint: StatusChanged =
                    serde_json::from_value(n.params.context("missing statusChanged params")?)?;
                ensure!(
                    hint.thread_id == self.binding.thread_id,
                    "foreign ingress hint"
                );
                bounded(&hint.message_id, 256)?;
                Ok(Some(hint))
            }
            Some(
                AppServerEvent::Disconnected { .. } | AppServerEvent::ProtocolViolation { .. },
            ) => anyhow::bail!("ingress observation unavailable"),
            _ => Ok(None),
        }
    }

    /// Existing bridge owner drains its own bounded control subscription. Hints
    /// are not ACKs. Exhausting the bound closes/reconciles instead of spinning.
    pub(crate) fn drain_hints(&self) -> anyhow::Result<()> {
        self.fence()?;
        for _ in 0..256 {
            match self.client.recv_event_timeout(Duration::ZERO)? {
                None => {
                    self.fence()?;
                    return Ok(());
                }
                Some(AppServerEvent::Notification(n))
                    if n.method == STATUS_CHANGED =>
                {
                    let hint: StatusChanged =
                        serde_json::from_value(n.params.context("missing ingress hint")?)?;
                    ensure!(
                        hint.thread_id == self.binding.thread_id,
                        "foreign ingress hint"
                    );
                    bounded(&hint.message_id, 256)?;
                }
                Some(
                    AppServerEvent::Disconnected { .. } | AppServerEvent::ProtocolViolation { .. },
                ) => anyhow::bail!("ingress observation disconnected; reconcile durable keys"),
                _ => {}
            }
        }
        anyhow::bail!("ingress event drain bound reached; reconnect and reconcile")
    }
}

fn prepare_occurrence_revision<T>(
    path: &Path,
    verify: impl FnOnce(&crate::session::model::CutexSessionStore) -> anyhow::Result<T>,
) -> anyhow::Result<(Box<dyn FnOnce() -> anyhow::Result<()>>, T)> {
    let read_revision = crate::session::store::prepare_session_revision_read(path)?;
    let (revision, evidence) = crate::session::store::with_cutex_session_store_at(path, |sessions| {
        (sessions.store_revision.get(), verify(sessions))
    })?;
    Ok((Box::new(move || {
        ensure!(read_revision()? == revision,
            "ingress durable occurrence changed; reconcile exact key on current owner");
        Ok(())
    }), evidence?))
}

#[cfg(test)]
impl ExternalInputClient {
    /// Real RPC transport for dispatch tests; release custody is exercised by
    /// the stock-launch suite, independently of these owner-disposal races.
    pub(crate) fn disposal_loopback(binding: ExternalInputBinding, client: AppServerClient) -> Self {
        let hash = crate::role_revision::Sha256::new("a".repeat(64)).unwrap();
        let file = crate::launch::stock::VerifiedFile { path: PathBuf::from("unused-test-artifact"), sha256: hash.clone() };
        let contract = crate::agent_management::ExplicitLaunchContract {
            version: 1, migration_action_id: None, native_id: binding.thread_id.clone(),
            native_home: PathBuf::new(), bundle_manifest: file.path.clone(), bundle_sha256: hash,
        };
        let bundle = StockBundle { version: 2, upstream_commit: String::new(), native_patch_commit: None,
            executable: file.clone(), cli: None, code_mode_host: file.clone(), facade: file.clone(),
            schema: file.clone(), shared_config: file, launch_config_sha256: None };
        let runtime = serde_json::from_value(serde_json::json!({
            "transport":"loopback_web_socket", "endpoint":"unused", "pid":std::process::id(),
            "runtime_dir":"unused", "diagnostic_journal_path":"unused", "schema_version":"test",
            "schema_sha256":"a".repeat(64), "started_at":chrono::Utc::now().to_rfc3339()
        })).unwrap();
        Self { test_loopback: true, path: PathBuf::new(), binding, runtime, client,
            artifacts: PinnedArtifacts { contract, bundle, stamps: vec![] } }
    }
}

/// `initialize` lists `externalInputVersions` with 2: the runtime takes v2
/// envelopes (structured `view`).
pub fn structured_view_supported(initialize: &serde_json::Value) -> bool {
    initialize
        .get("externalInputVersions")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|versions| versions.iter().any(|v| v.as_u64() == Some(2)))
}

/// N1 exclusive admission takes an active (`after_turn` / `soon`) delivery,
/// as a v1 envelope or, when the runtime takes structured views, a v2 one
/// (r208 delegation / results views; the native validates both the same way).
pub fn exclusive_envelope_allowed(envelope: &Envelope, structured_view: bool) -> anyhow::Result<()> {
    ensure!(
        envelope.message.delivery != Delivery::Passive,
        "exclusive admission submits active envelopes"
    );
    ensure!(
        envelope.version == 1 || (envelope.version == 2 && structured_view),
        "exclusive admission: native structured view v2 unsupported"
    );
    Ok(())
}

#[cfg(test)]
#[path = "external_input_tests.rs"]
mod tests;

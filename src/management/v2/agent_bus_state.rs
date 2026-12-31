use crate::management::v2::control_timing::http::input::Step as InputStep;
use crate::platform::lock_accounting::checked_operation;
use std::collections::BTreeMap;
use std::fs;
use std::fs::File;
use std::fs::OpenOptions;
use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use anyhow::Context;
use chrono::DateTime;
use chrono::Utc;
use serde::Deserialize;
use serde::Serialize;
use serde_json::json;
use serde_json::Value;

use crate::agent_bus::model::AgentBusMessage;
use crate::app_server::commands::InterAgentContextPersistedReceipt;
use crate::config::paths::runtime_dir;
use crate::management::v2::model::CutexMessage;
use crate::management::v2::model::EventCorrelation;
use crate::management::v2::model::EventSource;
use crate::management::v2::model::PendingEvent;
use crate::management::v2::repository::management_v2_repository;
use crate::platform::host::current_host_name;

const AGENT_BUS_STATE_FILE: &str = "agent-bus-message-state.json";
const AGENT_BUS_LOCK_FILE: &str = "agent-bus-message-state.lock";

#[path = "agent_bus_history.rs"]
pub mod history;

#[path = "agent_bus_settlement_state.rs"]
mod settlement_state;

pub(super) const ADMISSION_EVIDENCE_STORE: &str = settlement_state::EVIDENCE_STORE;
use settlement_state::{settlement_closed, settlement_view, validate_settlement_record};
#[path = "agent_bus_receipt_scan.rs"]
mod receipt_scan;
pub use receipt_scan::{log_isolated_bus_row, NativeReceiptScan};

fn is_false(value: &bool) -> bool {
    !*value
}

static AGENT_BUS_MESSAGE_REPOSITORY: super::process_repository::ProcessRepository<
    AgentBusMessageRepository,
> = super::process_repository::ProcessRepository::new();

// The bounded log queue can be full. Keep the count available independently
// in process diagnostics, without retaining private message or error text.
static COMMITTED_INDEX_FAILURES: AtomicU64 = AtomicU64::new(0);

pub(super) fn committed_index_failures() -> u64 {
    COMMITTED_INDEX_FAILURES.load(Ordering::Relaxed)
}

/// Presentation attempts per bridge poll.
const PRESENTATION_BATCH: usize = 4;

// The old collector cached even an unsupported adapter as a final failure.
// Invalidate only the negative observation cache when the proof contract
// changes. This never releases or resubmits a frozen input.
const SETTLEMENT_COLLECTOR_REVISION: u64 = 2;

/// What one recipient's bridge worker last learned about its presentation
/// work: the store generation it searched and its earliest open attempt.
#[derive(Debug, Default)]
pub(crate) struct PresentationSchedule {
    cursor: Option<u64>,
    next_due: Option<i64>,
    root: Option<PathBuf>,
}

impl PresentationSchedule {
    /// An already initialized bridge can rule out recovery without opening
    /// a repository, migrating legacy data or entering a dispatch lease.
    /// A new generation or due time always goes through leased recovery.
    pub(crate) fn confirmed_idle(&self, now: i64) -> bool {
        let Some(root) = &self.root else { return false };
        if self.next_due.is_some_and(|due| due <= now) {
            return false;
        }
        let database = root.join(super::hot_store::DATABASE_FILE);
        match super::hot_store::cached_snapshot(&database, "agent_bus", |_, generation| Ok(generation)) {
            Ok(Some(Some(generation))) => self.cursor == Some(generation),
            Ok(Some(None)) if self.cursor.is_none() => {
                matches!(root.join(AGENT_BUS_STATE_FILE).try_exists(), Ok(false))
            }
            _ => false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentBusMessageSnapshot {
    pub message_id: String,
    pub from_cutex_session_id: Option<String>,
    pub to_cutex_session_id: String,
    pub delivery_mode: String,
    pub content: String,
    pub state: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub stale_release_authorized: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub semantic_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub a2_submission_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub a4_receipt: Option<InterAgentContextPersistedReceipt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_inbox_receipt: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_input: Option<crate::app_server::external_input::Envelope>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_input_receipt: Option<crate::app_server::external_input::Receipt>,
    /// Observation only, not a task result or an automatic retry permission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_input_last_observed: Option<crate::app_server::external_input::Status>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_input_commit_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub presentation: Option<crate::app_server::presentation::Obligation>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredAgentBusMessage {
    /// Display facts captured by the trusted producer before the first ledger write.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    notice: Option<Value>,
    /// Native audit item, not a persistent context receipt. Retained on the
    /// source so a retry cannot race the ledger projection and resend it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    native_timeline: Option<(String, String)>,
    /// Semantic bytes captured at queue time; never identity or authority.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    frozen_recipient_label: Option<String>,
    owner_cutex_session_id: String,
    /// No expiry: unknown owner submissions stay reserved until explicit recovery.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    owner_carry: Option<String>,
    /// A validated, independently readable passive note in a published batch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    accepted_note_batch: Option<String>,
    /// Explicit per-input choice, independent of session stopHold/resume.
    #[serde(default, skip_serializing_if = "is_false")]
    owner_hold: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    owner_skip_wait_at: Option<DateTime<Utc>>,
    from_runtime_agent_id: Option<String>,
    to_runtime_agent_id: Option<String>,
    #[serde(default)]
    canonical_envelope: Option<AgentBusMessage>,
    snapshot: AgentBusMessageSnapshot,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    queued_at: Option<String>,
    /// First durable local-inbox acceptance. Older rows fall back conservatively to updated_at.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    inbox_accepted_at: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    admission_started_idle: bool,
    updated_at: String,
    /// Display facts (agent messaging v2). Additive: older binaries ignore
    /// it and drop it on their next rewrite, which only loses display data.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    meta: Option<AgentBusMessageMeta>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    settlement: Option<super::agent_bus_settlement_model::SettlementRecord>,
    /// Rebuildable observation sidecar; never serialized into agent_bus rows.
    #[serde(skip)]
    observed_settlement: Option<super::agent_bus_settlement_model::SettlementRecord>,
}

/// Immutable input to the native builder. Only a repository read can
/// supply it, and the installer rechecks all builder inputs under Bus.
pub(crate) struct NativeInputSource(StoredAgentBusMessage);

pub(crate) enum NativeDelivery {
    Suppressed,
    Missing,
    Present(Box<NativeInputSource>),
}

impl NativeInputSource {
    pub(crate) fn canonical(&self) -> anyhow::Result<&AgentBusMessage> {
        self.0.canonical_envelope.as_ref()
            .context("canonical business message unavailable; explicit review required")
    }

    pub(crate) fn meta(&self) -> Option<&AgentBusMessageMeta> { self.0.meta.as_ref() }
    pub(crate) fn unfrozen(&self) -> bool { self.0.snapshot.external_input.is_none() }
    pub(crate) fn skipped_wait(&self) -> bool { self.0.owner_skip_wait_at.is_some() }

    fn check(row: &StoredAgentBusMessage, owner: &str) -> anyhow::Result<()> {
        anyhow::ensure!(row.snapshot.to_cutex_session_id == owner, "canonical recipient changed");
        anyhow::ensure!(!row.owner_hold, "input held by owner");
        if let Some(envelope) = &row.snapshot.external_input {
            // Owner carries may recover the same frozen identity for status.
            return envelope.validate();
        }
        anyhow::ensure!(
            row.owner_carry.is_none() && row.snapshot.state == "pending"
                && !settlement_closed(row) && row.snapshot.a2_submission_id.is_none()
                && row.snapshot.a4_receipt.is_none() && row.snapshot.external_input_receipt.is_none(),
            "legacy native submission ambiguous; explicit review required"
        );
        Ok(())
    }
}

/// One side of an agent message as clients see it (`AgentParty`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentParty {
    pub id: String,
    pub name: Option<String>,
    /// `codex` or `claude`.
    pub runtime: Option<String>,
}

impl AgentParty {
    /// The party of a durable session from the session store; never
    /// self-reported. Unknown sessions keep only their id.
    pub fn of_session(sessions: Option<&crate::session::model::CutexSessionStore>, id: &str) -> Self {
        let record = sessions.and_then(|store| store.sessions.get(id));
        Self {
            id: id.to_string(),
            name: record
                .and_then(|r| r.formal_agent_name.clone().or_else(|| r.display_name_override.clone()))
                .map(|name| sanitize_party_name(&name))
                .filter(|name| !name.is_empty()),
            runtime: record.map(|r| if let Some(session) = &r.dsh_session { session.flavor.runtime_name() } else if r.claude_session.is_some() { "claude" } else { "codex" }.to_string()),
        }
    }
}

/// A display name safe for a one-line model header: no control characters,
/// trimmed, at most 160 characters.
pub fn sanitize_party_name(name: &str) -> String {
    name.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(160)
        .collect()
}

/// Per-message display facts kept beside the canonical record (agent
/// messaging v2). Not part of the semantic digest.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentBusMessageMeta {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender: Option<AgentParty>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recipient: Option<AgentParty>,
    #[serde(default)]
    pub facts: crate::agent_bus::model::AgentSenderFacts,
    /// Old inter-agent transports reconstruct the image fallback on retry.
    /// Keep the original text (and digest) for records predating this flag.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub image_fallback_v2: bool,
    /// The recipient turn the message was read into.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivered_at: Option<String>,
    /// Controller diagnostics only; never part of the canonical model input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_progress: Option<Value>,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AgentBusMessageStore {
    version: u8,
    #[serde(skip)]
    observation_generation: Option<u64>,
    #[serde(skip)]
    observation_unavailable: bool,
    #[serde(default)]
    external_recovery_actions:
        BTreeMap<String, crate::app_server::external_recovery::RecoveryReceipt>,
    #[serde(default)]
    messages: BTreeMap<String, StoredAgentBusMessage>,
    #[serde(default)]
    live_discards: BTreeMap<String, LiveDiscard>,
}

/// Stable occurrence tombstone. Producers have no bounded redrive horizon, so
/// retention is unbounded (expiresAt=null), including across daemon restarts.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LiveDiscard {
    message_id: String,
    semantic_sha256: Option<String>,
    reason: String,
    by: String,
    discarded_at: DateTime<Utc>,
    expires_at: Option<DateTime<Utc>>,
}

/// A full retention budget must refuse before a live queue is withdrawn.
#[derive(Debug)]
pub struct LiveDiscardCapacity;
impl std::fmt::Display for LiveDiscardCapacity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Owner discard retention is full (10000 records or 16 MiB); this message was not discarded or withdrawn. Existing dispositions remain enforced.")
    }
}
impl std::error::Error for LiveDiscardCapacity {}

pub struct AgentBusMessageRepository {
    read_only: bool,
    root: PathBuf,
    process_lock: Mutex<()>,
    cache: Mutex<Option<CachedStore>>,
    admission_index: Mutex<Option<AdmissionIndex>>,
    admission_reader: Mutex<Option<rusqlite::Connection>>,
}

/// A read-only absence observation that can be rechecked while holding the
/// same file lock as all durable Agent Bus writers.
pub(crate) struct AlarmBusEvidence {
    legacy: Option<crate::platform::file_stamp::FileStamp>,
    database: Option<(crate::platform::file_stamp::FileStamp, rusqlite::Connection, i64)>,
}

#[derive(Debug, Clone)]
pub struct AgentBusQueuedMessage {
    pub owner_cutex_session_id: String,
    pub message_id: String,
    pub from_cutex_session_id: Option<String>,
    pub to_cutex_session_id: String,
    pub from_runtime_agent_id: Option<String>,
    pub to_runtime_agent_id: Option<String>,
    pub delivery_mode: String,
    pub content: String,
    pub queued_at: DateTime<Utc>,
    pub canonical_envelope: AgentBusMessage,
    pub semantic_sha256: String,
}

/// One Agent Management start message ([`AgentBusMessageRepository::management_start_messages`]).
#[derive(Debug, Clone, PartialEq)]
pub struct ManagementStartMessage {
    pub message_id: String,
    pub external_message_id: String,
    pub to_cutex_session_id: String,
    pub state: String,
    pub error: Option<Value>,
    /// The recipient's runtime may hold it
    /// ([`AgentBusMessageSnapshot::may_have_reached_runtime`]).
    pub native_submission_present: bool,
}

#[derive(Debug, Clone)]
pub struct PendingAgentBusMessage {
    pub owner_cutex_session_id: String,
    pub target_cutex_session_id: String,
    pub canonical_envelope: AgentBusMessage,
    pub semantic_sha256: String,
    pub native_submission_present: bool,
    pub stale_release_authorized: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentBusBacklogAnalysis {
    pub message_id: String,
    pub state: String,
    pub semantic_sha256: Option<String>,
    pub created_at_epoch_secs: u64,
    pub age_secs: Option<u64>,
    pub sender_kind: String,
    pub control_type: Option<String>,
    pub delivery_mode: String,
    pub native_submission_present: bool,
    pub protected_control: bool,
    pub classification: String,
    pub reasons: Vec<String>,
    pub content: String,
}

/// Error code of an owner discard (`AgentBusMessageRepository::owner_discard`).
pub const OWNER_DISCARD_CODE: &str = "owner_message_discarded";

/// An undelivered message as the owner's stuck-message list shows it.
#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct StuckAgentBusMessage {
    pub message_id: String,
    pub state: String,
    /// Recipient session (the record owner).
    pub to_cutex_session_id: String,
    pub from_cutex_session_id: Option<String>,
    pub to_runtime_agent_id: Option<String>,
    pub from_runtime_agent_id: Option<String>,
    pub semantic_sha256: Option<String>,
    pub created_at_epoch_secs: Option<u64>,
    pub age_secs: Option<u64>,
    pub updated_at: String,
    pub sender_kind: String,
    pub control_type: Option<String>,
    pub delivery_mode: String,
    pub native_submission_present: bool,
    /// Last observed native ingress status, if any.
    pub native_last_observed: Option<Value>,
    pub protected_control: bool,
    pub error: Option<Value>,
    pub reasons: Vec<String>,
    pub content_preview: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub settlement: Option<super::agent_bus_settlement_model::SettlementView>,
}

#[derive(Debug, Clone)]
pub struct OwnerDiscardOutcome {
    /// False when the message was already owner-discarded (idempotent).
    pub changed: bool,
    pub previous_state: String,
    pub owner_cutex_session_id: String,
    pub to_runtime_agent_id: Option<String>,
    pub snapshot: AgentBusMessageSnapshot,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OwnerDiscardError {
    NotFound,
    InvalidReason,
    DigestMismatch,
    ProtectedControl,
    NotDiscardable { state: String },
}

impl OwnerDiscardError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::NotFound => "message_not_found",
            Self::InvalidReason => "invalid_request",
            Self::DigestMismatch => "message_digest_mismatch",
            Self::ProtectedControl => "message_protected",
            Self::NotDiscardable { .. } => "message_not_discardable",
        }
    }

    pub fn message(&self) -> String {
        match self {
            Self::NotFound => "no durable agent-bus message has this id".into(),
            Self::InvalidReason => "a nonempty reason of at most 1024 bytes is required".into(),
            Self::DigestMismatch => "the message's semantic digest differs from expectedSemanticSha256".into(),
            Self::ProtectedControl => "Task / Job / control messages need allowProtected: check the assignment or job first".into(),
            Self::NotDiscardable { state } => format!("only pending, inbox_accepted or stale_held messages can be discarded (state {state})"),
        }
    }
}

/// Owner-discarded: this route's code, or a message the r214 owner script
/// (a one-off owner maintenance script, drop-stuck-messages.sh) marked
/// `quarantined` with `{source: human, code: stale_message_discarded}`.
pub(crate) fn is_owner_discarded(snapshot: &AgentBusMessageSnapshot) -> bool {
    let error = snapshot.error.as_ref();
    let field = |name: &str| error.and_then(|e| e.get(name)).and_then(Value::as_str);
    match snapshot.state.as_str() {
        "discarded" => field("code") == Some(OWNER_DISCARD_CODE),
        "quarantined" => {
            field("code") == Some(OWNER_DISCARD_CODE)
                || (field("source") == Some("human")
                    && field("code") == Some("stale_message_discarded"))
        }
        _ => false,
    }
}

impl AgentBusMessageSnapshot {
    /// Whether the recipient's runtime may already hold this message: a
    /// native submission / receipt / frozen ExternalInput, a Claude
    /// local-inbox acceptance, or an owner discard that recorded such
    /// evidence. Not a delivery receipt (only `delivered` is one).
    pub fn may_have_reached_runtime(&self) -> bool {
        native_evidence(self)
            || self.local_inbox_receipt.is_some()
            || self
                .error
                .as_ref()
                .and_then(|error| error.pointer("/details/nativeSubmissionPresent"))
                .and_then(Value::as_bool)
                == Some(true)
    }
}

fn native_evidence(snapshot: &AgentBusMessageSnapshot) -> bool {
    snapshot.a2_submission_id.is_some()
        || snapshot.a4_receipt.is_some()
        || snapshot.external_input.is_some()
        || snapshot.external_input_receipt.is_some()
}

/// Candidates must not have crossed any native admission boundary.
fn owner_carry_candidate(stored: &StoredAgentBusMessage, session: &str) -> bool {
    !stored.owner_hold && owner_holdable(stored, session)
        && stored.canonical_envelope.as_ref().is_none_or(|message| !crate::member_requests::is_director_wake(message))
}

fn hold_incoming(stored: &StoredAgentBusMessage, session: &str) -> anyhow::Result<bool> {
    let Some(message) = stored.canonical_envelope.as_ref() else { return Ok(false) };
    if stored.snapshot.to_cutex_session_id != session
        || !matches!(stored.snapshot.state.as_str(), "pending" | "inbox_accepted" | "stale_held")
    {
        return Ok(false);
    }
    super::incoming_review::capture_bus(session, message, stored.meta.as_ref(), review_unsubmitted(stored))
}

fn review_unsubmitted(stored: &StoredAgentBusMessage) -> bool {
    stored.snapshot.state == "pending"
        && !stored.snapshot.may_have_reached_runtime()
        && stored.snapshot.external_input_last_observed.is_none()
        && stored.native_timeline.is_none() && stored.owner_carry.is_none()
}

#[derive(Default)]
struct ArtifactMessageHistory {
    latest: Option<String>,
    highest_version: Option<u64>,
    highest_delivered: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ArtifactNoticeQueue {
    Queued,
    Replayed,
    Superseded { delivered: bool },
}

enum ArtifactNoticeDecision {
    Queue,
    Merge(crate::artifacts::version_notices::UpdateRange),
    Supersede { delivered: bool },
}

const ARTIFACT_NOTICE_SUPERSEDED: &str = "artifactNoticeSuperseded";

fn superseded_notice(row: &StoredAgentBusMessage) -> Option<bool> {
    let error = row.snapshot.error.as_ref()?;
    (row.snapshot.state == "discarded" && error["code"] == ARTIFACT_NOTICE_SUPERSEDED)
        .then(|| error["newerVersionDelivered"].as_bool().unwrap_or(false))
}

fn artifact_message_history(store: &AgentBusMessageStore, topic: &str) -> ArtifactMessageHistory {
    use crate::artifacts::version_notices::{is_notice, mentions_artifact, notice_range};
    let mut highest_version = None;
    let mut highest_delivered = None;
    let latest = store.messages.iter().filter(|(_, row)| {
        if superseded_notice(row).is_some() { return false; }
        if let Some(range) = row.canonical_envelope.as_ref().filter(|message| is_notice(message))
            .and_then(notice_range).filter(|range| range.artifact_id == topic)
        {
            highest_version = highest_version.max(Some(range.last_version()));
            if row.snapshot.state == "delivered" {
                highest_delivered = highest_delivered.max(Some(range.last_version()));
            }
            return true;
        }
        mentions_artifact(&row.snapshot.content, topic)
    }).max_by(|(id, row), (other, other_row)| {
        let time = |row: &StoredAgentBusMessage| row.queued_at.as_deref()
            .and_then(|at| DateTime::parse_from_rfc3339(at).ok());
        (time(row), id).cmp(&(time(other_row), other))
    }).map(|(id, _)| id.clone());
    ArtifactMessageHistory { latest, highest_version, highest_delivered }
}

fn artifact_notice_decision(history: &ArtifactMessageHistory, store: &AgentBusMessageStore, topic: &str, version: u64) -> ArtifactNoticeDecision {
    use crate::artifacts::version_notices::{is_notice, notice_range};
    if let Some(row) = history.latest.as_ref().and_then(|id| store.messages.get(id)) {
        let snapshot = &row.snapshot;
        let mergeable = snapshot.state == "pending" && snapshot.external_input.is_none()
            && !snapshot.may_have_reached_runtime() && snapshot.external_input_last_observed.is_none()
            && row.owner_carry.is_none() && row.accepted_note_batch.is_none() && !row.owner_hold
            && row.native_timeline.is_none() && !settlement_closed(row);
        if mergeable {
            if let Some(range) = row.canonical_envelope.as_ref().filter(|message| is_notice(message))
                .and_then(notice_range).filter(|range| range.artifact_id == topic)
            {
                return ArtifactNoticeDecision::Merge(range);
            }
        }
    }
    if history.highest_version.is_some_and(|highest| highest > version) {
        return ArtifactNoticeDecision::Supersede {
            delivered: history.highest_delivered.is_some_and(|highest| highest > version),
        };
    }
    ArtifactNoticeDecision::Queue
}

fn passive_note(row: &StoredAgentBusMessage, session: &str) -> bool {
    row.snapshot.to_cutex_session_id == session && row.snapshot.delivery_mode == "passive"
        && row.canonical_envelope.as_ref().is_some_and(|message|
            message.to_cutex_session_id.as_deref() == Some(session)
                && message.kind == crate::agent_bus::model::AgentBusEnvelopeKind::Message
                && message.delivery_mode == crate::agent_bus::delivery::AgentDeliveryMode::Passive
                && (message.from_cutex_session_id.is_some() || crate::agent_bus::peer_tell::is_peer_tell(message)))
}

fn automatic_wake(row: &StoredAgentBusMessage, session: &str) -> Option<bool> {
    row.snapshot.semantic_sha256.as_ref()?;
    let message = row.canonical_envelope.as_ref()?;
    // Grant-scoped inputs use the per-message admission lanes, which can
    // recheck contact without binding unrelated inputs to the same decision.
    if crate::agent_bus::contact_delivery::requires_check(message, row.meta.as_ref()) { return None; }
    if crate::agent_bus::delivery::is_approval_notice(message)
        || crate::agent_bus::claude_task::is_claude_task(message) { return None; }
    if (message.sender_kind.is_agent() || message.sender_kind.is_alarm_system())
        && !row.owner_hold && owner_holdable(row, session) {
        return Some(true);
    }
    (message.sender_kind.is_agent() && passive_note(row, session)
        && row.snapshot.state == "pending" && !settlement_closed(row) && !row.owner_hold
        && row.owner_carry.is_none() && !row.snapshot.may_have_reached_runtime()
        && row.snapshot.external_input_last_observed.is_none()).then_some(false)
}

fn automatic_reservation(row: &StoredAgentBusMessage) -> bool {
    row.owner_carry.as_deref().is_some_and(|id|
        id.starts_with(super::automatic_input::BATCH_ID_PREFIX))
}

pub(crate) const AUTOMATIC_BINDING_REPLACED: &str = "automatic_input_binding_replaced";

fn ordered_note_pending(status: &crate::app_server::external_input::Status) -> bool {
    use crate::app_server::external_input::{DeliveryState, ProcessingState};
    status.delivery_state == DeliveryState::Pending && status.processing.state == ProcessingState::Pending
}

fn ordered_read_now_block(row: &StoredAgentBusMessage, binding: Option<(&str, u64)>) -> Option<&'static str> {
    let snapshot = &row.snapshot;
    if snapshot.error.as_ref().is_some_and(|error| error["code"] == AUTOMATIC_BINDING_REPLACED) {
        return Some("orderedBindingReplaced");
    }
    if !automatic_reservation(row) {
        return None;
    }
    if binding.is_some_and(|(thread, generation)| snapshot.external_input.as_ref().is_some_and(|envelope|
        envelope.thread_id != thread || envelope.runtime_generation != generation)) {
        return Some("orderedBindingReplaced");
    }
    (row.accepted_note_batch != row.owner_carry || row.owner_hold
        || !snapshot.external_input_last_observed.as_ref().is_some_and(ordered_note_pending))
        .then_some("orderedBatchPending")
}

fn stale_release_allowed(row: &StoredAgentBusMessage) -> bool {
    row.snapshot.state == "stale_held" && !row.snapshot.may_have_reached_runtime()
        && row.snapshot.external_input_last_observed.is_none()
        && !row.owner_hold && row.owner_carry.is_none()
        && row.snapshot.semantic_sha256.is_some()
}

fn owner_holdable(stored: &StoredAgentBusMessage, session: &str) -> bool {
    let snapshot = &stored.snapshot;
    snapshot.to_cutex_session_id == session
        && snapshot.state == "pending" && !settlement_closed(stored)
        && stored.owner_carry.is_none()
        && !snapshot.may_have_reached_runtime()
        && snapshot.external_input_last_observed.is_none()
        && stored.canonical_envelope.as_ref().is_some_and(|m| {
            m.kind == crate::agent_bus::model::AgentBusEnvelopeKind::Message
                && matches!(m.delivery_mode, crate::agent_bus::delivery::AgentDeliveryMode::AfterTurn
                    | crate::agent_bus::delivery::AgentDeliveryMode::Soon)
                && !m.is_removed_task_service_message()
                && !matches!(m.sender_kind, crate::agent_bus::model::AgentMessageKind::User
                    | crate::agent_bus::model::AgentMessageKind::Owner)
        })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SkipWaitSource {
    Waiting,
    Applied(DateTime<Utc>),
    NextStep(Option<DateTime<Utc>>),
    Unavailable,
}

fn skip_wait_source(row: &StoredAgentBusMessage, session: &str, now: DateTime<Utc>,
    wait: Option<std::time::Duration>) -> SkipWaitSource {
    if row.snapshot.to_cutex_session_id != session { return SkipWaitSource::Unavailable; }
    // Retain idempotency of the owner's committed action even if a bridge has
    // since claimed the input. A natural timeout does not authorize a replay of
    // a frozen or held input.
    if let Some(at) = row.owner_skip_wait_at { return SkipWaitSource::NextStep(Some(at)); }
    if row.owner_hold || row.snapshot.external_input.is_some() || !owner_holdable(row, session) {
        return SkipWaitSource::Unavailable;
    }
    match row.canonical_envelope.as_ref() {
        Some(message) if bus_admission_timing(message, None, now, wait).0 == "nextStep" => SkipWaitSource::NextStep(None),
        Some(_) => SkipWaitSource::Waiting,
        None => SkipWaitSource::Unavailable,
    }
}

#[cfg(test)]
#[path = "agent_bus_owner_carry_tests.rs"]
mod owner_carry_tests;

/// A retry attempt belongs to exactly one durable source identity.
pub fn native_id_matches_source(source: &str, native: &str) -> bool {
    native == source || native.strip_prefix("bus-retry:").and_then(|rest| rest.split_once(':'))
        .is_some_and(|(attempt, original)| uuid::Uuid::parse_str(attempt).is_ok() && original == source)
}

fn incoming_claim_terminal(row: &StoredAgentBusMessage) -> bool {
    settlement_closed(row) || matches!(row.snapshot.state.as_str(), "delivered" | "discarded" | "quarantined")
}

impl AgentBusMessageRepository {
    pub(crate) fn incoming_poll_source(&self, session: &str, id: &str) -> anyhow::Result<Option<super::incoming_review::Source>> {
        use super::incoming_review::{bus_source, ReadEvidence};
        let Some(row) = self.get(id)? else { return Ok(None) };
        if row.snapshot.to_cutex_session_id != session || incoming_claim_terminal(&row) {
            return Ok(None);
        }
        let evidence = if review_unsubmitted(&row) { ReadEvidence::Unclaimed } else { ReadEvidence::Uncertain };
        Ok(row.canonical_envelope.as_ref().and_then(|message| bus_source(message, row.meta.as_ref(), evidence)))
    }

    pub(crate) fn terminal_incoming_claims(&self, ids: &[String]) -> anyhow::Result<std::collections::BTreeSet<String>> {
        self.read_selected(Some(ids), |store| {
            Ok(ids.iter().filter(|id| {
                store.messages.get(*id).is_none_or(incoming_claim_terminal)
            }).cloned().collect())
        })
    }

    pub fn record_note_attempt(&self, owner: &str, id: &str, error: Option<&str>, waiting_for: &str) -> anyhow::Result<()> {
        self.record_note_attempt_kind(owner, id, "nativeAdmission", error, waiting_for)
    }

    pub fn record_note_attempt_kind(&self, owner: &str, id: &str, kind: &str, error: Option<&str>, waiting_for: &str) -> anyhow::Result<()> {
        self.mutate_message(id, |store| {
            let row = store.messages.get_mut(id).context("note source absent")?;
            anyhow::ensure!(row.snapshot.to_cutex_session_id == owner, "note recipient changed");
            if !passive_note(row, owner) || settlement_closed(row) { return Ok(()); }
            let progress = row.meta.get_or_insert_with(Default::default).delivery_progress.get_or_insert_with(|| json!({}));
            progress["lastAttemptAt"] = json!(Utc::now().to_rfc3339());
            progress["lastAttemptKind"] = json!(kind);
            progress["waitingFor"] = json!(waiting_for);
            if let Some(error) = error { progress["lastError"] = json!(error); }
            Ok(())
        })
    }

    /// Durable pre-native failure diagnostics, projected through the existing
    /// waiting/stalled ledger. No new envelope or terminal disposition.
    pub fn record_projection_failure(&self, owner: &str, id: &str, error: Option<&str>) -> anyhow::Result<()> {
        self.mutate_message(id, |store| {
            let row = store.messages.get_mut(id).context("projection source absent")?;
            anyhow::ensure!(row.snapshot.to_cutex_session_id == owner, "projection recipient changed");
            if row.snapshot.state != "pending" || row.snapshot.may_have_reached_runtime()
                || row.snapshot.external_input_last_observed.is_some() || settlement_closed(row) { return Ok(()); }
            let previous = row.snapshot.error.as_ref().filter(|e| e["code"] == "external_projection_failed" || e["code"] == "external_projection_blocked");
            match error {
                Some(message) => {
                    let now = Utc::now().to_rfc3339();
                    let failed = previous.filter(|e| e["code"] == "external_projection_failed");
                    let attempts = failed.and_then(|e| e["attempts"].as_u64()).unwrap_or(0).saturating_add(1);
                    let since = failed.and_then(|e| e["since"].as_str()).unwrap_or(&now).to_string();
                    row.snapshot.error = Some(json!({"code":"external_projection_failed","message":message,
                        "retryable":true,"attempts":attempts,"since":since,"lastAttemptAt":now}));
                    row.updated_at = now;
                }
                None if previous.is_some() => { row.snapshot.error = None; row.updated_at = Utc::now().to_rfc3339(); }
                None => {}
            }
            Ok(())
        })
    }

    pub fn record_projection_blocked(&self, owner: &str, id: &str, blocker: &str) -> anyhow::Result<()> {
        self.mutate_message(id, |store| {
            let row = store.messages.get_mut(id).context("projection source absent")?;
            anyhow::ensure!(row.snapshot.to_cutex_session_id == owner && id != blocker, "invalid projection blocker");
            if row.snapshot.state != "pending" || row.snapshot.may_have_reached_runtime()
                || row.snapshot.external_input_last_observed.is_some() || settlement_closed(row) { return Ok(()); }
            let now = Utc::now().to_rfc3339();
            let previous = row.snapshot.error.as_ref().filter(|e| e["code"] == "external_projection_blocked" && e["blockedByInputId"] == blocker);
            let since = previous.and_then(|e| e["since"].as_str()).unwrap_or(&now).to_owned();
            row.snapshot.error = Some(json!({"code":"external_projection_blocked","blockedByInputId":blocker,
                "message":format!("Waiting for earlier message {blocker} to pass projection"),"retryable":true,
                "attempts":0,"since":since,"lastObservedAt":now}));
            row.updated_at = now;
            Ok(())
        })
    }

    /// Prefetch the builder's sender/view sidecars by recipient, before reserve
    /// acquires the non-reentrant source lock. No whole-host metadata walk.
    pub fn owner_carry_metadata(&self, session: &str) -> anyhow::Result<BTreeMap<String, AgentBusMessageMeta>> {
        self.read_admission(session, |rows| Ok(rows.filter(|row| owner_carry_candidate(row, session))
            .filter_map(|row| row.meta.clone().map(|meta| (row.snapshot.message_id.clone(), meta))).collect()))
    }

    /// Build from canonical provenance and reserve atomically with independent freeze.
    /// Builder failures (including oversized notices) skip that item, not the owner send.
    /// Retrying the same owner input returns its existing immutable envelopes.
    pub fn reserve_owner_carries(
        &self, session: &str, owner_input_id: &str, limit: usize,
        mut make: impl FnMut(&AgentBusMessage) -> anyhow::Result<crate::app_server::external_input::Envelope>,
    ) -> anyhow::Result<Vec<crate::app_server::external_input::Envelope>> {
        anyhow::ensure!(!owner_input_id.trim().is_empty(), "owner input id absent");
        let candidates = |rows: &mut dyn Iterator<Item = &StoredAgentBusMessage>| {
            let mut rows: Vec<_> = rows.filter(|row| owner_carry_candidate(row, session)).collect();
            rows.sort_by(|a, b| (a.canonical_envelope.as_ref().map(|m| m.created_at_epoch_secs), &a.snapshot.message_id)
                .cmp(&(b.canonical_envelope.as_ref().map(|m| m.created_at_epoch_secs), &b.snapshot.message_id)));
            Ok(rows.into_iter().map(|row| row.snapshot.message_id.clone()).collect::<Vec<_>>())
        };
        let (mut ids, carried) = match self.verified_admission_selection(session, Some(owner_input_id))? {
            Some((store, carried)) => (candidates(&mut store.messages.values())?, carried),
            None => (self.locked_read_admission(session, candidates)?, self.owner_carry_ids(session, owner_input_id)?),
        };
        for id in carried {
            if !ids.contains(&id) { ids.push(id); }
        }
        // The selection covers retries too, including already settled rows.
        // Only an empty selection is a no-op. Revalidate all real claims under
        // the normal writer fences before building or returning any envelope.
        if ids.is_empty() { return Ok(Vec::new()); }
        self.update_inner(DirtyRows::Messages(ids.clone()), false, |store| {
            let existing: Vec<_> = ids.iter().filter_map(|id| store.messages.get(id)).filter(|row|
                row.snapshot.to_cutex_session_id == session && row.owner_carry.as_deref() == Some(owner_input_id))
                .filter_map(|row| row.snapshot.external_input.clone()).collect();
            if !existing.is_empty() { return Ok((existing, false)); }
            let mut envelopes = Vec::new();
            for id in &ids {
                if envelopes.len() >= limit { break; }
                let Some(row) = store.messages.get_mut(id) else { continue };
                if !owner_carry_candidate(row, session) { continue; }
                let canonical = row.canonical_envelope.as_ref().expect("candidate canonical");
                let Ok(envelope) = make(canonical) else { continue };
                if envelope.validate().is_err() || envelope.owner_id != session
                    || envelope.message.id != *id
                    || envelope.message.delivery == crate::app_server::external_input::Delivery::Passive {
                    continue;
                }
                row.snapshot.external_input = Some(envelope.clone());
                row.owner_carry = Some(owner_input_id.to_string());
                row.updated_at = Utc::now().to_rfc3339();
                envelopes.push(envelope);
            }
            let changed = !envelopes.is_empty();
            if changed { store.version = store.version.max(8); }
            Ok((envelopes, changed))
        })
    }

    pub fn owner_carry_ids(&self, session: &str, owner_input_id: &str) -> anyhow::Result<Vec<String>> {
        let database = self.root.join(super::hot_store::DATABASE_FILE);
        if let Some(ids) = super::hot_store::verified_snapshot(&database, "agent_bus", |db, _| {
            super::hot_store::owner_carry_keys(db, session, owner_input_id)
        })? { return Ok(ids); }
        self.read(|store| Ok(store.messages.iter().filter(|(_, row)|
            row.snapshot.to_cutex_session_id == session && row.owner_carry.as_deref() == Some(owner_input_id))
            .map(|(id, _)| id.clone()).collect()))
    }

    /// Caller must prove the owner submission was refused/unsent. A timeout/unknown
    /// never permits release. Recheck all known native acceptance before any change.
    pub fn release_owner_carries(&self, session: &str, owner_input_id: &str) -> anyhow::Result<()> {
        let ids = self.owner_carry_ids(session, owner_input_id)?;
        self.update_inner(DirtyRows::Messages(ids.clone()), false, |store| {
            for id in &ids {
                let Some(row) = store.messages.get(id) else { continue };
                if row.owner_carry.as_deref() != Some(owner_input_id) { continue; }
                anyhow::ensure!(row.snapshot.to_cutex_session_id == session, "carry recipient changed");
                let s = &row.snapshot;
                anyhow::ensure!(s.state == "pending" && s.a2_submission_id.is_none()
                    && s.a4_receipt.is_none() && s.local_inbox_receipt.is_none()
                    && s.external_input_receipt.is_none() && row.native_timeline.is_none()
                    && s.external_input_last_observed.as_ref().is_none_or(|status|
                        status.delivery_state == crate::app_server::external_input::DeliveryState::Unknown
                        && status.processing.state == crate::app_server::external_input::ProcessingState::None),
                    "carry has native evidence; cannot release");
            }
            let mut changed = false;
            for id in &ids {
                let Some(row) = store.messages.get_mut(id) else { continue };
                if row.owner_carry.as_deref() != Some(owner_input_id) { continue; }
                row.owner_carry = None;
                row.snapshot.external_input = None;
                row.snapshot.external_input_last_observed = None;
                row.updated_at = Utc::now().to_rfc3339();
                changed = true;
            }
            Ok(((), changed))
        })
    }

    /// 057 §6: the runtime proved the steer that carried `message_id` never
    /// read and gave it back. The reservation ends and the message is an
    /// ordinary pending one again; native evidence of any kind keeps it.
    pub fn return_unread_owner_carry(
        &self, session: &str, message_id: &str, frozen: &crate::app_server::external_input::Envelope,
    ) -> anyhow::Result<bool> {
        self.update_inner(DirtyRows::Messages(vec![message_id.to_string()]), false, |store| {
            let Some(row) = store.messages.get_mut(message_id) else { return Ok((false, false)) };
            let s = &row.snapshot;
            if row.owner_carry.is_none() || automatic_reservation(row)
                || s.to_cutex_session_id != session || s.external_input.as_ref() != Some(frozen)
                || s.state != "pending" || s.a2_submission_id.is_some() || s.a4_receipt.is_some()
                || s.local_inbox_receipt.is_some() || s.external_input_receipt.is_some() {
                return Ok((false, false));
            }
            row.owner_carry = None;
            row.snapshot.external_input = None;
            row.snapshot.external_input_last_observed = None;
            // Exact native return proves this audit-only claim was not read.
            row.native_timeline = None;
            row.updated_at = Utc::now().to_rfc3339();
            Ok((true, true))
        })
    }

    pub fn owner_carried(&self, session: &str, input_id: &str) -> anyhow::Result<bool> {
        Ok(self.get(input_id)?.is_some_and(|row| row.snapshot.to_cutex_session_id == session
            && row.owner_carry.is_some() && !automatic_reservation(&row)))
    }

    pub fn reserved_for_automatic_batch(&self, session: &str, input_id: &str) -> anyhow::Result<bool> {
        Ok(self.get(input_id)?.is_some_and(|row| row.snapshot.to_cutex_session_id == session
            && automatic_reservation(&row)))
    }

    pub(crate) fn hold_replaced_automatic(
        &self, session: &str, batch: &str, frozen: &crate::app_server::external_input::Envelope,
    ) -> anyhow::Result<()> {
        self.mutate_message(&frozen.message.id, |store| {
            let Some(row) = store.messages.get_mut(&frozen.message.id) else { return Ok(()); };
            if row.snapshot.to_cutex_session_id != session
                || row.owner_carry.as_deref() != Some(batch)
                || row.snapshot.external_input.as_ref() != Some(frozen)
            {
                return Ok(());
            }
            row.owner_carry = None;
            row.accepted_note_batch = None;
            if matches!(row.snapshot.state.as_str(), "pending" | "inbox_accepted") && !settlement_closed(row) {
                row.snapshot.error = Some(json!({"code":AUTOMATIC_BINDING_REPLACED,
                    "message":"The original runtime binding was replaced before context read could be confirmed."}));
                row.updated_at = Utc::now().to_rfc3339();
            }
            Ok(())
        })
    }

    /// The recipient's ledger control uses the same exact pre-native release
    /// as operator recovery. A stale hold belongs to the sender's durable row,
    /// while the owner acts on the recipient's queue; check both identities.
    pub fn release_stale_input(&self, session: &str, input_id: &str) -> anyhow::Result<bool> {
        let row = self.get(input_id)?.context("bus input absent")?;
        anyhow::ensure!(row.snapshot.to_cutex_session_id == session, "bus input recipient mismatch");
        anyhow::ensure!(!row.owner_hold && row.owner_carry.is_none()
            && !row.snapshot.may_have_reached_runtime()
            && row.snapshot.external_input_last_observed.is_none(), "bus input may already have reached the runtime");
        let digest = row.snapshot.semantic_sha256.as_deref().context("bus input digest absent")?;
        self.release_stale_held_checked(&row.owner_cutex_session_id, input_id, digest, Some(session), Utc::now())
    }

    /// Explicit per-input hold. Session resume must not call this method.
    pub fn set_owner_hold(&self, session: &str, input_id: &str, held: bool) -> anyhow::Result<bool> {
        self.update_message(input_id, |store| {
            let row = store.messages.get_mut(input_id).context("bus input absent")?;
            anyhow::ensure!(row.snapshot.to_cutex_session_id == session, "bus input recipient mismatch");
            let stale_unpause = !held && row.owner_hold && row.snapshot.state == "stale_held";
            anyhow::ensure!(owner_holdable(row, session) || stale_unpause,
                "bus input is no longer safely unsent");
            if row.owner_hold == held { return Ok((false, false)); }
            row.owner_hold = held;
            row.updated_at = Utc::now().to_rfc3339();
            store.version = store.version.max(8);
            Ok((true, true))
        })
    }

    pub(super) fn owner_skip_wait_source(&self, session: &str, id: &str) -> anyhow::Result<SkipWaitSource> {
        let wait = crate::agent_bus::delivery::wake_busy_wait();
        Ok(self.get(id)?.as_ref().map_or(SkipWaitSource::Unavailable, |row| skip_wait_source(row, session, Utc::now(), wait)))
    }

    pub(super) fn set_owner_skip_wait(&self, session: &str, id: &str) -> anyhow::Result<SkipWaitSource> {
        let wait = crate::agent_bus::delivery::wake_busy_wait();
        self.update_message(id, |store| {
            let Some(row) = store.messages.get_mut(id) else { return Ok((SkipWaitSource::Unavailable, false)); };
            let now = Utc::now();
            let status = skip_wait_source(row, session, now, wait);
            if status == SkipWaitSource::Waiting {
                row.owner_skip_wait_at = Some(now);
                row.updated_at = now.to_rfc3339();
                return Ok((SkipWaitSource::Applied(now), true));
            }
            Ok((status, false))
        })
    }

    pub fn owner_skipped_wait(&self, session: &str, id: &str) -> anyhow::Result<bool> {
        Ok(self.get(id)?.is_some_and(|row| row.snapshot.to_cutex_session_id == session && row.owner_skip_wait_at.is_some()))
    }

    /// Fresh check for already queued sweeps; never blocks receipt/status recovery.
    pub fn owner_delivery_blocked(&self, session: &str, input_id: &str) -> anyhow::Result<bool> {
        Ok(self.get(input_id)?.is_some_and(|row| row.snapshot.to_cutex_session_id == session
            && (row.owner_hold || row.owner_carry.is_some()
                || row.snapshot.error.as_ref().is_some_and(|error| error["code"] == AUTOMATIC_BINDING_REPLACED))))
    }
}

fn stored_protected_control(stored: &StoredAgentBusMessage) -> bool {
    stored.canonical_envelope.as_ref().is_some_and(|message| {
        message.sender_kind.is_task_service_system()
            || message.sender_kind.is_job_service_system()
            || message.control_type.is_some()
    })
}

fn stored_created_epoch_secs(stored: &StoredAgentBusMessage) -> Option<u64> {
    stored
        .canonical_envelope
        .as_ref()
        .map(|message| message.created_at_epoch_secs)
        .filter(|created| *created > 0)
        .or_else(|| {
            DateTime::parse_from_rfc3339(&stored.updated_at)
                .ok()
                .and_then(|at| u64::try_from(at.timestamp()).ok())
        })
}

fn stuck_view(
    stored: &StoredAgentBusMessage,
    created: Option<u64>,
    age: Option<u64>,
) -> StuckAgentBusMessage {
    let snapshot = &stored.snapshot;
    let canonical = stored.canonical_envelope.as_ref();
    let native = native_evidence(snapshot);
    let protected = stored_protected_control(stored);
    let observed = snapshot
        .external_input_last_observed
        .as_ref()
        .and_then(|status| serde_json::to_value(status).ok());
    let mut reasons = Vec::new();
    if snapshot.state == "stale_held" {
        reasons.push("held at startup redrive: older than the stale threshold, never submitted to the native runtime".to_string());
    }
    if snapshot.external_input_receipt.is_some() || snapshot.a4_receipt.is_some() {
        reasons.push("the native runtime accepted it but delivery was never confirmed".to_string());
    } else if native {
        reasons.push(match &observed {
            Some(status) => format!("frozen for the native runtime, not confirmed (last observed: {status})"),
            None => "frozen for the native runtime, not confirmed".to_string(),
        });
    }
    if let Some(code) = snapshot
        .error
        .as_ref()
        .and_then(|error| error.get("code"))
        .and_then(Value::as_str)
    {
        reasons.push(format!("last error: {code}"));
    }
    if canonical.is_none() {
        reasons.push("no canonical envelope (legacy record): it cannot be redriven".to_string());
    }
    if protected {
        reasons.push("Task / Job / control message: check its assignment or job before discarding".to_string());
    }
    if native {
        reasons.push("discard quarantines it; the native runtime may still hold a copy".to_string());
    }
    StuckAgentBusMessage {
        message_id: snapshot.message_id.clone(),
        state: snapshot.state.clone(),
        to_cutex_session_id: snapshot.to_cutex_session_id.clone(),
        from_cutex_session_id: snapshot.from_cutex_session_id.clone(),
        to_runtime_agent_id: stored.to_runtime_agent_id.clone(),
        from_runtime_agent_id: stored.from_runtime_agent_id.clone(),
        semantic_sha256: snapshot.semantic_sha256.clone(),
        created_at_epoch_secs: created,
        age_secs: age,
        updated_at: stored.updated_at.clone(),
        sender_kind: canonical
            .map(|message| message.sender_kind.sender_label().to_string())
            .unwrap_or_else(|| "unknown".into()),
        control_type: canonical.and_then(|message| message.control_type.clone()),
        delivery_mode: snapshot.delivery_mode.clone(),
        native_submission_present: native,
        native_last_observed: observed,
        protected_control: protected,
        error: snapshot.error.clone(),
        reasons,
        content_preview: crate::agent_bus::audit::content_preview(&snapshot.content, 200),
        settlement: settlement_view(stored, Utc::now()),
    }
}

pub fn agent_bus_message_repository() -> anyhow::Result<&'static AgentBusMessageRepository> {
    #[cfg(test)]
    require_private_test_home()?;
    AGENT_BUS_MESSAGE_REPOSITORY.get_or_open(
        || Ok(runtime_dir()?.join("management-v2")),
        AgentBusMessageRepository::open,
    )
}

/// Stable producer retries consult durable disposition before taking the bus mutex.
pub fn live_discarded_default(message_id: &str) -> anyhow::Result<bool> {
    #[cfg(test)]
    require_private_test_home()?;
    let root = runtime_dir()?.join("management-v2");
    if !root.join(super::hot_store::DATABASE_FILE).is_file() {
        return Ok(false);
    }
    AgentBusMessageRepository::open_read_only(root).live_discarded(message_id)
}

/// Receipt response reads do not create/migrate an absent or legacy bus store.
/// Uses a separate read cache: never invokes the writer opener/ACL setup.
pub fn receipt_read_inputs_default(
    message_ids: &[String],
) -> anyhow::Result<crate::asks::receipt_uncertainty::read_views::ReceiptReadContext> {
    #[cfg(test)]
    require_private_test_home()?;
    static READER: super::process_repository::ProcessRepository<AgentBusMessageRepository> =
        super::process_repository::ProcessRepository::new();
    let root = runtime_dir()?.join("management-v2");
    if message_ids.is_empty() || !root.join(super::hot_store::DATABASE_FILE).is_file()
        || !root.join(AGENT_BUS_LOCK_FILE).is_file() {
        return Ok(Default::default());
    }
    READER.get_or_open(|| Ok(root), |root| Ok(AgentBusMessageRepository {
        root, read_only: true, process_lock: Mutex::new(()), cache: Mutex::new(None), admission_index: Mutex::new(None),
        admission_reader: Mutex::new(None),
    }))?.receipt_read_inputs(message_ids)
}

#[cfg(test)]
fn require_private_test_home() -> anyhow::Result<()> {
    let home = std::env::var("HOME").context("tests require HOME")?;
    let private = crate::config::env::var("CUTEX_TEST_PRIVATE_HOME")
        .context("tests touching Agent Bus message state require CUTEX_TEST_PRIVATE_HOME")?;
    validate_private_test_home(&home, &private)?;
    if !Path::new(&private)
        .join(".cutex-test-private-home")
        .is_file()
    {
        anyhow::bail!(
            "refusing to open Agent Bus message state outside the verified private test HOME"
        );
    }
    Ok(())
}

#[cfg(test)]
fn validate_private_test_home(home: &str, private: &str) -> anyhow::Result<()> {
    if home.is_empty() || private.is_empty() || home != private || private == "/" {
        anyhow::bail!("Agent Bus repository test HOME is not private and exact");
    }
    Ok(())
}

impl AgentBusMessageRepository {
    pub fn live_discarded(&self, message_id: &str) -> anyhow::Result<bool> {
        self.read_selected(Some(&[message_id.into()]), |store| {
            Ok(store.live_discards.contains_key(message_id))
        })
    }

    pub fn discard_live_occurrence(
        &self,
        message_id: &str,
        semantic: Option<&str>,
        reason: &str,
        now: DateTime<Utc>,
    ) -> anyhow::Result<bool> {
        anyhow::ensure!(
            !message_id.is_empty()
                && message_id.len() <= 512
                && !reason.trim().is_empty()
                && reason.len() <= 1024,
            "invalid live discard identity or reason"
        );
        if let Some(sha) = semantic {
            validate_semantic_sha256(sha)?;
        }
        self.update_message(message_id, |store| {
            if let Some(prior) = store.live_discards.get(message_id) {
                anyhow::ensure!(
                    semantic.is_none() || prior.semantic_sha256.as_deref() == semantic,
                    "live discard digest changed"
                );
                return Ok((false, false));
            }
            anyhow::ensure!(
                !store.messages.contains_key(message_id),
                "message acquired durable identity; refresh before discard"
            );
            let tombstone = LiveDiscard {
                message_id: message_id.into(),
                semantic_sha256: semantic.map(str::to_string),
                reason: reason.trim().into(),
                by: "owner".into(),
                discarded_at: now,
                expires_at: None,
            };
            let (count, bytes) =
                super::hot_store::live_discard_usage(&self.root.join(super::hot_store::DATABASE_FILE))?;
            if count >= 10_000
                || bytes + serde_json::to_vec(&tombstone)?.len() as u64 > 16 * 1024 * 1024
            {
                return Err(LiveDiscardCapacity.into());
            }
            store.live_discards.insert(message_id.into(), tombstone);
            store.version = store.version.max(10);
            Ok((true, true))
        })
    }

    /// Owner diagnostics must not initialize directories/locks, migrate legacy
    /// rows, publish an outbox, or change permissions just to display state.
    pub fn open_read_only(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(), read_only: true, process_lock: Mutex::new(()),
            cache: Mutex::new(None), admission_index: Mutex::new(None),
            admission_reader: Mutex::new(None),
        }
    }

    pub(super) fn read_only_view(&self) -> Self {
        Self::open_read_only(self.root.clone())
    }
    /// Kit stdin helper: the normal current parsers over supplied bytes only.
    /// No repository instance, path, connection, lock, migration or runtime IO.
    pub(crate) fn validate_kit_input_rows(
        rows: &super::hot_store::Rows,
        legacy: Option<&[u8]>,
        observations: &super::hot_store::Rows,
    ) -> anyhow::Result<()> {
        bus_store_from_rows(rows)?;
        if let Some(bytes) = legacy {
            decode_legacy_bus_store(bytes)?;
        }
        Self::validate_settlement_observation_rows(observations)?;
        Ok(())
    }

    /// Offline validation only: never open/secure the repository, take a
    /// writable lock, migrate legacy JSON, or publish a compatibility view.
    /// Pass a disposable copy for strict zero source mutation: SQLite itself
    /// can create WAL shared-memory sidecars even with READ_ONLY connections.
    pub(crate) fn validate_persisted_read_only(root: &Path) -> anyhow::Result<()> {
        let legacy = root.join(AGENT_BUS_STATE_FILE);
        let database = bus_database_path(&legacy);
        if let Some(loaded) = super::hot_store::verified_rows(&database, "agent_bus")? {
            bus_store_from_rows(&loaded.rows)?;
        } else {
            anyhow::ensure!(!super::hot_store::has_store(&database, "agent_bus")?,
                "agent-bus migration/handoff is unverified; reconcile before rollback");
            match fs::read(&legacy) {
                Ok(bytes) => { decode_legacy_bus_store(&bytes)?; }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error).context("read legacy agent-bus rollback state"),
            }
        }
        Ok(())
    }

    /// Includes already ACKed input records. The canonical store has no pruning;
    /// do not derive this worklist from the transport's pending-message queue.
    pub(crate) fn due_presentations(&self, owner: &str, now: i64) -> anyhow::Result<Vec<String>> {
        self.due_presentations_scheduled(owner, now, &mut PresentationSchedule::default())
    }

    /// [`Self::due_presentations`] for one recipient's bridge worker (058 C1).
    /// While the store generation is the one last searched and no obligation
    /// is due, an idle poll reads only that generation. Otherwise the
    /// recipient's open obligations come from their index, never from the
    /// message history. The persisted generation and next attempt, not an
    /// in-memory signal, decide when to search again, across processes and
    /// restarts alike.
    pub(crate) fn due_presentations_scheduled(
        &self,
        owner: &str,
        now: i64,
        schedule: &mut PresentationSchedule,
    ) -> anyhow::Result<Vec<String>> {
        let database = self.root.join(super::hot_store::DATABASE_FILE);
        enum Search {
            Missing,
            Unchanged,
            Open(u64, Vec<(String, i64)>),
        }
        let searched = super::hot_store::cached_snapshot(&database, "agent_bus", |db, generation| {
            let Some(generation) = generation else { return Ok(Search::Missing) };
            if schedule.cursor == Some(generation) && schedule.next_due.is_none_or(|due| due > now) {
                return Ok(Search::Unchanged);
            }
            let open = super::hot_store::presentation_due_rows(db, owner, PRESENTATION_BATCH)?;
            Ok(Search::Open(generation, open))
        })?;
        match searched {
            Some(Search::Unchanged) => Ok(Vec::new()),
            Some(Search::Open(generation, open)) => {
                // Unprocessed due work keeps next_due <= now: search again.
                schedule.root = Some(self.root.clone());
                schedule.cursor = Some(generation);
                schedule.next_due = open.first().map(|(_, at)| *at);
                Ok(open.into_iter().filter(|(_, at)| *at <= now).map(|(id, _)| id).collect())
            }
            missing => {
                *schedule = PresentationSchedule::default();
                // No store has ever been committed in this snapshot. Check
                // legacy state on every poll as well. A first peer commit,
                // even without a signal, is visible on the very next poll.
                if matches!(missing, Some(Search::Missing))
                    && !self.root.join(AGENT_BUS_STATE_FILE).try_exists()? {
                    schedule.root = Some(self.root.clone());
                    return Ok(Vec::new());
                }
                self.due_presentations_from_history(owner, now)
            }
        }
    }

    fn due_presentations_from_history(&self, owner: &str, now: i64) -> anyhow::Result<Vec<String>> {
        self.read(|s| {
            let mut due: Vec<_> = s
                .messages
                .values()
                .filter(|m| m.snapshot.to_cutex_session_id == owner)
                .filter_map(|m| {
                    m.snapshot
                        .presentation
                        .as_ref()
                        .filter(|p| p.receipt.is_none() && p.next_attempt_at <= now)
                        .map(|p| (p.next_attempt_at, m.snapshot.message_id.clone()))
                })
                .collect();
            due.sort();
            Ok(due.into_iter().take(PRESENTATION_BATCH).map(|(_, id)| id).collect())
        })
    }
    pub(crate) fn begin_presentation_attempt(
        &self,
        owner: &str,
        id: &str,
        now: i64,
    ) -> anyhow::Result<()> {
        self.mutate_checked_message(id, |s| {
            let m = s
                .messages
                .get_mut(id)
                .context("presentation canonical absent")?;
            anyhow::ensure!(
                m.snapshot.to_cutex_session_id == owner,
                "presentation recipient changed"
            );
            let p = m
                .snapshot
                .presentation
                .as_mut()
                .context("presentation not requested")?;
            anyhow::ensure!(
                p.receipt.is_none() && p.next_attempt_at <= now,
                "presentation attempt not due"
            );
            p.next_attempt_at = now.saturating_add(30);
            Ok(())
        })
    }
    pub(crate) fn freeze_presentation(
        &self,
        owner: &str,
        id: &str,
        thread: &str,
    ) -> anyhow::Result<crate::app_server::presentation::Receipt> {
        self.mutate_checked_message(id, |s| {
            let m = s
                .messages
                .get_mut(id)
                .context("presentation canonical absent")?;
            anyhow::ensure!(
                m.snapshot.to_cutex_session_id == owner,
                "presentation recipient changed"
            );
            let p = m
                .snapshot
                .presentation
                .as_mut()
                .context("presentation not requested")?;
            anyhow::ensure!(
                matches!(p.version, 1 | 2)
                    && m.snapshot.semantic_sha256.as_deref() == Some(&p.canonical_sha256),
                "presentation canonical conflict"
            );
            let input = m
                .snapshot
                .external_input
                .as_ref()
                .context("presentation waiting for input binding")?;
            let a4 = m
                .snapshot
                .external_input_receipt
                .as_ref()
                .context("presentation waiting for input Commit")?;
            input.validate()?;
            a4.validate(
                &crate::launch::stock::ExternalInputBinding {
                    version: 1,
                    owner_id: input.owner_id.clone(),
                    thread_id: input.thread_id.clone(),
                    runtime_generation: input.runtime_generation,
                    canonical_byte_limit: Default::default(),
                },
                &input.key(),
            )?;
            anyhow::ensure!(
                input.owner_id == owner
                    && input.thread_id == thread
                    && a4.owner_id == owner
                    && a4.thread_id == thread
                    && a4.message_id == id,
                "presentation input reference conflict"
            );
            let expected = crate::app_server::presentation::Receipt::prepare(
                owner.into(),
                thread.into(),
                p.presentation.clone(),
            )?;
            if let Some(old) = &p.frozen {
                anyhow::ensure!(
                    old == &expected,
                    "presentation frozen target/payload conflict"
                );
            } else {
                p.frozen = Some(expected.clone());
            }
            Ok(expected)
        })
    }
    pub(crate) fn commit_presentation<G>(
        &self,
        owner: &str,
        id: &str,
        expected: &crate::app_server::presentation::Receipt,
        receipt: &crate::app_server::presentation::Receipt,
        generation: u64,
        guard: impl FnOnce() -> anyhow::Result<G>,
    ) -> anyhow::Result<()> {
        receipt.validate()?;
        anyhow::ensure!(
            expected == receipt && receipt.owner_id == owner,
            "presentation receipt mismatch"
        );
        self.update_keyed_guarded(
            || Ok((DirtyRows::Messages(vec![id.to_owned()]), ())),
            None,
            |s, ()| {
                let m = s
                    .messages
                    .get_mut(id)
                    .context("presentation canonical absent")?;
                anyhow::ensure!(
                    m.snapshot.to_cutex_session_id == owner,
                    "presentation recipient changed"
                );
                let p = m
                    .snapshot
                    .presentation
                    .as_mut()
                    .context("presentation not requested")?;
                anyhow::ensure!(
                    p.frozen.as_ref() == Some(expected)
                        && m.snapshot.semantic_sha256.as_deref() == Some(&p.canonical_sha256)
                        && p.receipt.as_ref().is_none_or(|r| r == receipt),
                    "presentation commit CAS conflict"
                );
                p.receipt = Some(receipt.clone());
                p.commit_generation.get_or_insert(generation);
                p.last_error = None;
                // Deliberately leave input state/A4/Job ACK unchanged.
                Ok(((), true))
            },
            Some(guard),
        )
    }
    pub(crate) fn presentation_error(&self, id: &str, error: &str) -> anyhow::Result<()> {
        self.mutate_checked_message(id, |s| {
            let p = s
                .messages
                .get_mut(id)
                .and_then(|m| m.snapshot.presentation.as_mut())
                .context("presentation absent")?;
            if p.receipt.is_none() {
                p.last_error = Some(error.chars().take(512).collect());
            }
            Ok(())
        })
    }
    pub(crate) fn recovery_action(
        &self,
        action: &str,
    ) -> anyhow::Result<Option<crate::app_server::external_recovery::RecoveryReceipt>> {
        let database = self.root.join(super::hot_store::DATABASE_FILE);
        if let Some(result) = super::hot_store::verified_snapshot(&database,"agent_bus",|db,_| {
            let keys = vec![("state".into(),"version".into()),("recovery".into(),action.into())];
            let rows = super::hot_store::bus_changes::keyed_rows(db,"agent_bus",keys)?;
            Ok(bus_store_from_rows(&rows)?.external_recovery_actions.remove(action))
        })? { return Ok(result); }
        self.read(|s| Ok(s.external_recovery_actions.get(action).cloned()))
    }

    /// Select the frozen message and the permission in a single generation.
    /// Receipt replay must revalidate even if no rows need writing.
    pub(crate) fn save_recovery_action<G>(
        &self,
        receipt: &crate::app_server::external_recovery::RecoveryReceipt,
        canonical: Option<&[u8]>,
        guard: impl FnOnce() -> anyhow::Result<G>,
    ) -> anyhow::Result<()> {
        let message = &receipt.review.envelope.message.id;
        let dirty = DirtyRows::Recovery {
            action: receipt.action_id.clone(),
            message: message.clone(),
        };
        self.update_keyed_guarded(|| Ok((dirty, ())), None, |s, ()| {
            match (s.messages.get(message), canonical) {
                (Some(row), Some(expected)) => {
                    let current = row.canonical_envelope.as_ref().context("recovery message absent")?;
                    anyhow::ensure!(
                        serde_json::to_vec(current)? == expected
                            && row.snapshot.external_input.as_ref() == Some(&receipt.review.envelope),
                        "recovery message changed"
                    );
                }
                (None, None) => {} // Ask event, no colliding Bus key
                _ => anyhow::bail!("recovery message source changed"),
            }
            if let Some(old) = s.external_recovery_actions.get(&receipt.action_id) {
                anyhow::ensure!(
                    old.review == receipt.review && old.retry_id == receipt.retry_id,
                    "recovery action semantic conflict"
                );
                anyhow::ensure!(
                    old.result.is_none() || old.result == receipt.result,
                    "recovery receipt conflict"
                );
            }
            s.external_recovery_actions
                .insert(receipt.action_id.clone(), receipt.clone());
            s.version = s.version.max(4);
            Ok(((), true))
        }, Some(guard))
    }
    pub fn open(root: impl Into<PathBuf>) -> anyhow::Result<Self> {
        let root = root.into();
        fs::create_dir_all(&root)?;
        secure_directory(&root)?;
        Ok(Self {
            root,
            read_only: false,
            process_lock: Mutex::new(()),
            cache: Mutex::new(None),
            admission_index: Mutex::new(None),
            admission_reader: Mutex::new(None),
        })
    }

    /// Returns `true` only for the first durable commit and `false` for an
    /// exact replay of the same message identity and semantic content.
    pub fn record_queued(&self, message: AgentBusQueuedMessage) -> anyhow::Result<bool> {
        self.record_queued_internal(message, true, None, None,None)
    }

    /// Like [`Self::record_queued`], with the sender's display facts.
    pub fn record_queued_with_meta(
        &self,
        message: AgentBusQueuedMessage,
        meta: AgentBusMessageMeta,
    ) -> anyhow::Result<bool> {
        self.record_queued_internal(message, true, None, Some(meta),None)
    }

    pub fn record_queued_with_meta_and_recipient_label(&self,message:AgentBusQueuedMessage,meta:AgentBusMessageMeta,label:String) -> anyhow::Result<bool> {
        self.record_queued_internal(message,true,None,Some(meta),Some(label))
    }

    /// Only the authenticated Job handler calls this after its source checks.
    /// Existing records never gain an obligation on replay/config change.
    pub fn record_queued_private_job(
        &self,
        message: AgentBusQueuedMessage,
        policy: Option<&crate::app_server::presentation::PrivateJobPolicy>,
    ) -> anyhow::Result<bool> {
        let display = match policy {
            Some(p) => p.obligation(&message.canonical_envelope, &message.semantic_sha256)?,
            _ => None,
        };
        self.record_queued_internal(message, true, display, None,None)
    }

    #[cfg(test)]
    pub(crate) fn record_queued_isolated(&self, message: AgentBusQueuedMessage) -> anyhow::Result<bool> {
        self.record_queued_internal(message, false, None, None,None)
    }

    pub(crate) fn record_artifact_notice(
        &self, message: AgentBusQueuedMessage, range: crate::artifacts::version_notices::UpdateRange,
    ) -> anyhow::Result<ArtifactNoticeQueue> {
        self.record_queue(message, false, None, None, None, Some(range), None)
    }

    pub(crate) fn artifact_notice_supersession(&self, recipient: &str, topic: &str, version: u64) -> anyhow::Result<Option<bool>> {
        let notice_id = crate::artifacts::version_notices::notice_id(topic, version, recipient);
        let Some(store) = self.matching_store(|db| {
            let mut rows = super::hot_store::bus_recent_artifact_rows(db, recipient, topic)?;
            if let Some(row) = super::hot_store::verified_row(db, "agent_bus", "message", &notice_id)? {
                rows.insert(("message".into(), notice_id.clone()), row);
            }
            Ok(rows)
        })? else {
            return Ok(None);
        };
        if let Some(existing) = store.messages.get(&notice_id) {
            return Ok(superseded_notice(existing));
        }
        let history = artifact_message_history(&store, topic);
        Ok(match artifact_notice_decision(&history, &store, topic, version) {
            ArtifactNoticeDecision::Supersede { delivered } => Some(delivered),
            _ => None,
        })
    }

    fn record_queued_internal(
        &self, message: AgentBusQueuedMessage, record_management_event: bool,
        presentation: Option<crate::app_server::presentation::Obligation>,
        meta: Option<AgentBusMessageMeta>, frozen_recipient_label: Option<String>,
    ) -> anyhow::Result<bool> {
        let notice = crate::agent_bus::notice_view::queued(&message);
        Ok(self.record_queue(message, record_management_event, presentation, meta, frozen_recipient_label, None, notice)?
            == ArtifactNoticeQueue::Queued)
    }

    /// Only the operation outbox has the audience-filtered presentation.
    /// Never recover it from a caller's control payload or the raw batch.
    pub(crate) fn record_operation_notice(
        &self, message: AgentBusQueuedMessage,
        view: Option<&crate::app_server::external_input::view::StructuredView>,
    ) -> anyhow::Result<bool> {
        use crate::agent_bus::operation_notices as op;
        let envelope = &message.canonical_envelope;
        let notice = view.filter(|v| op::is_notice(envelope) && envelope.from == op::SOURCE
            && message.from_cutex_session_id.is_none() && envelope.from_cutex_session_id.is_none()
            && envelope.content == message.content && v.schema == op::CONTROL
            && v.data["code"] == op::EVENT_TYPE && v.canonical_json().is_ok()
        ).map(|v| {
            let mut data = v.data.clone();
            data["kind"] = json!("operationChanged");
            data
        });
        Ok(self.record_queue(message, true, None, None, None, None, notice)? == ArtifactNoticeQueue::Queued)
    }

    fn record_queue(
        &self,
        mut message: AgentBusQueuedMessage,
        record_management_event: bool,
        presentation: Option<crate::app_server::presentation::Obligation>,
        meta: Option<AgentBusMessageMeta>,
        frozen_recipient_label: Option<String>,
        artifact_range: Option<crate::artifacts::version_notices::UpdateRange>,
        notice: Option<Value>,
    ) -> anyhow::Result<ArtifactNoticeQueue> {
        validate_session_identity(&message.owner_cutex_session_id)?;
        if let Some(from) = message.from_cutex_session_id.as_deref() {
            validate_session_identity(from)?;
        }
        validate_session_identity(&message.to_cutex_session_id)?;
        if message.message_id.is_empty() {
            anyhow::bail!("agent-bus messageId must not be empty");
        }
        validate_semantic_sha256(&message.semantic_sha256)?;
        if message.canonical_envelope.id != message.message_id
            || message.canonical_envelope.to_cutex_session_id.as_deref()
                != Some(message.to_cutex_session_id.as_str())
        {
            anyhow::bail!("agent-bus canonical envelope identity is inconsistent");
        }
        if !matches!(
            message.delivery_mode.as_str(),
            "after_turn" | "soon" | "passive"
        ) {
            anyhow::bail!("agent-bus delivery mode is outside the v2 contract");
        }
        let dirty_message_id = message.message_id.clone();
        let maintenance_input = if record_management_event
            && crate::maintenance::is_configured()
        {
            crate::agent_bus::maintenance_delivery::ordinary_input(&message.canonical_envelope)?
        } else {
            None
        };
        // A canonical source accepted before the release checkpoint must also
        // reach the maintenance journal before that checkpoint can complete.
        let maintenance_store = if maintenance_input.is_some() {
            crate::maintenance::Store::configured()?
        } else {
            None
        };
        let _maintenance_writer = if let Some(store) = &maintenance_store {
            let Some(lease) = store.try_dispatch_lock(false)? else {
                let operation_id = store.read()?.operation
                    .filter(|operation| !operation.phase.terminal())
                    .map(|operation| operation.operation_id);
                return Err(crate::maintenance::Hold { operation_id }.into());
            };
            Some(lease)
        } else {
            None
        };
        let artifact_topic = artifact_range.as_ref().map(|range|
            (message.to_cutex_session_id.clone(), range.artifact_id.clone()));
        let action = |store: &mut AgentBusMessageStore, history: ArtifactMessageHistory| {
            if store.live_discards.contains_key(&message.message_id){return Ok((ArtifactNoticeQueue::Replayed,false));}
            if let Some(existing) = store.messages.get(&message.message_id) {
                if artifact_range.is_some()
                    && existing.owner_cutex_session_id == message.owner_cutex_session_id
                    && existing.canonical_envelope.as_ref().is_some_and(crate::artifacts::version_notices::is_notice)
                {
                    // The stable ID represents this version even after it gets merged into a newer row.
                    return Ok((superseded_notice(existing).map_or(ArtifactNoticeQueue::Replayed,
                        |delivered| ArtifactNoticeQueue::Superseded { delivered }), false));
                }
                if existing.owner_cutex_session_id == message.owner_cutex_session_id
                    && existing.snapshot.from_cutex_session_id == message.from_cutex_session_id
                    && existing.snapshot.to_cutex_session_id == message.to_cutex_session_id
                    && existing.snapshot.delivery_mode == message.delivery_mode
                    && existing.snapshot.content == message.content
                    && existing.snapshot.semantic_sha256.as_deref()
                        == Some(message.semantic_sha256.as_str())
                {
                    return Ok((ArtifactNoticeQueue::Replayed, false));
                }
                anyhow::bail!("agent-bus messageId was reused with different canonical content");
            }
            let mut supersession = None;
            if let Some(range) = artifact_range {
                match artifact_notice_decision(&history, store, &range.artifact_id, range.last_version()) {
                    ArtifactNoticeDecision::Merge(mut earlier) => {
                        earlier.extend(range);
                        message.content = earlier.render();
                        message.canonical_envelope.content.clone_from(&message.content);
                        message.canonical_envelope.control_payload = Some(serde_json::to_value(earlier)?);
                        let prior = history.latest.as_ref().and_then(|id| store.messages.get_mut(id))
                            .context("selected artifact notice to merge disappeared")?;
                        prior.snapshot.state = "discarded".into();
                        prior.snapshot.error = Some(json!({"code":"artifactNoticeMerged","replacementId":message.message_id}));
                        prior.updated_at = message.queued_at.to_rfc3339();
                    }
                    ArtifactNoticeDecision::Supersede { delivered } => supersession = Some(delivered),
                    ArtifactNoticeDecision::Queue => {}
                }
                message.semantic_sha256 = crate::app_server::bus_bridge::artifact_notice_digest(&message.canonical_envelope);
            }
            // Agent messages, and cross-host tells (no local sender session;
            // `remote` names where they came from).
            let peer = peer_tell_fields(message.from_cutex_session_id.as_deref(), &message.canonical_envelope);
            if record_management_event && (message.from_cutex_session_id.is_some() || peer.is_some()) {
                let mut params = with_agent_fields(
                    json!({
                        "messageId": message.message_id,
                        "fromCutexSessionId": message.from_cutex_session_id,
                        "toCutexSessionId": message.to_cutex_session_id,
                        "fromRuntimeAgentId": message.from_runtime_agent_id,
                        "toRuntimeAgentId": message.to_runtime_agent_id,
                        "deliveryMode": message.delivery_mode,
                        "content": message.content,
                        "queuedAt": message.queued_at.to_rfc3339(),
                    }),
                    &message.delivery_mode,
                    &message.content,
                    message.from_cutex_session_id.as_deref(),
                    &message.to_cutex_session_id,
                    meta.as_ref(),
                );
                if let (Some(object), Some(peer)) = (params.as_object_mut(), peer) {
                    object.extend(peer);
                }
                append_event(
                    &message.owner_cutex_session_id,
                    &message.message_id,
                    "cutex/agentBus/messageQueued",
                    params,
                )?;
            }
            if message.canonical_envelope.control_type.as_deref()
                == Some(crate::agent_bus::job_completion::SCHEMA_V2)
            {
                let frozen = crate::agent_bus::job_completion::FrozenProjection::from_message(
                    &message.canonical_envelope,
                )?;
                if record_management_event {
                    super::integration_events::ensure_job_terminal_observed(&frozen.request)?;
                }
                store.version = store.version.max(6);
            } else if presentation.is_some() {
                store.version = store.version.max(5);
            }
            store.messages.insert(
                message.message_id.clone(),
                StoredAgentBusMessage {
                    notice,
                    native_timeline: None,
                    frozen_recipient_label,
                    owner_cutex_session_id: message.owner_cutex_session_id,
                    owner_carry: None,
                    accepted_note_batch: None,
                    owner_hold: false,
                    owner_skip_wait_at: None,
                    from_runtime_agent_id: message.from_runtime_agent_id,
                    to_runtime_agent_id: message.to_runtime_agent_id,
                    canonical_envelope: Some(message.canonical_envelope),
                    snapshot: AgentBusMessageSnapshot {
                        message_id: message.message_id,
                        from_cutex_session_id: message.from_cutex_session_id,
                        to_cutex_session_id: message.to_cutex_session_id,
                        delivery_mode: message.delivery_mode,
                        content: message.content,
                        state: if supersession.is_some() { "discarded" } else { "pending" }.into(),
                        stale_release_authorized: false,
                        semantic_sha256: Some(message.semantic_sha256),
                        a2_submission_id: None,
                        a4_receipt: None,
                        local_inbox_receipt: None,
                        external_input: None,
                        external_input_receipt: None,
                        external_input_last_observed: None,
                        external_input_commit_generation: None,
                        presentation,
                        error: supersession.map(|delivered| json!({"code":ARTIFACT_NOTICE_SUPERSEDED,"newerVersionDelivered":delivered})),
                    },
                    admission_started_idle: false,
                    queued_at: Some(message.queued_at.to_rfc3339()),
                    inbox_accepted_at: None,
                    updated_at: message.queued_at.to_rfc3339(),
                    meta,
                    settlement: None,
                    observed_settlement: None,
                },
            );
            Ok((supersession.map_or(ArtifactNoticeQueue::Queued, |delivered| ArtifactNoticeQueue::Superseded { delivered }), true))
        };
        let queued = if let Some((recipient, topic)) = artifact_topic {
            self.update_keyed_with(
                || {
                    let history = self.matching_store(|db| super::hot_store::bus_recent_artifact_rows(db, &recipient, &topic))?
                        .map(|store| artifact_message_history(&store, &topic)).unwrap_or_default();
                    let ids = std::iter::once(dirty_message_id).chain(history.latest.iter().cloned()).collect();
                    Ok((DirtyRows::Messages(ids), history))
                },
                None,
                action,
            )
        } else {
            self.update_message(&dirty_message_id, |store| action(store, ArtifactMessageHistory::default()))
        }?;
        if let (Some(store), Some(input)) = (maintenance_store, maintenance_input.filter(|_| queued == ArtifactNoticeQueue::Queued)) {
            if let Err(error) = store.hold_input(&input, Utc::now()) {
                // The canonical write already succeeded. Recovery scans
                // pending Bus rows, so don't turn it into an apparent refusal.
                eprintln!("maintenance Agent Bus admission {}: {error:#}", input.event_id);
            }
        }
        Ok(queued)
    }

    /// Freeze from the authenticated, persisted canonical record, never a poll
    /// payload. V3 prevents older writers from dropping native receipt fields.
    pub fn freeze_external_input(
        &self,
        owner: &str,
        message_id: &str,
        make: impl FnOnce(
            &AgentBusMessage,
        ) -> anyhow::Result<crate::app_server::external_input::Envelope>,
    ) -> anyhow::Result<crate::app_server::external_input::Envelope> {
        let source = self.read_selected(Some(&[message_id.to_owned()]), |store| {
            anyhow::ensure!(!store.live_discards.contains_key(message_id), "native input discarded");
            let row = store.messages.get(message_id)
                .context("canonical message absent; explicit review required")?;
            Ok(NativeInputSource(row.clone()))
        })?;
        self.freeze_native_source(owner, message_id, &source, make)
    }

    pub(crate) fn freeze_native_source(
        &self,
        owner: &str,
        message_id: &str,
        source: &NativeInputSource,
        make: impl FnOnce(&AgentBusMessage) -> anyhow::Result<crate::app_server::external_input::Envelope>,
    ) -> anyhow::Result<crate::app_server::external_input::Envelope> {
        let prior = &source.0;
        NativeInputSource::check(prior, owner)?;
        if let Some(envelope) = &prior.snapshot.external_input {
            return Ok(envelope.clone());
        }
        let canonical = prior.canonical_envelope.as_ref()
            .context("legacy canonical envelope absent; explicit review required")?;
        anyhow::ensure!(canonical.id == message_id, "canonical message identity changed");
        // May read sessions, prepare images or spill to Documents. Preserve
        // a builder error only if this is still the source it describes.
        let prepared = make(canonical).and_then(|envelope| {
            envelope.validate()?;
            anyhow::ensure!(envelope.owner_id == owner && envelope.message.id == message_id,
                "native envelope recipient/message mismatch");
            Ok(envelope)
        });
        self.update_inner(DirtyRows::Messages(vec![message_id.to_string()]), true, |store| {
            anyhow::ensure!(!store.live_discards.contains_key(message_id), "native input discarded");
            let stored = store.messages.get_mut(message_id)
                .context("canonical message absent; explicit review required")?;
            NativeInputSource::check(stored, owner)?;
            anyhow::ensure!(
                stored.canonical_envelope.as_ref() == Some(canonical)
                    && stored.snapshot.semantic_sha256 == prior.snapshot.semantic_sha256,
                "canonical message changed during native input preparation"
            );
            if let Some(envelope) = &stored.snapshot.external_input {
                return Ok((envelope.clone(), false));
            }
            anyhow::ensure!(stored.meta == prior.meta && stored.owner_skip_wait_at == prior.owner_skip_wait_at,
                "native delivery policy changed during preparation");
            let envelope = prepared?;
            stored.snapshot.external_input = Some(envelope.clone());
            store.version = store.version.max(if envelope.version == 2 {
                6
            } else if envelope.message.delivery == crate::app_server::external_input::Delivery::Soon
            {
                4
            } else {
                3
            });
            Ok((envelope, true))
        })
    }

    /// Input overflow, spill at delivery: replace a frozen envelope the
    /// native never took (the caller saw its status unknown, or a size
    /// refusal) with its overlength form. Compare-and-swap on the frozen
    /// envelope; only the text (and so the digest) may change.
    pub(crate) fn replace_frozen_external_input(
        &self,
        owner: &str,
        message_id: &str,
        frozen: &crate::app_server::external_input::Envelope,
        spilled: &crate::app_server::external_input::Envelope,
        notice: Value,
    ) -> anyhow::Result<()> {
        spilled.validate()?;
        anyhow::ensure!(
            spilled.owner_id == frozen.owner_id
                && spilled.thread_id == frozen.thread_id
                && spilled.version == frozen.version
                && spilled.view == frozen.view
                && spilled.message.id == frozen.message.id
                && spilled.message.source == frozen.message.source
                && spilled.message.event_type == frozen.message.event_type
                && spilled.message.delivery == frozen.message.delivery,
            "spilled native envelope differs beyond its text"
        );
        self.mutate_message(message_id, |store| {
            let stored = store
                .messages
                .get_mut(message_id)
                .context("canonical message absent; explicit review required")?;
            anyhow::ensure!(
                stored.snapshot.to_cutex_session_id == owner
                    && stored.snapshot.state == "pending"
                    && stored.snapshot.a2_submission_id.is_none()
                    && stored.snapshot.a4_receipt.is_none()
                    && stored.snapshot.external_input.as_ref() == Some(frozen),
                "frozen native envelope changed; not replaced"
            );
            mark_notice_overlength(&mut stored.notice, notice);
            stored.snapshot.external_input = Some(spilled.clone());
            stored.snapshot.external_input_last_observed = None;
            Ok(())
        })
    }

    /// Caller holds current lifecycle/occurrence fences. The frozen envelope
    /// and original receipt are compared again under this repository's lock.
    pub(crate) fn record_external_input_delivered(
        &self,
        owner: &str,
        message_id: &str,
        envelope: &crate::app_server::external_input::Envelope,
        receipt: &crate::app_server::external_input::Receipt,
        generation: u64,
    ) -> anyhow::Result<()> {
        emit_both(self.commit_external_input_delivered(owner, message_id, envelope, receipt, generation, || Ok(()))?)
    }

    /// The bridge publishes the resulting Management event after releasing
    /// both the occurrence and authority fences.
    /// Stage the exact row and S0 changes first. Take the nonblocking
    /// occurrence guard only for publication, including the replay path.
    pub(crate) fn commit_external_input_delivered<G>(
        &self,
        owner: &str,
        message_id: &str,
        envelope: &crate::app_server::external_input::Envelope,
        receipt: &crate::app_server::external_input::Receipt,
        generation: u64,
        guard: impl FnOnce() -> anyhow::Result<G>,
    ) -> anyhow::Result<Option<BusEvent>> {
        let dirty = DirtyRows::Messages(vec![message_id.to_string()]);
        self.update_keyed_guarded(|| Ok((dirty, ())), None, |store, ()| {
            let stored = store
                .messages
                .get_mut(message_id)
                .context("canonical message disappeared")?;
            anyhow::ensure!(
                stored.snapshot.to_cutex_session_id == owner
                    && stored.snapshot.external_input.as_ref() == Some(envelope),
                "native business commit CAS conflict"
            );
            anyhow::ensure!(
                stored.snapshot.state == "pending" || stored.snapshot.state == "delivered",
                "native business state conflict"
            );
            anyhow::ensure!(
                stored
                    .snapshot
                    .external_input_receipt
                    .as_ref()
                    .is_none_or(|r| r == receipt),
                "native receipt replay conflict"
            );
            receipt.validate(
                &crate::launch::stock::ExternalInputBinding {
                    version: 1,
                    owner_id: envelope.owner_id.clone(),
                    thread_id: envelope.thread_id.clone(),
                    runtime_generation: envelope.runtime_generation,
                    canonical_byte_limit: Default::default(),
                },
                &envelope.key(),
            )?;
            let first_delivery = stored.snapshot.state == "pending";
            let now = Utc::now().to_rfc3339();
            stored.snapshot.external_input_receipt = Some(receipt.clone());
            stored
                .snapshot
                .external_input_commit_generation
                .get_or_insert(generation);
            stored.snapshot.state = "delivered".into();
            stored.snapshot.error = None;
            stored.updated_at = now.clone();
            if !first_delivery {
                return Ok((None, true));
            }
            let meta = stored.meta.get_or_insert_with(Default::default);
            meta.context_turn_id = Some(receipt.turn_id.clone());
            meta.delivered_at = Some(now.clone());
            Ok((delivered_event(stored, Some(receipt.receipt_id.clone()), &receipt.turn_id, "codex", &now), true))
        }, Some(guard))
    }

    /// Resolve a native attempt back to its stable source id, without scanning.
    /// The encoded id is only a lookup hint; the frozen identity must match.
    pub fn source_id_for_native(&self, owner: &str, native_id: &str) -> anyhow::Result<Option<String>> {
        let retry_source = native_id.strip_prefix("bus-retry:").and_then(|rest| rest.split_once(':')).map(|(_, source)| source);
        for source in std::iter::once(native_id).chain(retry_source) {
            if self.get(source)?.is_some_and(|row| row.snapshot.to_cutex_session_id == owner
                && row.snapshot.external_input.as_ref().is_some_and(|e| e.owner_id == owner && e.message.id == native_id)) {
                return Ok(Some(source.to_string()));
            }
        }
        Ok(None)
    }

    pub fn record_native_context_injected(&self, owner: &str, message_id: &str,
        envelope: &crate::app_server::external_input::Envelope,
        receipt: &crate::app_server::external_input::Receipt, generation: u64) -> anyhow::Result<bool> {
        self.record_context_injected_checked(owner, message_id, &receipt.turn_id, Some((envelope, receipt, generation)))
    }

    /// Claude context insertion. Idempotent; emits `messageDelivered` once.
    pub fn record_context_injected(
        &self,
        owner: &str,
        message_id: &str,
        turn_id: &str,
    ) -> anyhow::Result<bool> {
        self.record_context_injected_checked(owner, message_id, turn_id, None)
    }

    fn record_context_injected_checked(&self, owner: &str, message_id: &str, turn_id: &str,
        expected: Option<(&crate::app_server::external_input::Envelope,
            &crate::app_server::external_input::Receipt, u64)>) -> anyhow::Result<bool> {
        let event = self.mutate_checked_message(message_id, |store| {
            let Some(stored) = store.messages.get_mut(message_id) else {
                return Ok(None);
            };
            if expected.is_some_and(|(e, _, _)| stored.snapshot.external_input.as_ref() != Some(e)) { return Ok(None); }
            anyhow::ensure!(stored.snapshot.to_cutex_session_id == owner, "agent-bus message owner mismatch");
            if !matches!(stored.snapshot.state.as_str(), "pending" | "inbox_accepted") {
                return Ok(None);
            }
            // Commit Claude's actual context receipt with delivery. In particular
            // a Job Service outbox cannot acknowledge a turn id or local inbox.
            if let Some((envelope, receipt, generation)) = expected {
                receipt.validate(&crate::launch::stock::ExternalInputBinding {
                    version: 1,
                    owner_id: owner.into(),
                    thread_id: envelope.thread_id.clone(),
                    runtime_generation: envelope.runtime_generation,
                    canonical_byte_limit: Default::default(),
                }, &envelope.key())?;
                stored.snapshot.external_input_receipt = Some(receipt.clone());
                stored.snapshot.external_input_commit_generation = Some(generation);
            }
            let now = Utc::now().to_rfc3339();
            stored.snapshot.state = "delivered".into();
            stored.snapshot.error = None;
            if expected.is_some() && automatic_reservation(stored) {
                stored.owner_carry = None;
                stored.accepted_note_batch = None;
            }
            stored.updated_at = now.clone();
            let meta = stored.meta.get_or_insert_with(Default::default);
            meta.context_turn_id = Some(turn_id.to_string());
            meta.delivered_at = Some(now.clone());
            Ok(delivered_event(stored, None, turn_id, "claude", &now))
        })?;
        let delivered = event.is_some();
        emit_both(event)?;
        Ok(delivered)
    }

    /// Agent notes to `cutex_session_id` not yet read into its context.
    pub fn pending_note_count(&self, cutex_session_id: &str) -> anyhow::Result<usize> {
        self.read_selected(None, |store| {
            Ok(store
                .messages
                .values()
                .filter(|m| {
                    m.snapshot.to_cutex_session_id == cutex_session_id
                        && (m.snapshot.from_cutex_session_id.is_some()
                            || m.canonical_envelope.as_ref().is_some_and(crate::agent_bus::peer_tell::is_peer_tell))
                        && m.snapshot.delivery_mode == "passive"
                        && matches!(m.snapshot.state.as_str(), "pending" | "inbox_accepted" | "stale_held")
                })
                .count())
        })
    }

    /// Older ACP adapters report only active turns. A wake-capable submission
    /// already sent to one may still be waiting in its in-memory queue.
    pub(crate) fn acp_submitted_wake_pending(&self, session: &str) -> anyhow::Result<bool> {
        self.read_admission(session, |rows| {
            for row in rows {
                if row.snapshot.to_cutex_session_id == session
                && !settlement_closed(row)
                && row.snapshot.state == "pending"
                && (row.snapshot.a2_submission_id.is_some() || row.snapshot.external_input.is_some())
                && row.canonical_envelope.as_ref().is_some_and(|message| message.delivery_mode.trigger_turn()) {
                    return Ok(true);
                }
            }
            Ok(false)
        })
    }

    /// A read-now click captures identities, not message bodies. Startup-held
    /// and closed entries need their own explicit owner disposition first.
    pub fn pending_note_ids(&self, session: &str) -> anyhow::Result<Vec<String>> {
        self.read_now_notes(session, None).map(|(available, _)| available)
    }

    pub(crate) fn read_now_notes(&self, session: &str, binding: Option<(&str, u64)>) -> anyhow::Result<(Vec<String>, Vec<String>)> {
        self.read_admission(session, |rows| {
            let mut reserved = Vec::new();
            let mut rows: Vec<_> = rows.filter(|row| passive_note(row, session)
                && !settlement_closed(row)
                && matches!(row.snapshot.state.as_str(), "pending" | "inbox_accepted"))
                .filter(|row| {
                    if ordered_read_now_block(row, binding).is_none() { return true; }
                    reserved.push(row.snapshot.message_id.clone());
                    false
                })
                .map(|row| (row.queued_at.clone(), row.snapshot.message_id.clone())).collect();
            rows.sort();
            Ok((rows.into_iter().map(|(_, id)| id).collect(), reserved))
        })
    }

    /// Admission cutoff for a new turn. Accepted/frozen identities are never
    /// submitted again here; holds, owner reservations and closed rows wait
    /// for their own reconciliation/disposition.
    pub fn unsubmitted_note_ids(&self, session: &str) -> anyhow::Result<Vec<String>> {
        let unsubmitted = |row: &StoredAgentBusMessage| passive_note(row, session)
            && row.snapshot.state == "pending" && !settlement_closed(row)
            && !row.owner_hold && row.owner_carry.is_none()
            && !row.snapshot.may_have_reached_runtime() && row.snapshot.external_input_last_observed.is_none();
        let mut review = super::incoming_review::TurnNoteReview::default();
        loop {
            let selection = self.read_admission_with_review(session, unsubmitted, |rows| {
                let mut eligible = Vec::new();
                for row in rows.filter(|row| unsubmitted(row)) {
                    let message = row.canonical_envelope.as_ref().context("passive note envelope missing")?;
                    let Some(held) = review.try_capture(
                        session, message, row.meta.as_ref(), review_unsubmitted(row),
                    )? else { return Ok(None) };
                    if !held {
                        eligible.push((row.queued_at.clone(), row.snapshot.message_id.clone()));
                    }
                }
                eligible.sort();
                Ok(Some(eligible.into_iter().map(|(_, id)| id).collect()))
            })?;
            if let Some(ids) = selection { return Ok(ids); }
            // Startup/migration and any writer wait happen without the Bus
            // process, file or index lock. Discard even the earlier eligible
            // rows: delivery, claim evidence and rules can all change here.
            review.prepare_or_wait()?;
        }
    }

    pub(crate) fn ordinary_automatic_inputs(
        &self,
        session: &str,
        asks: &crate::asks::store::AskState,
        pausing_tells: bool,
    ) -> anyhow::Result<Vec<super::automatic_input::Candidate>> {
        use super::automatic_input::{Candidate, Source};
        let held = !pausing_tells && super::admission::ridealong_held(asks, session, false).is_some();
        self.read_admission_with_review(session, |row| row.canonical_envelope.is_some(), |rows| {
            let mut candidates = Vec::new();
            for row in rows {
                if hold_incoming(row, session)? || held {
                    continue;
                }
                let Some(message) = row.canonical_envelope.as_ref() else { continue };
                let Some(wake) = automatic_wake(row, session) else { continue };
                if pausing_tells && (wake || !crate::agent_bus::delivery::is_passive_tell(message)) {
                    continue;
                }
                let Some(received_at) = row.queued_at.as_deref().and_then(crate::asks::parse_time)
                    .or_else(|| DateTime::from_timestamp(i64::try_from(message.created_at_epoch_secs).ok()?, 0))
                else { continue };
                candidates.push(Candidate {
                    source: Source::Bus, id: message.id.clone(), received_at, may_wake: wake,
                    skip_wait: wake && row.owner_skip_wait_at.is_some(),
                });
            }
            Ok(candidates)
        })
    }

    pub(crate) fn refresh_incoming_review(&self, session: &str) -> anyhow::Result<()> {
        let ids = self.read_admission(session, |rows| {
            Ok(rows.map(|row| row.snapshot.message_id.clone()).collect::<Vec<_>>())
        })?;
        if ids.is_empty() {
            return Ok(());
        }
        self.update_inner(DirtyRows::Messages(ids.clone()), false, |store| {
            for row in ids.iter().filter_map(|id| store.messages.get(id)) {
                if !settlement_closed(row) {
                    hold_incoming(row, session)?;
                }
            }
            Ok(((), false))
        })
    }

    pub fn is_ordinary_automatic_input(&self, session: &str, id: &str) -> anyhow::Result<bool> {
        Ok(self.get(id)?.is_some_and(|row| automatic_wake(&row, session).is_some()))
    }

    /// Claim exactly these canonical bus rows for the immutable batch. The
    /// existing reservation field also fences legacy sending and owner carry.
    pub(crate) fn reserve_automatic(
        &self,
        session: &str,
        batch: &str,
        members: &[(&str, &crate::app_server::external_input::Envelope)],
    ) -> anyhow::Result<bool> {
        let ids = members.iter().map(|(_, envelope)| envelope.message.id.clone()).collect::<Vec<_>>();
        self.update_inner(DirtyRows::Messages(ids), false, |store| {
            for (source_digest, envelope) in members {
                let Some(row) = store.messages.get(&envelope.message.id) else { return Ok((false, false)); };
                if row.snapshot.to_cutex_session_id != session || row.snapshot.semantic_sha256.as_deref() != Some(*source_digest) {
                    return Ok((false, false));
                }
                if row.canonical_envelope.as_ref().is_some_and(|message|
                    crate::agent_bus::contact_delivery::requires_check(message, row.meta.as_ref())) {
                    return Ok((false, false)); // A previously planned grant contact returns to per-message admission.
                }
                if row.owner_carry.as_deref() == Some(batch) && row.snapshot.external_input.as_ref() == Some(envelope) {
                    continue; // Recovered after the source commit.
                }
                if automatic_wake(row, session).is_none() || hold_incoming(row, session)? {
                    return Ok((false, false));
                }
            }
            let mut changed = false;
            for (_, envelope) in members {
                let row = store.messages.get_mut(&envelope.message.id).expect("revalidated batch source");
                if row.owner_carry.is_none() {
                    row.owner_carry = Some(batch.into());
                    row.snapshot.external_input = Some((**envelope).clone());
                    row.updated_at = Utc::now().to_rfc3339();
                    changed = true;
                }
            }
            if changed { store.version = store.version.max(8); }
            Ok((true, changed))
        })
    }

    /// Only previously unsubmitted selected notes get a new reservation.
    /// Accepted identities stay in their existing inbox; a frozen/unknown
    /// identity is never silently replayed or detached from another owner.
    pub fn reserve_note_carries(
        &self, session: &str, owner: &str, thread: &str, generation: u64, ids: &[String],
        mut make: impl FnMut(&AgentBusMessage, Option<&AgentBusMessageMeta>) -> anyhow::Result<crate::app_server::external_input::Envelope>,
    ) -> anyhow::Result<Vec<crate::app_server::external_input::Envelope>> {
        anyhow::ensure!(!owner.trim().is_empty() && ids.len() < super::input_ledger::MAX_BATCH_ITEMS
            && ids.iter().collect::<std::collections::BTreeSet<_>>().len() == ids.len(), "invalid note read batch");
        self.update_inner(DirtyRows::Messages(ids.to_vec()), false, |store| {
            let mut planned = Vec::new();
            for id in ids {
                let row = store.messages.get(id).context("selected note absent")?;
                anyhow::ensure!(passive_note(row, session), "selected note recipient or kind changed");
                if settlement_closed(row) || matches!(row.snapshot.state.as_str(), "delivered" | "discarded" | "quarantined") { continue; }
                if hold_incoming(row, session)? { continue; }
                anyhow::ensure!(ordered_read_now_block(row, Some((thread, generation))).is_none(),
                    "selected note is awaiting ordered delivery recovery; dismiss remains available");
                if automatic_reservation(row) { continue; } // Already in the runtime inbox. Keep the original batch claim.
                anyhow::ensure!(!row.owner_hold && row.owner_carry.is_none(), "selected note already reserved");
                let s = &row.snapshot;
                if let Some(status) = &s.external_input_last_observed {
                    anyhow::ensure!(status.processing.state != crate::app_server::external_input::ProcessingState::Held,
                        "selected note has a native hold; inspect its original input");
                }
                if s.state == "inbox_accepted" || s.local_inbox_receipt.is_some()
                    || s.external_input_last_observed.as_ref().is_some_and(|status|
                        matches!(status.delivery_state, crate::app_server::external_input::DeliveryState::Pending
                            | crate::app_server::external_input::DeliveryState::ContextPersisted)
                        && status.processing.state != crate::app_server::external_input::ProcessingState::Held) {
                    if let Some(envelope) = &s.external_input {
                        anyhow::ensure!(envelope.owner_id == session && envelope.thread_id == thread
                            && envelope.runtime_generation == generation, "selected note belongs to another runtime binding");
                    }
                    if let Some(receipt) = &s.local_inbox_receipt {
                        anyhow::ensure!(receipt["threadId"].as_str() == Some(thread), "selected note inbox binding changed");
                    }
                    continue;
                }
                anyhow::ensure!(s.state == "pending" && !s.may_have_reached_runtime()
                    && s.external_input_last_observed.is_none(), "selected note needs native reconciliation");
                let envelope = make(row.canonical_envelope.as_ref().context("selected note provenance absent")?, row.meta.as_ref())?;
                envelope.validate()?;
                anyhow::ensure!(envelope.owner_id == session && envelope.thread_id == thread
                    && envelope.runtime_generation == generation && envelope.message.id == *id
                    && envelope.message.delivery == crate::app_server::external_input::Delivery::Passive,
                    "selected note projection changed identity or delivery");
                planned.push((id.clone(), envelope));
            }
            // Build and validate the complete batch before changing any row.
            for (id, envelope) in &planned {
                let row = store.messages.get_mut(id).expect("planned note");
                row.snapshot.external_input = Some(envelope.clone());
                row.owner_carry = Some(owner.to_string());
                row.updated_at = Utc::now().to_rfc3339();
            }
            let changed = !planned.is_empty();
            if changed { store.version = store.version.max(8); }
            Ok((planned.into_iter().map(|(_, envelope)| envelope).collect(), changed))
        })
    }

    /// The message's state and whether a local inbox receipt is recorded.
    pub fn message_state(&self, message_id: &str) -> anyhow::Result<Option<(String, bool)>> {
        Ok(self.get(message_id)?.map(|stored| {
            (stored.snapshot.state.clone(), stored.snapshot.local_inbox_receipt.is_some())
        }))
    }

    pub(crate) fn present_alarm_ids(&self, ids: &[String]) -> anyhow::Result<std::collections::BTreeSet<String>> {
        if ids.is_empty() {
            return Ok(Default::default());
        }
        self.read_only_view().read_selected(Some(ids), |store| {
            Ok(ids.iter().filter(|id| {
                store.messages.contains_key(*id) || store.live_discards.contains_key(*id)
            }).cloned().collect())
        })
    }

    pub(crate) fn alarm_bus_evidence(&self) -> anyhow::Result<AlarmBusEvidence> {
        use crate::platform::file_stamp::FileStamp;
        let path = self.root.join(super::hot_store::DATABASE_FILE);
        let database = if path.try_exists()? {
            let stamp = FileStamp::of(&path).context("Bus database identity unavailable")?;
            let db = super::hot_store::read_connection(&path)?;
            // Alarm retirement reuses this connection beneath an alarm fence.
            // Treat a busy recheck as unverifiable instead of waiting there.
            db.busy_timeout(std::time::Duration::ZERO)?;
            let version = db.pragma_query_value(None, "data_version", |row| row.get(0))?;
            Some((stamp, db, version))
        } else {
            None
        };
        Ok(AlarmBusEvidence {
            legacy: FileStamp::of(&self.root.join(AGENT_BUS_STATE_FILE)),
            database,
        })
    }

    pub(crate) fn alarm_bus_unchanged(&self, evidence: &AlarmBusEvidence) -> anyhow::Result<bool> {
        use crate::platform::file_stamp::FileStamp;
        let path = self.root.join(super::hot_store::DATABASE_FILE);
        if FileStamp::of(&self.root.join(AGENT_BUS_STATE_FILE)) != evidence.legacy {
            return Ok(false);
        }
        match &evidence.database {
            Some((stamp, db, version)) if FileStamp::of(&path).as_ref() == Some(stamp) => {
                Ok(db.pragma_query_value(None, "data_version", |row| row.get::<_, i64>(0))? == *version)
            }
            Some(_) => Ok(false),
            None => Ok(!path.try_exists()?),
        }
    }

    pub(crate) fn open_alarm_bus_fence(&self) -> anyhow::Result<File> {
        open_private_lock(&self.root.join(AGENT_BUS_LOCK_FILE))
    }

    pub(crate) fn delivered_message_ids(&self, ids: &[String]) -> anyhow::Result<std::collections::BTreeSet<String>> {
        self.read_selected(Some(ids), |store| {
            Ok(ids.iter().filter(|id| store.messages.get(*id)
                .is_some_and(|stored| stored.snapshot.state == "delivered")).cloned().collect())
        })
    }

    pub(crate) fn delivered_assistant_contact(&self, assistant: &str, member: &str, project: &str) -> anyhow::Result<bool> {
        let contact = super::hot_store::AssistantContact::Local(project);
        let store = self.matching_store(|db| contact.rows(db, assistant, member))?;
        Ok(store.as_ref().and_then(|store| store.messages.values().next()).is_some_and(|stored|
            stored.snapshot.from_cutex_session_id.as_deref() == Some(assistant)
                && stored.snapshot.to_cutex_session_id == member && stored.snapshot.state == "delivered"
                && stored.meta.as_ref().is_some_and(|meta| meta.facts.assistant_project.as_deref() == Some(project))))
    }

    pub(crate) fn delivered_peer_assistant_contact(
        &self, peer: &str, assistant: &str, member: &str,
    ) -> anyhow::Result<Option<crate::peers::pa_members::Reply>> {
        use crate::agent_bus::peer_tell;
        let contact = super::hot_store::AssistantContact::Peer(peer);
        let store = self.matching_store(|db| contact.rows(db, assistant, member))?;
        Ok(store.as_ref().and_then(|store| store.messages.values().next()).and_then(|stored| {
            if stored.snapshot.to_cutex_session_id != member || stored.snapshot.state != "delivered" { return None; }
            let message = stored.canonical_envelope.as_ref().filter(|message| peer_tell::has_grant(message))?;
            let facts = peer_tell::validated_facts(message).ok()?;
            if facts.peer_id != peer || facts.sender_id != assistant { return None; }
            let peer_tell::ContactProof::Assistant { member: proof, operation } = facts.grant_proof? else { return None };
            Some(crate::peers::pa_members::Reply { proof, operation })
        }))
    }

    /// Display facts of a message (agent messaging v2), if recorded.
    pub fn message_meta(&self, message_id: &str) -> anyhow::Result<Option<AgentBusMessageMeta>> {
        Ok(self.get(message_id)?.and_then(|stored| stored.meta))
    }

    pub fn frozen_recipient_label(&self,message_id:&str)->anyhow::Result<Option<String>> {
        Ok(self.get(message_id)?.and_then(|stored|stored.frozen_recipient_label))
    }

    /// Legacy capture is accepted only after the bridge proves these exact
    /// label bytes reproduce the stored digest. No envelope/digest is changed.
    pub fn remember_recipient_label(&self,message_id:&str,owner:&str,digest:&str,label:&str)->anyhow::Result<()> {
        self.update_message(message_id,|store| {
            let stored=store.messages.get_mut(message_id).context("queued message disappeared")?;
            anyhow::ensure!(stored.snapshot.to_cutex_session_id==owner&&stored.snapshot.semantic_sha256.as_deref()==Some(digest),"queued message identity/digest changed");
            if let Some(existing)=stored.frozen_recipient_label.as_deref() {
                anyhow::ensure!(existing==label,"frozen recipient label changed");
                return Ok(((),false));
            }
            stored.frozen_recipient_label=Some(label.into());
            Ok(((),true))
        })
    }

    /// Complete durable text; use a read-only repository for diagnostic routes.
    pub fn message_content(&self, message_id: &str) -> anyhow::Result<Option<String>> {
        Ok(self.get(message_id)?.map(|stored| stored.snapshot.content))
    }

    /// Messages `cutex_session_id` sent (latest `limit`, oldest first).
    pub fn sent_snapshot(&self, cutex_session_id: &str, limit: usize) -> anyhow::Result<Vec<Value>> {
        self.read_matching(
            |db| super::hot_store::bus_history_rows(db, None, Some(cutex_session_id)),
            |store| history::full_sent(store, cutex_session_id, limit),
        )
    }

    /// Highest chain count of a wake read into this turn from the other agent
    /// since the owner's last operation on either endpoint.
    pub fn wake_into_turn(&self, from: &str, to: &str, turn_id: &str, owner_activity: Option<DateTime<Utc>>) -> anyhow::Result<Option<u32>> {
        let (direct, alarms) = self.read_matching(|db| super::hot_store::wake_rows(db, to, turn_id), |store| {
            let mut direct = None;
            let mut alarms = Vec::new();
            for m in store.messages.values().filter(|m| {
                    m.snapshot.to_cutex_session_id == to
                        && m.snapshot.delivery_mode != "passive"
                        && m.meta.as_ref().and_then(|meta| meta.context_turn_id.as_deref()) == Some(turn_id)
                        && owner_activity.is_none_or(|activity| {
                            m.queued_at.as_deref().and_then(crate::asks::parse_time)
                                .is_some_and(|queued| queued > activity)
                        })
                })
            {
                if m.snapshot.from_cutex_session_id.as_deref() == Some(from) {
                    let depth = m.meta.as_ref().and_then(|meta| meta.facts.wake_chain).unwrap_or(1);
                    direct = direct.max(Some(depth));
                } else if m.snapshot.message_id.starts_with("alarm-") {
                    alarms.push((m.snapshot.message_id.clone(), m.snapshot.content.clone()));
                } else if let Some(facts) = m.canonical_envelope.as_ref()
                    .filter(|message| crate::agent_bus::peer_tell::is_peer_tell(message))
                    .and_then(|message| crate::agent_bus::peer_tell::validated_facts(message).ok())
                    .filter(|facts| facts.sender_id == from)
                {
                    direct = direct.max(Some(facts.contact_wake_depth.unwrap_or(1)));
                }
            }
            Ok((direct, alarms))
        })?;
        // Alarm storage is separate from the message ledger. Authenticate
        // possible PA notices after releasing the ledger snapshot.
        Ok(direct.into_iter().chain(alarms.iter().filter_map(|(id, content)|
            crate::agent_bus::alarms::contact_wake_depth(id, to, content, from))).max())
    }

    pub(crate) fn record_external_input_error(
        &self,
        message_id: &str,
        error: &str,
    ) -> anyhow::Result<()> {
        let desired = json!({"code": if error.starts_with("gate_closed:") { "gate_closed" } else { "external_input_pending" }, "message":error});
        // Called after every retained-pending delivery attempt: the usual
        // same-error case reads the cached state and writes nothing.
        self.update_inner(DirtyRows::Messages(vec![message_id.to_string()]), true, |store| {
            let stored = store
                .messages
                .get_mut(message_id)
                .context("canonical message absent")?;
            if matches!(stored.snapshot.state.as_str(), "pending" | "inbox_accepted") {
                let mut desired = desired.clone();
                if let Some(notice) = stored.snapshot.error.as_ref().and_then(|value| value.get("runtimeGateNotice")) {
                    desired["runtimeGateNotice"] = notice.clone();
                }
                if stored.snapshot.error.as_ref() == Some(&desired) {
                    return Ok(((), false));
                }
                stored.snapshot.error = Some(desired);
                stored.updated_at = Utc::now().to_rfc3339();
                return Ok(((), true));
            }
            Ok(((), false))
        })
    }

    /// Persist notice bookkeeping without changing delivery state or receipts.
    pub(crate) fn record_runtime_gate_notice(&self, message_id: &str, source: &str,
        target: &str, epoch: &str) -> anyhow::Result<()> {
        self.update_inner(DirtyRows::Messages(vec![message_id.to_owned()]), true, |store| {
            let stored = store.messages.get_mut(message_id).context("canonical message absent")?;
            if !matches!(stored.snapshot.state.as_str(), "pending" | "inbox_accepted") {
                return Ok(((), false));
            }
            let mut desired = stored.snapshot.error.clone().unwrap_or_else(|| json!({}));
            desired["runtimeGateNotice"] = json!({"source":source,"target":target,"epoch":epoch});
            if stored.snapshot.error.as_ref() == Some(&desired) { return Ok(((), false)); }
            stored.snapshot.error = Some(desired);
            stored.updated_at = Utc::now().to_rfc3339();
            Ok(((), true))
        })
    }

    /// A failed automatic proof attempt is terminal for that observation,
    /// never a receipt or proof of non-consumption. Keep the original message
    /// and expose the failure to the owner instead of silently looping.
    pub fn record_settlement_observation_failure(
        &self, expected: &AgentBusMessageSnapshot, observing_generation: u64,
    ) -> anyhow::Result<bool> {
        self.observe_settlement(&expected.message_id, None, Utc::now())?;
        self.update_inner(DirtyRows::Messages(vec![expected.message_id.clone()]), true, |store| {
            let Some(stored) = store.messages.get_mut(&expected.message_id) else { return Ok((false, false)); };
            if stored.snapshot != *expected || settlement_closed(stored)
                || !matches!(stored.snapshot.state.as_str(), "pending" | "inbox_accepted")
                || stored.snapshot.external_input_receipt.is_some() || stored.snapshot.a4_receipt.is_some()
                || Self::settlement_observation_failed(&stored.snapshot, observing_generation) {
                return Ok((false, false));
            }
            stored.snapshot.error = Some(json!({
                "code": "settlement_observation_unavailable", "retryable": false,
                "message": "Automatic settlement observation ended without proof. Delivery remains unconfirmed; review this stuck message. A changed runtime binding or native status permits a fresh observation.",
                "details": { "observationState": "failed", "observingGeneration": observing_generation,
                    "collectorRevision": SETTLEMENT_COLLECTOR_REVISION,
                    "envelopeSemanticSha256": expected.external_input.as_ref().map(|envelope| &envelope.semantic_sha256),
                    "nativeStatus": expected.external_input_last_observed }
            }));
            stored.updated_at = Utc::now().to_rfc3339();
            Ok((true, true))
        })
    }

    pub fn settlement_observation_failed(snapshot: &AgentBusMessageSnapshot, generation: u64) -> bool {
        snapshot.error.as_ref().is_some_and(|error| {
            error["code"] == "settlement_observation_unavailable"
                && error["details"]["collectorRevision"] == SETTLEMENT_COLLECTOR_REVISION
                && error["details"]["observingGeneration"] == generation
                && error["details"]["envelopeSemanticSha256"] == serde_json::to_value(snapshot.external_input.as_ref().map(|envelope| &envelope.semantic_sha256)).unwrap_or(Value::Null)
                && error["details"]["nativeStatus"] == serde_json::to_value(&snapshot.external_input_last_observed).unwrap_or(Value::Null)
        })
    }

    pub fn clear_settlement_observation_failure(&self, expected: &AgentBusMessageSnapshot) -> anyhow::Result<bool> {
        self.update_inner(DirtyRows::Messages(vec![expected.message_id.clone()]), true, |store| {
            let Some(stored) = store.messages.get_mut(&expected.message_id) else { return Ok((false, false)); };
            if stored.snapshot != *expected || !stored.snapshot.error.as_ref()
                .is_some_and(|error| error["code"] == "settlement_observation_unavailable") {
                return Ok((false, false));
            }
            stored.snapshot.error = None;
            stored.updated_at = Utc::now().to_rfc3339();
            Ok((true, true))
        })
    }

    pub fn observe_external_input(
        &self,
        message_id: &str,
        frozen: &crate::app_server::external_input::Envelope,
        observed: &crate::app_server::external_input::Status,
    ) -> anyhow::Result<()> {
        self.observe_external_input_inner(message_id, frozen, observed, None)
    }

    pub(crate) fn observe_ordered_note(
        &self,
        batch: &str,
        frozen: &crate::app_server::external_input::Envelope,
        observed: &crate::app_server::external_input::Status,
        batch_accepted: bool,
    ) -> anyhow::Result<()> {
        self.observe_external_input_inner(&frozen.message.id, frozen, observed, Some((batch, batch_accepted)))
    }

    fn observe_external_input_inner(
        &self,
        message_id: &str,
        frozen: &crate::app_server::external_input::Envelope,
        observed: &crate::app_server::external_input::Status,
        note_batch: Option<(&str, bool)>,
    ) -> anyhow::Result<()> {
        // Repeated sweeps usually observe the same native status: no change,
        // no whole-store serialization.
        self.update_inner(DirtyRows::Messages(vec![message_id.to_string()]), true, |store| {
            let stored = store
                .messages
                .get_mut(message_id)
                .context("native business record absent")?;
            if note_batch.is_some_and(|(batch, _)| stored.owner_carry.as_deref() != Some(batch) || settlement_closed(stored)) {
                return Ok(((), false));
            }
            anyhow::ensure!(
                stored.snapshot.external_input.as_ref() == Some(frozen)
                    && observed.message_id == frozen.message.id
                    && observed.semantic_sha256 == frozen.semantic_sha256,
                "native observation CAS conflict"
            );
            let context = observed.processing.state == crate::app_server::external_input::ProcessingState::OutputObserved
                || observed.delivery_state == crate::app_server::external_input::DeliveryState::ContextPersisted;
            let inbox = matches!(observed.delivery_state, crate::app_server::external_input::DeliveryState::Pending | crate::app_server::external_input::DeliveryState::ContextPersisted);
            let context_time_known = stored.meta.as_ref().and_then(|m|m.delivery_progress.as_ref()).is_some_and(|p|p["contextSince"].is_string());
            let last_error = stored.meta.as_ref().and_then(|m|m.delivery_progress.as_ref()).is_some_and(|p|!p["lastError"].is_null());
            let mut acceptance_changed = false;
            if let Some((batch, batch_accepted)) = note_batch {
                let accepted = (batch_accepted && ordered_note_pending(observed) && passive_note(stored, &frozen.owner_id))
                    .then_some(batch);
                acceptance_changed = stored.accepted_note_batch.as_deref() != accepted;
                if acceptance_changed { stored.accepted_note_batch = accepted.map(str::to_owned); }
            }
            let needs_inbox_progress = inbox && (stored.inbox_accepted_at.is_none() || (context && !context_time_known) || last_error);
            if stored.snapshot.external_input_last_observed.as_ref() == Some(observed) && !needs_inbox_progress {
                return Ok(((), acceptance_changed));
            }
            stored.snapshot.external_input_last_observed = Some(observed.clone());
            if inbox {
                stored.inbox_accepted_at.get_or_insert_with(|| Utc::now().to_rfc3339());
                let progress = stored.meta.get_or_insert_with(Default::default).delivery_progress.get_or_insert_with(|| json!({}));
                progress["lastError"] = Value::Null;
                progress["waitingFor"] = Value::Null;
                if context {
                    if progress.get("contextSince").is_none() { progress["contextSince"] = json!(Utc::now().to_rfc3339()); }
                }
            }
            Ok(((), true))
        })?;
        if crate::agent_bus::runtime_gate_notice::held_status(observed) {
            crate::agent_bus::runtime_gate_notice::best_effort(|| {
                let message = self.canonical_message(message_id)?;
                crate::agent_bus::runtime_gate_notice::report_existing_hold(self, &message, &frozen.owner_id)
            });
        }
        Ok(())
    }

    pub fn record_delivered(
        &self,
        owner_cutex_session_id: &str,
        message_id: &str,
        receipt: &InterAgentContextPersistedReceipt,
        delivered_at: DateTime<Utc>,
    ) -> anyhow::Result<bool> {
        let Some(stored) = self.get(message_id)? else {
            return Ok(false);
        };
        if stored.owner_cutex_session_id != owner_cutex_session_id {
            anyhow::bail!("agent-bus message owner session changed");
        }
        if stored.snapshot.state == "delivered" {
            if stored.snapshot.a4_receipt.as_ref() == Some(receipt) {
                return Ok(true);
            }
            anyhow::bail!("agent-bus message A4 receipt changed after delivery");
        }
        // The legacy projection keeps the A4 receipt id as nativeSubmissionId;
        // the v2 ledger holds the complete receipt.
        let event = self.mutate_message(message_id, |store| {
            let stored = store.messages.get_mut(message_id).with_context(|| {
                format!("agent-bus v2 message state disappeared for {message_id}")
            })?;
            stored.snapshot.state = "delivered".to_string();
            stored.snapshot.a4_receipt = Some(receipt.clone());
            stored.snapshot.error = None;
            stored.updated_at = delivered_at.to_rfc3339();
            let meta = stored.meta.get_or_insert_with(Default::default);
            meta.context_turn_id = Some(receipt.turn_id.clone());
            meta.delivered_at = Some(delivered_at.to_rfc3339());
            Ok(delivered_event(stored, Some(receipt.receipt_id.clone()), &receipt.turn_id, "codex", &delivered_at.to_rfc3339()))
        })?;
        emit_both(event)?;
        Ok(true)
    }

    /// Claude's durable inbox acceptance is not native context insertion/A4.
    pub fn record_local_inbox(&self, owner: &str, message: &str, receipt: &Value) -> anyhow::Result<()> {
        anyhow::ensure!(receipt["durable"] == true
            && receipt["receiptScope"] == "local-inbox", "invalid local inbox receipt");
        let mut stable = receipt.clone();
        stable.as_object_mut().context("receipt must be an object")?.remove("duplicate");
        // Processing state may progress; immutable identity is the idempotent acceptance proof.
        stable.as_object_mut().unwrap().remove("state");
        self.mutate_message(message, |store| {
            let stored = store.messages.get_mut(message).context("message not found")?;
            anyhow::ensure!(stored.snapshot.to_cutex_session_id == owner, "message owner mismatch");
            let native_id = stored.snapshot.external_input.as_ref().map(|e|e.message.id.as_str()).unwrap_or(message);
            anyhow::ensure!(receipt["messageId"] == native_id, "local inbox receipt native attempt mismatch");
            if let Some(previous) = &stored.snapshot.local_inbox_receipt {
                anyhow::ensure!(previous == &stable, "local inbox receipt changed");
            } else {
                // A Claude note can be read into context (`delivered`) before the
                // submit response is recorded.
                anyhow::ensure!(matches!(stored.snapshot.state.as_str(), "pending" | "delivered"), "message is no longer pending");
                stored.snapshot.local_inbox_receipt = Some(stable);
                stored.inbox_accepted_at.get_or_insert_with(|| Utc::now().to_rfc3339());
                if stored.snapshot.state == "pending" {
                    stored.snapshot.state = "inbox_accepted".into();
                }
                stored.updated_at = Utc::now().to_rfc3339();
            }
            Ok(())
        })
    }

    pub fn record_a2_submission(
        &self,
        owner_cutex_session_id: &str,
        message_id: &str,
        native_submission_id: &str,
        submitted_at: DateTime<Utc>,
    ) -> anyhow::Result<bool> {
        let Some(stored) = self.get(message_id)? else {
            return Ok(false);
        };
        if stored.owner_cutex_session_id != owner_cutex_session_id {
            anyhow::bail!("agent-bus message owner session changed");
        }
        self.mutate_message(message_id, |store| {
            let stored = store
                .messages
                .get_mut(message_id)
                .context("agent-bus message disappeared")?;
            stored.snapshot.a2_submission_id = Some(native_submission_id.to_string());
            stored.inbox_accepted_at.get_or_insert_with(|| submitted_at.to_rfc3339());
            stored.updated_at = submitted_at.to_rfc3339();
            Ok(())
        })?;
        Ok(true)
    }

    /// The AskStore durably captured this Claude notice for an after wake.
    /// This replaces ordinary redrive without claiming native context proof.
    pub fn record_continuation_handoff(&self, owner: &str, id: &str, at: DateTime<Utc>) -> anyhow::Result<()> {
        self.mutate_message(id, |store| {
            let row = store.messages.get_mut(id).context("Claude task source absent")?;
            anyhow::ensure!(
                row.snapshot.to_cutex_session_id == owner
                    && row.canonical_envelope.as_ref().is_some_and(crate::agent_bus::claude_task::is_claude_task),
                "Claude task continuation source changed"
            );
            if row.snapshot.state == "continuation_handoff" {
                return Ok(());
            }
            anyhow::ensure!(
                row.snapshot.state == "pending" && row.owner_carry.is_none()
                    && !row.snapshot.may_have_reached_runtime() && !settlement_closed(row),
                "Claude task already crossed native admission"
            );
            row.snapshot.state = "continuation_handoff".into();
            row.snapshot.error = None;
            row.updated_at = at.to_rfc3339();
            Ok(())
        })
    }

    pub fn record_quarantined(
        &self,
        owner_cutex_session_id: &str,
        message_id: &str,
        error: Value,
        at: DateTime<Utc>,
    ) -> anyhow::Result<bool> {
        let Some(stored) = self.get(message_id)? else {
            return Ok(false);
        };
        if stored.owner_cutex_session_id != owner_cutex_session_id {
            anyhow::bail!("agent-bus message owner session changed");
        }
        self.mutate_message(message_id, |store| {
            let stored = store
                .messages
                .get_mut(message_id)
                .context("agent-bus message disappeared")?;
            let first = stored.snapshot.state != "quarantined";
            stored.snapshot.state = "quarantined".to_string();
            stored.snapshot.error = Some(error.clone());
            stored.updated_at = at.to_rfc3339();
            Ok(if first { failed_event(stored, &error, &at.to_rfc3339()) } else { None })
        })
        .and_then(emit_both)?;
        Ok(true)
    }

    /// A grant denial terminates only inputs that have not crossed native
    /// admission. A concurrent receipt or owner reservation keeps custody.
    pub(crate) fn quarantine_revoked_contact(&self, owner: &str, id: &str, error: Value) -> anyhow::Result<Option<bool>> {
        let (outcome, event) = self.update_inner(DirtyRows::Messages(vec![id.to_owned()]), true, |store| {
            let row = store.messages.get_mut(id).context("grant contact source absent")?;
            anyhow::ensure!(row.snapshot.to_cutex_session_id == owner, "grant contact recipient changed");
            let snapshot = &mut row.snapshot;
            if snapshot.state == "quarantined" { return Ok(((Some(false), None), false)); }
            if snapshot.state != "pending" || row.owner_carry.is_some()
                || snapshot.a2_submission_id.is_some() || snapshot.a4_receipt.is_some()
                || snapshot.external_input_receipt.is_some() || snapshot.local_inbox_receipt.is_some()
                || snapshot.external_input_last_observed.as_ref().is_some_and(|status| {
                    matches!(status.delivery_state, crate::app_server::external_input::DeliveryState::Pending
                        | crate::app_server::external_input::DeliveryState::ContextPersisted)
                }) {
                return Ok(((None, None), false));
            }
            let now = Utc::now().to_rfc3339();
            snapshot.state = "quarantined".into();
            snapshot.error = Some(error.clone());
            row.updated_at = now.clone();
            Ok(((Some(true), failed_event(row, &error, &now)), true))
        })?;
        emit_both(event)?;
        Ok(outcome)
    }

    /// Turn-triggering messages still waiting in cutex or the native inbox.
    /// The cached index visits only this recipient; held input stays visible but
    /// cannot prevent another ridealong from starting.
    pub fn owner_admission_messages(&self, session: &str, store: &crate::asks::store::AskStore)
        -> anyhow::Result<Vec<super::admission::AdmissionNextStep>> {
        let state = store.overview(crate::asks::overview::Scope::Admission)?;
        self.pending_admission_messages(session, &state)
    }

    pub fn pending_admission_messages(
        &self,
        session: &str,
        asks: &crate::asks::store::AskState,
    ) -> anyhow::Result<Vec<super::admission::AdmissionNextStep>> {
        self.pending_admission_projection(session, asks).map(|(_, messages)| messages)
    }

    pub(crate) fn pending_admission_projection(
        &self, session: &str, asks: &crate::asks::store::AskState,
    ) -> anyhow::Result<(Vec<super::admission::AdmissionNote>, Vec<super::admission::AdmissionNextStep>)> {
        use super::control_timing::{Path, Stage, Trace};
        let mut timing = Trace::new(Path::AdmissionProjection);
        timing.stage(Stage::StoreRead);
        let rows = self.admission_snapshot_rows(session, &mut timing)?;
        if rows.is_empty() {
            timing.status(200);
            return Ok((Vec::new(), Vec::new()));
        }
        timing.stage(Stage::ContextRead);
        let wait = timing.dispatch_step("busConfig", crate::agent_bus::delivery::wake_busy_wait);
        let sessions = timing.dispatch_step("busSessions", || crate::session::store::load_cutex_session_store_shared().ok());
        let is_local_session = local_sender(sessions.as_deref());
        let now = Utc::now();
        timing.stage(Stage::Dispatch);
        let notes = rows.iter().filter_map(Self::project_pending_note).collect();
        let messages = Self::project_pending_batch(&rows, session, asks, now, wait, &is_local_session);
        timing.status(200);
        Ok((notes, messages))
    }

    fn admission_snapshot_rows(
        &self, session: &str, timing: &mut super::control_timing::Trace,
    ) -> anyhow::Result<Vec<StoredAgentBusMessage>> {
        anyhow::ensure!(!self.read_only, "read-only agent-bus view cannot write");
        let started = std::time::Instant::now();
        let result = (|| {
            // Recipient, business rows and settlement evidence are observed in
            // one verified WAL snapshot. The periodic worker still refreshes
            // the shared index for change notifications and started turns.
            let store = self.read_recipient_admission(session, timing)?;
            if let Some(store) = store {
                return Ok(store.messages.into_values().collect());
            }
            self.locked_admission_snapshot_rows(session, timing)
        })();
        timing.record_dispatch_step("busSnapshot", started.elapsed());
        result
    }

    fn read_recipient_admission(
        &self, session: &str, timing: &mut super::control_timing::Trace,
    ) -> anyhow::Result<Option<AgentBusMessageStore>> {
        use super::hot_store;
        // Keep one warm handle per repository, never the result of a poll.
        // A concurrent poll can open its own reader without waiting for SQLite
        // or decoding on the checked-out handle.
        let cached = timing.dispatch_step("busReaderWait", || {
            match self.admission_reader.try_lock() {
                Ok(mut slot) => Ok(slot.take()),
                Err(std::sync::TryLockError::WouldBlock) => Ok(None),
                Err(std::sync::TryLockError::Poisoned(_)) => anyhow::bail!("agent-bus admission reader lock poisoned"),
            }
        })?;
        enum Lookup {
            Absent,
            Rows(Option<AgentBusMessageStore>),
        }
        let lookup = timing.dispatch_step("busSqliteRead", || -> anyhow::Result<_> {
            let mut reader = match cached {
                Some(reader) => reader,
                None => {
                    let path = self.database_path();
                    if !path.try_exists()? { return Ok(None); }
                    hot_store::read_connection(&path)?
                }
            };
            let snapshot = hot_store::optional_snapshot_on(&mut reader, "agent_bus", |db, generation| {
                if generation.is_none() { return Ok(Lookup::Absent); }
                Self::recipient_admission_store(db, session).map(Lookup::Rows)
            })?;
            // Never evict a concurrent return or close a connection under the
            // slot mutex. Failed reads and unfinished transactions are discarded.
            if reader.is_autocommit() {
                if let Ok(mut slot) = self.admission_reader.try_lock() {
                    if slot.is_none() { *slot = Some(reader); }
                }
            }
            Ok(snapshot)
        })?;
        // The first legacy import still needs the writer fence. Recheck
        // both sources on each projection even without a change signal.
        match lookup {
            Some(Lookup::Rows(store)) => Ok(store),
            Some(Lookup::Absent) if !self.root.join(AGENT_BUS_STATE_FILE).try_exists()? => {
                Ok(Some(AgentBusMessageStore::default()))
            }
            _ => Ok(None),
        }
    }

    fn locked_admission_snapshot_rows(
        &self, session: &str, timing: &mut super::control_timing::Trace,
    ) -> anyhow::Result<Vec<StoredAgentBusMessage>> {
        let wait = std::time::Instant::now();
        self.with_lock(|path| {
            timing.record_dispatch_step("busLockWait", wait.elapsed());
            timing.dispatch_step("busStorePrepare", || self.prepare_keyed_store(path))?;
            let index_wait = std::time::Instant::now();
            let mut index = self.admission_index.lock()
                .map_err(|_| anyhow::anyhow!("agent-bus admission index lock poisoned"))?;
            timing.record_dispatch_step("busIndexWait", index_wait.elapsed());
            timing.dispatch_step("busIndexRefresh", || refresh_index(&bus_database_path(path), &mut index))?;
            let ids: Vec<_> = index.as_ref().unwrap().sessions.get(session).into_iter().flatten().cloned().collect();
            timing.dispatch_step("busSqliteRead", || {
                let mut store = self.selected_store(Some(&ids))?.unwrap_or_default();
                Ok(ids.iter().filter_map(|id| store.messages.remove(id)).collect())
            })
        })
    }

    /// A pending job cannot reserve the next turn while the bridge is
    /// deliberately collecting its batch. Only unfrozen wakes participate;
    /// a native receipt, pause or quarantine is never undone here.
    fn project_pending_batch(
        rows: &[StoredAgentBusMessage],
        session: &str,
        asks: &crate::asks::store::AskState,
        now: DateTime<Utc>,
        wait: Option<std::time::Duration>,
        is_local_session: &dyn Fn(&str) -> bool,
    ) -> Vec<super::admission::AdmissionNextStep> {
        let mut candidates = Vec::new();
        let mut messages: Vec<_> = rows.iter().filter_map(|stored| {
            let row = Self::project_pending_admission(stored, session, asks, now, wait, is_local_session)?;
            if row.eligible && stored.snapshot.external_input.is_none() {
                candidates.push(stored.canonical_envelope.as_ref()?);
            }
            Some(row)
        }).collect();
        let plan = crate::agent_bus::job_completion::job_notice_plan(
            candidates, now.timestamp().max(0) as u64,
            asks.waits.values().any(|wait| wait.cutex_session_id == session),
        );
        if let Some(due) = plan.hold_until.and_then(|s| i64::try_from(s).ok())
            .and_then(|s| DateTime::<Utc>::from_timestamp(s, 0)) {
            for row in &mut messages {
                if plan.hold.contains(&row.id) {
                    row.eligible = false;
                    row.wait_reason = Some("resultCoalescing".into());
                    row.next_step_at = Some(due.to_rfc3339());
                    row.timing = "afterTurn".into();
                }
            }
        }
        messages
    }

    fn admission_accepted(snapshot: &AgentBusMessageSnapshot) -> bool {
        snapshot.a2_submission_id.is_some() || snapshot.local_inbox_receipt.is_some()
            || snapshot.external_input_last_observed.as_ref().is_some_and(|status|
                status.delivery_state != crate::app_server::external_input::DeliveryState::Unknown)
    }

    /// Pure shared projection: no repository, session-store or runtime IO.
    fn project_pending_admission(
        stored: &StoredAgentBusMessage,
        session: &str,
        asks: &crate::asks::store::AskState,
        now: DateTime<Utc>,
        wait: Option<std::time::Duration>,
        is_local_session: &dyn Fn(&str) -> bool,
    ) -> Option<super::admission::AdmissionNextStep> {
        let held = super::admission::ridealong_held(asks, session, false);
        let snapshot = &stored.snapshot;
        let message = stored.canonical_envelope.as_ref()?;
        if settlement_closed(stored) || snapshot.to_cutex_session_id != session
            || !matches!(snapshot.state.as_str(), "pending" | "inbox_accepted" | "stale_held")
            || message.kind != crate::agent_bus::model::AgentBusEnvelopeKind::Message
            || !message.delivery_mode.trigger_turn()
            || message.is_removed_task_service_message()
            || snapshot.external_input.as_ref().is_some_and(|envelope|
                envelope.message.delivery == crate::app_server::external_input::Delivery::Passive)
        {
            return None;
        }
        if snapshot.external_input.is_none() && message.sender_kind.is_job_service_system()
            && message.control_type.as_deref() == Some(crate::agent_bus::job_completion::SCHEMA_V2)
            && crate::agent_bus::job_completion::FrozenProjection::from_message(message).ok().is_some_and(|projection| {
                let job_id = &projection.request.job_id;
                asks.asks.values().any(|ask| ask.remote.is_none() && ask.target_cutex_session_id == session
                    && ask.job(job_id).is_some_and(|job| job.cancel.is_some()
                        || (ask.is_open() && ask.awaiting.as_ref().is_some_and(|wait| wait.jobs.contains(job_id)))))
            })
        {
            return None;
        }
        let accepted = Self::admission_accepted(snapshot);
        let detail = ridealong_detail(stored, message, asks, &is_local_session);
        let (timing, next_step_at) = match stored.owner_skip_wait_at {
            Some(at) if snapshot.external_input.is_none() => ("nextStep".into(), Some(at.to_rfc3339())),
            _ => bus_admission_timing(message, snapshot.external_input.as_ref(), now, wait),
        };
        Some(super::admission::AdmissionNextStep {
            id: message.id.clone(),
            enqueued_at: stored.queued_at.clone().unwrap_or_else(|| DateTime::<Utc>::from_timestamp(
                message.created_at_epoch_secs.min(i64::MAX as u64) as i64, 0,
            ).unwrap_or(DateTime::<Utc>::UNIX_EPOCH).to_rfc3339()),
            eligible: !accepted && snapshot.state != "stale_held" && held.is_none()
                && !stored.owner_hold && stored.owner_carry.is_none(),
            wait_reason: if stored.owner_hold { Some("ownerPause".into()) }
                else if stored.owner_carry.is_some() { Some("carriedByOwner".into()) }
                else { accepted.then(|| "nativeReceipt".into()) },
            timing, next_step_at, held: held.clone(), ask_id: detail.ask_id,
            delivery_kind: detail.kind.into(), label: Some(detail.label),
            from: detail.from, from_host: detail.from_host,
            from_peer_instance_id: detail.from_peer_instance_id,
            from_cutex_session_id: detail.from_cutex_session_id, preview: detail.preview,
            settlement: settlement_view(stored, now), delivery_stall: None,
        })
    }

    /// Read retained recipients directly from durable bus rows, including
    /// offline/archived agents. Never initialize a writer, refresh/notify the
    /// admission index, load/repair session metadata, or recover native input.
    pub(super) fn cleanup_next_steps(
        &self,
        store: &crate::asks::store::AskStore,
    ) -> anyhow::Result<Vec<(String, super::admission::AdmissionNextStep)>> {
        self.cleanup_next_steps_with(|rows| {
            let mut sessions = std::collections::BTreeSet::new();
            let mut linked = std::collections::BTreeSet::new();
            let mut jobs = std::collections::BTreeSet::new();
            for row in rows {
                let Some(message) = &row.canonical_envelope else { continue };
                sessions.insert(row.snapshot.to_cutex_session_id.clone());
                if let Some(id) = message.control_payload.as_ref().and_then(|p| p["askId"].as_str()) {
                    linked.insert(id.to_owned());
                }
                if message.control_type.as_deref() == Some(crate::agent_bus::job_completion::SCHEMA_V2) {
                    if let Ok(projection) = crate::agent_bus::job_completion::FrozenProjection::from_message(message) {
                        jobs.insert(projection.request.job_id.clone());
                    }
                }
            }
            store.overview_receipts(&sessions, &linked, &jobs)
        })
    }

    fn cleanup_next_steps_with(
        &self, load: impl FnOnce(&[StoredAgentBusMessage]) -> anyhow::Result<crate::asks::store::AskState>,
    ) -> anyhow::Result<Vec<(String, super::admission::AdmissionNextStep)>> {
        let reader = self.read_only_view();
        let candidates = reader.read_matching(super::hot_store::cleanup_admission_rows, |store| {
            Ok(store.messages.values().filter(|stored| {
                let snapshot = &stored.snapshot;
                !settlement_closed(stored) && !stored.owner_hold && stored.owner_carry.is_none()
                    && matches!(snapshot.state.as_str(), "pending" | "inbox_accepted" | "stale_held")
                    && snapshot.a4_receipt.is_none() && snapshot.external_input_receipt.is_none()
                    && !snapshot.external_input_last_observed.as_ref().is_some_and(|status|
                        status.receipt.is_some()
                            || status.delivery_state == crate::app_server::external_input::DeliveryState::ContextPersisted)
                    && Self::admission_accepted(snapshot)
            }).cloned().collect::<Vec<_>>())
        })?;
        if candidates.is_empty() { return Ok(Vec::new()); }
        // The Bus snapshot and any legacy file lock are closed before the
        // AskStore read. Never acquire its writer or start recovery here.
        let asks = load(&candidates)?;
        let now = Utc::now();
        let wait = crate::agent_bus::delivery::wake_busy_wait();
        let mut rows: Vec<_> = candidates.iter().filter_map(|stored| {
            let session = &stored.snapshot.to_cutex_session_id;
            let row = Self::project_pending_admission(stored, session, &asks, now, wait, &|_| false)?;
            (row.wait_reason.as_deref() == Some("nativeReceipt")).then(|| (session.clone(), row))
        }).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.id.cmp(&b.1.id)));
        Ok(rows)
    }

    /// Compare the same pair of positions as refresh_index in one WAL view.
    /// Do not hold the index while querying the database. If either position
    /// changed, the original path rechecks both under the Bus writer fence.
    fn admission_unchanged(&self) -> Option<bool> {
        use super::hot_store::{self, bus_changes};
        let (db, business, evidence) = {
            let guard = self.admission_index.try_lock().ok()?;
            let index = guard.as_ref().filter(|i| !i.observation_unavailable)?;
            (index.db.clone()?, index.position.clone()?, index.observation_position.clone()?)
        };
        if !self.database_path().is_file() { return None; }
        let unchanged = db.read(|tx| {
            if business.generation.is_none() && hot_store::meta(tx.sql(), "agent_bus")?.is_some() {
                return Ok(false); // unverified, recovery must inspect legacy state
            }
            Ok(bus_changes::position(tx, &db, "agent_bus")? == business
                && bus_changes::position(tx, &db, settlement_state::EVIDENCE_STORE)? == evidence)
        }).ok()?;
        if !unchanged || (business.generation.is_none()
            && self.root.join(AGENT_BUS_STATE_FILE).try_exists().ok()?) {
            return Some(false);
        }
        let guard = self.admission_index.try_lock().ok()?;
        let index = guard.as_ref()?;
        Some(!index.observation_unavailable
            && index.db.as_ref().is_some_and(|current| std::sync::Arc::ptr_eq(current, &db))
            && index.position.as_ref() == Some(&business)
            && index.observation_position.as_ref() == Some(&evidence))
    }

    pub fn refresh_admission_if_changed(&self) -> anyhow::Result<bool> {
        if !self.read_only && self.admission_unchanged() == Some(true) {
            return Ok(false);
        }
        self.with_lock(|path| {
            self.prepare_keyed_store(path)?;
            let mut index = self.admission_index.lock().map_err(|_| anyhow::anyhow!("agent-bus admission index lock poisoned"))?;
            refresh_index(&bus_database_path(path), &mut index)
        })
    }

    /// Passive agent notes already accepted by the native inbox are drained
    /// together with an exclusive ask. Unsubmitted bus messages are not yet
    /// part of that turn, even when their delivery mode is passive.
    pub fn pending_admission_notes(&self, session: &str) -> anyhow::Result<Vec<super::admission::AdmissionNote>> {
        self.read_admission(session, |messages| Ok(messages.filter_map(Self::project_pending_note).collect()))
    }

    fn project_pending_note(stored: &StoredAgentBusMessage) -> Option<super::admission::AdmissionNote> {
        let snapshot = &stored.snapshot;
        let message = stored.canonical_envelope.as_ref()?;
        if settlement_closed(stored) || snapshot.state == "stale_held" || !message.sender_kind.is_agent()
            || message.control_type.is_some()
            || message.kind != crate::agent_bus::model::AgentBusEnvelopeKind::Message
        {
            return None;
        }
        let passive = snapshot.external_input.as_ref().map(|envelope|
            envelope.message.delivery == crate::app_server::external_input::Delivery::Passive)
            .unwrap_or(message.delivery_mode == crate::agent_bus::delivery::AgentDeliveryMode::Passive);
        let accepted = snapshot.a2_submission_id.is_some() || snapshot.local_inbox_receipt.is_some()
            || snapshot.external_input_last_observed.as_ref().is_some_and(|status|
                status.delivery_state == crate::app_server::external_input::DeliveryState::Pending);
        (passive && accepted).then(|| super::admission::AdmissionNote { label: "Agent note".into() })
    }

    /// Written only by the bridge that held the session input lock, observed
    /// idle, and got native acceptance. A later context receipt binds the turn.
    pub fn record_admission_started_idle(&self, session: &str, id: &str) -> anyhow::Result<()> {
        self.update_message(id, |store| {
            let Some(stored) = store.messages.get_mut(id) else { return Ok(((), false)); };
            anyhow::ensure!(stored.snapshot.to_cutex_session_id == session, "admission recipient changed");
            let changed = !stored.admission_started_idle;
            stored.admission_started_idle = true;
            Ok(((), changed))
        })
    }

    /// Restart classification requires both our idle-submit marker and the
    /// matching native context receipt. Old records cannot prove turn origin.
    pub fn admission_started_turn(&self, session: &str, turn: &str) -> anyhow::Result<bool> {
        self.with_admission_index(|index| Ok(index.started_turns.get(session).is_some_and(|turns| turns.contains(turn))))
    }

    fn read_admission<T>(
        &self,
        session: &str,
        action: impl FnOnce(&mut dyn Iterator<Item = &StoredAgentBusMessage>) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        self.read_admission_with_review(session, |_| false, action)
    }

    fn read_admission_with_review<T>(
        &self,
        session: &str,
        may_capture: impl Fn(&StoredAgentBusMessage) -> bool,
        action: impl FnOnce(&mut dyn Iterator<Item = &StoredAgentBusMessage>) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        if let Some((store, _)) = self.verified_admission_selection(session, None)? {
            if !store.messages.values().any(may_capture) {
                return action(&mut store.messages.values());
            }
        }
        // hold_incoming may persist evidence about whether the source was
        // submitted. Read it again and keep the writer fences through capture.
        self.locked_read_admission(session, action)
    }

    fn locked_read_admission<T>(
        &self,
        session: &str,
        action: impl FnOnce(&mut dyn Iterator<Item = &StoredAgentBusMessage>) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        self.with_admission_index(|index| {
            let ids = index.sessions.get(session).into_iter().flatten().cloned().collect::<Vec<_>>();
            let store = self.selected_store(Some(&ids))?.unwrap_or_default();
            action(&mut ids.iter().filter_map(|id| store.messages.get(id)))
        })
    }

    fn recipient_admission_store(
        db: &rusqlite::Connection, session: &str,
    ) -> anyhow::Result<Option<AgentBusMessageStore>> {
        super::hot_store::recipient_admission_rows(db, session)?
            .map(|rows| Self::decode_matching_store(db, rows)).transpose()
    }

    fn verified_admission_selection(
        &self, session: &str, owner: Option<&str>,
    ) -> anyhow::Result<Option<(AgentBusMessageStore, Vec<String>)>> {
        use super::hot_store;
        anyhow::ensure!(!self.read_only, "read-only agent-bus view cannot write");
        // Use one committed WAL view for recipient rows, settlement evidence
        // and any previous reservation. The BTreeMap preserves index key order.
        // Close the transaction before review, authorization or mutation.
        let _detail = InputStep::BusSelect.enter();
        let selected = hot_store::verified_snapshot(&self.database_path(), "agent_bus", |db, _| {
            let Some(store) = Self::recipient_admission_store(db, session)? else { return Ok(None) };
            let carried = owner.map(|id| hot_store::owner_carry_keys(db, session, id))
                .transpose()?.unwrap_or_default();
            Ok(Some((store, carried)))
        })?;
        Ok(selected.flatten())
    }

    fn with_admission_index<T>(&self, action: impl FnOnce(&AdmissionIndex) -> anyhow::Result<T>) -> anyhow::Result<T> {
        self.with_lock(|path| {
            self.prepare_keyed_store(path)?;
            let mut detail = InputStep::BusIndexWait.enter();
            let mut index = self.admission_index.lock().map_err(|_| anyhow::anyhow!("agent-bus admission index lock poisoned"))?;
            detail.next(InputStep::BusIndexRefresh);
            refresh_index(&bus_database_path(path), &mut index)?;
            detail.next(InputStep::BusSelect);
            action(index.as_ref().unwrap())
        })
    }

    /// Rollback step (services stopped; `src/upgrade/older_stores.rs`): every
    /// cross-host wake (`cutex.peer.tell.v2`, `after_turn`) that is still
    /// pending and was never handed to a runtime becomes the cross-host note
    /// (`cutex.peer.tell.v1`, passive) a release without cross-host wakes
    /// delivers. Such a release skips or keeps retrying an unknown control
    /// type and lists the wake as an eligible next step forever, which holds
    /// owner input ~30 s per message and new delegations to that agent
    /// indefinitely. The digest is recomputed for the note's text; the
    /// message id, sender and facts stay. A wake already frozen for a runtime
    /// (or with any native receipt) is left as it is. Returns the canonical
    /// records as they were before (to keep aside).
    pub fn downgrade_pending_peer_wakes(&self) -> anyhow::Result<Vec<Value>> {
        use crate::agent_bus::delivery::AgentDeliveryMode;
        use crate::agent_bus::peer_tell::{CONTROL_TYPE, CONTROL_TYPE_V2};
        self.update(|store| {
            let mut before = Vec::new();
            for (id, stored) in &mut store.messages {
                let snapshot = &stored.snapshot;
                let Some(canonical) = stored.canonical_envelope.as_ref() else {
                    continue;
                };
                if canonical.control_type.as_deref() != Some(CONTROL_TYPE_V2)
                    || snapshot.state != "pending"
                    || snapshot.external_input.is_some()
                    || snapshot.external_input_receipt.is_some()
                    || snapshot.a2_submission_id.is_some()
                    || snapshot.a4_receipt.is_some()
                    || snapshot.local_inbox_receipt.is_some()
                {
                    continue;
                }
                let mut note = canonical.clone();
                note.control_type = Some(CONTROL_TYPE.into());
                note.delivery_mode = AgentDeliveryMode::Passive;
                note.trigger_turn = false;
                if let Some(Value::Object(facts)) = note.control_payload.as_mut() {
                    facts.remove("wakeDowngraded");
                }
                // A record this build cannot project is left alone.
                let Ok(params) = crate::app_server::bus_bridge::inter_agent_params(
                    "",
                    "",
                    &snapshot.to_cutex_session_id,
                    &note,
                ) else {
                    continue;
                };
                before.push(json!({
                    "messageId": id,
                    "toCutexSessionId": snapshot.to_cutex_session_id,
                    "snapshotDeliveryMode": snapshot.delivery_mode,
                    "semanticSha256": snapshot.semantic_sha256,
                    "canonicalEnvelope": canonical,
                }));
                stored.snapshot.delivery_mode = AgentDeliveryMode::Passive.event_label().to_string();
                stored.snapshot.semantic_sha256 =
                    Some(crate::app_server::bus_bridge::inter_agent_semantic_sha256(&params));
                stored.snapshot.error = None;
                stored.canonical_envelope = Some(note);
                stored.updated_at = Utc::now().to_rfc3339();
            }
            let changed = !before.is_empty();
            Ok((before, changed))
        })
    }

    pub fn hold_stale_pending(
        &self,
        owner_cutex_session_id: &str,
        message_id: &str,
        expected_semantic_sha256: &str,
        stale_after_secs: u64,
        at: DateTime<Utc>,
    ) -> anyhow::Result<bool> {
        self.mutate_message(message_id, |store| {
            let stored = store
                .messages
                .get_mut(message_id)
                .context("agent-bus message disappeared before stale hold")?;
            anyhow::ensure!(
                stored.owner_cutex_session_id == owner_cutex_session_id,
                "agent-bus message owner session changed"
            );
            anyhow::ensure!(
                stored.snapshot.semantic_sha256.as_deref() == Some(expected_semantic_sha256),
                "agent-bus message semantic digest changed"
            );
            if stored.snapshot.state == "stale_held"
                || (stored.snapshot.state == "discarded" && stored.snapshot.error.as_ref()
                    .is_some_and(|error| error["code"] == "profile_quota_notice_expired"))
            {
                return Ok(false);
            }
            anyhow::ensure!(
                stored.snapshot.state == "pending"
                    && stored.snapshot.a2_submission_id.is_none()
                    && stored.snapshot.a4_receipt.is_none()
                    && stored.snapshot.external_input.is_none()
                    && stored.snapshot.external_input_receipt.is_none(),
                "message is no longer safe to hold before native submission"
            );
            let quota_notice = stored.canonical_envelope.as_ref().is_some_and(|message|
                crate::agent_bus::quota_notice::model_text(message, owner_cutex_session_id).is_ok());
            stored.snapshot.state = if quota_notice { "discarded" } else { "stale_held" }.into();
            stored.snapshot.stale_release_authorized = false;
            stored.snapshot.error = Some(json!({
                "source": "cutex",
                "code": if quota_notice { "profile_quota_notice_expired" } else { "stale_startup_redrive_held" },
                "message": if quota_notice { "profile quota notice expired before submission" }
                    else { "historical message held before native submission; analyze then release or discard" },
                "retryable": false,
                "details": {"staleAfterSecs": stale_after_secs}
            }));
            stored.updated_at = at.to_rfc3339();
            store.version = store.version.max(7);
            Ok(true)
        })
    }

    pub fn release_stale_held(
        &self,
        owner_cutex_session_id: &str,
        message_id: &str,
        expected_semantic_sha256: &str,
        at: DateTime<Utc>,
    ) -> anyhow::Result<bool> {
        self.release_stale_held_checked(owner_cutex_session_id, message_id, expected_semantic_sha256, None, at)
    }

    fn release_stale_held_checked(
        &self, owner_cutex_session_id: &str, message_id: &str, expected_semantic_sha256: &str,
        recipient: Option<&str>, at: DateTime<Utc>,
    ) -> anyhow::Result<bool> {
        self.mutate_message(message_id, |store| {
            let stored = store
                .messages
                .get_mut(message_id)
                .context("agent-bus message disappeared before release")?;
            anyhow::ensure!(
                stored.owner_cutex_session_id == owner_cutex_session_id,
                "agent-bus message owner session changed"
            );
            anyhow::ensure!(recipient.is_none_or(|session| stored.snapshot.to_cutex_session_id == session),
                "bus input recipient changed before release");
            anyhow::ensure!(
                stored.snapshot.semantic_sha256.as_deref() == Some(expected_semantic_sha256),
                "agent-bus message semantic digest changed"
            );
            anyhow::ensure!(
                stale_release_allowed(stored),
                "only a pre-native stale-held message may be released"
            );
            stored.snapshot.state = "pending".into();
            stored.snapshot.stale_release_authorized = true;
            stored.snapshot.error = None;
            stored.updated_at = at.to_rfc3339();
            Ok(true)
        })
    }

    pub fn discard_stale_held(
        &self,
        owner_cutex_session_id: &str,
        message_id: &str,
        expected_semantic_sha256: &str,
        reason: &str,
        at: DateTime<Utc>,
    ) -> anyhow::Result<bool> {
        anyhow::ensure!(
            !reason.trim().is_empty() && reason.len() <= 1024,
            "a bounded nonempty discard reason is required"
        );
        self.mutate_message(message_id, |store| {
            let stored = store
                .messages
                .get_mut(message_id)
                .context("agent-bus message disappeared before discard")?;
            anyhow::ensure!(
                stored.owner_cutex_session_id == owner_cutex_session_id,
                "agent-bus message owner session changed"
            );
            anyhow::ensure!(
                stored.snapshot.semantic_sha256.as_deref() == Some(expected_semantic_sha256),
                "agent-bus message semantic digest changed"
            );
            anyhow::ensure!(
                stored.snapshot.state == "stale_held"
                    && stored.snapshot.a2_submission_id.is_none()
                    && stored.snapshot.a4_receipt.is_none()
                    && stored.snapshot.external_input.is_none()
                    && stored.snapshot.external_input_receipt.is_none(),
                "only a pre-native stale-held message may be discarded"
            );
            stored.snapshot.state = "discarded".into();
            stored.snapshot.stale_release_authorized = false;
            stored.snapshot.error = Some(json!({
                "source": "human",
                "code": "stale_message_discarded",
                "message": reason.trim(),
                "retryable": false,
                "details": {"semanticSha256": expected_semantic_sha256}
            }));
            stored.updated_at = at.to_rfc3339();
            store.version = store.version.max(7);
            Ok(true)
        })
    }

    /// Undelivered messages (`pending` / `stale_held`) at least
    /// `min_age_secs` old, oldest first (capability
    /// `agent-bus-stuck-messages`). Reasons cover what the repository knows;
    /// the Management route adds the live bus queue.
    pub fn stuck_messages(
        &self,
        min_age_secs: u64,
        now_epoch_secs: u64,
    ) -> anyhow::Result<Vec<StuckAgentBusMessage>> {
        self.read_selected(None, |store| {
            let mut records = store
                .messages
                .values()
                .filter(|stored| !settlement_closed(stored) && matches!(stored.snapshot.state.as_str(), "pending" | "inbox_accepted" | "stale_held"))
                .filter_map(|stored| {
                    let created = stored_created_epoch_secs(stored);
                    let age = created
                        .filter(|created| now_epoch_secs >= *created)
                        .map(|created| now_epoch_secs - created);
                    if age.unwrap_or(u64::MAX) < min_age_secs {
                        return None;
                    }
                    Some(stuck_view(stored, created, age))
                })
                .collect::<Vec<_>>();
            records.sort_by(|a, b| {
                (a.created_at_epoch_secs, &a.message_id).cmp(&(b.created_at_epoch_secs, &b.message_id))
            });
            Ok(records)
        })
    }

    /// One message in the [`Self::stuck_messages`] form, any state.
    pub fn stuck_view_by_id(
        &self,
        message_id: &str,
        now_epoch_secs: u64,
    ) -> anyhow::Result<Option<StuckAgentBusMessage>> {
        Ok(self.get(message_id)?.map(|stored| {
            let created = stored_created_epoch_secs(&stored);
            let age = created
                .filter(|created| now_epoch_secs >= *created)
                .map(|created| now_epoch_secs - created);
            stuck_view(&stored, created, age)
        }))
    }

    /// Owner discard of one undelivered message: `pending` / `inbox_accepted` / `stale_held`
    /// becomes terminal and is never redriven. Without native submission
    /// evidence it becomes `discarded` (the existing tombstone); with it,
    /// `quarantined` (Cutex cannot retract what the native runtime may
    /// already hold). Error `{source: human, code: owner_message_discarded}`
    /// keeps the previous state / error. Idempotent: an already
    /// owner-discarded message answers `changed: false`. Emits
    /// `cutex/agentBus/messageFailed` once for agent-sourced messages.
    /// Task / Job / control messages need `allow_protected`.
    pub fn owner_discard(
        &self,
        message_id: &str,
        expected_semantic_sha256: Option<&str>,
        reason: &str,
        allow_protected: bool,
        at: DateTime<Utc>,
    ) -> anyhow::Result<Result<OwnerDiscardOutcome, OwnerDiscardError>> {
        self.owner_discard_checked(message_id, None, expected_semantic_sha256, reason, allow_protected, at)
    }

    pub(super) fn owner_discard_for_recipient(
        &self, message_id: &str, recipient: &str, reason: &str, at: DateTime<Utc>,
    ) -> anyhow::Result<Result<OwnerDiscardOutcome, OwnerDiscardError>> {
        self.owner_discard_checked(message_id, Some(recipient), None, reason, true, at)
    }

    fn owner_discard_checked(
        &self,
        message_id: &str,
        expected_recipient: Option<&str>,
        expected_semantic_sha256: Option<&str>,
        reason: &str,
        allow_protected: bool,
        at: DateTime<Utc>,
    ) -> anyhow::Result<Result<OwnerDiscardOutcome, OwnerDiscardError>> {
        let reason = reason.trim();
        if reason.is_empty() || reason.len() > 1024 {
            return Ok(Err(OwnerDiscardError::InvalidReason));
        }
        let check = |stored: &StoredAgentBusMessage| -> Result<bool, OwnerDiscardError> {
            if expected_recipient.is_some_and(|recipient| stored.snapshot.to_cutex_session_id != recipient) {
                return Err(OwnerDiscardError::NotFound);
            }
            if let Some(expected) = expected_semantic_sha256 {
                if stored.snapshot.semantic_sha256.as_deref() != Some(expected) {
                    return Err(OwnerDiscardError::DigestMismatch);
                }
            }
            if settlement_closed(stored) {
                return Err(OwnerDiscardError::NotDiscardable { state: "followup_closed".into() });
            }
            if is_owner_discarded(&stored.snapshot) {
                return Ok(false);
            }
            if !matches!(stored.snapshot.state.as_str(), "pending" | "inbox_accepted" | "stale_held") {
                return Err(OwnerDiscardError::NotDiscardable {
                    state: stored.snapshot.state.clone(),
                });
            }
            if stored_protected_control(stored) && !allow_protected {
                return Err(OwnerDiscardError::ProtectedControl);
            }
            Ok(true)
        };
        // Typed refusals come from a read; the write below repeats every
        // check under the same lock and only then changes the record.
        let Some(stored) = self.get(message_id)? else {
            return Ok(Err(OwnerDiscardError::NotFound));
        };
        match check(&stored) {
            Err(error) => return Ok(Err(error)),
            Ok(false) => {
                return Ok(Ok(OwnerDiscardOutcome {
                    changed: false,
                    previous_state: stored
                        .snapshot
                        .error
                        .as_ref()
                        .and_then(|e| e.pointer("/details/previousState"))
                        .and_then(Value::as_str)
                        .unwrap_or(&stored.snapshot.state)
                        .to_string(),
                    owner_cutex_session_id: stored.owner_cutex_session_id.clone(),
                    to_runtime_agent_id: stored.to_runtime_agent_id.clone(),
                    snapshot: stored.snapshot,
                }))
            }
            Ok(true) => {}
        }
        let at_text = at.to_rfc3339();
        let (outcome, event) = self.mutate_checked_message(message_id, |store| {
            let stored = store
                .messages
                .get_mut(message_id)
                .context("agent-bus message disappeared before owner discard")?;
            match check(stored) {
                Ok(true) => {}
                // Raced with another discard / delivery: report it unchanged.
                Ok(false) | Err(_) => anyhow::bail!("agent-bus message changed during owner discard; retry"),
            }
            let previous_state = stored.snapshot.state.clone();
            let native = native_evidence(&stored.snapshot);
            let error = json!({
                "source": "human",
                "code": OWNER_DISCARD_CODE,
                "message": reason,
                "retryable": false,
                "details": {
                    "previousState": previous_state,
                    "previousError": stored.snapshot.error.clone(),
                    "semanticSha256": stored.snapshot.semantic_sha256.clone(),
                    "nativeSubmissionPresent": native,
                    "discardedAt": at_text,
                }
            });
            stored.snapshot.state = if native { "quarantined" } else { "discarded" }.into();
            if automatic_reservation(stored) {
                stored.owner_carry = None;
                stored.accepted_note_batch = None;
            }
            stored.snapshot.stale_release_authorized = false;
            stored.snapshot.error = Some(error.clone());
            stored.updated_at = at_text.clone();
            store.version = store.version.max(7);
            let event = failed_event(stored, &error, &at_text);
            Ok((
                OwnerDiscardOutcome {
                    changed: true,
                    previous_state,
                    owner_cutex_session_id: stored.owner_cutex_session_id.clone(),
                    to_runtime_agent_id: stored.to_runtime_agent_id.clone(),
                    snapshot: stored.snapshot.clone(),
                },
                event,
            ))
        })?;
        emit_both(event)?;
        Ok(Ok(outcome))
    }

    pub(crate) fn ordered_discarded_inputs(
        &self, session: &str, ids: &[String],
    ) -> anyhow::Result<Vec<String>> {
        if ids.is_empty() { return Ok(Vec::new()); }
        self.read_selected(Some(ids), |store| Ok(store.messages.values()
            .filter(|row| row.snapshot.to_cutex_session_id == session && is_owner_discarded(&row.snapshot))
            .map(|row| row.snapshot.message_id.clone()).collect()))
    }

    pub fn analyze_backlog(
        &self,
        owner_cutex_session_id: &str,
        stale_after_secs: u64,
        now_epoch_secs: u64,
    ) -> anyhow::Result<Vec<AgentBusBacklogAnalysis>> {
        self.read(|store| {
            let mut records = store
                .messages
                .values()
                .filter(|stored| stored.owner_cutex_session_id == owner_cutex_session_id)
                .filter(|stored| stored.snapshot.state != "delivered")
                .map(|stored| {
                    let canonical = stored.canonical_envelope.as_ref();
                    let created = canonical.map_or(0, |message| message.created_at_epoch_secs);
                    let age = (created > 0 && now_epoch_secs >= created)
                        .then(|| now_epoch_secs.saturating_sub(created));
                    let protected = canonical.is_some_and(|message| {
                        message.sender_kind.is_task_service_system()
                            || message.sender_kind.is_job_service_system()
                            || message.control_type.is_some()
                    });
                    let native = stored.snapshot.a2_submission_id.is_some()
                        || stored.snapshot.a4_receipt.is_some()
                        || stored.snapshot.external_input.is_some()
                        || stored.snapshot.external_input_receipt.is_some();
                    let mut reasons = Vec::new();
                    let classification = if stored.snapshot.state == "discarded" {
                        reasons.push("durable discard tombstone; never redriven".into());
                        "discarded"
                    } else if native {
                        reasons.push(
                            "native submission evidence exists; Cutex cannot honestly retract it"
                                .into(),
                        );
                        "not_retractable"
                    } else if protected {
                        reasons.push(
                            "task/job/control provenance is protected from stale auto-hold".into(),
                        );
                        "protected_control"
                    } else if stored.snapshot.state == "stale_held" {
                        reasons.push("held before native submission".into());
                        reasons.push("explicit release or discard is available".into());
                        "review_held"
                    } else if stored.snapshot.state == "pending"
                        && age.is_some_and(|value| value >= stale_after_secs)
                    {
                        reasons.push(format!(
                            "age meets stale threshold of {stale_after_secs} seconds"
                        ));
                        reasons.push("will be held instead of startup redrive".into());
                        "stale_pending"
                    } else if stored.snapshot.state == "pending" {
                        reasons.push("pending message is younger than the stale threshold".into());
                        "fresh_pending"
                    } else {
                        reasons.push(format!(
                            "terminal or exceptional state: {}",
                            stored.snapshot.state
                        ));
                        "inspect_terminal"
                    };
                    AgentBusBacklogAnalysis {
                        message_id: stored.snapshot.message_id.clone(),
                        state: stored.snapshot.state.clone(),
                        semantic_sha256: stored.snapshot.semantic_sha256.clone(),
                        created_at_epoch_secs: created,
                        age_secs: age,
                        sender_kind: canonical
                            .map(|message| message.sender_kind.sender_label().to_string())
                            .unwrap_or_else(|| "unknown".into()),
                        control_type: canonical.and_then(|message| message.control_type.clone()),
                        delivery_mode: stored.snapshot.delivery_mode.clone(),
                        native_submission_present: native,
                        protected_control: protected,
                        classification: classification.into(),
                        reasons,
                        content: stored.snapshot.content.clone(),
                    }
                })
                .collect::<Vec<_>>();
            records.sort_by_key(|record| (record.created_at_epoch_secs, record.message_id.clone()));
            Ok(records)
        })
    }

    pub fn semantic_sha256(&self, message_id: &str) -> anyhow::Result<Option<String>> {
        Ok(self
            .get(message_id)?
            .and_then(|stored| stored.snapshot.semantic_sha256))
    }

    pub fn suppress_native_delivery(
        &self,
        owner_cutex_session_id: &str,
        message_id: &str,
    ) -> anyhow::Result<bool> {
        self.read_selected(Some(&[message_id.to_owned()]), |store| {
            Self::native_suppressed(store, owner_cutex_session_id, message_id)
        })
    }

    /// Read all inputs to a single bridge stage from the same WAL snapshot.
    /// Suppression has precedence over missing canonical data, including for
    /// live-only discards. Re-read after acquiring the recipient lane.
    pub(crate) fn native_delivery(&self, owner: &str, id: &str) -> anyhow::Result<NativeDelivery> {
        self.read_selected(Some(&[id.to_owned()]), |store| {
            if Self::native_suppressed(store, owner, id)? {
                return Ok(NativeDelivery::Suppressed);
            }
            Ok(match store.messages.get(id) {
                None => NativeDelivery::Missing,
                Some(row) => NativeDelivery::Present(Box::new(NativeInputSource(row.clone()))),
            })
        })
    }

    fn native_suppressed(
        store: &AgentBusMessageStore,
        owner_cutex_session_id: &str,
        message_id: &str,
    ) -> anyhow::Result<bool> {
        if store.live_discards.contains_key(message_id) {return Ok(true);}
        let Some(stored) = store.messages.get(message_id) else {
            return Ok(false);
        };
        anyhow::ensure!(
            stored.snapshot.to_cutex_session_id == owner_cutex_session_id,
            "agent-bus message owner session changed"
        );
        // The owner discarded it (`cutex human bus-messages discard`):
        // ACK it wherever it is still queued, native evidence or not.
        if settlement_closed(stored) || is_owner_discarded(&stored.snapshot)
            || (stored.snapshot.state == "quarantined"
                && stored.snapshot.error.as_ref().is_some_and(|error| error["code"] == "grantRevoked")) {
            return Ok(true);
        }
        if matches!(stored.snapshot.state.as_str(), "failed" | "quarantined")
            && stored.canonical_envelope.as_ref().is_some_and(|message|
                crate::agent_bus::quota_notice::model_text(message, owner_cutex_session_id).is_ok())
        {
            return Ok(true);
        }
        let suppressed = matches!(stored.snapshot.state.as_str(), "stale_held" | "discarded");
        if suppressed {
            anyhow::ensure!(
                stored.snapshot.a2_submission_id.is_none()
                    && stored.snapshot.a4_receipt.is_none()
                    && stored.snapshot.external_input.is_none()
                    && stored.snapshot.external_input_receipt.is_none(),
                "suppressed message unexpectedly has native submission evidence"
            );
        }
        Ok(suppressed)
    }

    pub fn canonical_control_type(&self, message_id: &str) -> anyhow::Result<Option<String>> {
        let stored = self
            .get(message_id)?
            .context("canonical record disappeared")?;
        Ok(stored.canonical_envelope.and_then(|m| m.control_type))
    }

    pub fn canonical_message(&self, message_id: &str) -> anyhow::Result<AgentBusMessage> {
        self.get(message_id)?
            .and_then(|stored| stored.canonical_envelope)
            .context("canonical business message unavailable; explicit review required")
    }

    /// Agent Management start messages (create / replace first messages)
    /// still in this store, by delivery state; finished ones leave with the
    /// retention sweep.
    pub fn management_start_messages(&self) -> anyhow::Result<Vec<ManagementStartMessage>> {
        use crate::agent_management::{AGENT_MANAGEMENT_START_CONTROL_TYPE, AGENT_MANAGEMENT_SYSTEM_SENDER};
        self.read_matching(|db| super::hot_store::management_start_rows(db, AGENT_MANAGEMENT_SYSTEM_SENDER, AGENT_MANAGEMENT_START_CONTROL_TYPE), |store| {
            Ok(store
                .messages
                .iter()
                .filter_map(|(id, stored)| {
                    let canonical = stored.canonical_envelope.as_ref()?;
                    if canonical.from != AGENT_MANAGEMENT_SYSTEM_SENDER
                        || canonical.control_type.as_deref() != Some(AGENT_MANAGEMENT_START_CONTROL_TYPE)
                    {
                        return None;
                    }
                    Some(ManagementStartMessage {
                        message_id: id.clone(),
                        external_message_id: canonical.external_message_id.clone()?,
                        to_cutex_session_id: stored.snapshot.to_cutex_session_id.clone(),
                        state: stored.snapshot.state.clone(),
                        error: stored.snapshot.error.clone(),
                        native_submission_present: stored.snapshot.may_have_reached_runtime(),
                    })
                })
                .collect())
        })
    }

    pub fn snapshot_by_message_id(
        &self,
        message_id: &str,
    ) -> anyhow::Result<Option<AgentBusMessageSnapshot>> {
        Ok(self.get(message_id)?.map(|stored| stored.snapshot))
    }

    /// Coherent, bounded, owned snapshot + retained exact collector evidence.
    /// No runtime/session query, close-policy fence, outbox or business write.
    /// Only verified existing SQLite is read: no legacy migration on this path.
    pub fn receipt_read_inputs(
        &self,
        message_ids: &[String],
    ) -> anyhow::Result<crate::asks::receipt_uncertainty::read_views::ReceiptReadContext> {
        use crate::asks::receipt_uncertainty::{read_context::MAX_CONTEXT_MESSAGES,
            read_views::{ReceiptReadContext, ReceiptReadInput}};
        let ids: std::collections::BTreeSet<_> = message_ids.iter().take(MAX_CONTEXT_MESSAGES).collect();
        let database = self.root.join(super::hot_store::DATABASE_FILE);
        if ids.is_empty() || !database.is_file() {return Ok(ReceiptReadContext::new());}
        let _process = self.process_lock.lock().map_err(|_|anyhow::anyhow!("agent-bus process lock poisoned"))?;
        let lock = match OpenOptions::new().read(true).open(self.root.join(AGENT_BUS_LOCK_FILE)) {
            Ok(lock) => lock,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(ReceiptReadContext::new()),
            Err(error) => return Err(error.into()),
        };
        lock.lock_shared()?;
        let requested = ids.iter().map(|id| (*id).clone()).collect::<Vec<_>>();
        let Some(store) = self.selected_store(Some(&requested))? else {
            return Ok(ReceiptReadContext::new());
        };
        Ok(ids.into_iter().filter_map(|id|store.messages.get(id).map(|stored| {
            let terminal = stored.settlement.as_ref().or(stored.observed_settlement.as_ref())
                .filter(|record|validate_settlement_record(stored, record).is_ok())
                .and_then(|record|record.evidence.clone());
            (id.clone(), ReceiptReadInput {snapshot:stored.snapshot.clone(), terminal,
                observer:None,status_unavailable:false})
        })).collect())
    }

    /// Reconcile a provider outbox after an uncertain bus-send response. Match
    /// the exact trusted control namespace as well as the external id; never
    /// infer identity from titles, recipient names, or body equality.
    pub fn snapshot_by_external_message_id(&self, external_id:&str, control_type:&str)->anyhow::Result<Option<AgentBusMessageSnapshot>>{
        self.read(|store|{
            let mut matches=store.messages.values().filter(|stored|stored.canonical_envelope.as_ref().is_some_and(|message|
                message.external_message_id.as_deref()==Some(external_id) && message.control_type.as_deref()==Some(control_type)
                    && message.from==crate::agent_management::AGENT_MANAGEMENT_SYSTEM_SENDER));
            let result=matches.next().map(|stored|stored.snapshot.clone());
            anyhow::ensure!(matches.next().is_none(),"provider external message identity is ambiguous");Ok(result)
        })
    }

    pub(crate) fn peer_tell_by_external_id(
        &self, external_id: &str, peer: &str, sender: &str, recipient: &str,
    ) -> anyhow::Result<Option<AgentBusMessageSnapshot>> {
        self.read(|store| {
            let mut matches = store.messages.values().filter(|stored| {
                stored.snapshot.to_cutex_session_id == recipient
                    && stored.canonical_envelope.as_ref().is_some_and(|message|
                        message.external_message_id.as_deref() == Some(external_id)
                        && crate::agent_bus::peer_tell::is_peer_tell(message)
                        && crate::agent_bus::peer_tell::validated_facts(message).is_ok_and(|facts|
                            facts.peer_id == peer && facts.sender_id == sender))
            });
            let result = matches.next().map(|stored| stored.snapshot.clone());
            anyhow::ensure!(matches.next().is_none(), "peer tell external identity is ambiguous");
            Ok(result)
        })
    }

    pub fn record_failed(
        &self,
        owner_cutex_session_id: &str,
        message_id: &str,
        error: Value,
        failed_at: DateTime<Utc>,
    ) -> anyhow::Result<bool> {
        // Both streams get the event (recipient and sender), whichever
        // side reports the failure.
        let _ = owner_cutex_session_id;
        if self.get(message_id)?.is_none() {
            return Ok(false);
        }
        let event = self.mutate_message(message_id, |store| {
            let stored = store.messages.get_mut(message_id).with_context(|| {
                format!("agent-bus v2 message state disappeared for {message_id}")
            })?;
            stored.snapshot.state = "failed".to_string();
            stored.snapshot.error = Some(error.clone());
            stored.updated_at = failed_at.to_rfc3339();
            Ok(failed_event(stored, &error, &failed_at.to_rfc3339()))
        })?;
        emit_both(event)?;
        Ok(true)
    }

    /// Stop a passive operation notice only while no runtime handoff exists.
    pub fn cancel_unfrozen_operation_notice(&self, message_id: &str, reason: &str) -> anyhow::Result<bool> {
        self.cancel_unfrozen_notice(
            message_id, crate::agent_bus::operation_notices::is_notice,
            json!({"code":"operation_notice_ineligible","reason":reason,"retryable":false}),
        )
    }

    pub(crate) fn cancel_unfrozen_expired_quota_notice(&self, message_id: &str) -> anyhow::Result<bool> {
        self.cancel_unfrozen_notice(
            message_id, crate::agent_bus::quota_notice::is_notice,
            json!({"code":"expiredDuringMaintenance","retryable":false}),
        )
    }

    fn cancel_unfrozen_notice(
        &self, message_id: &str, matches_notice: fn(&AgentBusMessage) -> bool, error: Value,
    ) -> anyhow::Result<bool> {
        let event = self.mutate_message(message_id, |store| {
            let Some(stored) = store.messages.get_mut(message_id) else { return Ok(None); };
            let row = &mut stored.snapshot;
            if row.state != "pending" || row.external_input.is_some() || row.a2_submission_id.is_some()
                || !stored.canonical_envelope.as_ref().is_some_and(matches_notice) {
                return Ok(None);
            }
            let at = Utc::now().to_rfc3339();
            row.state = "failed".into();
            row.error = Some(error.clone());
            stored.updated_at.clone_from(&at);
            Ok(Some(failed_event(stored, &error, &at)))
        })?;
        let Some(event) = event else { return Ok(false); };
        emit_both(event)?;
        Ok(true)
    }

    /// Only unresolved native deliveries need recovery polling. Avoid cloning
    /// and JSON-serializing the owner's completed message history each tick.
    pub fn pending_native_envelopes(
        &self,
        cutex_session_id: &str,
    ) -> anyhow::Result<Vec<crate::app_server::external_input::Envelope>> {
        Ok(self.native_receipt_scan(cutex_session_id)?.envelopes)
    }

    /// Missed audit events need one current-turn read on the existing receipt
    /// recovery cadence, only while a native message has no timeline fact.
    pub fn native_timeline_pending(&self, owner: &str) -> anyhow::Result<bool> {
        Ok(self.native_receipt_scan(owner)?.timeline_pending)
    }

    /// Recover audit items from a read of the authenticated current turn. The
    /// caller fences the runtime before/after IO; each source write rechecks
    /// the original native identity. Older envelope generations are valid in
    /// the same retained thread, but a different thread is never evidence.
    pub fn input_ledger_native_turn(&self, owner: &str, thread: &str, turn: &Value) -> anyhow::Result<()> {
        if turn["status"] != "inProgress" { return Ok(()); }
        let (Some(turn_id), Some(items)) = (turn["id"].as_str(), turn["items"].as_array()) else { return Ok(()); };
        for item in items {
            if item["type"] != "functionCallOutput" || item["name"] != "external_event" { continue; }
            let Some(native_id) = item["id"].as_str() else { continue; };
            let Some(source) = self.source_id_for_native(owner, native_id)? else { continue; };
            let Some(snapshot) = self.snapshot_by_message_id(&source)? else { continue; };
            if snapshot.external_input.as_ref().is_some_and(|envelope|
                envelope.owner_id == owner && envelope.thread_id == thread && envelope.message.id == native_id) {
                self.input_ledger_native_attempt_item_bound(owner, &source, native_id, thread, turn_id)?;
            }
        }
        Ok(())
    }

    pub fn snapshot(&self, cutex_session_id: &str) -> anyhow::Result<Vec<Value>> {
        self.read_matching(
            |db| super::hot_store::bus_history_rows(db, Some(cutex_session_id), None),
            |store| history::full_received(store, cutex_session_id),
        )
    }

    pub fn migrate_legacy_v1(&self) -> anyhow::Result<()> {
        // Import/quarantine once, without retaining a decoded copy of every
        // historical message in either process merely to warm the repository.
        self.with_lock(|path| self.prepare_keyed_store(path))
    }

    /// Remove candidate-specific quiet messages before booting an older
    /// Agent Bus. This transaction never claims to withdraw a native input.
    /// All writers and runtime observers for this home must already be stopped.
    pub fn cleanup_artifact_notices_for_rollback(&self) -> anyhow::Result<usize> {
        use crate::artifacts::version_notices::{is_notice, model_text};
        self.update_keyed_with(
            || {
                let ids = self.matching_store(super::hot_store::bus_state_rows)?
                    .into_iter().flat_map(|store| store.messages)
                    .filter(|(_, row)| row.canonical_envelope.as_ref().is_some_and(is_notice))
                    .map(|(id, _)| id).collect();
                Ok((DirtyRows::Messages(ids), ()))
            },
            None,
            |store, ()| {
                for (id, row) in &store.messages {
                    model_text(row.canonical_envelope.as_ref().context("artifact notice envelope missing")?,
                        &row.owner_cutex_session_id)?;
                    anyhow::ensure!(matches!(row.snapshot.state.as_str(), "pending" | "stale_held")
                        && !row.snapshot.may_have_reached_runtime() && row.native_timeline.is_none()
                        && row.snapshot.external_input_last_observed.is_none() && row.owner_carry.is_none()
                        && row.accepted_note_batch.is_none() && row.snapshot.local_inbox_receipt.is_none(),
                        "artifact notice {id} has runtime evidence; settle it on the current release before rollback");
                }
                let removed = store.messages.len();
                store.messages.clear();
                Ok((removed, removed > 0))
            },
        )
    }

    /// Offline rollback export for a release that still reads the JSON file.
    /// The caller must stop all cutex processes sharing this home first.
    pub(crate) fn verify_legacy_export(&self) -> anyhow::Result<bool> {
        Self::validate_settlement_rollback_read_only(&self.root)?;
        let Some(loaded) = super::hot_store::verified_rows(
            &bus_database_path(&self.root.join(AGENT_BUS_STATE_FILE)),
            "agent_bus",
        )? else {
            return Ok(false);
        };
        bus_store_from_rows(&loaded.rows)?;
        Ok(true)
    }

    /// Offline rollback export for a release that still reads the JSON file.
    /// The caller must stop all cutex processes sharing this home first.
    pub fn export_legacy_json(&self) -> anyhow::Result<bool> {
        Self::validate_settlement_rollback_read_only(&self.root)?;
        self.with_lock(|path| {
            let Some(loaded) = super::hot_store::verified_rows(&bus_database_path(path), "agent_bus")? else {
                return Ok(false);
            };
            let store = bus_store_from_rows(&loaded.rows)?;
            let already_equal = if path.exists() {
                if let Ok(existing) = load_store(path) {
                    serde_json::to_value(&existing)? == serde_json::to_value(&store)?
                } else {
                    false
                }
            } else {
                false
            };
            if !already_equal {
                crate::config::atomic::write_private_pretty_json_atomic(
                    path,
                    &store,
                    "agent-bus rollback export",
                )?;
            }
            let checked = load_store(path)?;
            anyhow::ensure!(
                serde_json::to_value(&checked)? == serde_json::to_value(&store)?,
                "agent-bus rollback export verification failed"
            );
            super::hot_store::handoff_to_legacy(
                &bus_database_path(path),
                "agent_bus",
                loaded.generation,
            )?;
            Ok(true)
        })
    }

    /// Finished messages (delivered, inbox_accepted, quarantined, discarded,
    /// failed) last changed before `cutoff`, without a presentation still
    /// due: the retention sweep archives, then [`Self::remove_finished`]s them.
    pub fn finished_before(&self, cutoff: chrono::DateTime<chrono::Utc>) -> anyhow::Result<Vec<FinishedAgentBusMessage>> {
        self.read_matching(|db| super::hot_store::finished_message_rows(db, cutoff), |store| {
            Ok(store
                .messages
                .values()
                .filter_map(|stored| finished(stored, cutoff))
                .collect())
        })
    }

    /// Remove finished messages (checked again under the lock). Returns how
    /// many were removed.
    pub fn remove_finished(&self, ids: &[String], cutoff: chrono::DateTime<chrono::Utc>) -> anyhow::Result<usize> {
        if ids.is_empty() {
            return Ok(0);
        }
        self.mutate_messages(ids, |store| {
            let before = store.messages.len();
            store
                .messages
                .retain(|id, stored| !(ids.contains(id) && finished(stored, cutoff).is_some()));
            Ok(before - store.messages.len())
        })
    }

    // Version, selected rows and observations belong to one read-only snapshot.
    fn selected_store(
        &self,
        ids: Option<&[String]>,
    ) -> anyhow::Result<Option<AgentBusMessageStore>> {
        self.matching_store(|db| {
            let rows = match ids {
                None => super::hot_store::bus_state_rows(db)?,
                Some(ids) => {
                    let mut rows = super::hot_store::Rows::new();
                    for id in ids {
                        if let Some(bytes)=super::hot_store::verified_row(db,"agent_bus","live-discard",id)? {rows.insert(("live-discard".into(),id.clone()),bytes);}
                        if let Some(bytes) =
                            super::hot_store::verified_row(db, "agent_bus", "message", id)?
                        {
                            rows.insert(("message".into(), id.clone()), bytes);
                        }
                    }
                    rows
                }
            };
            Ok(rows)
        })
    }

    fn matching_store(&self, select: impl FnOnce(&rusqlite::Connection) -> anyhow::Result<super::hot_store::Rows>) -> anyhow::Result<Option<AgentBusMessageStore>> {
        let database = self.database_path();
        super::hot_store::verified_snapshot(&database, "agent_bus", |db, _| {
            Self::decode_matching_store(db, select(db)?)
        })
    }

    fn decode_matching_store(db: &rusqlite::Connection, rows: super::hot_store::Rows) -> anyhow::Result<AgentBusMessageStore> {
        let mut store = Self::decode_business_rows(db, rows)?;
        store.observation_unavailable = !settlement_state::observe_selected(db, &mut store.messages);
        Ok(store)
    }

    fn decode_business_rows(db: &rusqlite::Connection, mut rows: super::hot_store::Rows) -> anyhow::Result<AgentBusMessageStore> {
        if let Some(version) = super::hot_store::verified_row(db, "agent_bus", "state", "version")? {
            rows.insert(("state".into(), "version".into()), version);
        }
        bus_store_from_rows(&rows)
    }

    pub(super) fn database_path(&self) -> PathBuf {
        self.root.join(super::hot_store::DATABASE_FILE)
    }

    fn read_matching<T>(&self, select: impl FnOnce(&rusqlite::Connection) -> anyhow::Result<super::hot_store::Rows>, action: impl FnOnce(&AgentBusMessageStore) -> anyhow::Result<T>) -> anyhow::Result<T> {
        if let Some(store) = self.matching_store(select)? {return action(&store);}
        // The original legacy/unverified path keeps its migration behavior.
        self.read(action)
    }

    fn read_selected<T>(
        &self,
        ids: Option<&[String]>,
        action: impl FnOnce(&AgentBusMessageStore) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        if let Some(store) = self.selected_store(ids)? {
            return action(&store);
        }
        // Preserve legacy-only and unverified-store behavior; diagnostics
        // cannot migrate or repair either store.
        self.read(action)
    }

    fn get(&self, message_id: &str) -> anyhow::Result<Option<StoredAgentBusMessage>> {
        self.read_selected(Some(&[message_id.to_owned()]), |store| {
            Ok(store.messages.get(message_id).cloned())
        })
    }

    fn prepare_keyed_store(&self, path: &Path) -> anyhow::Result<()> {
        let database = bus_database_path(path);
        super::hot_store::prepare(&database)?;
        if super::hot_store::generation(&database, "agent_bus")?.is_none()
            && (path.exists() || super::hot_store::has_store(&database, "agent_bus")?)
        {
            super::hot_store::load_or_migrate(
                &database,
                "agent_bus",
                path,
                decode_legacy_bus_store,
                |rows| bus_store_from_rows(rows).map(|_| ()),
            )?;
        }
        Ok(())
    }

    fn load_dirty_store(
        &self,
        path: &Path,
        dirty: &DirtyRows,
        request: Option<&str>,
    ) -> anyhow::Result<(AgentBusMessageStore, u64)> {
        use super::hot_store::bus_changes;
        self.prepare_keyed_store(path)?;
        let db = bus_changes::open(&bus_database_path(path))?;
        db.read(|tx| {
            let position = bus_changes::position(tx, &db, "agent_bus")?;
            let mut keys = vec![("state".into(), "version".into())];
            match dirty {
                DirtyRows::Messages(ids) => {
                    keys.extend(ids.iter().cloned().map(|id| ("live-discard".into(), id)));
                    keys.extend(ids.iter().cloned().map(|id| ("message".into(), id)))
                }
                DirtyRows::Recovery { action, message } => {
                    keys.push(("recovery".into(), action.clone()));
                    keys.push(("message".into(), message.clone()));
                }
                DirtyRows::All => anyhow::bail!("whole-store action is not a keyed write"),
            }
            if let Some(request) = request {
                keys.extend(
                    super::hot_store::close_request_keys(tx.sql(), request)?
                        .into_iter()
                        .map(|id| ("message".into(), id)),
                );
            }
            keys.sort();
            keys.dedup();
            let rows = bus_changes::keyed_rows(tx.sql(), "agent_bus", keys)?;
            let mut store = bus_store_from_rows(&rows)?;
            store.observation_unavailable =
                !settlement_state::observe_selected(tx.sql(), &mut store.messages);
            Ok((store, position.generation.unwrap_or(0)))
        })
    }

    fn update_keyed<T>(
        &self,
        dirty: DirtyRows,
        request: Option<&str>,
        action: impl FnOnce(&mut AgentBusMessageStore) -> anyhow::Result<(T, bool)>,
    ) -> anyhow::Result<T> {
        self.update_keyed_with(|| Ok((dirty, ())), request, |store, ()| action(store))
    }

    fn update_keyed_with<T, Selection>(
        &self,
        select: impl FnOnce() -> anyhow::Result<(DirtyRows, Selection)>,
        request: Option<&str>,
        action: impl FnOnce(&mut AgentBusMessageStore, Selection) -> anyhow::Result<(T, bool)>,
    ) -> anyhow::Result<T> {
        self.update_keyed_guarded(select, request, action, None::<fn() -> anyhow::Result<()>>)
    }

    fn update_keyed_guarded<T, Selection, G>(
        &self,
        select: impl FnOnce() -> anyhow::Result<(DirtyRows, Selection)>,
        request: Option<&str>,
        action: impl FnOnce(&mut AgentBusMessageStore, Selection) -> anyhow::Result<(T, bool)>,
        guard: Option<impl FnOnce() -> anyhow::Result<G>>,
    ) -> anyhow::Result<T> {
        let mut ledger_changes = Vec::new();
        let mut index_failure = None;
        let result = self.with_lock(|path| {
            let (dirty, selected) = select()?;
            let (mut store, generation) = self.load_dirty_store(path, &dirty, request)?;
            let tracked = match &dirty {
                DirtyRows::Messages(ids) if super::input_ledger_bus::active() => {
                    Some(ledger_facts_of(&store, ids.clone()))
                }
                _ => None,
            };
            let old_projection = admission_projections(&store);
            let before = dirty_rows(&store, &dirty)?;
            let (result, changed) = action(&mut store, selected)?;
            if !changed {
                if let Some(check) = guard { drop(check()?); }
                return Ok(result);
            }
            let changes = bus_changes(&store, dirty, before)?;
            if changes.is_empty() {
                if let Some(check) = guard { drop(check()?); }
                return Ok(result);
            }
            let database = bus_database_path(path);
            // Resolve a poisoned index mutex before committing business rows.
            let mut index = self
                .admission_index
                .lock()
                .map_err(|_| anyhow::anyhow!("agent-bus admission index lock poisoned"))?;
            if guard.is_some() {
                // load_dirty_store already prepared this database.
                super::hot_store::bus_changes::commit_guarded(
                    &database, "agent_bus", generation, changes, guard,
                )?;
            } else {
                super::hot_store::commit(&database, "agent_bus", generation, changes)?;
            }
            if let Some(before) = tracked {
                ledger_changes = ledger_changes_of(&store, before);
            }
            if index.is_some() {
                if let Err(error) = refresh_index(&database, &mut index) {
                    *index = None;
                    notify_projection_changes(&old_projection, &admission_projections(&store));
                    index_failure = Some(error);
                }
            } else {
                // A writer that never serves admission needs no history cache.
                notify_projection_changes(&old_projection, &admission_projections(&store));
            }
            Ok(result)
        });
        // The commit stands even if unlocking subsequently failed. Callers
        // can still hold delivery/session fences, so defer formatting and I/O.
        if let Some(error) = index_failure {
            COMMITTED_INDEX_FAILURES.fetch_add(1, Ordering::Relaxed);
            crate::platform::lock_accounting::async_report(
                "committed bus write; admission projection will resync:",
                move || format!("{error:#}"),
            );
        }
        if result.is_ok() && !ledger_changes.is_empty() {
            super::input_ledger_bus::apply_changes(ledger_changes);
        }
        result
    }

    fn mutate<T>(
        &self,
        action: impl FnOnce(&mut AgentBusMessageStore) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        self.update_inner(DirtyRows::All, false, |store| action(store).map(|result| (result, true)))
    }

    fn mutate_message<T>(
        &self,
        message_id: &str,
        action: impl FnOnce(&mut AgentBusMessageStore) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        self.update_inner(DirtyRows::Messages(vec![message_id.to_string()]), false, |store| {
            action(store).map(|result| (result, true))
        })
    }

    fn mutate_messages<T>(
        &self,
        message_ids: &[String],
        action: impl FnOnce(&mut AgentBusMessageStore) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        self.update_inner(DirtyRows::Messages(message_ids.to_vec()), false, |store| {
            action(store).map(|result| (result, true))
        })
    }

    fn mutate_checked_message<T>(
        &self,
        message_id: &str,
        action: impl FnOnce(&mut AgentBusMessageStore) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        self.update_inner(DirtyRows::Messages(vec![message_id.to_string()]), true, |store| {
            action(store).map(|result| (result, true))
        })
    }

    /// Runs `action` on the cached store itself (taken out of the cache, not
    /// copied: a deep copy of the 46 MB state per call cost CPU and heap on
    /// Linux host, 2026-10-09). `action` returns whether it may have changed the
    /// state; only then is it serialized, and only a changed serialization is
    /// written. A failed `action` drops the (possibly half-changed) store; the
    /// next access parses the file again.
    fn update<T>(
        &self,
        action: impl FnOnce(&mut AgentBusMessageStore) -> anyhow::Result<(T, bool)>,
    ) -> anyhow::Result<T> {
        self.update_inner(DirtyRows::All, false, action)
    }

    fn update_message<T>(
        &self,
        message_id: &str,
        action: impl FnOnce(&mut AgentBusMessageStore) -> anyhow::Result<(T, bool)>,
    ) -> anyhow::Result<T> {
        self.update_inner(DirtyRows::Messages(vec![message_id.to_string()]), false, action)
    }

    /// `unchanged_on_error`: the action never changes the store before it
    /// fails, so a failed action's store goes back into the cache.
    fn update_inner<T>(
        &self,
        dirty: DirtyRows,
        unchanged_on_error: bool,
        action: impl FnOnce(&mut AgentBusMessageStore) -> anyhow::Result<(T, bool)>,
    ) -> anyhow::Result<T> {
        if !matches!(dirty, DirtyRows::All) { return self.update_keyed(dirty, None, action); }
        // 054 §2.9: the ledger follows committed message writes, after the lock.
        let tracked = match &dirty {
            DirtyRows::Messages(ids) if super::input_ledger_bus::active() => Some(ids.clone()),
            _ => None,
        };
        let mut ledger_changes = Vec::new();
        let result = self.with_lock(|path| {
            let mut cache = self
                .cache
                .lock()
                .map_err(|_| anyhow::anyhow!("management v2 agent-bus cache lock was poisoned"))?;
            let (mut store, generation, exists) = take_store(&mut cache, path)?;
            let ledger_before = tracked.map(|ids| ledger_facts_of(&store, ids));
            let before = dirty_rows(&store, &dirty)?;
            let unchanged = |cache: &mut Option<CachedStore>, store: AgentBusMessageStore| {
                if exists {
                    *cache = Some(CachedStore { generation, store, position: None });
                }
            };
            let (result, changed) = match action(&mut store) {
                Ok(outcome) => outcome,
                Err(error) => {
                    if unchanged_on_error {
                        unchanged(&mut cache, store);
                    }
                    return Err(error);
                }
            };
            if !changed {
                unchanged(&mut cache, store);
                return Ok(result);
            }
            let database = bus_database_path(path);
            let changes = bus_changes(&store, dirty, before)?;
            if changes.is_empty() {
                unchanged(&mut cache, store);
                return Ok(result);
            }
            let next = super::hot_store::commit(&database, "agent_bus", generation, changes)?;
            if let Some(before) = ledger_before {
                ledger_changes = ledger_changes_of(&store, before);
            }
            let mut index = self.admission_index.lock().map_err(|_| anyhow::anyhow!("agent-bus admission index lock poisoned"))?;
            let mut refreshed = AdmissionIndex::new(&store, Some(next));
            let db = super::hot_store::bus_changes::open(&database)?;
            db.read(|tx| {
                refreshed.position = Some(super::hot_store::bus_changes::position(tx, &db, "agent_bus")?);
                refreshed.observation_position = super::hot_store::bus_changes::position(tx, &db, settlement_state::EVIDENCE_STORE).ok();
                Ok(())
            })?;
            refreshed.db = Some(db);
            refreshed.notify_changes(index.as_ref());
            *index = Some(refreshed);
            *cache = Some(CachedStore { generation: next, store, position: None });
            Ok(result)
        });
        if result.is_ok() && !ledger_changes.is_empty() {
            super::input_ledger_bus::apply_changes(ledger_changes);
        }
        result
    }

    fn read<T>(
        &self,
        action: impl FnOnce(&AgentBusMessageStore) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        if self.read_only {
            let _process = self.process_lock.lock()
                .map_err(|_| anyhow::anyhow!("agent-bus read cache lock poisoned"))?;
            // Open an existing lock only. An absent store is an empty view;
            // neither it nor a legacy-only store needs a migration to be read.
            let lock = match OpenOptions::new().read(true).open(self.root.join(AGENT_BUS_LOCK_FILE)) {
                Ok(lock) => { lock.lock_shared()?; Some(lock) },
                Err(error) if error.kind() == io::ErrorKind::NotFound => None,
                Err(error) => return Err(error.into()),
            };
            let database = self.root.join(super::hot_store::DATABASE_FILE);
            let mut cache = match super::hot_store::verified_rows(&database, "agent_bus")? {
                Some(rows) => CachedStore { generation: rows.generation, store: bus_store_from_rows(&rows.rows)?, position: None },
                None => {
                    anyhow::ensure!(!super::hot_store::has_store(&database, "agent_bus")?,
                        "agent-bus store is unverified; diagnostics will not repair it");
                    CachedStore { generation: 0, store: load_store(&self.root.join(AGENT_BUS_STATE_FILE))?, position: None }
                },
            };
            settlement_state::refresh_observations(&mut cache, &database)?;
            let result = action(&cache.store);
            if let Some(lock) = lock { lock.unlock()?; }
            return result;
        }
        self.with_lock(|path| {
            let mut cache = self
                .cache
                .lock()
                .map_err(|_| anyhow::anyhow!("management v2 agent-bus cache lock was poisoned"))?;
            let (store, _) = fresh_store(&mut cache, path)?;
            action(&store)
        })
    }

    fn with_lock<T>(&self, action: impl FnOnce(&Path) -> anyhow::Result<T>) -> anyhow::Result<T> {
        anyhow::ensure!(!self.read_only, "read-only agent-bus view cannot write");
        let mut detail = InputStep::BusProcessWait.enter();
        let _process_guard = self
            .process_lock
            .lock()
            .map_err(|_| anyhow::anyhow!("management v2 agent-bus lock was poisoned"))?;
        detail.next(InputStep::BusFileWait);
        let lock_file = open_private_lock(&self.root.join(AGENT_BUS_LOCK_FILE))?;
        lock_file.lock()?;
        #[cfg(test)] let bus_lock_started = std::time::Instant::now();
        detail.next(InputStep::BusAction);
        let result = action(&self.root.join(AGENT_BUS_STATE_FILE));
        let unlock = lock_file.unlock();
        #[cfg(test)] write_tests::note_lock(bus_lock_started.elapsed());
        if result.is_ok() {
            unlock?;
        }
        result
    }
}

/// Agent messaging v2 fields of an agent message event / snapshot entry:
/// `body, deliveryKind, sender, recipient` and the sender-fact flags.
pub fn agent_fields(
    delivery_mode: &str,
    body: &str,
    from: Option<&str>,
    to: &str,
    meta: Option<&AgentBusMessageMeta>,
) -> serde_json::Map<String, Value> {
    let party = |stored: Option<&AgentParty>, id: &str| {
        stored
            .filter(|party| party.id == id)
            .cloned()
            .unwrap_or_else(|| AgentParty { id: id.to_string(), name: None, runtime: None })
    };
    let mut fields = serde_json::Map::new();
    fields.insert("body".into(), json!(body));
    fields.insert(
        "deliveryKind".into(),
        json!(crate::agent_bus::delivery::delivery_kind_of_label(delivery_mode)),
    );
    if let Some(from) = from {
        fields.insert("sender".into(), json!(party(meta.and_then(|m| m.sender.as_ref()), from)));
    }
    fields.insert("recipient".into(), json!(party(meta.and_then(|m| m.recipient.as_ref()), to)));
    if let Some(facts) = meta.map(|m| &m.facts) {
        if facts.narrower_capabilities {
            fields.insert("narrowerCapabilities".into(), json!(true));
        }
        if facts.reply_only {
            fields.insert("replyOnly".into(), json!(true));
        }
        if facts.wake_downgraded {
            fields.insert("wakeDowngraded".into(), json!(true));
        }
        if let Some(turn) = &facts.sender_turn_id {
            fields.insert("senderTurnId".into(), json!(turn));
        }
    }
    fields
}

/// What the owner's queue shows of a turn-starting bus message
/// (`admission-ridealong-detail`): never more than the first line.
#[derive(Debug, PartialEq)]
struct RidealongDetail {
    kind: &'static str,
    label: String,
    from: Option<String>,
    from_host: Option<String>,
    from_peer_instance_id: Option<String>,
    /// The sending agent's session, only when it is a session of this host.
    from_cutex_session_id: Option<String>,
    preview: Option<String>,
    ask_id: Option<String>,
}

/// Whether a sender session id names an agent session of this host
/// (`from_cutex_session_id` is never another host's session).
fn local_sender(store: Option<&crate::session::model::CutexSessionStore>) -> impl Fn(&str) -> bool + '_ {
    let host = crate::platform::host::current_host_name();
    move |id: &str| {
        store.and_then(|store| store.sessions.get(id))
            .is_some_and(|record| crate::runtime::lifecycle::cutex_session_host_is_local(&record.host_id, &host))
    }
}

fn ridealong_detail(
    stored: &StoredAgentBusMessage,
    message: &AgentBusMessage,
    asks: &crate::asks::store::AskState,
    is_local_session: &dyn Fn(&str) -> bool,
) -> RidealongDetail {
    // The agent sender's own session (peer tells and alarms never get one).
    let sender_session = || message.from_cutex_session_id.as_deref().map(str::trim)
        .filter(|id| !id.is_empty() && message.sender_kind.is_agent() && is_local_session(id)).map(str::to_string);
    use super::admission::ridealong_preview;
    let display_source = || message.display_source.as_deref().map(str::trim).filter(|name| !name.is_empty())
        .map(str::to_string);
    if crate::agent_bus::delivery::is_alarm(message) {
        if let Some(notice) = stored.notice.as_ref().filter(|n| {
            n["code"] == crate::personal_assistants::crosshost_notice::EVENT_TYPE
        }) {
            let preview = notice["body"].as_str().and_then(ridealong_preview);
            return RidealongDetail {
                kind: "bus", label: preview.clone().unwrap_or_else(|| "Personal Assistant notice".into()),
                from: None, from_host: None, from_peer_instance_id: None, from_cutex_session_id: None, preview, ask_id: None,
            };
        }
        // A legacy alarm envelope carries the old `[message from …] ` prefix.
        let legacy = format!("[message from {}] ", crate::agent_bus::alarms::ALARM_SYSTEM_SENDER);
        let preview = ridealong_preview(message.content.strip_prefix(&legacy).unwrap_or(&message.content));
        return RidealongDetail {
            kind: "alarm", label: preview.clone().unwrap_or_else(|| "Alarm".into()),
            from: None, from_host: None, from_peer_instance_id: None, from_cutex_session_id: None, preview, ask_id: None,
        };
    }
    if crate::agent_bus::peer_tell::is_peer_tell(message) {
        let facts = message.control_payload.clone()
            .and_then(|value| serde_json::from_value::<crate::agent_bus::peer_tell::PeerTellFacts>(value).ok());
        let preview = ridealong_preview(&message.content);
        return RidealongDetail {
            kind: "tell", label: preview.clone().unwrap_or_else(|| "Peer message".into()),
            from: Some(facts.as_ref().map(|facts| facts.sender_label()).unwrap_or_else(|| message.from.clone())),
            from_host: facts.as_ref().map(|facts| crate::peers::wire::sanitize_name(&facts.host)),
            from_peer_instance_id: facts.map(|facts| facts.peer_id).filter(|id| crate::peers::valid_id(id)),
            from_cutex_session_id: None, preview, ask_id: None,
        };
    }
    // The sending agent's display name (agent messaging v2 meta), else the
    // canonical sender id.
    let sender_name = || stored.meta.as_ref().and_then(|meta| meta.sender.as_ref())
        .filter(|party| Some(party.id.as_str()) == message.from_cutex_session_id.as_deref())
        .and_then(|party| party.name.as_deref()).map(str::trim).filter(|name| !name.is_empty())
        .map(str::to_string);
    let canonical_from = || Some(message.from.trim()).filter(|from| !from.is_empty()).map(str::to_string);
    if message.sender_kind.is_agent() && message.control_type.is_none() {
        let from = sender_name().or_else(canonical_from);
        let preview = ridealong_preview(&message.content);
        return RidealongDetail {
            kind: "tell", label: preview.clone().unwrap_or_else(|| "Agent message".into()),
            from, from_host: None, from_peer_instance_id: None, from_cutex_session_id: sender_session(), preview, ask_id: None,
        };
    }
    let control = message.control_type.as_deref();
    if control == Some(crate::agent_bus::job_completion::SCHEMA_V2) {
        let projection = crate::agent_bus::job_completion::FrozenProjection::from_message(message).ok();
        let (label, ask_id) = match &projection {
            Some(projection) => {
                let request = &projection.request;
                let status = serde_json::to_value(&request.terminal_status).ok()
                    .and_then(|value| value.as_str().map(str::to_string)).unwrap_or_else(|| "finished".into());
                let code = request.facts.exit_code.map(|code| format!(" (exit {code})")).unwrap_or_default();
                let job = crate::management::v2::summary::preview_text(&request.job_id, 40).unwrap_or_default();
                let ask_id = asks.asks.values().find(|ask| ask.remote.is_none() && ask.job(&request.job_id).is_some())
                    .map(|ask| ask.ask_id.clone());
                (format!("Job {job} {status}{code}"), ask_id)
            }
            None => ("Job finished".into(), None),
        };
        return RidealongDetail {
            kind: "bus", preview: Some(label.clone()), label,
            from: display_source().or_else(|| Some("Cutex Job Service".into())), from_host: None, from_peer_instance_id: None,
            from_cutex_session_id: None, ask_id,
        };
    }
    let (label, body_preview) = match control {
        Some(crate::agent_bus::model::JOB_SERVICE_COMPLETION_SCHEMA) => ("Job finished", false),
        Some(crate::agent_management::AGENT_MANAGEMENT_START_CONTROL_TYPE) => ("Start message", true),
        Some(crate::agent_management::AGENT_MANAGEMENT_NOTICE_CONTROL_TYPE) => ("Agent management notice", true),
        Some(_) => ("Bus delivery", false),
        None if matches!(message.sender_kind, crate::agent_bus::model::AgentMessageKind::Owner
            | crate::agent_bus::model::AgentMessageKind::User) => ("Message", true),
        None => ("System message", false),
    };
    // A control record's body is machine data: only known text bodies preview.
    let preview = body_preview.then(|| ridealong_preview(&message.content)).flatten();
    let from = sender_name().or_else(display_source).or_else(canonical_from);
    let ask_id = message.control_payload.as_ref().and_then(|payload| payload.get("askId"))
        .and_then(Value::as_str).filter(|id| asks.asks.contains_key(*id)).map(str::to_string);
    RidealongDetail { kind: "bus", label: label.into(), from, from_host: None, from_peer_instance_id: None, from_cutex_session_id: sender_session(), preview, ask_id }
}

/// Bootstrap fields of a message no agent sent (alarm, Job Service, owner …;
/// no `fromCutexSessionId`): `sender` = the canonical sender id (e.g.
/// `Cutex Alarm`, `cutex-job-service`), `senderKind` (`alarm_service`,
/// `job_service`, …) and `queuedAt`. Alarms use the common busy-wake policy;
/// admission and wakeSchedule report its current timing/deadline.
fn system_sender_fields(canonical: &AgentBusMessage) -> serde_json::Map<String, Value> {
    let mut fields = serde_json::Map::new();
    fields.insert("sender".into(), json!({ "id": canonical.from, "name": null, "runtime": null }));
    fields.insert("senderKind".into(), json!(canonical.sender_kind.sender_label()));
    if let Some(at) = DateTime::from_timestamp(canonical.created_at_epoch_secs as i64, 0)
        .filter(|_| canonical.created_at_epoch_secs > 0)
    {
        fields.insert("queuedAt".into(), json!(at.to_rfc3339()));
    }
    fields
}

/// Display fields of a cross-host tell (`agent_bus::peer_tell`), which has no
/// local sender session: `sender` = the `name@host` label (id and name; never
/// a local session or service) and `remote: {host, peerId, senderId}`. `None`
/// for any other message, or a peer tell whose facts do not parse.
fn peer_tell_fields(from_cutex_session_id: Option<&str>, canonical: &AgentBusMessage) -> Option<serde_json::Map<String, Value>> {
    if from_cutex_session_id.is_some() || !crate::agent_bus::peer_tell::is_peer_tell(canonical) {
        return None;
    }
    let facts: crate::agent_bus::peer_tell::PeerTellFacts =
        serde_json::from_value(canonical.control_payload.clone()?).ok()?;
    let label = facts.sender_label();
    let mut fields = serde_json::Map::new();
    fields.insert("sender".into(), json!({ "id": label, "name": label, "runtime": null }));
    fields.insert("remote".into(), json!({
        "host": crate::peers::wire::sanitize_name(&facts.host),
        "peerId": facts.peer_id,
        "senderId": crate::peers::wire::sanitize_name(&facts.sender_id),
    }));
    if let Some(receipt) = facts.receipt(canonical) {
        fields.insert("crossHost".into(), receipt);
    }
    // A cross-host wake past the receiver's hourly cap arrived as a note.
    if facts.wake_downgraded.is_some() {
        fields.insert("wakeDowngraded".into(), json!(true));
    }
    Some(fields)
}

fn stored_peer_tell_fields(stored: &StoredAgentBusMessage) -> Option<serde_json::Map<String, Value>> {
    peer_tell_fields(stored.snapshot.from_cutex_session_id.as_deref(), stored.canonical_envelope.as_ref()?)
}

fn with_agent_fields(
    mut params: Value,
    delivery_mode: &str,
    body: &str,
    from: Option<&str>,
    to: &str,
    meta: Option<&AgentBusMessageMeta>,
) -> Value {
    if let Some(object) = params.as_object_mut() {
        object.extend(agent_fields(delivery_mode, body, from, to, meta));
    }
    params
}

fn stored_agent_fields(stored: &StoredAgentBusMessage) -> serde_json::Map<String, Value> {
    let mut fields = agent_fields(
        &stored.snapshot.delivery_mode,
        &stored.snapshot.content,
        stored.snapshot.from_cutex_session_id.as_deref(),
        &stored.snapshot.to_cutex_session_id,
        stored.meta.as_ref(),
    );
    if let Some(mut diagnostic) = note_delivery_diagnostics(stored) {
        if diagnostic["readNowRequiresBinding"] == true {
            with_read_now_binding(&stored.snapshot.to_cutex_session_id, |binding| {
                project_read_now_binding(&mut diagnostic, binding);
            });
        }
        fields.insert("deliveryDiagnostics".into(), diagnostic);
    }
    fields
}

/// A Management event for one or more session streams: (sessions,
/// messageId, method, params).
pub(crate) type BusEvent = (Vec<String>, String, &'static str, Value);

pub(crate) fn emit_both(event: Option<BusEvent>) -> anyhow::Result<()> {
    if let Some((sessions, message_id, method, params)) = event {
        for session in sessions {
            append_event(&session, &message_id, method, params.clone())?;
        }
    }
    Ok(())
}

fn sent_at(stored: &StoredAgentBusMessage) -> String {
    stored
        .canonical_envelope
        .as_ref()
        .filter(|c| c.created_at_epoch_secs > 0)
        .and_then(|c| DateTime::from_timestamp(c.created_at_epoch_secs as i64, 0))
        .map(|at| at.to_rfc3339())
        .unwrap_or_else(|| stored.updated_at.clone())
}

/// `messageDelivered` for an agent message, to both streams.
fn delivered_event(
    stored: &StoredAgentBusMessage,
    native_submission_id: Option<String>,
    turn_id: &str,
    recipient_runtime: &str,
    at: &str,
) -> Option<BusEvent> {
    let peer = stored_peer_tell_fields(stored);
    let from = stored.snapshot.from_cutex_session_id.as_ref();
    if from.is_none() && peer.is_none() {
        return None;
    }
    let mut params = json!({
        "messageId": stored.snapshot.message_id,
        "fromCutexSessionId": from,
        "toCutexSessionId": stored.snapshot.to_cutex_session_id,
        "fromRuntimeAgentId": stored.from_runtime_agent_id,
        "toRuntimeAgentId": stored.to_runtime_agent_id,
        "nativeSubmissionId": native_submission_id,
        "deliveredAt": at,
        "turnId": turn_id,
        "deliveryMode": stored.snapshot.delivery_mode,
        "recipientRuntime": recipient_runtime,
    });
    params.as_object_mut()?.extend(stored_agent_fields(stored));
    params.as_object_mut()?.extend(peer.unwrap_or_default());
    Some((both_streams(stored), stored.snapshot.message_id.clone(), "cutex/agentBus/messageDelivered", params))
}

/// `messageFailed` for an agent message, to both streams.
fn failed_event(stored: &StoredAgentBusMessage, error: &Value, at: &str) -> Option<BusEvent> {
    let peer = stored_peer_tell_fields(stored);
    let from = stored.snapshot.from_cutex_session_id.as_ref();
    if from.is_none() && peer.is_none() {
        return None;
    }
    let mut params = json!({
        "messageId": stored.snapshot.message_id,
        "fromCutexSessionId": from,
        "toCutexSessionId": stored.snapshot.to_cutex_session_id,
        "fromRuntimeAgentId": stored.from_runtime_agent_id,
        "toRuntimeAgentId": stored.to_runtime_agent_id,
        "error": event_error(error),
        "failedAt": at,
        "deliveryMode": stored.snapshot.delivery_mode,
    });
    params.as_object_mut()?.extend(stored_agent_fields(stored));
    params.as_object_mut()?.extend(peer.unwrap_or_default());
    Some((both_streams(stored), stored.snapshot.message_id.clone(), "cutex/agentBus/messageFailed", params))
}

/// The stored failure reason as the `cutexError` the messageFailed event
/// carries: quarantine / failure callers store `{code, message}` (some with
/// `retryable`); other keys go to `details`.
fn event_error(error: &Value) -> Value {
    let object = error.as_object().cloned().unwrap_or_default();
    let code = object
        .get("code")
        .and_then(Value::as_str)
        .filter(|code| {
            code.starts_with(|c: char| c.is_ascii_lowercase())
                && code.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        })
        .unwrap_or("delivery_failed")
        .to_string();
    let message = match object.get("message") {
        Some(Value::String(message)) => message.clone(),
        Some(other) => other.to_string(),
        None if !error.is_object() => error.to_string(),
        None => String::new(),
    };
    let retryable = object.get("retryable").and_then(Value::as_bool).unwrap_or(false);
    let mut details = object.get("details").and_then(Value::as_object).cloned().unwrap_or_default();
    for (key, value) in &object {
        if !matches!(key.as_str(), "source" | "code" | "message" | "retryable" | "details") {
            details.insert(key.clone(), value.clone());
        }
    }
    let mut out = json!({"source": "cutex", "code": code, "message": message, "retryable": retryable});
    if !details.is_empty() {
        out["details"] = Value::Object(details);
    }
    out
}

// ---------------------------------------------------------------------------
// Input ledger (054 §2.9 bus rows; mapping in `input_ledger_bus`)

pub use super::input_ledger_bus::{
    active as input_ledger_active, apply_changes as input_ledger_apply, claude_input_stage, deferred as input_ledger_deferred,
    tell_refused as input_ledger_tell_refused,
};

fn note_delivery_diagnostics(stored: &StoredAgentBusMessage) -> Option<Value> {
    use crate::app_server::external_input::{DeliveryState, ProcessingState};
    if !passive_note(stored, &stored.snapshot.to_cutex_session_id) { return None; }
    let s = &stored.snapshot;
    let progress = stored.meta.as_ref().and_then(|m| m.delivery_progress.as_ref());
    let observed = s.external_input_last_observed.as_ref();
    let context = s.state == "delivered" || observed.is_some_and(|o| o.delivery_state == DeliveryState::ContextPersisted || o.processing.state == ProcessingState::OutputObserved);
    let inbox = s.local_inbox_receipt.is_some() || s.a2_submission_id.is_some() || s.state == "inbox_accepted" || stored.native_timeline.is_some()
        || observed.is_some_and(|o| matches!(o.delivery_state, DeliveryState::Pending | DeliveryState::ContextPersisted));
    let stage = if context { "context" } else if inbox { "inbox" } else { "bus" };
    let queued_at = stored.queued_at.clone().unwrap_or_else(|| sent_at(stored));
    let since = if context { progress.and_then(|p| p["contextSince"].as_str()).or_else(|| stored.meta.as_ref().and_then(|m| m.delivered_at.as_deref())) }
        else if inbox { stored.inbox_accepted_at.as_deref() } else { Some(queued_at.as_str()) };
    let held = observed.is_some_and(|o| o.processing.state == ProcessingState::Held);
    let blocked_by = s.error.as_ref().and_then(|e| e.get("blockedByInputId"));
    let waiting = if s.state == "delivered" { "complete" }
        else if stored.owner_hold { "ownerResume" }
        else if s.state == "stale_held" { "staleReview" }
        else if blocked_by.is_some() { "earlierInput" }
        else if held { "nativeRelease" }
        else if context || stored.native_timeline.is_some() { "contextReceipt" }
        else if inbox { "nextInputBoundary" }
        else if s.external_input.is_some() { "nativeReconciliation" }
        else { progress.and_then(|p| p["waitingFor"].as_str()).unwrap_or("nativeInbox") };
    let projection = s.error.as_ref().filter(|e| e["code"] == "external_projection_failed");
    let last_attempt = progress.and_then(|p| p.get("lastAttemptAt")).or_else(|| projection.and_then(|p| p.get("lastAttemptAt")));
    let last_error = progress.and_then(|p| p.get("lastError")).filter(|e| !e.is_null()).cloned().or_else(||
        s.error.as_ref().filter(|e| stage == "bus" || !e["code"].as_str().unwrap_or_default().starts_with("external_projection_"))
            // The bridge's ordinary pending-without-receipt control flow is
            // explained by waitingFor/nativeReason, not a failed delivery.
            .filter(|e| !(e["code"] == "external_input_pending" && e["message"].as_str().is_some_and(|m|m.starts_with("native pending: "))))
            .and_then(|e| e.get("message")).cloned());
    let mut diagnostics = json!({"stage":stage,"since":since,"sinceEvidence":if stage=="bus" {"durableQueue"} else {"firstRecordedNativeEvidence"},
        "lastAttemptAt":last_attempt,"lastAttemptKind":progress.and_then(|p|p.get("lastAttemptKind")),"lastError":last_error,
        "waitingFor":waiting,"blockedByInputId":blocked_by,"binding":s.external_input.as_ref().map(|e|json!({"threadId":e.thread_id,"runtimeGeneration":e.runtime_generation})),
        "nativeReason":observed.and_then(|o|o.processing.reason.as_ref())});
    if let Some(reason) = ordered_read_now_block(stored, None) {
        diagnostics["readNowDisabledReason"] = json!(reason);
    } else if automatic_reservation(stored) {
        diagnostics["readNowRequiresBinding"] = json!(true);
    }
    Some(diagnostics)
}

pub(super) fn with_read_now_binding<T>(session: &str, use_binding: impl FnOnce(Option<(&str, u64)>) -> T) -> T {
    let sessions = crate::session::store::load_cutex_session_store_shared().ok();
    let binding = sessions.as_ref().and_then(|store| store.sessions.get(session)).and_then(|record| {
        record.app_server_thread_id().map(|thread| (thread, record.runtime_generation))
    });
    use_binding(binding)
}

pub(super) fn project_read_now_binding(diagnostics: &mut Value, binding: Option<(&str, u64)>) {
    let frozen = diagnostics.get("binding").and_then(|value| {
        value["threadId"].as_str().zip(value["runtimeGeneration"].as_u64())
    });
    match (binding, frozen) {
        (Some(current), Some(original)) if current == original => {
            if let Some(fields) = diagnostics.as_object_mut() {
                if matches!(
                    fields.get("readNowDisabledReason").and_then(Value::as_str),
                    Some("orderedBindingReplaced" | "orderedBindingRechecking")
                ) {
                    fields.remove("readNowDisabledReason");
                }
            }
        }
        (Some(_), Some(_)) => diagnostics["readNowDisabledReason"] = json!("orderedBindingReplaced"),
        _ => diagnostics["readNowDisabledReason"] = json!("orderedBindingRechecking"),
    }
}

// Both initial and delivery-time spills retain the verified PA source.
// Only the stored notice can identify a PA, never the spilled text.
fn mark_notice_overlength(notice: &mut Option<Value>, marker: Value) {
    match notice {
        Some(pa) if pa["code"] == crate::personal_assistants::crosshost_notice::EVENT_TYPE => {
            pa["overlength"] = marker;
        }
        other => *other = Some(marker),
    }
}

fn ledger_facts(stored: &StoredAgentBusMessage) -> super::input_ledger_bus::BusFacts {
    let snapshot = &stored.snapshot;
    let mut notice = stored.notice.clone();
    if let Some(marker) = snapshot.external_input.as_ref().and_then(crate::agent_bus::notice_view::spilled) {
        mark_notice_overlength(&mut notice, marker.clone());
    }
    super::input_ledger_bus::BusFacts {
        notice,
        state: snapshot.state.clone(),
        stale_release_allowed: stale_release_allowed(stored),
        projection_failure: snapshot.error.as_ref().filter(|e| e["code"] == "external_projection_failed" || e["code"] == "external_projection_blocked").cloned(),
        delivery_diagnostics: note_delivery_diagnostics(stored),
        timing: super::input_ledger_bus::timing_of(stored.canonical_envelope.as_ref(), &snapshot.message_id, &snapshot.delivery_mode),
        frozen: snapshot.external_input.is_some(),
        a2: snapshot.a2_submission_id.is_some(),
        inbox: snapshot.local_inbox_receipt.is_some(),
        a4: snapshot.a4_receipt.is_some(),
        external_receipt: snapshot.external_input_receipt.is_some(),
        observed: {
            let native = snapshot.external_input_last_observed.as_ref().and_then(super::input_ledger_bus::NativeObserved::of);
            let holdable = stored.owner_hold || owner_holdable(stored, &stored.snapshot.to_cutex_session_id);
            if holdable || stored.owner_carry.is_some() {
                Some(super::input_ledger_bus::NativeObserved::OwnerPolicy {
                    hold: holdable.then_some(stored.owner_hold),
                    carried: stored.owner_carry.is_some(), native: native.map(Box::new),
                })
            } else { native }
        },
        turn: stored.meta.as_ref().and_then(|meta| meta.context_turn_id.clone()),
        settlement_closed: settlement_closed(stored),
        error_code: snapshot.error.as_ref().and_then(|error| error.get("code")).and_then(Value::as_str).map(str::to_string),
        item: ledger_item(stored),
        native_timeline: stored.native_timeline.clone(),
    }
}

/// The native timeline item of a delivered message (054 §3.2): the item
/// id its context receipt names (ExternalInput `responseItemId`, A4
/// `response_item_id`); a Claude context injection has no receipt, its item
/// is the `external_event` whose id is the message id
/// (`record_context_injected`). `None` before delivery.
fn ledger_item(stored: &StoredAgentBusMessage) -> Option<String> {
    let snapshot = &stored.snapshot;
    if snapshot.state != "delivered" {
        return None;
    }
    snapshot.external_input_receipt.as_ref().map(|receipt| receipt.response_item_id.clone())
        .or_else(|| snapshot.a4_receipt.as_ref().map(|receipt| receipt.response_item_id.clone()))
        .or_else(|| snapshot.external_input.as_ref().map(|e| e.message.id.clone()))
        .or_else(|| Some(snapshot.message_id.clone()))
        .filter(|item| !item.is_empty())
}

fn ledger_input(stored: &StoredAgentBusMessage) -> super::input_ledger::NewInput {
    use super::input_ledger::{InputKind, SenderKind};
    use crate::personal_assistants::crosshost_notice;
    let snapshot = &stored.snapshot;
    let mut input = super::input_ledger_bus::new_input(
        stored.canonical_envelope.as_ref(),
        &snapshot.message_id,
        snapshot.from_cutex_session_id.as_deref(),
        &snapshot.delivery_mode,
        &snapshot.content,
        stored.meta.as_ref().and_then(|meta| meta.sender.as_ref()).and_then(|sender| sender.name.as_deref()),
    );
    if let Some(notice) = stored.notice.as_ref().filter(|n| {
        input.kind == InputKind::Alarm && n["code"] == crosshost_notice::EVENT_TYPE
    }) {
        input.kind = InputKind::SystemNotice;
        input.sender.kind = SenderKind::Cutex;
        input.sender.id = crosshost_notice::SOURCE.into();
        input.sender.name = "Personal Assistant notice".into();
        input.preview = notice["body"].as_str().unwrap_or("Personal Assistant notice").into();
    }
    input
}

/// See [`AgentBusMessageRepository::input_ledger_redeliverable`].
fn redeliverable(stored: &StoredAgentBusMessage, owner: &str) -> Result<(), (&'static str, String)> {
    let id = &stored.snapshot.message_id;
    if stored.snapshot.to_cutex_session_id != owner {
        return Err(("bus_message_not_found", format!("agent-bus message {id} is not for {owner}")));
    }
    if settlement_closed(stored) {
        return Err(("bus_message_settled", format!("agent-bus message {id} was settled")));
    }
    if stored.native_timeline.is_some() {
        return Err(("bus_message_not_redeliverable", format!("agent-bus message {id} already has a native timeline item; its context receipt is still unconfirmed")));
    }
    if stored.snapshot.external_input.is_some() && format!("bus-retry:{}:{}", "0".repeat(32), id).len() > 256 {
        return Err(("bus_message_not_redeliverable", "message id is too long for a new native attempt".into()));
    }
    if stored.canonical_envelope.is_none() {
        return Err(("bus_message_not_redeliverable", format!("agent-bus message {id} has no durable envelope")));
    }
    match stored.snapshot.state.as_str() {
        "pending" | "inbox_accepted" => Ok(()),
        state => Err(("bus_message_not_redeliverable", format!("agent-bus message {id} is {state}"))),
    }
}

fn ledger_facts_of(
    store: &AgentBusMessageStore,
    ids: Vec<String>,
) -> Vec<(String, Option<super::input_ledger_bus::BusFacts>)> {
    ids.into_iter().map(|id| {
        let facts = store.messages.get(&id).map(ledger_facts);
        (id, facts)
    }).collect()
}

fn ledger_changes_of(
    store: &AgentBusMessageStore,
    before: Vec<(String, Option<super::input_ledger_bus::BusFacts>)>,
) -> Vec<super::input_ledger_bus::BusChange> {
    before.into_iter().filter_map(|(id, before)| {
        let stored = store.messages.get(&id)?;
        let after = ledger_facts(stored);
        (before.as_ref() != Some(&after)).then(|| super::input_ledger_bus::BusChange {
            session: stored.snapshot.to_cutex_session_id.clone(),
            message_id: id,
            before,
            after,
            input: ledger_input(stored),
        })
    }).collect()
}

impl AgentBusMessageRepository {
    /// 054 §2.9 `sending`: the bridge is about to submit this message to the
    /// native runtime (after the freeze, before the submit call).
    pub fn input_ledger_sending(&self, owner: &str, message_id: &str) {
        if let Err(error) = self.record_note_attempt(owner, message_id, None, "nativeAcceptance") {
            eprintln!("note admission diagnostic {owner}/{message_id}: {error:#}");
        }
        if !super::input_ledger_bus::active() {
            return;
        }
        match self.get(message_id) {
            Ok(Some(stored)) if stored.snapshot.to_cutex_session_id == owner => {
                super::input_ledger_bus::sending(owner, message_id, &ledger_input(&stored));
            }
            Ok(_) => {}
            Err(error) => eprintln!("cutex input ledger (bus): read {message_id}: {error:#}"),
        }
    }

    /// The recipient has no runtime endpoint (startup redrive could not
    /// queue it): `waiting{agentOffline}` while it still waits.
    pub fn input_ledger_agent_offline(&self, message_id: &str) {
        if !super::input_ledger_bus::active() {
            return;
        }
        match self.get(message_id) {
            Ok(Some(stored)) if matches!(stored.snapshot.state.as_str(), "pending") => {
                let input = ledger_input(&stored);
                if stored.owner_hold || stored.owner_carry.is_some() {
                    super::input_ledger_bus::drive(&stored.snapshot.to_cutex_session_id, message_id,
                        &input, &super::input_ledger_bus::target_of(&ledger_facts(&stored)));
                    return;
                }
                if owner_holdable(&stored, &stored.snapshot.to_cutex_session_id) {
                    super::input_ledger_bus::drive(&stored.snapshot.to_cutex_session_id, message_id, &input,
                        &super::input_ledger_bus::Target::Waiting { reason: "agentOffline", details: Some(json!({"ownerHold": false})) });
                    return;
                }
                super::input_ledger_bus::waiting_reason(&stored.snapshot.to_cutex_session_id, message_id, &input, "agentOffline");
            }
            Ok(_) => {}
            Err(error) => eprintln!("cutex input ledger (bus): read {message_id}: {error:#}"),
        }
    }

    /// The ledger view of one stored message (054 §2.12 drift, C5): its
    /// recipient, the facts the ledger follows and its ledger identity.
    pub fn input_ledger_view(
        &self,
        message_id: &str,
    ) -> anyhow::Result<Option<(String, super::input_ledger_bus::BusFacts, super::input_ledger::NewInput)>> {
        self.read_selected(Some(&[message_id.to_owned()]), |store| {
            Ok(store.messages.get(message_id).map(|stored| {
                (stored.snapshot.to_cutex_session_id.clone(), ledger_facts(stored), ledger_input(stored))
            }))
        })
    }

    /// The message archive keeps the same committed Bus facts after sweeping.
    pub(super) fn archived_continuation_handoff(
        archive: &crate::documents::archive::RecordArchive, owner: &str, id: &str,
    ) -> anyhow::Result<bool> {
        let Some(row) = archive.get(id)? else { return Ok(false) };
        if row["kind"] != "message" || row["recordId"] != id {
            return Ok(false);
        }
        let stored: StoredAgentBusMessage = serde_json::from_value(row["record"].clone())?;
        Ok(stored.snapshot.message_id == id && stored.snapshot.to_cutex_session_id == owner
            && stored.snapshot.state == "continuation_handoff" && !settlement_closed(&stored)
            && stored.canonical_envelope.as_ref().is_some_and(|message| {
                message.id == id && message.to_cutex_session_id.as_deref() == Some(owner)
                    && crate::agent_bus::claude_task::is_claude_task(message)
            }))
    }

    /// The native timeline items of delivered messages, for the ledger's
    /// timelineItemId backfill: `(message id, owner session, item)` for each
    /// of `ids` the store knows (one read, no copy of the store).
    pub fn input_ledger_items(&self, ids: &[String]) -> anyhow::Result<Vec<(String, String, Option<String>)>> {
        self.read_selected(Some(ids), |store| {
            Ok(ids.iter()
                .filter_map(|id| store.messages.get(id).map(|stored| (id.clone(), stored.snapshot.to_cutex_session_id.clone(), ledger_item(stored))))
                .collect())
        })
    }

    /// r274.2 §9.1: the Claude adapter showed frozen r8 message `message_id`
    /// of `owner` as its native item in `turn`. Retain a source audit fact
    /// ([`super::input_ledger_bus::native_item`]: `accepted` on the
    /// timeline); the bus row keeps waiting for the validated receipt.
    pub fn input_ledger_native_item(&self, owner: &str, message_id: &str, turn: &str) -> anyhow::Result<()> {
        self.input_ledger_native_item_checked(owner, message_id, turn, None, None)
    }

    pub fn input_ledger_native_attempt_item(&self, owner: &str, message_id: &str, native_id: &str, turn: &str) -> anyhow::Result<()> {
        self.input_ledger_native_item_checked(owner, message_id, turn, Some(native_id), None)
    }

    pub fn input_ledger_native_attempt_item_bound(&self, owner: &str, message_id: &str, native_id: &str, thread: &str, turn: &str) -> anyhow::Result<()> {
        self.input_ledger_native_item_checked(owner, message_id, turn, Some(native_id), Some(thread))
    }

    fn input_ledger_native_item_checked(&self, owner: &str, message_id: &str, turn: &str, expected_native: Option<&str>, expected_thread: Option<&str>) -> anyhow::Result<()> {
        if !super::input_ledger_bus::active() {
            return Ok(());
        }
        self.update_message(message_id, |store| {
            let Some(stored) = store.messages.get_mut(message_id) else { return Ok(((), false)); };
            if stored.snapshot.to_cutex_session_id != owner || !matches!(stored.snapshot.state.as_str(), "pending" | "inbox_accepted") {
                return Ok(((), false));
            }
            let native_id = stored.snapshot.external_input.as_ref().map(|e| e.message.id.as_str()).unwrap_or(message_id);
            if expected_native.is_some_and(|expected| expected != native_id) { return Ok(((), false)); }
            if expected_thread.is_some_and(|thread| stored.snapshot.external_input.as_ref().is_none_or(|e| e.thread_id != thread)) { return Ok(((), false)); }
            let fact = (native_id.to_string(), turn.to_string());
            if stored.native_timeline.as_ref() == Some(&fact) { return Ok(((), false)); }
            stored.native_timeline = Some(fact);
            Ok(((), true))
        })
    }

    /// Whether `cutex/input/retry` can resend this message (054 §2.10 /
    /// §2.14): it is still open on the bus (`pending` or taken into the
    /// local inbox) for `owner`. `Err((code, message))` says why not.
    pub fn input_ledger_redeliverable(&self, owner: &str, message_id: &str) -> anyhow::Result<Result<(), (&'static str, String)>> {
        self.read_selected(Some(&[message_id.to_owned()]), |store| {
            let Some(stored) = store.messages.get(message_id) else {
                return Ok(Err(("bus_message_not_found", format!("no agent-bus message {message_id}"))));
            };
            Ok(redeliverable(stored, owner))
        })
    }

    /// 054 §2.14 retry of a bus message: the same id goes out again. The
    /// receipts of the earlier attempt (local inbox, A2 submission, last
    /// native observation) are dropped so the bridge submits it once more
    /// under a new native identity. An existing native timeline fact refuses
    /// this reset even before its ledger projection arrives. Authorised for the
    /// startup redrive, which re-queues it on the bus. Returns `false` when
    /// it is no longer redeliverable (settled meanwhile).
    pub fn input_ledger_redeliver(&self, owner: &str, message_id: &str, at: DateTime<Utc>) -> anyhow::Result<bool> {
        self.update_message(message_id, |store| {
            let Some(stored) = store.messages.get_mut(message_id) else { return Ok((false, false)) };
            if redeliverable(stored, owner).is_err() {
                return Ok((false, false));
            }
            // A source/ledger id is durable, but an explicit resend is a new
            // native attempt: runtimes deduplicate even unread reserved ids.
            if let Some(envelope) = &mut stored.snapshot.external_input {
                envelope.message.id = format!("bus-retry:{}:{}", uuid::Uuid::new_v4().simple(), message_id);
                envelope.semantic_sha256 = envelope.digest();
                envelope.validate()?;
            }
            stored.snapshot.external_input_receipt = None;
            stored.snapshot.external_input_commit_generation = None;
            stored.snapshot.state = "pending".into();
            stored.snapshot.local_inbox_receipt = None;
            stored.snapshot.a2_submission_id = None;
            stored.snapshot.external_input_last_observed = None;
            stored.snapshot.stale_release_authorized = true;
            stored.snapshot.error = None;
            stored.inbox_accepted_at = None;
            stored.admission_started_idle = false;
            // Explicit retry authorizes this source input to leave an
            // unresolved owner bundle. Automatic sweeps never clear it.
            stored.owner_carry = None;
            stored.updated_at = at.to_rfc3339();
            Ok((true, true))
        })
    }

    /// One backfill batch: up to `limit` open messages (pending, stale_held,
    /// inbox_accepted, not closed) after `after` in id order, as small owned
    /// views (no store clone), and the cursor for the next batch (`None`:
    /// done).
    pub fn input_ledger_backfill_items(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> anyhow::Result<(Vec<super::input_ledger_bus::BackfillItem>, Option<String>)> {
        use std::ops::Bound;
        self.read_selected(None, |store| {
            let start = match after {
                Some(after) => Bound::Excluded(after.to_string()),
                None => Bound::Unbounded,
            };
            let mut items = Vec::new();
            let mut cursor = None;
            for (id, stored) in store.messages.range::<String, _>((start, Bound::Unbounded)) {
                cursor = Some(id.clone());
                if settlement_closed(stored)
                    || !matches!(stored.snapshot.state.as_str(), "pending" | "inbox_accepted" | "stale_held")
                {
                    continue;
                }
                items.push(super::input_ledger_bus::BackfillItem {
                    session: stored.snapshot.to_cutex_session_id.clone(),
                    message_id: id.clone(),
                    facts: ledger_facts(stored),
                    input: ledger_input(stored),
                    updated_at: DateTime::parse_from_rfc3339(&stored.updated_at).ok().map(|at| at.with_timezone(&Utc)),
                });
                if items.len() >= limit {
                    break;
                }
            }
            let done = items.len() < limit;
            Ok((items, if done { None } else { cursor }))
        })
    }

    /// Decision 9 backfill: ledger records for every open bus message that
    /// has none yet, in batches of [`super::input_ledger_bus::BACKFILL_BATCH`].
    /// Idempotent (existing records are left to the drift reconcile).
    pub fn input_ledger_backfill(&self) -> anyhow::Result<usize> {
        let mut cursor: Option<String> = None;
        let mut created = 0;
        loop {
            if !super::input_ledger_bus::active() {
                return Ok(created);
            }
            let (items, next) = self.input_ledger_backfill_items(cursor.as_deref(), super::input_ledger_bus::BACKFILL_BATCH)?;
            created += super::input_ledger_bus::backfill_batch(&items, Utc::now());
            match next {
                Some(next) => cursor = Some(next),
                None => return Ok(created),
            }
            checked_operation!(RetrySleep, std::thread::sleep(std::time::Duration::from_millis(50)));
        }
    }
}

/// Run the decision 9 backfill once in the background (bus startup).
pub fn spawn_input_ledger_backfill() {
    if !super::input_ledger_bus::active() {
        return;
    }
    let spawned = std::thread::Builder::new().name("cutex-input-ledger-bus-backfill".into()).spawn(|| {
        match agent_bus_message_repository().and_then(|repository| repository.input_ledger_backfill()) {
            Ok(0) => {}
            Ok(created) => eprintln!("cutex input ledger: backfilled {created} open agent-bus message(s)"),
            Err(error) => eprintln!("cutex input ledger: agent-bus backfill failed: {error:#}"),
        }
    });
    if let Err(error) = spawned {
        eprintln!("cutex input ledger: agent-bus backfill not started: {error}");
    }
}

/// The recipient and (for agent senders) the sender stream.
fn both_streams(stored: &StoredAgentBusMessage) -> Vec<String> {
    let mut sessions = vec![stored.owner_cutex_session_id.clone()];
    if let Some(from) = stored.snapshot.from_cutex_session_id.as_ref() {
        if from != &stored.owner_cutex_session_id {
            sessions.push(from.clone());
        }
    }
    sessions
}

#[cfg(test)]
thread_local! {
    /// Tests capture events here instead of the process-global repository.
    static CAPTURED_EVENTS: std::cell::RefCell<Option<Vec<(String, String, Value)>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(super) fn capture_events<T>(action: impl FnOnce() -> T) -> (T, Vec<(String, String, Value)>) {
    CAPTURED_EVENTS.with(|cell| *cell.borrow_mut() = Some(Vec::new()));
    let result = action();
    let events = CAPTURED_EVENTS.with(|cell| cell.borrow_mut().take().unwrap_or_default());
    (result, events)
}

fn append_event(
    cutex_session_id: &str,
    message_id: &str,
    method: &str,
    params: Value,
) -> anyhow::Result<()> {
    #[cfg(test)]
    {
        let captured = CAPTURED_EVENTS.with(|cell| {
            cell.borrow_mut().as_mut().map(|events| {
                events.push((cutex_session_id.to_string(), method.to_string(), params.clone()));
            })
        });
        if captured.is_some() {
            return Ok(());
        }
    }
    management_v2_repository()?.append(PendingEvent {
        cutex_session_id: cutex_session_id.to_string(),
        host_id: current_host_name(),
        source: EventSource::Cutex,
        schema: None,
        correlation: EventCorrelation {
            agent_bus_message_id: Some(message_id.to_string()),
            ..Default::default()
        },
        native: None,
        cutex: Some(CutexMessage {
            method: method.to_string(),
            params,
        }),
    })?;
    Ok(())
}

fn validate_session_identity(value: &str) -> anyhow::Result<()> {
    if value.is_empty() || value.contains('/') || value.contains('\\') {
        anyhow::bail!("agent-bus cutex session identity is invalid");
    }
    Ok(())
}

fn load_store(path: &Path) -> anyhow::Result<AgentBusMessageStore> {
    validate_store(load_store_unchecked(path)?)
}

fn bus_database_path(legacy: &Path) -> PathBuf {
    legacy.parent().unwrap_or_else(|| Path::new(".")).join(super::hot_store::DATABASE_FILE)
}

fn bus_store_rows(store: &AgentBusMessageStore) -> anyhow::Result<super::hot_store::Rows> {
    let mut rows = super::hot_store::Rows::new();
    rows.insert(("state".into(), "version".into()), serde_json::to_vec(&store.version)?);
    for (key, value) in &store.external_recovery_actions {
        rows.insert(("recovery".into(), key.clone()), serde_json::to_vec(value)?);
    }
    for (key,value) in &store.live_discards { rows.insert(("live-discard".into(),key.clone()),serde_json::to_vec(value)?); }
    for (key, value) in &store.messages {
        rows.insert(("message".into(), key.clone()), serde_json::to_vec(value)?);
    }
    Ok(rows)
}

fn bus_store_from_rows(source: &super::hot_store::Rows) -> anyhow::Result<AgentBusMessageStore> {
    let mut store = AgentBusMessageStore::default();
    let mut seen_version = false;
    for ((collection, key), value) in source {
        crate::store::metrics::note("bus-messages",crate::store::OpCounts {
            bytes_decoded:value.len() as u64, rows_materialized:1, ..Default::default()
        });
        match collection.as_str() {
            "state" if key == "version" => {
                store.version = serde_json::from_slice(value)?;
                seen_version = true;
            }
            "recovery" => {
                store.external_recovery_actions.insert(key.clone(), serde_json::from_slice(value)?);
            }
            "live-discard" => {store.live_discards.insert(key.clone(),serde_json::from_slice(value)?);}
            "message" => {
                store.messages.insert(key.clone(), serde_json::from_slice(value)?);
            }
            _ => anyhow::bail!("unknown agent-bus SQLite row {collection}/{key}"),
        }
    }
    if !seen_version {
        store.version = 2;
    }
    validate_store(store)
}

fn decode_legacy_bus_store(bytes: &[u8]) -> anyhow::Result<super::hot_store::Rows> {
    let mut store: AgentBusMessageStore = serde_json::from_slice(bytes)?;
    if store.version == 1 {
        for stored in store.messages.values_mut() {
            if stored.snapshot.state != "delivered" {
                stored.snapshot.state = "quarantined".to_string();
                stored.snapshot.error = Some(json!({
                    "source": "cutex",
                    "code": "legacy_v1_canonical_envelope_unavailable",
                    "message": "legacy ordinary message cannot be safely redriven",
                    "retryable": false,
                    "details": {}
                }));
            }
        }
        store.version = 2;
    }
    bus_store_rows(&validate_store(store)?)
}

#[derive(Clone)]
enum DirtyRows {
    All,
    Messages(Vec<String>),
    Recovery { action: String, message: String },
}

fn bus_changes(
    store: &AgentBusMessageStore,
    dirty: DirtyRows,
    before_dirty: super::hot_store::Rows,
) -> anyhow::Result<Vec<super::hot_store::RowChange>> {
    let mut changes = Vec::new();
    let after_dirty = dirty_rows(store, &dirty)?;
    let put_or_delete = |changes: &mut Vec<_>, collection: &str, key: &str, value: Option<Vec<u8>>| {
        match value {
            Some(value) => changes.push(super::hot_store::RowChange::Put {
                collection: collection.into(), key: key.into(), value,
            }),
            None => changes.push(super::hot_store::RowChange::Delete {
                collection: collection.into(), key: key.into(),
            }),
        }
    };
    match dirty {
        DirtyRows::Messages(ids) => {
            for id in ids.into_iter().collect::<std::collections::BTreeSet<_>>() {
                put_or_delete(
                    &mut changes,
                    "message",
                    &id,
                    store.messages.get(&id).map(serde_json::to_vec).transpose()?,
                );
                put_or_delete(&mut changes,"live-discard",&id,store.live_discards.get(&id).map(serde_json::to_vec).transpose()?);
            }
        }
        DirtyRows::Recovery { action, .. } => {
            put_or_delete(
                &mut changes, "recovery", &action,
                store.external_recovery_actions.get(&action).map(serde_json::to_vec).transpose()?,
            );
        }
        DirtyRows::All => {
            note_whole_state_serialization();
            let before = before_dirty;
            let after = bus_store_rows(store)?;
            let keys = before.keys().chain(after.keys()).cloned().collect::<std::collections::BTreeSet<_>>();
            for (collection, key) in keys {
                match (before.get(&(collection.clone(), key.clone())), after.get(&(collection.clone(), key.clone()))) {
                    (Some(old), Some(new)) if old == new => {}
                    (_, Some(value)) => put_or_delete(&mut changes, &collection, &key, Some(value.clone())),
                    (Some(_), None) => put_or_delete(&mut changes, &collection, &key, None),
                    (None, None) => unreachable!(),
                }
            }
            return Ok(changes);
        }
    }
    changes.retain(|change| match change {
        super::hot_store::RowChange::Put { collection, key, value } => {
            before_dirty.get(&(collection.clone(), key.clone())) != Some(value)
        }
        super::hot_store::RowChange::Delete { collection, key } => {
            before_dirty.contains_key(&(collection.clone(), key.clone()))
        }
    });
    let version_key = ("state".to_string(), "version".to_string());
    if before_dirty.get(&version_key) != after_dirty.get(&version_key) {
        changes.push(super::hot_store::RowChange::Put {
            collection: version_key.0,
            key: version_key.1,
            value: serde_json::to_vec(&store.version)?,
        });
    }
    Ok(changes)
}

fn dirty_rows(store: &AgentBusMessageStore, dirty: &DirtyRows) -> anyhow::Result<super::hot_store::Rows> {
    if matches!(dirty, DirtyRows::All) {
        return bus_store_rows(store);
    }
    let mut rows = super::hot_store::Rows::new();
    rows.insert(("state".into(), "version".into()), serde_json::to_vec(&store.version)?);
    match dirty {
        DirtyRows::Messages(ids) => {
            for id in ids.iter().collect::<std::collections::BTreeSet<_>>() {
                if let Some(t)=store.live_discards.get(id){rows.insert(("live-discard".into(),(*id).clone()),serde_json::to_vec(t)?);}
                if let Some(message) = store.messages.get(id) {
                    rows.insert(("message".into(), (*id).clone()), serde_json::to_vec(message)?);
                }
            }
        }
        DirtyRows::Recovery { action, .. } => {
            if let Some(receipt) = store.external_recovery_actions.get(action) {
                rows.insert(("recovery".into(), action.clone()), serde_json::to_vec(receipt)?);
            }
        }
        DirtyRows::All => unreachable!(),
    }
    Ok(rows)
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct AdmissionMessageProjection {
    #[serde(default)]
    owner_carry: Option<String>,
    #[serde(default)]
    owner_hold: bool,
    #[serde(default)]
    owner_skip_wait_at: Option<DateTime<Utc>>,
    #[serde(default)]
    settlement: Option<super::agent_bus_settlement_model::SettlementView>,
    canonical_envelope: Option<AdmissionCanonicalProjection>,
    snapshot: AdmissionSnapshotProjection,
    queued_at: Option<String>,
    #[serde(default)]
    admission_started_idle: bool,
    meta: Option<AdmissionMetaProjection>,
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct AdmissionCanonicalProjection {
    id: String,
    #[serde(default)]
    kind: crate::agent_bus::model::AgentBusEnvelopeKind,
    from: String,
    to: String,
    from_cutex_session_id: Option<String>,
    to_cutex_session_id: Option<String>,
    #[serde(default)]
    delivery_mode: crate::agent_bus::delivery::AgentDeliveryMode,
    trigger_turn: bool,
    created_at_epoch_secs: u64,
    #[serde(default)]
    sender_kind: crate::agent_bus::model::AgentMessageKind,
    control_type: Option<String>,
    control_payload: Option<AdmissionPayloadFingerprint>,
    external_action_id: Option<String>,
    external_message_id: Option<String>,
}

// Control payloads can embed frozen model text. Hash their JSON shape without
// retaining the text; this also detects changes to protected Job facts.
#[derive(Clone, Debug, PartialEq)]
struct AdmissionPayloadFingerprint(u64);

impl<'de> Deserialize<'de> for AdmissionPayloadFingerprint {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use std::hash::{Hash, Hasher};
        fn fingerprint(tag: u8, value: impl Hash) -> AdmissionPayloadFingerprint {
            let mut hash = std::collections::hash_map::DefaultHasher::new();
            tag.hash(&mut hash); value.hash(&mut hash);
            AdmissionPayloadFingerprint(hash.finish())
        }
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = AdmissionPayloadFingerprint;
            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result { formatter.write_str("JSON value") }
            fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> { Ok(fingerprint(0, ())) }
            fn visit_bool<E: serde::de::Error>(self, value: bool) -> Result<Self::Value, E> { Ok(fingerprint(1, value)) }
            fn visit_i64<E: serde::de::Error>(self, value: i64) -> Result<Self::Value, E> { Ok(fingerprint(2, value.to_string())) }
            fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<Self::Value, E> { Ok(fingerprint(2, value.to_string())) }
            fn visit_f64<E: serde::de::Error>(self, value: f64) -> Result<Self::Value, E> { Ok(fingerprint(2, value.to_string())) }
            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> { Ok(fingerprint(3, value)) }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut values = Vec::new();
                while let Some(AdmissionPayloadFingerprint(value)) = seq.next_element()? { values.push(value); }
                Ok(fingerprint(4, values))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut values = BTreeMap::<String, u64>::new();
                while let Some((key, AdmissionPayloadFingerprint(value))) = map.next_entry()? { values.insert(key, value); }
                Ok(fingerprint(5, values))
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct AdmissionSnapshotProjection {
    to_cutex_session_id: String,
    state: String,
    semantic_sha256: Option<String>,
    a2_submission_id: Option<String>,
    a4_receipt: Option<AdmissionTurnProjection>,
    local_inbox_receipt: Option<Value>,
    external_input: Option<AdmissionEnvelopeProjection>,
    external_input_receipt: Option<AdmissionTurnProjection>,
    external_input_last_observed: Option<AdmissionStatusProjection>,
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
struct AdmissionEnvelopeProjection { message: AdmissionDeliveryProjection }
#[derive(Clone, Debug, Deserialize, PartialEq)]
struct AdmissionDeliveryProjection { delivery: crate::app_server::external_input::Delivery }
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct AdmissionTurnProjection { turn_id: String }
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct AdmissionStatusProjection { delivery_state: crate::app_server::external_input::DeliveryState }
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct AdmissionMetaProjection { context_turn_id: Option<String> }

impl From<&StoredAgentBusMessage> for AdmissionMessageProjection {
    fn from(stored: &StoredAgentBusMessage) -> Self {
        let snapshot = &stored.snapshot;
        Self {
            owner_carry: stored.owner_carry.clone(), owner_hold: stored.owner_hold,
            owner_skip_wait_at: stored.owner_skip_wait_at,
            settlement: settlement_view(stored, Utc::now()),
            canonical_envelope: stored.canonical_envelope.as_ref().map(|message| {
                AdmissionCanonicalProjection {
                    id: message.id.clone(),
                    kind: message.kind.clone(),
                    from: message.from.clone(),
                    to: message.to.clone(),
                    from_cutex_session_id: message.from_cutex_session_id.clone(),
                    to_cutex_session_id: message.to_cutex_session_id.clone(),
                    delivery_mode: message.delivery_mode.clone(),
                    trigger_turn: message.trigger_turn,
                    created_at_epoch_secs: message.created_at_epoch_secs,
                    sender_kind: message.sender_kind.clone(),
                    control_type: message.control_type.clone(),
                    control_payload: message.control_payload.as_ref().map(|payload| {
                        AdmissionPayloadFingerprint::deserialize(payload)
                            .expect("JSON value is a valid admission fingerprint")
                    }),
                    external_action_id: message.external_action_id.clone(),
                    external_message_id: message.external_message_id.clone(),
                }
            }),
            snapshot: AdmissionSnapshotProjection {
                to_cutex_session_id: snapshot.to_cutex_session_id.clone(),
                state: snapshot.state.clone(),
                semantic_sha256: snapshot.semantic_sha256.clone(),
                a2_submission_id: snapshot.a2_submission_id.clone(),
                a4_receipt: snapshot
                    .a4_receipt
                    .as_ref()
                    .map(|receipt| AdmissionTurnProjection {
                        turn_id: receipt.turn_id.clone(),
                    }),
                local_inbox_receipt: snapshot.local_inbox_receipt.clone(),
                external_input: snapshot.external_input.as_ref().map(|envelope| {
                    AdmissionEnvelopeProjection {
                        message: AdmissionDeliveryProjection {
                            delivery: envelope.message.delivery.clone(),
                        },
                    }
                }),
                external_input_receipt: snapshot.external_input_receipt.as_ref().map(|receipt| {
                    AdmissionTurnProjection {
                        turn_id: receipt.turn_id.clone(),
                    }
                }),
                external_input_last_observed: snapshot.external_input_last_observed.as_ref().map(
                    |status| AdmissionStatusProjection {
                        delivery_state: status.delivery_state.clone(),
                    },
                ),
            },
            queued_at: stored.queued_at.clone(),
            admission_started_idle: stored.admission_started_idle,
            meta: stored.meta.as_ref().map(|meta| AdmissionMetaProjection {
                context_turn_id: meta.context_turn_id.clone(),
            }),
        }
    }
}

type AdmissionProjectionMap = BTreeMap<String, AdmissionMessageProjection>;

fn admission_candidate(stored: &StoredAgentBusMessage) -> bool {
    !settlement_closed(stored)
        && (stored.admission_started_idle
            || matches!(
                stored.snapshot.state.as_str(),
                "pending" | "inbox_accepted" | "stale_held"
            ))
}

fn admission_projections(store: &AgentBusMessageStore) -> AdmissionProjectionMap {
    crate::store::metrics::note(
        "bus-messages",
        crate::store::OpCounts {
            rows_visited: store.messages.len() as u64,
            ..Default::default()
        },
    );
    store
        .messages
        .iter()
        .filter(|(_, stored)| admission_candidate(stored))
        .map(|(id, stored)| (id.clone(), AdmissionMessageProjection::from(stored)))
        .collect()
}

fn projection_pending(row: &AdmissionMessageProjection) -> bool {
    matches!(
        row.snapshot.state.as_str(),
        "pending" | "inbox_accepted" | "stale_held"
    )
}

fn projection_turn(row: &AdmissionMessageProjection) -> Option<String> {
    if !row.admission_started_idle {
        return None;
    }
    row.snapshot
        .external_input_receipt
        .as_ref()
        .map(|r| r.turn_id.as_str())
        .or_else(|| row.snapshot.a4_receipt.as_ref().map(|r| r.turn_id.as_str()))
        .or_else(|| {
            row.snapshot
                .local_inbox_receipt
                .as_ref()
                .and_then(|r| r.get("turnId"))
                .and_then(Value::as_str)
        })
        .or_else(|| row.meta.as_ref().and_then(|m| m.context_turn_id.as_deref()))
        .filter(|turn| !turn.is_empty())
        .map(str::to_owned)
}

struct AdmissionIndex {
    generation: Option<u64>,
    observation_generation: Option<u64>,
    observation_unavailable: bool,
    sessions: BTreeMap<String, std::collections::BTreeSet<String>>,
    fingerprints: BTreeMap<String, AdmissionProjectionMap>,
    started_turns: BTreeMap<String, std::collections::BTreeSet<String>>,
    turn_counts: BTreeMap<(String, String), usize>,
    messages: AdmissionProjectionMap,
    position: Option<super::hot_store::bus_changes::Position>,
    observation_position: Option<super::hot_store::bus_changes::Position>,
    db: Option<std::sync::Arc<crate::store::StoreDb>>,
}

impl AdmissionIndex {
    fn new(store: &AgentBusMessageStore, generation: Option<u64>) -> Self {
        let mut index = Self::from_projection(admission_projections(store), generation);
        index.observation_generation = store.observation_generation;
        index.observation_unavailable = store.observation_unavailable;
        index
    }

    fn from_projection(messages: AdmissionProjectionMap, generation: Option<u64>) -> Self {
        let mut index = Self {
            generation,
            observation_generation: None,
            observation_unavailable: false,
            sessions: BTreeMap::new(),
            fingerprints: BTreeMap::new(),
            started_turns: BTreeMap::new(),
            turn_counts: BTreeMap::new(),
            messages: BTreeMap::new(),
            position: None,
            observation_position: None,
            db: None,
        };
        for (id, row) in messages {
            index.replace(&id, Some(row));
        }
        index
    }

    fn replace(&mut self, id: &str, row: Option<AdmissionMessageProjection>) {
        if let Some(old) = self.messages.remove(id) {
            let session = &old.snapshot.to_cutex_session_id;
            if projection_pending(&old) {
                if let Some(ids) = self.sessions.get_mut(session) {
                    ids.remove(id);
                    if ids.is_empty() {
                        self.sessions.remove(session);
                    }
                }
                if let Some(rows) = self.fingerprints.get_mut(session) {
                    rows.remove(id);
                    if rows.is_empty() {
                        self.fingerprints.remove(session);
                    }
                }
            }
            if let Some(turn) = projection_turn(&old) {
                let key = (session.clone(), turn.clone());
                let count = self.turn_counts.get_mut(&key).expect("indexed turn count");
                *count -= 1;
                if *count == 0 {
                    self.turn_counts.remove(&key);
                    if let Some(turns) = self.started_turns.get_mut(session) {
                        turns.remove(&turn);
                        if turns.is_empty() {
                            self.started_turns.remove(session);
                        }
                    }
                }
            }
        }
        if let Some(row) = row {
            let session = &row.snapshot.to_cutex_session_id;
            if projection_pending(&row) {
                self.sessions
                    .entry(session.clone())
                    .or_default()
                    .insert(id.into());
                self.fingerprints
                    .entry(session.clone())
                    .or_default()
                    .insert(id.into(), row.clone());
            }
            if let Some(turn) = projection_turn(&row) {
                *self
                    .turn_counts
                    .entry((session.clone(), turn.clone()))
                    .or_default() += 1;
                self.started_turns
                    .entry(session.clone())
                    .or_default()
                    .insert(turn);
            }
            self.messages.insert(id.into(), row);
        }
    }

    fn apply(&mut self, changes: Vec<(String, Option<AdmissionMessageProjection>)>) {
        let mut notify = std::collections::BTreeSet::new();
        let mut old_turns = BTreeMap::new();
        for (id, new) in &changes {
            let old = self.messages.get(id);
            let old_pending = old.filter(|row| projection_pending(row));
            let new_pending = new.as_ref().filter(|row| projection_pending(row));
            if old_pending != new_pending {
                for row in old_pending.into_iter().chain(new_pending) {
                    notify.insert(row.snapshot.to_cutex_session_id.clone());
                }
            }
            for row in old.into_iter().chain(new.as_ref()) {
                if let Some(turn) = projection_turn(row) {
                    let key = (row.snapshot.to_cutex_session_id.clone(), turn);
                    old_turns
                        .entry(key.clone())
                        .or_insert_with(|| self.turn_counts.contains_key(&key));
                }
            }
        }
        for (id, row) in changes {
            self.replace(&id, row);
        }
        for ((session, turn), present) in old_turns {
            if present != self.turn_counts.contains_key(&(session.clone(), turn)) {
                notify.insert(session);
            }
        }
        for session in notify {
            super::admission::changed(&session);
        }
    }

    fn notify_changes(&self, previous: Option<&Self>) {
        let sessions = self
            .fingerprints
            .keys()
            .chain(self.started_turns.keys())
            .chain(
                previous
                    .into_iter()
                    .flat_map(|old| old.fingerprints.keys().chain(old.started_turns.keys())),
            )
            .collect::<std::collections::BTreeSet<_>>();
        for session in sessions {
            if previous.and_then(|old| old.fingerprints.get(session))
                != self.fingerprints.get(session)
                || previous.and_then(|old| old.started_turns.get(session))
                    != self.started_turns.get(session)
            {
                super::admission::changed(session);
            }
        }
    }
}

fn notify_projection_changes(old: &AdmissionProjectionMap, new: &AdmissionProjectionMap) {
    let before = AdmissionIndex::from_projection(old.clone(), None);
    let after = AdmissionIndex::from_projection(new.clone(), None);
    after.notify_changes(Some(&before));
}

/// Rebuild only scheduling candidates on cold start/explicit resync; ordinary
/// catch-up uses the S0 cursor and tombstones, then point-loads dirty IDs.
fn refresh_index(database: &Path, index: &mut Option<AdmissionIndex>) -> anyhow::Result<bool> {
    use super::hot_store::{
        self,
        bus_changes::{self, Delta},
    };
    let db = index
        .as_ref()
        .and_then(|i| i.db.clone())
        .map(Ok)
        .unwrap_or_else(|| bus_changes::open(database))?;
    db.read(|tx| {
        let business = bus_changes::delta(
            tx,
            &db,
            "agent_bus",
            index.as_ref().and_then(|i| i.position.as_ref()),
        )?;
        let observations = bus_changes::delta(
            tx,
            &db,
            settlement_state::EVIDENCE_STORE,
            index.as_ref().and_then(|i| i.observation_position.as_ref()),
        )
        .ok();
        let bus_position = match &business {
            Delta::Rows { position, .. } | Delta::Resync(position) => position.clone(),
        };
        let observation_position = observations.as_ref().map(|delta| match delta {
            Delta::Rows { position, .. } | Delta::Resync(position) => position.clone(),
        });
        let mut keys = std::collections::BTreeSet::new();
        let resync = index.is_none()
            || index.as_ref().is_some_and(|i| i.observation_unavailable)
            || matches!(&business, Delta::Resync(_))
            || !matches!(&observations, Some(Delta::Rows { .. }));
        if let Delta::Rows { keys: dirty, .. } = &business {
            keys.extend(
                dirty
                    .iter()
                    .filter(|(c, _)| c == "message")
                    .map(|(_, id)| id.clone()),
            );
        }
        if let Some(Delta::Rows { keys: dirty, .. }) = &observations {
            keys.extend(
                dirty
                    .iter()
                    .filter(|(c, _)| c == "evidence")
                    .map(|(_, id)| id.clone()),
            );
        }
        let changed = resync
            || index.as_ref().is_none_or(|i| {
                i.position.as_ref() != Some(&bus_position)
                    || i.observation_position != observation_position
            });
        if !changed {
            return Ok(false);
        }
        let version = hot_store::verified_row(tx.sql(), "agent_bus", "state", "version")?;
        let decode =
            |mut rows: super::hot_store::Rows| -> anyhow::Result<(AgentBusMessageStore, bool)> {
                if let Some(version) = &version {
                    rows.insert(("state".into(), "version".into()), version.clone());
                }
                let mut store = bus_store_from_rows(&rows)?;
                let available = settlement_state::observe_selected(tx.sql(), &mut store.messages);
                Ok((store, available))
            };
        let mut unavailable = observations.is_none();
        if resync {
            let mut refreshed =
                AdmissionIndex::from_projection(BTreeMap::new(), bus_position.generation);
            let mut after = None;
            while bus_position.generation.is_some() {
                let (page, next) = hot_store::admission_page(
                    tx.sql(),
                    after.as_deref(),
                    crate::store::PageBudget::LIST_DEFAULT,
                )?;
                let (store, available) = decode(page)?;
                unavailable |= !available;
                for (id, row) in admission_projections(&store) {
                    refreshed.replace(&id, Some(row));
                }
                if next.is_none() {
                    break;
                }
                after = next;
            }
            refreshed.notify_changes(index.as_ref());
            *index = Some(refreshed);
        } else {
            let rows = bus_changes::keyed_rows(
                tx.sql(),
                "agent_bus",
                keys.iter().cloned().map(|id| ("message".into(), id)),
            )?;
            let (store, available) = decode(rows)?;
            unavailable |= !available;
            let changes = keys
                .into_iter()
                .map(|id| {
                    let row = store
                        .messages
                        .get(&id)
                        .filter(|m| admission_candidate(m))
                        .map(AdmissionMessageProjection::from);
                    (id, row)
                })
                .collect();
            index.as_mut().unwrap().apply(changes);
        }
        let index = index.as_mut().unwrap();
        index.generation = bus_position.generation;
        index.observation_generation = observation_position.as_ref().and_then(|p| p.generation);
        index.observation_unavailable = unavailable;
        index.position = Some(bus_position);
        index.observation_position = observation_position;
        index.db = Some(db.clone());
        Ok(true)
    })
}

fn bus_admission_timing(
    message: &AgentBusMessage,
    frozen: Option<&crate::app_server::external_input::Envelope>,
    now: DateTime<Utc>,
    wait: Option<std::time::Duration>,
) -> (String, Option<String>) {
    use crate::app_server::external_input::Delivery;
    // An approval decision notice waits for nothing (023).
    let wait = if crate::agent_bus::delivery::is_approval_notice(message) { Some(std::time::Duration::ZERO) } else { wait };
    if let Some(frozen) = frozen {
        return (if frozen.message.delivery == Delivery::Soon { "nextStep" } else { "afterTurn" }.into(), None);
    }
    if message.delivery_mode == crate::agent_bus::delivery::AgentDeliveryMode::Soon {
        return ("nextStep".into(), None);
    }
    if crate::member_requests::is_director_wake(message) {
        return ("afterTurn".into(), None);
    }
    let Some(wait) = wait else { return ("afterTurn".into(), None); };
    // Runtime bridges compare this Duration against whole-second message age.
    // A fractional wait therefore becomes eligible on the next whole second;
    // truncating it advertised nextStep before either runtime could take it.
    let wait_secs = wait.as_secs().saturating_add(u64::from(wait.subsec_nanos() != 0));
    let due = message.created_at_epoch_secs.saturating_add(wait_secs).min(i64::MAX as u64) as i64;
    if now.timestamp() >= due {
        ("nextStep".into(), None)
    } else {
        ("afterTurn".into(), DateTime::<Utc>::from_timestamp(due, 0).map(|at| at.to_rfc3339()))
    }
}

/// One parsed, validated version of the state file, keyed by its identity.
struct CachedStore {
    generation: u64,
    store: AgentBusMessageStore,
    position: Option<super::hot_store::bus_changes::Position>,
}

/// Loads the state under the repository lock, reusing the cached parse while
/// the file identity is unchanged. Every writer replaces the file atomically
/// under the same cross-process lock, so another version has another stamp.
fn fresh_store<'a>(
    cache: &'a mut Option<CachedStore>,
    path: &Path,
) -> anyhow::Result<(std::borrow::Cow<'a, AgentBusMessageStore>, Option<u64>)> {
    use super::hot_store::bus_changes::{self, Delta};
    let database = bus_database_path(path);
    super::hot_store::prepare(&database)?;
    let db = bus_changes::open(&database)?;
    let caught_up = if let Some(entry) = cache.as_mut() {
        db.read(
            |tx| match bus_changes::delta(tx, &db, "agent_bus", entry.position.as_ref())? {
                Delta::Resync(_) => Ok(false),
                Delta::Rows { position, mut keys } => {
                    if !keys.is_empty() {
                        let dirty_keys = keys.clone();
                        keys.insert(("state".into(), "version".into()));
                        let rows = bus_changes::keyed_rows(tx.sql(), "agent_bus", keys)?;
                        let mut changed = bus_store_from_rows(&rows)?;
                        if !settlement_state::observe_selected(tx.sql(), &mut changed.messages) {
                            entry.store.observation_generation = None;
                        }
                        entry.store.version = changed.version;
                        for (collection, key) in dirty_keys {
                            match collection.as_str() {
                                "message" => {
                                    if let Some(row) = changed.messages.remove(&key) {
                                        entry.store.messages.insert(key, row);
                                    } else {
                                        entry.store.messages.remove(&key);
                                    }
                                }
                                "live-discard" => {
                                    if let Some(row)=changed.live_discards.remove(&key){entry.store.live_discards.insert(key,row);}else{entry.store.live_discards.remove(&key);}
                                }
                                "recovery" => {
                                    if let Some(row) =
                                        changed.external_recovery_actions.remove(&key)
                                    {
                                        entry.store.external_recovery_actions.insert(key, row);
                                    } else {
                                        entry.store.external_recovery_actions.remove(&key);
                                    }
                                }
                                "state" if key == "version" => {}
                                _ => anyhow::bail!("unknown bus change row {collection}/{key}"),
                            }
                        }
                    }
                    entry.generation = position.generation.unwrap_or(0);
                    entry.position = Some(position);
                    Ok(true)
                }
            },
        )?
    } else {
        false
    };
    if !caught_up {
        *cache = None;
        let loaded = super::hot_store::load_or_migrate(
            &database,
            "agent_bus",
            path,
            decode_legacy_bus_store,
            |rows| bus_store_from_rows(rows).map(|_| ()),
        )?;
        let store = bus_store_from_rows(&loaded.rows)?;
        if loaded.exists {
            let position = db.read(|tx| bus_changes::position(tx, &db, "agent_bus"))?;
            *cache = Some(CachedStore {
                generation: loaded.generation,
                store,
                position: Some(position),
            });
        } else {
            return Ok((std::borrow::Cow::Owned(store), None));
        }
    }
    let entry = cache.as_mut().expect("cache filled above");
    settlement_state::refresh_observations(entry, &database)?;
    Ok((
        std::borrow::Cow::Borrowed(&entry.store),
        Some(entry.generation),
    ))
}

/// Like [`fresh_store`], but hands out the store itself and empties the
/// cache. The stamp is `None` when the version must not be cached (no file
/// yet, or it changed while it was read).
fn take_store(
    cache: &mut Option<CachedStore>,
    path: &Path,
) -> anyhow::Result<(
    AgentBusMessageStore,
    u64,
    bool,
)> {
    match fresh_store(cache, path)? {
        (std::borrow::Cow::Owned(store), generation) => return Ok((store, generation.unwrap_or(0), false)),
        (std::borrow::Cow::Borrowed(_), _) => {}
    }
    let entry = cache.take().expect("fresh store populated cache");
    Ok((entry.store, entry.generation, true))
}

fn empty_store() -> AgentBusMessageStore {
    AgentBusMessageStore {
        observation_generation: None,
        observation_unavailable: false,
        external_recovery_actions: BTreeMap::new(),
        version: 2,
        messages: BTreeMap::new(),
        live_discards: BTreeMap::new(),
    }
}

fn validate_store(store: AgentBusMessageStore) -> anyhow::Result<AgentBusMessageStore> {
    if !matches!(store.version, 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10) {
        anyhow::bail!("unsupported management v2 agent-bus state version");
    }
    for (id,tombstone) in &store.live_discards {
        anyhow::ensure!(store.version>=10 && id==&tombstone.message_id && !id.is_empty() && id.len()<=512
            && !tombstone.reason.trim().is_empty() && tombstone.reason.len()<=1024 && tombstone.by=="owner"
            && tombstone.expires_at.is_none(),"invalid live-only owner discard");
        if let Some(sha)=&tombstone.semantic_sha256 {validate_semantic_sha256(sha)?;}
    }
    if store.version < 5
        && store
            .messages
            .values()
            .any(|m| m.snapshot.presentation.is_some())
    {
        anyhow::bail!("presentation obligation requires Bus state v5");
    }
    for m in store.messages.values() {
        if m.owner_carry.is_some() || m.owner_hold {
            anyhow::ensure!(store.version >= 8, "owner bus policy requires Bus state v8");
            anyhow::ensure!(!(m.owner_hold && m.owner_carry.is_some()), "held carry is invalid");
        }
        if let Some(owner_input) = &m.owner_carry {
            anyhow::ensure!(!owner_input.trim().is_empty() && m.snapshot.external_input.is_some(),
                "carry reservation requires its frozen identity");
        }
        if let Some(settlement) = &m.settlement {
            anyhow::ensure!(store.version >= 8, "message settlement requires Bus state v8");
            anyhow::ensure!(settlement.owner_request.is_none() || store.version>=10,"owner follow-up requires Bus state v10");
            validate_settlement_record(m, settlement)?;
        }
        if let Some(canonical) = &m.canonical_envelope {
            if canonical.control_type.as_deref()
                == Some(crate::agent_bus::job_completion::SCHEMA_V2)
            {
                anyhow::ensure!(store.version >= 6, "frozen Job view requires Bus state v6");
                crate::agent_bus::job_completion::FrozenProjection::from_message(canonical)?;
            }
        }
        if let Some(envelope) = &m.snapshot.external_input {
            anyhow::ensure!(
                envelope.version != 2 || store.version >= 6,
                "structured view requires Bus state v6"
            );
            if envelope.version == 2 {
                envelope.validate()?;
            }
        }
        if let Some(p) = &m.snapshot.presentation {
            anyhow::ensure!(
                matches!(p.version, 1 | 2)
                    && m.snapshot.semantic_sha256.as_deref() == Some(&p.canonical_sha256),
                "invalid presentation obligation"
            );
            let canonical = m
                .canonical_envelope
                .as_ref()
                .context("presentation canonical absent")?;
            let expected = crate::app_server::presentation::Obligation::job_version(
                canonical,
                &p.canonical_sha256,
                p.version,
            )?;
            anyhow::ensure!(
                expected.presentation == p.presentation,
                "presentation template/canonical conflict"
            );
            if let Some(frozen) = &p.frozen {
                frozen.validate()?;
                anyhow::ensure!(
                    frozen.owner_id == m.snapshot.to_cutex_session_id
                        && frozen.presentation == p.presentation,
                    "presentation frozen conflict"
                );
            }
            if let Some(receipt) = &p.receipt {
                receipt.validate()?;
                anyhow::ensure!(
                    p.frozen.as_ref() == Some(receipt) && p.commit_generation.is_some(),
                    "presentation receipt without frozen commit"
                );
            }
        }
    }
    Ok(store)
}

fn load_store_unchecked(path: &Path) -> anyhow::Result<AgentBusMessageStore> {
    match fs::read(path) {
        Ok(bytes) => {
            let store: AgentBusMessageStore = serde_json::from_slice(&bytes)?;
            Ok(store)
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(empty_store()),
        Err(error) => Err(error).with_context(|| {
            format!(
                "failed to read management v2 agent-bus state: {}",
                path.display()
            )
        }),
    }
}

fn validate_semantic_sha256(value: &str) -> anyhow::Result<()> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        anyhow::bail!("agent-bus semanticSha256 must be 64 lowercase hexadecimal characters");
    }
    Ok(())
}

fn open_private_lock(path: &Path) -> anyhow::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;

        options.mode(0o600);
    }
    let file = options.open(path)?;
    secure_file(path)?;
    Ok(file)
}

#[cfg(unix)]
fn secure_directory(path: &Path) -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt;

    fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    Ok(())
}

#[cfg(not(unix))]
fn secure_directory(_path: &Path) -> anyhow::Result<()> {
    Ok(())
}

#[cfg(unix)]
fn secure_file(path: &Path) -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt;

    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    Ok(())
}

#[cfg(not(unix))]
fn secure_file(_path: &Path) -> anyhow::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cleanup_receipts_keep_pauses_control_links_and_pagination() {
        let (asks, root) = crate::asks::store::tests::temp_store("receipt-pause");
        let fixture = root.clone();
        let writer = AgentBusMessageRepository::open(&fixture).unwrap();
        writer
            .record_queued_isolated(system_queued_message("accepted"))
            .unwrap();
        let mut messages = persisted_store(&fixture);
        let template = messages.messages.values().next().unwrap().clone();
        messages.messages.clear();
        let now = Utc::now();
        let linked = asks
            .with_state(|state| {
                crate::asks::control::turn_stop(state, "owner", true, now);
                crate::asks::agent_pause::pause(state, "agent", "owner", None, now);
                state.project_control.projects.insert("p".into(),serde_json::from_value(json!({
                    "projectId":"p","epoch":1,"pauseId":"paused","members":["project"],
                    "excludedSessionIds":[],"mode":"afterTurn","scope":"members","membershipRevision":1
                })).unwrap());
                let id = state
                    .create_ask(crate::asks::store::tests::new_ask("linked", "hello"), now)
                    .unwrap()
                    .0
                    .ask_id;
                let row = state.asks.get_mut(&id).unwrap();
                row.closed = Some(crate::asks::model::CloseOutcome::Completed);
                row.execution = crate::asks::model::ExecutionState::Answered;
                id
            })
            .unwrap();
        for id in ["project", "owner", "agent", "linked"] {
            let mut row = template.clone();
            row.snapshot.message_id = id.into();
            row.snapshot.state = "inbox_accepted".into();
            row.snapshot.to_cutex_session_id = id.into();
            row.snapshot.local_inbox_receipt = Some(json!({"durable":true}));
            let msg = row.canonical_envelope.as_mut().unwrap();
            msg.id = id.into();
            if id == "linked" {
                msg.control_payload = Some(json!({"askId":linked}));
            }
            messages.messages.insert(id.into(), row);
        }
        let legacy = root.join("legacy");
        fs::create_dir_all(&legacy).unwrap();
        fs::write(
            legacy.join(AGENT_BUS_STATE_FILE),
            serde_json::to_vec(&messages).unwrap(),
        )
        .unwrap();
        let reader = AgentBusMessageRepository::open_read_only(&legacy);
        replace_persisted_store(&fixture, &messages);
        asks.clear_test_snapshot();
        assert!(asks
            .overview(crate::asks::overview::Scope::Admission)
            .unwrap()
            .asks
            .contains_key(&linked));
        let expected = reader
            .cleanup_next_steps_with(|_| asks.history_snapshot())
            .unwrap();
        let observed = reader.cleanup_next_steps(&asks).unwrap();
        let sqlite = AgentBusMessageRepository::open_read_only(&fixture);
        let actual = sqlite.cleanup_next_steps(&asks).unwrap();
        assert_eq!(
            serde_json::to_value(&actual).unwrap(),
            serde_json::to_value(&expected).unwrap()
        );
        for (key, rows) in [("full", &expected), ("projected", &observed)] {
            for (session, row) in rows {
                eprintln!(
                    "REVIEW {key} {session} held={:?} linked={}",
                    row.held,
                    row.ask_id.is_some()
                );
            }
        }
        assert_eq!(expected.len(), 4);
        assert_eq!(
            serde_json::to_value(&observed).unwrap(),
            serde_json::to_value(&expected).unwrap()
        );
        let pages = |rows: &[(String, super::super::admission::AdmissionNextStep)]| {
            use super::super::admission_cleanup::{list_receipts, ReceiptListQuery};
            let mut result = Vec::new();
            let mut query = ReceiptListQuery {
                limit: Some(1),
                ..Default::default()
            };
            loop {
                let page = list_receipts(
                    rows.iter().map(|(session, _)| session.clone()),
                    &query,
                    now,
                    |session| {
                        Ok(super::super::admission::AdmissionSnapshot {
                            next_step: rows
                                .iter()
                                .filter(|(id, _)| id == session)
                                .map(|(_, row)| row.clone())
                                .collect(),
                            ..Default::default()
                        })
                    },
                )
                .unwrap();
                query.cursor = page.next_cursor.clone();
                result.push(serde_json::to_value(page).unwrap());
                if query.cursor.is_none() {
                    break;
                }
                assert!(result.len() <= rows.len());
            }
            result
        };
        let actual_pages = pages(&actual);
        assert_eq!(actual_pages, pages(&expected));
        assert_eq!(actual_pages.len(), 3);
        for page in actual_pages {
            let row = &page["items"][0];
            let reason = match row["cutexSessionId"].as_str().unwrap() {
                "agent" | "project" => "agentPause",
                "owner" => "ownerStop",
                other => panic!("unexpected cleanup candidate: {other}"),
            };
            assert_eq!(row["nextStep"]["held"], reason);
        }
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn cleanup_retained_receipts_are_cold_read_only_and_exclude_context() {
        let root = std::env::temp_dir().join(format!("cutex-cleanup-read-{}", uuid::Uuid::new_v4()));
        let absent = root.join("absent");
        let asks = crate::asks::store::AskState::default();
        assert!(AgentBusMessageRepository::open_read_only(&absent).cleanup_next_steps_with(|_| Ok(asks.clone())).unwrap().is_empty());
        assert!(!absent.exists());
        let fixture = root.join("fixture");
        let writer = AgentBusMessageRepository::open(&fixture).unwrap();
        writer.record_queued_isolated(system_queued_message("retained body")).unwrap();
        let mut store = persisted_store(&fixture);
        let template = store.messages.values().next().unwrap().clone();
        store.messages.clear();
        for id in ["pending", "inbox_accepted", "stale_held", "unaccepted", "a4", "native-context", "passive", "removed", "delivered"] {
            let mut stored = template.clone();
            stored.snapshot.message_id = id.into();
            stored.snapshot.to_cutex_session_id = format!("retained-{id}");
            stored.snapshot.local_inbox_receipt = Some(json!({"durable":true}));
            let message = stored.canonical_envelope.as_mut().unwrap();
            message.id = id.into();
            if matches!(id, "pending" | "inbox_accepted" | "stale_held" | "delivered") {
                stored.snapshot.state = id.into();
            }
            if id == "unaccepted" { stored.snapshot.local_inbox_receipt = None; }
            if id == "passive" { message.delivery_mode = crate::agent_bus::delivery::AgentDeliveryMode::Passive; }
            if id == "removed" { message.sender_kind = crate::agent_bus::model::AgentMessageKind::TaskServiceSystem; }
            if id == "a4" {
                stored.snapshot.a4_receipt = Some(serde_json::from_value(json!({
                    "receiptId":"receipt", "responseItemId":"item", "turnId":"turn", "rolloutOrdinal":1
                })).unwrap());
            }
            if id == "native-context" {
                stored.snapshot.external_input_last_observed = Some(serde_json::from_value(json!({
                    "messageId":id, "semanticSha256":"a".repeat(64), "deliveryState":"context_persisted",
                    "receipt":null, "processing":{"state":"none", "attemptId":null, "reason":null}
                })).unwrap());
            }
            store.messages.insert(id.into(), stored);
        }
        let legacy = root.join("legacy");
        fs::create_dir_all(&legacy).unwrap();
        let path = legacy.join(AGENT_BUS_STATE_FILE);
        let bytes = serde_json::to_vec(&store).unwrap();
        fs::write(&path, &bytes).unwrap();
        let modified = fs::metadata(&path).unwrap().modified().unwrap();
        let reader = AgentBusMessageRepository::open_read_only(&legacy);
        for _ in 0..2 {
            let rows = reader.cleanup_next_steps_with(|_| Ok(asks.clone())).unwrap();
            assert_eq!(rows.iter().map(|(_, row)| row.id.as_str()).collect::<Vec<_>>(), ["inbox_accepted", "pending", "stale_held"]);
            assert!(rows.iter().all(|(session, row)| session == &format!("retained-{}", row.id)
                && row.wait_reason.as_deref() == Some("nativeReceipt") && !row.eligible));
        }
        assert_eq!(fs::read(&path).unwrap(), bytes);
        assert_eq!(fs::metadata(&path).unwrap().modified().unwrap(), modified);
        assert!(!legacy.join(AGENT_BUS_LOCK_FILE).exists());
        assert!(!legacy.join(super::super::hot_store::DATABASE_FILE).exists());
        assert!(reader.admission_index.lock().unwrap().is_none());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn cleanup_shared_projection_excludes_closed_followup_without_admission() {
        let root = std::env::temp_dir().join(format!("cutex-cleanup-closed-{}", uuid::Uuid::new_v4()));
        let writer = AgentBusMessageRepository::open(&root).unwrap();
        writer.record_queued_isolated(system_queued_message("body")).unwrap();
        let mut stored = persisted_store(&root).messages.into_values().next().unwrap();
        stored.snapshot.local_inbox_receipt = Some(json!({"durable":true}));
        let asks = crate::asks::store::AskState::default();
        let project = |stored: &StoredAgentBusMessage| AgentBusMessageRepository::project_pending_admission(
            stored, &stored.snapshot.to_cutex_session_id, &asks, Utc::now(), None, &|_| false,
        );
        assert!(project(&stored).is_some());
        // Exercise the exact closure guard of the shared pure projection.
        stored.settlement = Some(serde_json::from_value(json!({
            "evidenceToken":"token", "evidence":{
                "schemaVersion":1,"runtime":"claude","recipientId":"recipient","runtimeGeneration":1,
                "threadId":"thread","messageId":"message","semanticSha256":"a".repeat(64),
                "localSemanticSha256":"b".repeat(64),"attemptId":uuid::Uuid::new_v4().to_string(),
                "processingState":"held","actualTurnId":"turn","terminalStatus":"completed",
                "observedAt":Utc::now(),"observationSha256":"c".repeat(64)
            }, "closure":{"actor":"owner","closedAt":Utc::now(),"reason":"done","requestId":"request"}
        })).unwrap());
        assert!(project(&stored).is_none());
        fs::remove_dir_all(root).unwrap();
    }

    fn sqlite_generation(root: &Path) -> u64 {
        super::super::hot_store::generation(
            &root.join(super::super::hot_store::DATABASE_FILE),
            "agent_bus",
        ).unwrap().unwrap()
    }

    fn persisted_store(root: &Path) -> AgentBusMessageStore {
        let loaded = super::super::hot_store::verified_rows(
            &root.join(super::super::hot_store::DATABASE_FILE),
            "agent_bus",
        ).unwrap().unwrap();
        bus_store_from_rows(&loaded.rows).unwrap()
    }

    fn replace_persisted_store(root: &Path, store: &AgentBusMessageStore) {
        let database = root.join(super::super::hot_store::DATABASE_FILE);
        let generation = sqlite_generation(root);
        let before = super::super::hot_store::verified_rows(&database, "agent_bus")
            .unwrap()
            .unwrap()
            .rows;
        let changes = bus_changes(store, DirtyRows::All, before).unwrap();
        super::super::hot_store::commit(&database, "agent_bus", generation, changes).unwrap();
    }

    #[test]
    fn provider_reconciliation_matches_exact_external_id_sender_and_control_and_refuses_ambiguity(){
        let root=std::env::temp_dir().join(format!("director-bus-reconcile-{}",uuid::Uuid::new_v4()));
        let repository=AgentBusMessageRepository::open(&root).unwrap();
        let mut queued=system_queued_message("original instructions");
        queued.canonical_envelope.from=crate::agent_management::AGENT_MANAGEMENT_SYSTEM_SENDER.into();
        queued.canonical_envelope.control_type=Some("adoption".into());
        repository.record_queued_isolated(queued).unwrap();
        assert_eq!(repository.snapshot_by_external_message_id("event-1","adoption").unwrap().unwrap().message_id,"jsc_stable");
        assert!(repository.snapshot_by_external_message_id("event-1","notice").unwrap().is_none());
        assert!(repository.snapshot_by_external_message_id("other","adoption").unwrap().is_none());
        repository.mutate(|store|{store.messages.get_mut("jsc_stable").unwrap().canonical_envelope.as_mut().unwrap().from="ordinary agent".into();Ok(())}).unwrap();
        assert!(repository.snapshot_by_external_message_id("event-1","adoption").unwrap().is_none());
        repository.mutate(|store|{
            let existing=store.messages.get_mut("jsc_stable").unwrap();existing.canonical_envelope.as_mut().unwrap().from=crate::agent_management::AGENT_MANAGEMENT_SYSTEM_SENDER.into();
            let mut duplicate=existing.clone();duplicate.snapshot.message_id="duplicate".into();duplicate.canonical_envelope.as_mut().unwrap().id="duplicate".into();store.messages.insert("duplicate".into(),duplicate);Ok(())
        }).unwrap();
        assert!(repository.snapshot_by_external_message_id("event-1","adoption").is_err());
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn repeated_pending_error_and_duplicate_queue_neither_rewrite_nor_lose_writes() {
        let root = std::env::temp_dir().join(format!("cutex-bus-pending-{}", uuid::Uuid::new_v4()));
        let first = AgentBusMessageRepository::open(&root).unwrap();
        let second = AgentBusMessageRepository::open(&root).unwrap();
        let queued = system_queued_message("pending body");
        let id = queued.message_id.clone();
        assert!(first.record_queued_isolated(queued.clone()).unwrap());
        // Same message again: accepted as a duplicate, nothing rewritten.
        let generation = sqlite_generation(&root);
        assert!(!first.record_queued_isolated(queued).unwrap());
        assert_eq!(sqlite_generation(&root), generation);
        first.record_external_input_error(&id, "native pending").unwrap();
        let generation = sqlite_generation(&root);
        for _ in 0..3 {
            first.record_external_input_error(&id, "native pending").unwrap();
        }
        assert_eq!(sqlite_generation(&root), generation, "same error must not rewrite");
        assert_eq!(
            second.get(&id).unwrap().unwrap().snapshot.error,
            Some(json!({"code":"external_input_pending","message":"native pending"}))
        );
        // A new error is written and seen by the other repository (process).
        first.record_external_input_error(&id, "native pending 2").unwrap();
        assert!(sqlite_generation(&root) > generation);
        assert_eq!(
            second.get(&id).unwrap().unwrap().snapshot.error.unwrap()["message"],
            "native pending 2"
        );
        // Point reads and failed keyed actions do not hydrate canonical history.
        // Migration stays lazy; an explicit compatibility read can still warm the cache.
        assert!(first.get(&id).unwrap().is_some());
        assert!(first.cache.lock().unwrap().is_none());
        assert!(first.record_external_input_error("missing-message", "x").is_err());
        assert!(first.presentation_error("missing-message", "x").is_err());
        assert!(first.begin_presentation_attempt("owner", "missing-message", 0).is_err());
        assert!(first.cache.lock().unwrap().is_none());
        let generation = sqlite_generation(&root);
        first.migrate_legacy_v1().unwrap();
        assert!(first.cache.lock().unwrap().is_none());
        first.read(|_| Ok(())).unwrap();
        assert!(first.cache.lock().unwrap().is_some());
        assert_eq!(sqlite_generation(&root), generation);
        // A failed update drops the possibly half-changed store: the next
        // read comes from the file, not from the aborted change.
        let failed: anyhow::Result<()> = first.mutate(|store| {
            store.messages.get_mut(&id).unwrap().snapshot.content = "aborted".into();
            anyhow::bail!("abort")
        });
        assert!(failed.is_err());
        assert_eq!(first.get(&id).unwrap().unwrap().snapshot.content, "pending body");
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn unchanged_mutation_is_not_rewritten_and_other_writers_are_seen() {
        let root = std::env::temp_dir().join(format!("cutex-bus-cache-{}", uuid::Uuid::new_v4()));
        let first = AgentBusMessageRepository::open(&root).unwrap();
        // Another process: its own repository (and cache) on the same root.
        let second = AgentBusMessageRepository::open(&root).unwrap();
        let queued = system_queued_message("original");
        let id = queued.message_id.clone();
        first.record_queued_isolated(queued).unwrap();
        let generation = sqlite_generation(&root);
        assert!(first.get(&id).unwrap().is_some());
        first.mutate(|_| Ok(())).unwrap();
        second.mutate(|store| {
            store.version = store.version.max(2);
            Ok(())
        })
        .unwrap();
        assert_eq!(sqlite_generation(&root), generation, "no-op mutations must not rewrite");
        // A real change by the other writer is visible through the cache.
        second
            .mutate(|store| {
                store.messages.get_mut(&id).unwrap().snapshot.content = "changed".into();
                Ok(())
            })
            .unwrap();
        assert!(sqlite_generation(&root) > generation);
        assert_eq!(first.get(&id).unwrap().unwrap().snapshot.content, "changed");
        // And this writer's own change is visible to the other one.
        first
            .mutate(|store| {
                store.messages.get_mut(&id).unwrap().snapshot.content = "again".into();
                Ok(())
            })
            .unwrap();
        assert_eq!(second.get(&id).unwrap().unwrap().snapshot.content, "again");
        assert_eq!(persisted_store(&root).messages[&id].snapshot.content, "again");
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    #[ignore = "private synthetic 1k/10k retained-message comparison benchmark"]
    fn benchmark_delivery_with_retained_messages() {
        eprintln!("items,json_bytes,legacy_delivery_ms,sqlite_delivery_ms");
        for items in [1_000, 10_000] {
            let root = std::env::temp_dir().join(format!(
                "cutex-bus-delivery-benchmark-{items}-{}",
                uuid::Uuid::new_v4()
            ));
            let repository = AgentBusMessageRepository::open(&root).unwrap();
            repository
                .record_queued_isolated(system_queued_message(&"x".repeat(4_000)))
                .unwrap();
            let template = persisted_store(&root).messages["jsc_stable"].clone();
            repository
                .mutate(|store| {
                    store.messages.clear();
                    for index in 0..items {
                        let id = format!("message-{index}");
                        let mut stored = template.clone();
                        stored.snapshot.message_id = id.clone();
                        stored.canonical_envelope.as_mut().unwrap().id = id.clone();
                        store.messages.insert(id, stored);
                    }
                    Ok(())
                })
                .unwrap();
            let mut legacy = persisted_store(&root);
            let legacy_path = root.join("legacy-benchmark.json");
            let initial = serde_json::to_vec_pretty(&legacy).unwrap();
            std::fs::write(&legacy_path, &initial).unwrap();
            let started = std::time::Instant::now();
            for index in 0..3 {
                legacy.messages.get_mut("message-0").unwrap().updated_at = format!("legacy-{index}");
                std::fs::write(&legacy_path, serde_json::to_vec_pretty(&legacy).unwrap()).unwrap();
            }
            let legacy_ms = started.elapsed().as_millis();
            let started = std::time::Instant::now();
            for index in 0..3 {
                repository
                    .mutate_message("message-0", |store| {
                        store.messages.get_mut("message-0").unwrap().updated_at = format!("sqlite-{index}");
                        Ok(())
                    })
                    .unwrap();
            }
            let sqlite_ms = started.elapsed().as_millis();
            eprintln!("{items},{},{legacy_ms},{sqlite_ms}", initial.len());
            fs::remove_dir_all(root).unwrap();
        }
    }

    include!("external_receipt_tests.rs");

    fn frozen_receipt_fixture(root: &Path) -> (String, crate::app_server::external_input::Envelope) {
        use crate::app_server::external_input::*;
        let repository = AgentBusMessageRepository::open(root).unwrap();
        let queued = system_queued_message("original");
        let owner = queued.to_cutex_session_id.clone();
        repository.record_queued_isolated(queued).unwrap();
        let frozen = repository
            .freeze_external_input(&owner, "jsc_stable", |m| {
                let mut e = Envelope {
                    version: 1,
                    view: None,
                    owner_id: owner.clone(),
                    thread_id: "native-test".into(),
                    runtime_generation: 1,
                    message: Message { images:vec![],
                        id: m.id.clone(),
                        source: Source {
                            kind: SourceKind::Service,
                            id: "cutex-job-service".into(),
                        },
                        event_type: "job_completion".into(),
                        delivery: Delivery::AfterTurn,
                        text: m.content.clone(),
                    },
                    semantic_sha256: String::new(),
                };
                e.semantic_sha256 = e.digest();
                Ok(e)
            })
            .unwrap();
        (owner, frozen)
    }

    #[test]
    fn receipt_scan_isolates_each_recipient_and_each_row_without_rewriting_legacy_or_sqlite() {
        let root = std::env::temp_dir().join(format!("receipt-scan-{}", uuid::Uuid::new_v4()));
        let (owner, frozen) = frozen_receipt_fixture(&root);
        let mut store = persisted_store(&root);
        for (id, target) in [("bad", owner.as_str()), ("foreign", "other")] {
            let mut row = store.messages["jsc_stable"].clone();
            row.snapshot.message_id = id.into();
            row.owner_cutex_session_id = target.into();
            row.snapshot.to_cutex_session_id = target.into();
            let envelope = row.snapshot.external_input.as_mut().unwrap();
            envelope.owner_id = target.into();
            envelope.message.id = id.into();
            envelope.version = 2; // missing view and wrong digest
            store.messages.insert(id.into(), row);
        }
        assert!(validate_store(store.clone()).is_err());
        replace_persisted_store(&root, &store);
        let generation = sqlite_generation(&root);
        let legacy = root.join("legacy");
        fs::create_dir(&legacy).unwrap();
        let original = serde_json::to_vec(&store).unwrap();
        fs::write(legacy.join(AGENT_BUS_STATE_FILE), &original).unwrap();
        for path in [&root, &legacy] {
            let repo = AgentBusMessageRepository::open_read_only(path);
            let scan = repo.native_receipt_scan(&owner).unwrap();
            assert_eq!(scan.invalid_rows, 1);
            assert_eq!(scan.envelopes, vec![frozen.clone()]);
            assert!(scan.timeline_pending);
            let other = repo.native_receipt_scan("other").unwrap();
            assert_eq!(other.invalid_rows, 1);
            assert!(other.envelopes.is_empty() && !other.timeline_pending);
            assert_eq!(repo.native_receipt_scan("absent").unwrap().invalid_rows, 0);
            let pending = repo.pending_v2().unwrap();
            assert_eq!(pending.len(), 1);
            assert_eq!(pending[0].canonical_envelope.id, "jsc_stable");
            assert!(pending[0].native_submission_present);
            assert!(repo.snapshot_by_message_id("bad").is_err());
        }
        assert_eq!(sqlite_generation(&root), generation);
        assert_eq!(fs::read(legacy.join(AGENT_BUS_STATE_FILE)).unwrap(), original);
        assert!(!legacy.join(super::super::hot_store::DATABASE_FILE).exists());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn external_bus_freeze_replay_cas_and_native_receipt_survive_reopen() {
        use crate::app_server::external_input::*;
        let root = std::env::temp_dir().join(format!("cutex-external-store-{}", uuid::Uuid::new_v4()));
        let (owner, frozen) = frozen_receipt_fixture(&root);
        let reopened = AgentBusMessageRepository::open(&root).unwrap();
        assert_eq!(reopened.pending_native_envelopes(&owner).unwrap(), vec![frozen.clone()]);
        assert!(reopened.pending_native_envelopes("other-owner").unwrap().is_empty());
        let mut permission = crate::app_server::external_recovery::RecoveryReceipt {
            action_id: "private-recovery".into(),
            retry_id: "private-retry".into(),
            review: crate::app_server::external_recovery::RecoveryReview {
                envelope: frozen.clone(),
                binding: crate::launch::stock::ExternalInputBinding {
                    version: 1,
                    owner_id: owner.clone(),
                    thread_id: frozen.thread_id.clone(),
                    runtime_generation: 1,
                    canonical_byte_limit: Default::default(),
                },
                status: Status {
                    message_id: frozen.message.id.clone(),
                    semantic_sha256: frozen.semantic_sha256.clone(),
                    delivery_state: DeliveryState::Unknown,
                    receipt: None,
                    processing: ProcessingStatus {
                        state: ProcessingState::Held,
                        attempt_id: None,
                        reason: Some(HoldReason::NoOutput),
                    },
                },
                durable_sha256: "private-spec".into(),
                authority_sha256: "private-authority".into(),
                warning: crate::app_server::external_recovery::REPEAT_WARNING.into(),
            },
            result: None,
        };
        use super::super::hot_store::bus_changes;
        let db = bus_changes::open(&reopened.database_path()).unwrap();
        let position = || db.read(|tx| bus_changes::position(tx, &db, "agent_bus")).unwrap();
        let message = reopened.canonical_message(&frozen.message.id).unwrap();
        let canonical = serde_json::to_vec(&message).unwrap();
        // A separate reader must already see the published receipt when
        // the commit guard drops. A check-then-unlock before COMMIT fails.
        use crate::app_server::external_recovery::RecoveryReceipt;
        struct Published<'a>(&'a AgentBusMessageRepository, &'a RecoveryReceipt);
        impl Drop for Published<'_> {
            fn drop(&mut self) {
                if !std::thread::panicking() {
                    let visible = self.0.recovery_action(&self.1.action_id).unwrap();
                    assert_eq!(visible.as_ref(), Some(self.1));
                }
            }
        }
        let save = |r: &RecoveryReceipt| {
            reopened.save_recovery_action(r, Some(&canonical), || Ok(Published(&reopened, r)))
        };
        let reject = |r: &RecoveryReceipt| {
            let before = position();
            let result = reopened.save_recovery_action(r, Some(&canonical), || -> anyhow::Result<()> {
                anyhow::bail!("authority revoked")
            });
            assert_eq!(result.unwrap_err().to_string(), "authority revoked");
            assert_eq!(position(), before, "S0 cursor, epoch and generation must roll back");
        };
        reject(&permission);
        assert!(reopened.recovery_action("private-recovery").unwrap().is_none());
        assert!(reopened.save_recovery_action(&permission, None, || Ok(())).is_err());
        assert!(reopened.save_recovery_action(&permission, Some(b"other"), || Ok(())).is_err());
        save(&permission).unwrap();
        reject(&permission); // no-op prepared replay
        save(&permission).unwrap();
        assert_eq!(
            reopened.recovery_action("private-recovery").unwrap(),
            Some(permission.clone())
        );
        let mut conflict = permission.clone();
        conflict.retry_id = "different".into();
        assert!(save(&conflict).is_err());
        permission.result = Some(RetryResponse {
            version: 1,
            owner_id: owner.clone(),
            thread_id: frozen.thread_id.clone(),
            runtime_generation: 1,
            message_id: frozen.message.id.clone(),
            semantic_sha256: frozen.semantic_sha256.clone(),
            expected_attempt_id: None,
            retry_id: permission.retry_id.clone(),
            disposition: RetryDisposition::Released,
        });
        reject(&permission);
        assert!(reopened.recovery_action("private-recovery").unwrap().unwrap().result.is_none());
        save(&permission).unwrap();
        save(&permission).unwrap();
        conflict = permission.clone();
        conflict.result = None;
        assert!(save(&conflict).is_err());
        reopened
            .mutate(|s| {
                assert_eq!(s.version, 4);
                Ok(())
            })
            .unwrap();
        assert_eq!(
            reopened
                .freeze_external_input(&owner, "jsc_stable", |_| panic!(
                    "must not reformat frozen record"
                ))
                .unwrap(),
            frozen
        );
        let mut receipt = Receipt {
            schema: "codex.external-input-receipt.v1".into(),
            receipt_id: String::new(),
            owner_id: owner.clone(),
            thread_id: frozen.thread_id.clone(),
            message_id: frozen.message.id.clone(),
            semantic_sha256: frozen.semantic_sha256.clone(),
            response_item_id: frozen.message.id.clone(),
            turn_id: "turn-test".into(),
            ordinal: 1,
        };
        receipt.receipt_id = receipt.digest_id();
        let mut changed = frozen.clone();
        changed.message.text = "changed".into();
        changed.semantic_sha256 = changed.digest();
        assert!(reopened
            .record_external_input_delivered(&owner, "jsc_stable", &changed, &receipt, 2)
            .is_err());
        assert!(reopened
            .record_external_input_delivered("foreign", "jsc_stable", &frozen, &receipt, 2)
            .is_err());
        reopened
            .record_external_input_delivered(&owner, "jsc_stable", &frozen, &receipt, 2)
            .unwrap();
        reopened
            .record_external_input_delivered(&owner, "jsc_stable", &frozen, &receipt, 3)
            .unwrap();
        let snapshot = reopened
            .snapshot_by_message_id("jsc_stable")
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.external_input_receipt, Some(receipt.clone()));
        assert!(snapshot.a4_receipt.is_none());
        assert_eq!(snapshot.state, "delivered");
        assert!(reopened.pending_native_envelopes(&owner).unwrap().is_empty(),
            "completed native deliveries must not be polled again");
        assert_eq!(snapshot.external_input_commit_generation, Some(2));
        receipt.ordinal = 2;
        receipt.receipt_id = receipt.digest_id();
        assert!(reopened
            .record_external_input_delivered(&owner, "jsc_stable", &frozen, &receipt, 3)
            .is_err());
        assert_eq!(persisted_store(&root).version, 4);
        assert_eq!(
            AgentBusMessageRepository::open(&root)
                .unwrap()
                .recovery_action("private-recovery")
                .unwrap(),
            Some(permission)
        );
        // Windows requires both the test connection and cached readers to release the file.
        let database = reopened.database_path();
        drop(db);
        drop(reopened);
        super::super::hot_store::evict_cached_readers_for_test(&database);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn admission_inventory_keeps_pending_inbox_and_holds_showing_only_the_first_line() {
        use crate::agent_bus::model::AgentMessageKind;
        use crate::agent_bus::delivery::AgentDeliveryMode;
        let root = std::env::temp_dir().join(format!("cutex-bus-admission-{}", uuid::Uuid::new_v4()));
        let repository = AgentBusMessageRepository::open(&root).unwrap();
        let target = "cutex.11111111-1111-4111-8111-111111111111";
        for (id, kind, mode, state) in [
            ("tell", AgentMessageKind::Agent, AgentDeliveryMode::AfterTurn, "pending"),
            ("alarm", AgentMessageKind::AlarmSystem, AgentDeliveryMode::AfterTurn, "inbox_accepted"),
            ("bus", AgentMessageKind::JobServiceSystem, AgentDeliveryMode::AfterTurn, "stale_held"),
            ("note", AgentMessageKind::Agent, AgentDeliveryMode::Passive, "pending"),
            ("done", AgentMessageKind::Agent, AgentDeliveryMode::AfterTurn, "delivered"),
            ("removed", AgentMessageKind::TaskServiceSystem, AgentDeliveryMode::AfterTurn, "pending"),
        ] {
            let mut queued = system_queued_message("\n  first   line \nprivate message body");
            queued.message_id = id.into();
            queued.queued_at = DateTime::<Utc>::from_timestamp(1, 0).unwrap();
            queued.delivery_mode = mode.event_label().into();
            queued.canonical_envelope.id = id.into();
            queued.canonical_envelope.sender_kind = kind;
            queued.canonical_envelope.control_type = None;
            queued.canonical_envelope.delivery_mode = mode;
            repository.record_queued_isolated(queued).unwrap();
            repository.mutate(|store| {
                let snapshot = &mut store.messages.get_mut(id).unwrap().snapshot;
                snapshot.state = state.into();
                if state == "inbox_accepted" { snapshot.local_inbox_receipt = Some(json!({"durable": true})); }
                Ok(())
            }).unwrap();
        }
        let reopened = AgentBusMessageRepository::open(&root).unwrap();
        let items = reopened.pending_admission_messages(target, &crate::asks::store::AskState::default()).unwrap();
        assert_eq!(items.len(), 3);
        for kind in ["alarm", "tell", "bus"] {
            let item = items.iter().find(|item| item.id == kind).unwrap();
            assert_eq!(item.delivery_kind, kind);
            assert_eq!(item.enqueued_at, "1970-01-01T00:00:01+00:00");
            assert!(!item.label.as_ref().unwrap().contains("private"));
            assert!(item.preview.as_deref().is_none_or(|preview| !preview.contains("private")));
        }
        let by_id = |id: &str| items.iter().find(|item| item.id == id).unwrap();
        // The owner sees the first line of an alarm / tell, never the rest.
        assert_eq!(by_id("alarm").label.as_deref(), Some("first line"));
        assert_eq!(by_id("alarm").preview.as_deref(), Some("first line"));
        assert_eq!(by_id("alarm").from, None);
        assert_eq!(by_id("tell").label.as_deref(), Some("first line"));
        assert_eq!(by_id("tell").from.as_deref(), Some("cutex-job-service"));
        // A system message without a control record is machine data: no preview.
        assert_eq!(by_id("bus").preview, None);
        assert_eq!(by_id("bus").label.as_deref(), Some("System message"));
        assert_eq!(by_id("bus").from.as_deref(), Some("Cutex Job Service"));
        assert!(!items.iter().find(|item| item.id == "bus").unwrap().eligible);
        assert!(!items.iter().find(|item| item.id == "alarm").unwrap().eligible);
        assert!(items.iter().find(|item| item.id == "tell").unwrap().eligible);
        assert!(reopened.pending_admission_messages("another-session", &crate::asks::store::AskState::default()).unwrap().is_empty());
        // An owner stop holds every bus ride-along; an explicit delegation
        // pause does not.
        let mut asks = crate::asks::store::AskState::default();
        crate::asks::control::owner_pause(&mut asks, target, Utc::now());
        let paused = reopened.pending_admission_messages(target, &asks).unwrap();
        assert!(paused.iter().find(|item| item.id == "tell").unwrap().eligible);
        assert!(paused.iter().all(|item| item.held.is_none()));
        crate::asks::control::owner_stop(&mut asks, target, Utc::now());
        let stopped = reopened.pending_admission_messages(target, &asks).unwrap();
        assert!(stopped.iter().all(|item| !item.eligible && item.held.as_deref() == Some("ownerStop")));
        drop(reopened);
        drop(repository);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn ridealong_preview_is_the_first_line_cut_on_char_boundaries() {
        use super::super::admission::ridealong_preview;
        assert_eq!(ridealong_preview(""), None);
        assert_eq!(ridealong_preview(" \n\t\n"), None);
        assert_eq!(ridealong_preview("\n  a\t b  \nsecond"), Some("a b".into()));
        let long = "界".repeat(200);
        let cut = ridealong_preview(&long).unwrap();
        assert_eq!(cut.chars().count(), super::super::admission::RIDEALONG_PREVIEW_CHARS);
        assert!(cut.ends_with('…'));
        let exact = "x".repeat(80);
        assert_eq!(ridealong_preview(&exact).as_deref(), Some(exact.as_str()));
    }

    #[test]
    fn ridealong_detail_names_senders_and_delegations() {
        use crate::agent_bus::model::AgentMessageKind;
        let root = std::env::temp_dir().join(format!("cutex-bus-ridealong-detail-{}", uuid::Uuid::new_v4()));
        let repository = AgentBusMessageRepository::open(&root).unwrap();
        let target = system_queued_message("x").to_cutex_session_id;
        // Only cutex.sender is a session of this host.
        let local = |id: &str| id == "cutex.sender";
        let detail_with = |stored_id: &str, asks: &crate::asks::store::AskState, local: &dyn Fn(&str) -> bool| {
            repository.read(|store| {
                let stored = &store.messages[stored_id];
                Ok(ridealong_detail(stored, stored.canonical_envelope.as_ref().unwrap(), asks, local))
            }).unwrap()
        };
        let detail = |stored_id: &str, asks: &crate::asks::store::AskState| detail_with(stored_id, asks, &local);
        let asks = crate::asks::store::AskState::default();
        // An agent tell: the sender's display name and the first line.
        let mut tell = system_queued_message("please review\nthe whole body");
        tell.message_id = "tell".into();
        tell.canonical_envelope.id = "tell".into();
        tell.canonical_envelope.from = "cutex.sender".into();
        tell.canonical_envelope.from_cutex_session_id = Some("cutex.sender".into());
        tell.from_cutex_session_id = Some("cutex.sender".into());
        tell.canonical_envelope.sender_kind = AgentMessageKind::Agent;
        tell.canonical_envelope.control_type = None;
        tell.canonical_envelope.display_source = None;
        repository.record_queued_isolated(tell).unwrap();
        repository.mutate(|store| {
            store.messages.get_mut("tell").unwrap().meta = Some(AgentBusMessageMeta {
                sender: Some(AgentParty { id: "cutex.sender".into(), name: Some("Reviewer".into()), runtime: None }),
                ..Default::default()
            });
            Ok(())
        }).unwrap();
        let got = detail("tell", &asks);
        assert_eq!((got.kind, got.label.as_str(), got.from.as_deref(), got.preview.as_deref()),
            ("tell", "please review", Some("Reviewer"), Some("please review")));
        // Its session (for the avatar), only while it is a session of this host.
        assert_eq!(got.from_cutex_session_id.as_deref(), Some("cutex.sender"));
        assert_eq!(detail_with("tell", &asks, &|_| false).from_cutex_session_id, None);
        // A cross-host tell: `name@host` and the host label.
        let mut peer = system_queued_message("see the log");
        peer.message_id = "peer".into();
        peer.canonical_envelope.id = "peer".into();
        peer.canonical_envelope.from = "worker@alpha".into();
        peer.canonical_envelope.sender_kind = AgentMessageKind::Agent;
        peer.canonical_envelope.display_source = None;
        peer.canonical_envelope.control_type = Some(crate::agent_bus::peer_tell::CONTROL_TYPE.into());
        peer.canonical_envelope.control_payload = Some(json!({"peerId":"ci-0123456789abcdef0123456789abcdef","host":"alpha","senderId":"cutex.remote","senderName":"worker","tellId":"ptl-1"}));
        repository.record_queued_isolated(peer).unwrap();
        let got = detail("peer", &asks);
        assert_eq!((got.kind, got.from.as_deref(), got.from_host.as_deref(), got.preview.as_deref()),
            ("tell", Some("worker@alpha"), Some("alpha"), Some("see the log")));
        // Another host's sender never gets a session id, even a known-looking one.
        assert_eq!(detail_with("peer", &asks, &|_| true).from_cutex_session_id, None);
        // A legacy alarm envelope: the prefix is not part of the preview.
        let mut alarm = system_queued_message("[message from Cutex Alarm] stand-up\nmore");
        alarm.message_id = "alarm".into();
        alarm.canonical_envelope.id = "alarm".into();
        alarm.canonical_envelope.from = crate::agent_bus::alarms::ALARM_SYSTEM_SENDER.into();
        alarm.canonical_envelope.sender_kind = AgentMessageKind::Agent;
        alarm.canonical_envelope.control_type = None;
        repository.record_queued_isolated(alarm).unwrap();
        let got = detail("alarm", &asks);
        assert_eq!((got.kind, got.label.as_str(), got.from.as_deref(), got.from_cutex_session_id), ("alarm", "stand-up", None, None));
        // A Job v2 completion bound to a delegation names it; the frozen JSON
        // body is never previewed.
        let job = queued_job_v2();
        repository.record_queued_isolated(job).unwrap();
        let mut asks = crate::asks::store::AskState::default();
        let mut request = crate::asks::store::tests::new_ask("job-ask", "build it");
        request.target_cutex_session_id = target.clone();
        let (ask, _) = asks.create_ask(request, Utc::now()).unwrap();
        let unbound = detail("jsc_stable", &asks);
        assert_eq!((unbound.kind, unbound.label.as_str(), unbound.ask_id.as_deref(), unbound.from.as_deref()),
            ("bus", "Job job-1 failed (exit 2)", None, Some("Cutex Job Service")));
        asks.asks.get_mut(&ask.ask_id).unwrap().jobs.push(crate::asks::model::JobBinding {
            job_id: "job-1".into(), source: crate::asks::model::JobSource::Auto, attempt: 1,
            bound_at: Utc::now().to_rfc3339(), action_id: None, terminal: None, cancel: None,
        });
        assert_eq!(detail("jsc_stable", &asks).ask_id.as_deref(), Some(ask.ask_id.as_str()));
        // The wire shape: camelCase, absent when unknown.
        let step = super::super::admission::AdmissionNextStep {
            settlement: None, delivery_stall: None,
            id: "x".into(), delivery_kind: "tell".into(), label: Some("l".into()), enqueued_at: "t".into(),
            timing: "afterTurn".into(), next_step_at: None, wait_reason: None, held: None, ask_id: None,
            from: Some("worker@alpha".into()), from_host: Some("alpha".into()),
            from_peer_instance_id: Some("ci-0123456789abcdef0123456789abcdef".into()),
            from_cutex_session_id: None, preview: None, eligible: true,
        };
        let value = serde_json::to_value(&step).unwrap();
        assert_eq!((value["from"].as_str(), value["fromHost"].as_str()), (Some("worker@alpha"), Some("alpha")));
        assert_eq!(value["fromPeerInstanceId"], "ci-0123456789abcdef0123456789abcdef");
        assert!(value.get("preview").is_none() && value.get("fromCutexSessionId").is_none());
        let local_step = super::super::admission::AdmissionNextStep { from_cutex_session_id: Some("cutex.sender".into()), ..step };
        assert_eq!(serde_json::to_value(&local_step).unwrap()["fromCutexSessionId"], "cutex.sender");
        drop(repository);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn admission_restart_requires_idle_submit_marker_and_matching_receipt() {
        let root = std::env::temp_dir().join(format!("cutex-bus-admission-restart-{}", uuid::Uuid::new_v4()));
        let repository = AgentBusMessageRepository::open(&root).unwrap();
        let target = system_queued_message("private").to_cutex_session_id;
        for (id, mode) in [("idle", crate::agent_bus::delivery::AgentDeliveryMode::AfterTurn),
            ("joined-owner", crate::agent_bus::delivery::AgentDeliveryMode::Soon),
            ("old-record", crate::agent_bus::delivery::AgentDeliveryMode::AfterTurn),
            ("claude", crate::agent_bus::delivery::AgentDeliveryMode::AfterTurn)] {
            let mut queued = system_queued_message("private");
            queued.message_id = id.into();
            queued.canonical_envelope.id = id.into();
            queued.canonical_envelope.delivery_mode = mode.clone();
            queued.delivery_mode = mode.event_label().into();
            repository.record_queued_isolated(queued).unwrap();
            repository.mutate(|store| {
                let stored = store.messages.get_mut(id).unwrap();
                stored.snapshot.state = "delivered".into();
                if id == "claude" {
                    stored.meta = Some(AgentBusMessageMeta { context_turn_id: Some("turn-claude".into()), ..Default::default() });
                } else {
                    stored.snapshot.local_inbox_receipt = Some(json!({"turnId": format!("turn-{id}")}));
                }
                Ok(())
            }).unwrap();
        }
        repository.record_admission_started_idle(&target, "idle").unwrap();
        repository.record_admission_started_idle(&target, "claude").unwrap();
        let reopened = AgentBusMessageRepository::open(&root).unwrap();
        assert!(reopened.admission_started_turn(&target, "turn-idle").unwrap());
        assert!(reopened.admission_started_turn(&target, "turn-claude").unwrap());
        assert!(!reopened.admission_started_turn(&target, "turn-joined-owner").unwrap());
        assert!(!reopened.admission_started_turn(&target, "turn-old-record").unwrap());
        assert!(!reopened.admission_started_turn(&target, "another-turn").unwrap());
        assert!(!reopened.admission_started_turn("another-session", "turn-idle").unwrap());
        drop(reopened);
        drop(repository);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn admission_notes_only_include_passive_agent_input_already_in_native_inbox() {
        let root = std::env::temp_dir().join(format!("cutex-bus-admission-notes-{}", uuid::Uuid::new_v4()));
        let repository = AgentBusMessageRepository::open(&root).unwrap();
        let mut queued = system_queued_message("private note body");
        let target = queued.to_cutex_session_id.clone();
        let id = queued.message_id.clone();
        queued.canonical_envelope.sender_kind = crate::agent_bus::model::AgentMessageKind::Agent;
        queued.canonical_envelope.control_type = None;
        queued.canonical_envelope.delivery_mode = crate::agent_bus::delivery::AgentDeliveryMode::Passive;
        repository.record_queued_isolated(queued).unwrap();
        assert!(repository.pending_admission_notes(&target).unwrap().is_empty());
        repository.mutate(|store| {
            store.messages.get_mut(&id).unwrap().snapshot.local_inbox_receipt = Some(json!({"durable": true}));
            Ok(())
        }).unwrap();
        let notes = repository.pending_admission_notes(&target).unwrap();
        assert_eq!(notes.len(), 1);
        assert_eq!(notes[0].label, "Agent note");
        repository.mutate(|store| {
            store.messages.get_mut(&id).unwrap().snapshot.state = "delivered".into();
            Ok(())
        }).unwrap();
        assert!(repository.pending_admission_notes(&target).unwrap().is_empty());
        drop(repository);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn alarm_and_inbox_receipt_during_listing_preserve_numbered_admission() {
        use crate::agent_bus::{delivery::AgentDeliveryMode, model::AgentMessageKind};
        use crate::asks::store::{tests::new_ask, AskStore};
        use crate::management::v2::user_input::{parse_user_input_submit_params, QueueEnqueueDecision};

        let root = std::env::temp_dir().join(format!("cutex-admission-bus-{}", uuid::Uuid::new_v4()));
        let store = AskStore::at_runtime(&root);
        let queue = store.queue_repository().unwrap();
        let bus = agent_bus_message_repository().unwrap();
        let target = format!("cutex.{}", uuid::Uuid::new_v4());
        let message = |content: &str| {
            let mut row = system_queued_message(content);
            row.message_id = uuid::Uuid::new_v4().to_string();
            row.owner_cutex_session_id = target.clone();
            row.to_cutex_session_id = target.clone();
            let envelope = &mut row.canonical_envelope;
            envelope.id = row.message_id.clone();
            envelope.to = target.clone();
            envelope.to_cutex_session_id = Some(target.clone());
            envelope.created_at_epoch_secs = Utc::now().timestamp() as u64;
            envelope.control_type = None;
            envelope.external_action_id = None;
            envelope.external_message_id = None;
            row
        };
        let mut note = message("private note body");
        note.canonical_envelope.sender_kind = AgentMessageKind::Agent;
        note.canonical_envelope.delivery_mode = AgentDeliveryMode::Passive;
        note.canonical_envelope.trigger_turn = false;
        note.delivery_mode = "passive".into();
        let note_id = note.message_id.clone();
        bus.record_queued_isolated(note).unwrap();

        let now = Utc::now();
        let ids = store.with_state(|state| {
            let ids = ["first", "second"].map(|id| {
                let mut ask = new_ask(id, id);
                ask.target_cutex_session_id = target.clone();
                state.create_ask(ask, now).unwrap().0.ask_id
            });
            state.asks.get_mut(&ids[0]).unwrap().hold =
                Some(crate::asks::model::Hold::TargetBusy { position: None });
            ids
        }).unwrap();
        super::super::admission::turn_started(&target);
        let owner = match queue.enqueue(&target, "thread", "request", &parse_user_input_submit_params(&json!({
            "clientUserMessageId":"owner-bus-race", "origin":{"kind":"android","clientId":"fixture"},
            "strategy":"queue", "input":[{"type":"text","text":"owner","text_elements":[]}]
        })).unwrap()).unwrap() {
            QueueEnqueueDecision::Queued(item) => item,
            _ => panic!("expected queued owner input"),
        };
        let before = queue.list_admission(&target).unwrap().3;
        assert_eq!(before.current_turn.as_ref().unwrap().kind, "owner");
        assert_eq!(before.items[0].hold.as_deref(), Some("targetBusy"));
        assert!(before.next_step.is_empty());
        assert!(before.items.iter().all(|item| item.included_notes.is_empty()));
        let stale = queue.prepare_list_admission(&target, &store.shared().unwrap()).unwrap();

        let mut alarm = message("reminder");
        alarm.canonical_envelope.sender_kind = AgentMessageKind::AlarmSystem;
        alarm.canonical_envelope.from = crate::agent_bus::alarms::ALARM_SYSTEM_SENDER.into();
        let alarm_id = alarm.message_id.clone();
        let fresh = std::thread::scope(|scope| {
            scope.spawn(|| {
                bus.record_queued_isolated(alarm).unwrap();
                bus.record_local_inbox(&target, &note_id, &json!({
                    "durable":true, "receiptScope":"local-inbox", "messageId":note_id
                })).unwrap();
                queue.list_admission(&target).unwrap().3
            }).join().unwrap()
        });
        assert_eq!(fresh.items.iter().map(|item| item.id.as_str()).collect::<Vec<_>>(),
            [ids[0].as_str(), ids[1].as_str(), owner.queue_id.as_str()]);
        assert_eq!(serde_json::to_value(&fresh.items[0].included_notes).unwrap(), json!([{"label":"Agent note"}]));
        assert!(fresh.items[1].included_notes.is_empty());
        assert_eq!(fresh.next_step.len(), 1);
        assert_eq!(fresh.next_step[0].id, alarm_id);
        assert_eq!(fresh.next_step[0].delivery_kind, "alarm");
        assert_eq!(fresh.order_revision, before.order_revision);
        assert!(fresh.revision > before.revision);

        // A read that needed no write returns its original snapshot. It
        // must leave the newer alarm and note projection committed.
        let (_, _, _, observed) = queue.commit_list_admission(&target, stale).unwrap()
            .expect("the unchanged projection can return its original read");
        assert_eq!(observed, before);
        assert_eq!(
            serde_json::to_value(queue.list_admission_committed(&target).unwrap().3).unwrap(),
            serde_json::to_value(&fresh).unwrap(),
        );

        // Removing the next eligible delegation transfers the note to the
        // remaining one. Neither the accepted note nor the alarm is numbered.
        store.with_state(|state| {
            crate::asks::tools::close_in_state(state, None, &ids[0], "stop", false, now).unwrap();
        }).unwrap();
        let next = queue.list_admission(&target).unwrap().3;
        assert_eq!(next.items.len(), 2);
        assert_eq!(next.items[0].id, ids[1]);
        assert_eq!(next.items[0].included_notes, fresh.items[0].included_notes);
        assert_eq!(next.next_step[0].id, alarm_id);
        bus.mutate(|state| {
            state.messages.remove(&note_id);
            state.messages.remove(&alarm_id);
            Ok(())
        }).unwrap();
        super::super::admission::turn_completed(&target);
        drop(queue);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn owner_reorder_survives_bus_writes_on_every_optimistic_attempt() {
        use crate::management::v2::{
            admission::AdmissionRef,
            user_input::{parse_user_input_submit_params, QueueEnqueueDecision},
        };
        let root = std::env::temp_dir().join(format!("cutex-move-bus-race-{}", uuid::Uuid::new_v4()));
        let target = format!("cutex.{}", uuid::Uuid::new_v4());
        let store = crate::asks::store::AskStore::at_runtime(&root);
        let queue = store.queue_repository().unwrap();
        let bus = agent_bus_message_repository().unwrap();
        let [first, second] = ["first", "second"].map(|id| {
            let params = parse_user_input_submit_params(&json!({
                "clientUserMessageId":id, "origin":{"kind":"android","clientId":"fixture"},
                "strategy":"queue","input":[{"type":"text","text":id,"text_elements":[]}]
            })).unwrap();
            let QueueEnqueueDecision::Queued(item) = queue.enqueue(&target, "thread", id, &params).unwrap()
                else { panic!("input was not queued"); };
            item.queue_id
        });
        let order = queue.list_admission(&target).unwrap().3.order_revision;
        let mut writes = Vec::new();
        let (admission, _, items, changed) = queue.move_admission_item_with(
            &target, &second, order, Some(&AdmissionRef::owner(first.clone())), true, || {
                let id = uuid::Uuid::new_v4().to_string();
                let mut message = system_queued_message("concurrent Bus write");
                message.message_id = id.clone();
                message.owner_cutex_session_id = target.clone();
                message.to_cutex_session_id = target.clone();
                let envelope = &mut message.canonical_envelope;
                envelope.id = id.clone();
                envelope.to = target.clone();
                envelope.to_cutex_session_id = Some(target.clone());
                envelope.control_type = None;
                envelope.external_action_id = None;
                envelope.external_message_id = None;
                assert!(bus.record_queued_isolated(message)?);
                writes.push(id);
                Ok(())
            },
        ).unwrap();
        assert_eq!(writes.len(), 3, "every optimistic compare raced a Bus commit");
        assert!(changed);
        assert!(admission.order_revision > order);
        assert_eq!(items.iter().map(|item| item.queue_id.as_str()).collect::<Vec<_>>(), [second.as_str(), first.as_str()]);
        assert_eq!(queue.list(&target).unwrap().1, items);
        bus.mutate(|state| {
            for id in writes { state.messages.remove(&id); }
            Ok(())
        }).unwrap();
        drop(queue);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn admission_timing_matches_busy_wake_deadline_for_alarms() {
        use std::time::Duration;
        let mut message = system_queued_message("private").canonical_envelope;
        message.created_at_epoch_secs = 100;
        let before = DateTime::<Utc>::from_timestamp(200, 0).unwrap();
        let due = DateTime::<Utc>::from_timestamp(220, 0).unwrap();
        assert_eq!(bus_admission_timing(&message, None, before, Some(Duration::from_secs(120))),
            ("afterTurn".into(), Some(due.to_rfc3339())));
        assert_eq!(bus_admission_timing(&message, None, due, Some(Duration::from_secs(120))),
            ("nextStep".into(), None));
        assert_eq!(bus_admission_timing(&message, None, before, Some(Duration::ZERO)),
            ("nextStep".into(), None));
        assert_eq!(bus_admission_timing(&message, None, due, None), ("afterTurn".into(), None));
        message.sender_kind = crate::agent_bus::model::AgentMessageKind::AlarmSystem;
        message.from = crate::agent_bus::alarms::ALARM_SYSTEM_SENDER.into();
        assert_eq!(bus_admission_timing(&message, None, before, Some(Duration::from_secs(120))),
            ("afterTurn".into(), Some(due.to_rfc3339())));
        assert_eq!(bus_admission_timing(&message, None, due, Some(Duration::from_secs(120))),
            ("nextStep".into(), None));
        assert_eq!(bus_admission_timing(&message, None, due, Some(Duration::ZERO)),
            ("nextStep".into(), None));
        assert_eq!(bus_admission_timing(&message, None, due, None), ("afterTurn".into(), None));
        // Existing native submissions are immutable: a policy change must
        // not alter an accepted delivery mode or its digest.
        let mut frozen: crate::app_server::external_input::Envelope=serde_json::from_value(json!({
            "version":1,"ownerId":"owner","threadId":"thread","runtimeGeneration":1,
            "message":{"id":"frozen-alarm","source":{"kind":"service","id":"Cutex Alarm"},
                "type":"alarm","delivery":"after_turn","text":"reminder"},"semanticSha256":"0".repeat(64)
        })).unwrap();
        frozen.semantic_sha256=frozen.digest();frozen.validate().unwrap();
        let original=frozen.clone();
        assert_eq!(bus_admission_timing(&message,Some(&frozen),due,Some(Duration::ZERO)),("afterTurn".into(),None));
        assert_eq!(frozen,original);
        frozen.message.id="frozen-soon-alarm".into();
        frozen.message.delivery=crate::app_server::external_input::Delivery::Soon;
        frozen.semantic_sha256=frozen.digest();frozen.validate().unwrap();
        assert_eq!(bus_admission_timing(&message,Some(&frozen),due,None),("nextStep".into(),None));
        message.external_message_id = Some(format!("{}fixture", crate::agent_bus::alarms::APPROVAL_NOTICE_MESSAGE_PREFIX));
        assert_eq!(bus_admission_timing(&message, None, before, Some(Duration::from_secs(120))),
            ("nextStep".into(), None), "023 approval notices retain their zero-wait exception");
        assert_eq!(bus_admission_timing(&message, None, before, None), ("nextStep".into(), None));
    }

    fn queued_job_v2() -> AgentBusQueuedMessage {
        use crate::agent_bus::job_completion::{CompletionV2, FrozenProjection, SCHEMA_V2};
        let mut job = system_queued_message("");
        let request: CompletionV2 = serde_json::from_value(json!({
            "schema":SCHEMA_V2,"eventId":"event-1","jobId":"job-1","jobRevision":1,
            "terminalStatus":"failed","resultSha256":"a".repeat(64),"targetCutexSessionId":job.to_cutex_session_id,
            "facts":{"factsVersion":1,"actionId":"human-job","exitCode":2,"stdout":{"retainedBytes":0,"observedBytes":0,"truncated":false},"stderr":{"retainedBytes":0,"observedBytes":0,"truncated":false}},"outputReference":"job-output:job-1"
        })).unwrap();
        let projection = FrozenProjection::new(request).unwrap();
        job.content = serde_json::to_string(&projection).unwrap();
        job.canonical_envelope.content = job.content.clone();
        job.canonical_envelope.control_type = Some(SCHEMA_V2.into());
        job.canonical_envelope.control_payload = Some(serde_json::to_value(&projection).unwrap());
        job
    }

    #[test]
    fn job_notice_window_yields_to_idle_delegation_and_reports_its_deadline() {
        use crate::management::v2::{input_ledger as il, input_ledger_bus, input_ledger_wake};
        use crate::asks::scheduler::tests::plan_idle_with_bus;
        let root = std::env::temp_dir().join(format!("job-wait-{}", uuid::Uuid::new_v4()));
        let repository = AgentBusMessageRepository::open(&root).unwrap();
        let mut job = queued_job_v2();
        job.canonical_envelope.created_at_epoch_secs = 100;
        let target = job.to_cutex_session_id.clone();
        repository.record_queued_isolated(job).unwrap();
        let stored = persisted_store(&root).messages.into_values().next().unwrap();
        let message = stored.canonical_envelope.as_ref().unwrap();
        let ledger = il::InputLedger::open(root.join("ledger.sqlite3"));
        let input = input_ledger_bus::new_input(Some(message), &message.id, None, "after_turn", &message.content, None);
        let record = ledger.transition(&target, &message.id, il::Expect::NEW,
            il::Next::waiting("afterTurn").create(input)).unwrap().record;
        let at = |s| DateTime::<Utc>::from_timestamp(s, 0).unwrap();
        let project = |rows: &[StoredAgentBusMessage], asks: &crate::asks::store::AskState, seconds| {
            AgentBusMessageRepository::project_pending_batch(rows, &target, asks, at(seconds), None, &|_| false)
        };
        let mut asks = crate::asks::store::AskState::default();
        let mut old = stored.clone();
        old.snapshot.state = "quarantined".into();
        old.snapshot.message_id = "uncertain-start".into();
        let old_message = old.canonical_envelope.as_mut().unwrap();
        old_message.id = old.snapshot.message_id.clone();
        old_message.sender_kind = crate::agent_bus::model::AgentMessageKind::Agent;
        let mut rows = vec![old, stored.clone()];
        let initial = project(&rows, &asks, 101);
        assert_eq!(initial.len(), 1);
        assert!(!initial[0].eligible);
        let next = input_ledger_wake::job_window(&record, initial.first()).unwrap();
        let waiting = ledger.transition(&target, &message.id, il::Expect::rev(record.rev), next).unwrap().record;
        assert_eq!(waiting.reason.as_deref(), Some("resultCoalescing"));
        assert_eq!(waiting.deadline.as_deref(), Some("1970-01-01T00:06:40.000Z"));
        assert!(input_ledger_wake::job_window(&waiting, initial.first()).is_none());
        assert!(super::super::input_ledger_settle::stall_next(&waiting, true, Utc::now(),
            std::time::Duration::ZERO).is_none());
        let mut request = crate::asks::store::tests::new_ask("mid-batch", "build");
        request.target_cutex_session_id = target.clone();
        let (ask, _) = asks.create_ask(request, Utc::now()).unwrap();
        let before = project(&rows, &asks, 399);
        assert_eq!(plan_idle_with_bus(&mut asks, &target, before), Some(ask.ask_id.clone()));
        assert!(asks.asks[&ask.ask_id].hold.is_none());
        assert_eq!(crate::asks::ledger::queued_reason(&asks, &asks.asks[&ask.ask_id]).0, "explicitQueue");
        let due = project(&rows, &asks, 400);
        assert!(due[0].eligible);
        let release = input_ledger_wake::job_window(&waiting, due.first()).unwrap();
        let released = ledger.transition(&target, &message.id, il::Expect::rev(waiting.rev), release).unwrap().record;
        assert_eq!(released.reason.as_deref(), Some("afterTurn"));
        assert!(released.deadline.is_none());
        assert_eq!(plan_idle_with_bus(&mut asks, &target, due), None);

        // Repeated arrivals extend the quiet window, never past oldest + 900.
        for created in (200..=900).step_by(100) {
            let mut later = stored.clone();
            let m = later.canonical_envelope.as_mut().unwrap();
            m.id = format!("later-{created}");
            m.created_at_epoch_secs = created;
            later.snapshot.message_id = m.id.clone();
            rows.push(later);
        }
        assert!(project(&rows, &asks, 999).iter().all(|row|
            !row.eligible && row.next_step_at == Some(at(1000).to_rfc3339())));
        assert!(project(&rows, &asks, 1000).iter().all(|row| row.eligible));

        // An awaited completion is passive even at the end of a batch.
        let active = asks.asks.get_mut(&ask.ask_id).unwrap();
        active.jobs.push(crate::asks::model::JobBinding {
            job_id: "job-1".into(), source: crate::asks::model::JobSource::Auto, attempt: 1,
            bound_at: Utc::now().to_rfc3339(), action_id: None, terminal: None, cancel: None,
        });
        active.awaiting = Some(serde_json::from_value(json!({
            "attempt":1, "jobs":["job-1"], "since":Utc::now().to_rfc3339()
        })).unwrap());
        assert!(project(&rows[..2], &asks, 400).is_empty());
        drop(repository);
        drop(ledger);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn alarm_busy_wake_projection_carries_deadline_into_input_ledger() {
        use crate::management::v2::{input_ledger as il, input_ledger_bus, input_ledger_wake};
        use crate::agent_bus::busy_delivery::Capability;
        use std::time::Duration;
        let root=std::env::temp_dir().join(format!("alarm-wake-ledger-{}",uuid::Uuid::new_v4()));
        let repository=AgentBusMessageRepository::open(&root).unwrap();
        let mut queued=system_queued_message("private reminder");
        queued.canonical_envelope.sender_kind=crate::agent_bus::model::AgentMessageKind::AlarmSystem;
        queued.canonical_envelope.from=crate::agent_bus::alarms::ALARM_SYSTEM_SENDER.into();
        queued.canonical_envelope.control_type=None;
        queued.canonical_envelope.created_at_epoch_secs=100;
        let target=queued.to_cutex_session_id.clone();
        repository.record_queued_isolated(queued).unwrap();
        let stored=persisted_store(&root).messages.into_values().next().unwrap();
        let message=stored.canonical_envelope.as_ref().unwrap();
        let ledger=il::InputLedger::open(root.join("alarm-ledger.sqlite3"));
        let input=input_ledger_bus::new_input(Some(message),&message.id,None,"after_turn",&message.content,None);
        assert_eq!(input.kind,il::InputKind::Alarm);
        let record=ledger.transition(&target,&message.id,il::Expect::NEW,il::Next::waiting("afterTurn").create(input)).unwrap().record;
        let asks=crate::asks::store::AskState::default();
        let project=|seconds,wait| AgentBusMessageRepository::project_pending_admission(&stored,&target,&asks,
            DateTime::<Utc>::from_timestamp(seconds,0).unwrap(),wait,&|_|false).unwrap();
        let wait=Some(Duration::from_secs(120));
        let before=project(219,wait);
        assert_eq!(before.delivery_kind,"alarm");
        assert_eq!(before.timing,"afterTurn");
        assert_eq!(before.next_step_at,Some(DateTime::<Utc>::from_timestamp(220,0).unwrap().to_rfc3339()));
        let schedule=input_ledger_wake::project(&record,true,Capability::Soon,Some(&before),wait,None).unwrap();
        assert_eq!(schedule.next_step_at,before.next_step_at);
        let change=ledger.annotate_wake_schedule(&target,&message.id,il::Expect::rev(record.rev),Some(schedule)).unwrap();
        assert_eq!(change.record.kind,il::InputKind::Alarm);
        assert_eq!(change.record.intent,record.intent);
        assert_eq!(change.record.deadline,record.deadline,"wake deadline is metadata, never an expiry");
        let event=il::state_changed_event(&change);
        crate::management::v2::contract_validation::validate_cutex_event_message(&event).unwrap();
        assert_eq!(event["params"]["record"]["kind"],"alarm");
        assert_eq!(event["params"]["record"]["wakeSchedule"]["nextStepAt"],before.next_step_at.clone().unwrap());
        let due=project(220,wait);
        assert_eq!(due.timing,"nextStep");assert!(due.next_step_at.is_none());
        let schedule=input_ledger_wake::project(&change.record,true,Capability::Soon,Some(&due),wait,None).unwrap();
        assert_eq!(schedule.timing,"nextStep");assert!(schedule.next_step_at.is_none());
        let latest=ledger.annotate_wake_schedule(&target,&message.id,il::Expect::rev(change.record.rev),Some(schedule.clone())).unwrap();
        assert_eq!(serde_json::to_value(&latest.record).unwrap()["wakeSchedule"]["timing"],"nextStep");
        let reopened=il::InputLedger::open(root.join("alarm-ledger.sqlite3"));
        assert_eq!(reopened.get(&target,&[message.id.clone()]).unwrap().records[0].wake_schedule,Some(schedule));
        assert!(input_ledger_wake::project(&latest.record,false,Capability::Soon,Some(&due),wait,None).is_none(),"idle alarms do not need a countdown");
        let forever=project(3600,None);
        let schedule=input_ledger_wake::project(&latest.record,true,Capability::Soon,Some(&forever),None,None).unwrap();
        assert_eq!(schedule.timing,"afterTurn");assert!(schedule.next_step_at.is_none());
        assert_eq!(schedule.wait_secs,None);
        for capability in [Capability::AfterTurn,Capability::None] {
            let schedule=input_ledger_wake::project(&latest.record,true,capability,Some(&before),wait,None).unwrap();
            assert_eq!(schedule.timing,"afterTurn");assert!(schedule.next_step_at.is_none());
        }
        use crate::personal_assistants::crosshost_notice;
        let mut crosshost = stored.clone();
        let notice = json!({"code":crosshost_notice::EVENT_TYPE,"kind":"remoteDirectorResponse",
            "requestId":"dr-demo","source":{"role":"service"},"body":"已提交"});
        crosshost.notice = Some(notice.clone());
        let input = ledger_input(&crosshost);
        assert_eq!(input.kind, il::InputKind::SystemNotice);
        assert_eq!(input.sender.id, crosshost_notice::SOURCE);
        assert_eq!(input.preview, "已提交");
        assert_eq!(ledger_facts(&crosshost).notice.as_ref(), Some(&notice));
        let crosshost_record = ledger.transition(&target, "crosshost-wake-fixture", il::Expect::NEW,
            il::Next::waiting("afterTurn").create(input).details(json!({"notice":notice}))).unwrap().record;
        let admission = AgentBusMessageRepository::project_pending_admission(&crosshost,&target,&asks,
            DateTime::<Utc>::from_timestamp(219,0).unwrap(),wait,&|_|true).unwrap();
        assert_eq!(admission.delivery_kind, "bus");
        assert!(admission.from_cutex_session_id.is_none());
        let schedule = input_ledger_wake::project(&crosshost_record,true,Capability::Soon,Some(&admission),wait,None).unwrap();
        assert_eq!(schedule.next_step_at, before.next_step_at);
        drop(reopened);drop(ledger);drop(repository);fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn owner_skip_wait_survives_reopen_and_is_idempotent() {
        use crate::agent_bus::{busy_delivery::Capability, delivery::{wake_timing, WakeTiming}, model::AgentMessageKind};
        use crate::management::v2::{input_ledger as il, input_ledger_bus, input_ledger_wake as wake};
        let root = std::env::temp_dir().join(format!("cutex-skip-wait-{}", uuid::Uuid::new_v4()));
        let bus = AgentBusMessageRepository::open(&root).unwrap();
        let mut queued = system_queued_message("private wake");
        let sender = "cutex.22222222-2222-4222-8222-222222222222";
        queued.from_cutex_session_id = Some(sender.into());
        queued.canonical_envelope.from_cutex_session_id = Some(sender.into());
        queued.canonical_envelope.from = sender.into();
        queued.canonical_envelope.sender_kind = AgentMessageKind::Agent;
        queued.canonical_envelope.control_type = None;
        queued.canonical_envelope.created_at_epoch_secs = Utc::now().timestamp() as u64 + 60;
        let session = queued.to_cutex_session_id.clone();
        let message = queued.canonical_envelope.clone();
        let id = message.id.clone();
        bus.record_queued_isolated(queued).unwrap();
        let ledger_path = root.join("ledger.sqlite3");
        let ledger = il::InputLedger::open(&ledger_path);
        let input = input_ledger_bus::new_input(Some(&message), &id, Some(sender), "after_turn", &message.content, None);
        let record = ledger.transition(&session, &id, il::Expect::NEW, il::Next::waiting("afterTurn").create(input)).unwrap().record;
        let schedule = wake::WakeSchedule { timing: "afterTurn".into(), wait_secs: Some(120.0),
            next_step_at: Some((Utc::now() + chrono::Duration::seconds(120)).to_rfc3339()), capability: Capability::Soon, held: None };
        let record = ledger.annotate_wake_schedule(&session, &id, il::Expect::rev(record.rev), Some(schedule)).unwrap().record;
        let params = json!({"inputId":id,"expectedRev":record.rev});
        let _enabled = il::pin_enabled(Some(true));
        assert_eq!(il::dispatch(&session, wake::METHOD, &params, false).unwrap_err().code, "owner_required");
        assert_eq!(wake::skip_wait_with(&ledger, &bus, &session, &json!({"inputId":"missing","expectedRev":1}), || Capability::Soon).unwrap_err().code, "input_not_found");
        assert_eq!(wake::skip_wait_with(&ledger, &bus, &session, &params, || Capability::AfterTurn).unwrap_err().code, "input_skip_wait_unsupported");
        assert_eq!(wake::skip_wait_with(&ledger, &bus, &session, &json!({"inputId":id,"expectedRev":record.rev + 1}), || Capability::Soon).unwrap_err().code, "input_revision_conflict");
        bus.set_owner_hold(&session, &id, true).unwrap();
        assert_eq!(wake::skip_wait_with(&ledger, &bus, &session, &params, || Capability::Soon).unwrap_err().code, "input_not_waiting");
        bus.set_owner_hold(&session, &id, false).unwrap();
        let result = wake::skip_wait_with(&ledger, &bus, &session, &params, || Capability::Soon).unwrap();
        assert_eq!(result["outcome"], "nextStep");
        assert_eq!(result["record"]["rev"], record.rev + 1);
        assert_eq!(result["record"]["wakeSchedule"]["timing"], "nextStep");
        super::super::contract_validation::validate_cutex_request(&json!({"requestId":"skip","method":wake::METHOD,"params":params})).unwrap();
        drop(bus);
        drop(ledger);
        let bus = AgentBusMessageRepository::open(&root).unwrap();
        let ledger = il::InputLedger::open(&ledger_path);
        assert!(bus.owner_skipped_wait(&session, &id).unwrap());
        assert!(!bus.owner_skipped_wait("different", &id).unwrap());
        let wait = bus.owner_skipped_wait(&session, &id).unwrap().then_some(std::time::Duration::ZERO);
        assert_eq!(wake_timing(std::time::Duration::ZERO, wait, || Some(true)), WakeTiming::NextStep);
        let repeat = wake::skip_wait_with(&ledger, &bus, &session, &params, || Capability::AfterTurn).unwrap();
        assert_eq!(repeat["outcome"], "alreadyNextStep");
        assert_eq!(repeat["stateRevision"], result["stateRevision"]);
        assert_eq!(repeat["record"], result["record"]);
        drop(bus);
        drop(ledger);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn fractional_wake_deadline_matches_runtime_whole_second_age() {
        use crate::agent_bus::delivery::{wake_timing, WakeTiming};
        use std::time::Duration;
        let mut message = system_queued_message("fractional").canonical_envelope;
        message.created_at_epoch_secs = 100;
        for (wait, seconds) in [(Duration::from_nanos(1), 1), (Duration::from_millis(1500), 2), (Duration::from_secs(120), 120)] {
            let due = DateTime::<Utc>::from_timestamp(100 + seconds, 0).unwrap();
            let before = DateTime::<Utc>::from_timestamp(100 + seconds - 1, 999_999_999).unwrap();
            assert_eq!(bus_admission_timing(&message, None, before, Some(wait)),
                ("afterTurn".into(), Some(due.to_rfc3339())));
            assert_eq!(wake_timing(Duration::from_secs((before.timestamp() - 100) as u64), Some(wait), || Some(true)), WakeTiming::Hold);
            assert_eq!(bus_admission_timing(&message, None, due, Some(wait)), ("nextStep".into(), None));
            assert_eq!(wake_timing(Duration::from_secs(seconds as u64), Some(wait), || Some(true)), WakeTiming::NextStep);
        }
    }

    #[test]
    fn admission_index_refreshes_external_writes_and_drops_terminal_messages() {
        let root = std::env::temp_dir().join(format!("cutex-bus-admission-index-{}", uuid::Uuid::new_v4()));
        let reader = AgentBusMessageRepository::open(&root).unwrap();
        let writer = AgentBusMessageRepository::open(&root).unwrap();
        let queued = system_queued_message("private");
        let target = queued.to_cutex_session_id.clone();
        let id = queued.message_id.clone();
        let asks = crate::asks::store::AskState::default();
        assert!(reader.pending_admission_messages(&target, &asks).unwrap().is_empty());
        assert!(!reader.refresh_admission_if_changed().unwrap());
        writer.record_queued_isolated(queued).unwrap();
        assert!(reader.refresh_admission_if_changed().unwrap());
        assert_eq!(reader.pending_admission_messages(&target, &asks).unwrap().len(), 1);
        let stamp = crate::platform::file_stamp::FileStamp::of(&root.join(AGENT_BUS_STATE_FILE));
        for _ in 0..10 {
            assert!(!reader.refresh_admission_if_changed().unwrap());
            assert_eq!(reader.pending_admission_messages(&target, &asks).unwrap().len(), 1);
        }
        assert_eq!(stamp, crate::platform::file_stamp::FileStamp::of(&root.join(AGENT_BUS_STATE_FILE)));
        writer.mutate(|store| { store.messages.get_mut(&id).unwrap().snapshot.state = "delivered".into(); Ok(()) }).unwrap();
        assert!(reader.refresh_admission_if_changed().unwrap());
        assert!(!reader.refresh_admission_if_changed().unwrap());
        assert!(!writer.refresh_admission_if_changed().unwrap());
        assert!(reader.pending_admission_messages(&target, &asks).unwrap().is_empty());
        drop(reader);
        drop(writer);
        fs::remove_dir_all(root).unwrap();
    }

    include!("agent_bus_admission_snapshot_tests.rs");

    #[test]
    fn admission_sparse_refresh_ignores_retry_writes_without_hydrating_bodies() {
        let root = std::env::temp_dir().join(format!("cutex-bus-sparse-{}", uuid::Uuid::new_v4()));
        let writer = AgentBusMessageRepository::open(&root).unwrap();
        let reader = AgentBusMessageRepository::open(&root).unwrap();
        let target = format!("cutex.{}", uuid::Uuid::new_v4());
        let mut queued = system_queued_message(&"private body".repeat(100_000));
        queued.to_cutex_session_id = target.clone();
        queued.canonical_envelope.to = target.clone();
        queued.canonical_envelope.to_cutex_session_id = Some(target.clone());
        writer.record_queued_isolated(queued).unwrap();
        crate::management::v2::admission::take_change(&target);
        assert!(reader.refresh_admission_if_changed().unwrap());
        assert!(crate::management::v2::admission::take_change(&target));
        assert!(reader.cache.lock().unwrap().is_none());
        writer.mutate_message("jsc_stable", |store| {
            let message = store.messages.get_mut("jsc_stable").unwrap();
            message.snapshot.error = Some(json!({"retry": "new error"}));
            message.updated_at = "2026-10-12T01:02:03Z".into();
            Ok(())
        }).unwrap();
        assert!(reader.refresh_admission_if_changed().unwrap());
        assert!(!crate::management::v2::admission::take_change(&target));
        assert!(reader.cache.lock().unwrap().is_none());
        assert!(!reader.refresh_admission_if_changed().unwrap());
        let full = persisted_store(&root);
        let expected = AdmissionIndex::new(&full, None);
        let actual = reader.admission_index.lock().unwrap();
        assert_eq!(actual.as_ref().unwrap().fingerprints, expected.fingerprints);
        assert_eq!(actual.as_ref().unwrap().started_turns, expected.started_turns);
        drop(actual);
        assert_eq!(reader.pending_admission_messages(&target, &crate::asks::store::AskState::default()).unwrap().len(), 1);
        assert!(reader.cache.lock().unwrap().is_none());
        drop(reader);
        drop(writer);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn admission_sparse_refresh_observes_scheduling_facts_and_terminal_turn_receipts() {
        let root = std::env::temp_dir().join(format!("cutex-bus-sparse-facts-{}", uuid::Uuid::new_v4()));
        let repository = AgentBusMessageRepository::open(&root).unwrap();
        let target = format!("cutex.{}", uuid::Uuid::new_v4());
        let mut queued = system_queued_message("private");
        queued.to_cutex_session_id = target.clone();
        queued.canonical_envelope.to = target.clone();
        queued.canonical_envelope.to_cutex_session_id = Some(target.clone());
        repository.record_queued_isolated(queued).unwrap();
        let base = serde_json::to_value(persisted_store(&root)).unwrap();
        let reader = AgentBusMessageRepository::open(&root).unwrap();
        reader.refresh_admission_if_changed().unwrap();
        let other = format!("cutex.{}", uuid::Uuid::new_v4());
        for (pointer, value) in [
            ("/snapshot/state", json!("stale_held")),
            ("/canonicalEnvelope/kind", json!("control")),
            ("/canonicalEnvelope/deliveryMode", json!("passive")),
            ("/canonicalEnvelope/senderKind", json!("alarm_system")),
            ("/canonicalEnvelope/from", json!("cutex-alarm-service")),
            ("/canonicalEnvelope/fromCutexSessionId", json!(other)),
            ("/canonicalEnvelope/toCutexSessionId", json!(other)),
            ("/canonicalEnvelope/controlType", json!("cutex.task_service.removed")),
            ("/canonicalEnvelope/controlPayload", json!({"request": {"jobId": "changed"}, "modelText": "large body".repeat(1000)})),
            ("/canonicalEnvelope/externalActionId", json!("job-changed")),
            ("/canonicalEnvelope/externalMessageId", json!("event-changed")),
            ("/canonicalEnvelope/createdAtEpochSecs", json!(1)),
            ("/queuedAt", json!("2026-10-12T01:02:03Z")),
            ("/snapshot/a2SubmissionId", json!("submitted")),
            ("/snapshot/localInboxReceipt", json!({"turnId": "native-turn"})),
            ("/snapshot/semanticSha256", json!("b".repeat(64))),
            ("/snapshot/toCutexSessionId", json!(other)),
        ] {
            crate::management::v2::admission::take_change(&target);
            crate::management::v2::admission::take_change(&other);
            let mut changed = base.clone();
            let message = &mut changed["messages"]["jsc_stable"];
            let (parent, key) = pointer.rsplit_once('/').unwrap();
            message.pointer_mut(parent).unwrap().as_object_mut().unwrap().insert(key.into(), value);
            let changed: AgentBusMessageStore = serde_json::from_value(changed).unwrap();
            replace_persisted_store(&root, &changed);
            assert!(reader.refresh_admission_if_changed().unwrap());
            assert!(crate::management::v2::admission::take_change(&target), "missed {pointer}");
            if pointer == "/snapshot/toCutexSessionId" { assert!(crate::management::v2::admission::take_change(&other)); }
            assert!(reader.cache.lock().unwrap().is_none());
        }
        // A terminal receipt changes currentTurn even when no pending item exists.
        let mut terminal = base;
        let message = &mut terminal["messages"]["jsc_stable"];
        message["snapshot"]["state"] = json!("delivered");
        replace_persisted_store(&root, &serde_json::from_value(terminal.clone()).unwrap());
        reader.refresh_admission_if_changed().unwrap();
        crate::management::v2::admission::take_change(&target);
        terminal["messages"]["jsc_stable"]["admissionStartedIdle"] = json!(true);
        for receipt in ["externalInputReceipt", "a4Receipt", "localInboxReceipt"] {
            let mut with_receipt = terminal.clone();
            with_receipt["messages"]["jsc_stable"]["snapshot"][receipt] = match receipt {
                "externalInputReceipt" => json!({
                    "schema": "codex.external-input-receipt.v1", "receiptId": "r",
                    "ownerId": target, "threadId": "t", "messageId": "m",
                    "semanticSha256": "a".repeat(64), "responseItemId": "i",
                    "turnId": receipt, "ordinal": 1
                }),
                "a4Receipt" => json!({
                    "receiptId": "r", "responseItemId": "i", "turnId": receipt,
                    "rolloutOrdinal": 1
                }),
                _ => json!({"turnId": receipt}),
            };
            replace_persisted_store(&root, &serde_json::from_value(with_receipt).unwrap());
            reader.refresh_admission_if_changed().unwrap();
            assert!(crate::management::v2::admission::take_change(&target));
            assert!(reader.admission_index.lock().unwrap().as_ref().unwrap().started_turns[&target].contains(receipt));
        }
        terminal["messages"]["jsc_stable"]["meta"] = json!({"contextTurnId": "claude-turn"});
        replace_persisted_store(&root, &serde_json::from_value(terminal).unwrap());
        reader.refresh_admission_if_changed().unwrap();
        assert!(crate::management::v2::admission::take_change(&target));
        assert!(reader.admission_index.lock().unwrap().as_ref().unwrap().started_turns[&target].contains("claude-turn"));
        drop(reader);
        drop(repository);
        fs::remove_dir_all(root).unwrap();
    }

    fn system_queued_message(content: &str) -> AgentBusQueuedMessage {
        let target = "cutex.11111111-1111-4111-8111-111111111111".to_string();
        let envelope = AgentBusMessage {
            id: "jsc_stable".to_string(),
            kind: crate::agent_bus::model::AgentBusEnvelopeKind::Message,
            from: "cutex-job-service".to_string(),
            to: target.clone(),
            from_cutex_session_id: None,
            to_cutex_session_id: Some(target.clone()),
            content: content.to_string(),
            delivery_mode: crate::agent_bus::delivery::AgentDeliveryMode::AfterTurn,
            trigger_turn: true,
            created_at_epoch_secs: 1,
            sender_kind: crate::agent_bus::model::AgentMessageKind::JobServiceSystem,
            display_source: Some("Cutex Job Service".to_string()),
            submit_mode: None,
            control_type: Some(crate::agent_bus::model::JOB_SERVICE_COMPLETION_SCHEMA.to_string()),
            control_payload: None,
            external_action_id: Some("job-1".to_string()),
            external_message_id: Some("event-1".to_string()),
        };
        AgentBusQueuedMessage {
            owner_cutex_session_id: target.clone(),
            message_id: envelope.id.clone(),
            from_cutex_session_id: None,
            to_cutex_session_id: target,
            from_runtime_agent_id: None,
            to_runtime_agent_id: None,
            delivery_mode: "after_turn".to_string(),
            content: content.to_string(),
            queued_at: Utc::now(),
            canonical_envelope: envelope,
            semantic_sha256: crate::role_revision::sha256_bytes(content.as_bytes())
                .as_str()
                .to_string(),
        }
    }

    #[test]
    fn wake_into_turn_ignores_messages_enqueued_before_owner_activity() {
        let root = std::env::temp_dir().join(format!("wake-chain-{}", uuid::Uuid::new_v4()));
        let repository = AgentBusMessageRepository::open(&root).unwrap();
        let from = "cutex.00000000-0000-0000-0000-000000000001";
        let to = "cutex.00000000-0000-0000-0000-000000000002";
        let before = Utc::now();
        let owner_activity = before + chrono::Duration::milliseconds(1);
        let enqueue = |id: &str, at, chain: u32| {
            let mut message = system_queued_message(id);
            message.owner_cutex_session_id = to.into();
            message.message_id = id.into();
            message.from_cutex_session_id = Some(from.into());
            message.to_cutex_session_id = to.into();
            message.queued_at = at;
            message.canonical_envelope.id = id.into();
            message.canonical_envelope.from = from.into();
            message.canonical_envelope.to = to.into();
            message.canonical_envelope.from_cutex_session_id = Some(from.into());
            message.canonical_envelope.to_cutex_session_id = Some(to.into());
            message.canonical_envelope.sender_kind = crate::agent_bus::model::AgentMessageKind::Agent;
            message.canonical_envelope.control_type = None;
            message.canonical_envelope.external_action_id = None;
            message.canonical_envelope.external_message_id = None;
            let meta = AgentBusMessageMeta {
                facts: crate::agent_bus::model::AgentSenderFacts { wake_chain: Some(chain), ..Default::default() },
                context_turn_id: Some("active-turn".into()),
                ..Default::default()
            };
            repository.record_queued_internal(message, false, None, Some(meta), None).unwrap();
        };
        enqueue("wake-old", before, 5);
        enqueue("different-turn", before, 9);
        repository.mutate_message("different-turn", |store| {
            store.messages.get_mut("different-turn").unwrap().meta.as_mut().unwrap()
                .context_turn_id = Some("unrelated".into());
            Ok(())
        }).unwrap();
        let reader = AgentBusMessageRepository::open(&root).unwrap();
        assert_eq!(reader.wake_into_turn(from, to, "unrelated", None).unwrap(), Some(9));
        assert_eq!(reader.wake_into_turn(from, from, "active-turn", None).unwrap(), None);
        assert!(reader.cache.lock().unwrap().is_none(), "wake lookup hydrated the entire ledger");
        drop(reader);
        assert_eq!(repository.wake_into_turn(from, to, "active-turn", None).unwrap(), Some(5));
        assert_eq!(repository.wake_into_turn(from, to, "active-turn", Some(owner_activity)).unwrap(), None);
        enqueue("wake-new", owner_activity + chrono::Duration::milliseconds(1), 1);
        assert_eq!(repository.wake_into_turn(from, to, "active-turn", Some(owner_activity)).unwrap(), Some(1));
        drop(repository);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn pending_profile_quota_notes_are_replayed_but_terminal_r325_notes_are_acked() {
        use crate::agent_bus::{delivery::AgentDeliveryMode, model::AgentMessageKind, quota_notice::LEGACY_SOURCE};
        let root = std::env::temp_dir().join(format!("quota-note-{}", uuid::Uuid::new_v4()));
        let repository = AgentBusMessageRepository::open(&root).unwrap();
        for (index, terminal) in [None, Some("failed"), Some("quarantined")].into_iter().enumerate() {
            let mut queued = system_queued_message("[额度提醒] 当前额度已用完。");
            let owner = queued.owner_cutex_session_id.clone();
            let id = format!("quota-note-{index:064x}");
            queued.message_id = id.clone();
            queued.delivery_mode = "passive".into();
            let message = &mut queued.canonical_envelope;
            message.id = id.clone();
            message.external_message_id = Some(id.clone());
            message.sender_kind = AgentMessageKind::Agent;
            message.from = LEGACY_SOURCE.into();
            message.delivery_mode = AgentDeliveryMode::Passive;
            message.trigger_turn = false;
            message.control_type = None;
            message.external_action_id = None;
            let digest = queued.semantic_sha256.clone();
            repository.record_queued_isolated(queued).unwrap();
            if let Some(state) = terminal {
                repository.mutate(|store| {
                    store.messages.get_mut(&id).unwrap().snapshot.state = state.into();
                    Ok(())
                }).unwrap();
            }
            assert_eq!(repository.suppress_native_delivery(&owner, &id).unwrap(), terminal.is_some());
            if terminal.is_none() {
                assert!(repository.hold_stale_pending(&owner, &id, &digest, 86400, Utc::now()).unwrap());
                assert!(!repository.hold_stale_pending(&owner, &id, &digest, 86400, Utc::now()).unwrap());
                assert!(repository.suppress_native_delivery(&owner, &id).unwrap());
                let snapshot = repository.snapshot_by_message_id(&id).unwrap().unwrap();
                assert_eq!(snapshot.state, "discarded");
                assert_eq!(snapshot.error.unwrap()["code"], "profile_quota_notice_expired");
            }
        }
        drop(repository);
        fs::remove_dir_all(root).unwrap();
    }

    fn presentation_job() -> AgentBusQueuedMessage {
        let mut q = system_queued_message("model input is not the Human summary");
        q.canonical_envelope.control_payload = Some(serde_json::json!({
            "schema":crate::agent_bus::model::JOB_SERVICE_COMPLETION_SCHEMA,
            "eventId":"event-1","jobId":"job-1","jobRevision":1,"terminalStatus":"exited",
            "resultSha256":"a".repeat(64),"targetCutexSessionId":q.to_cutex_session_id,
            "summary":"bounded result data"
        }));
        q
    }

    #[test]
    fn repeated_external_input_error_does_not_rewrite_repository() {
        let root = std::env::temp_dir().join(format!(
            "agent-bus-error-idempotence-{}",
            uuid::Uuid::new_v4()
        ));
        let repository = AgentBusMessageRepository::open(&root).unwrap();
        repository
            .record_queued_isolated(system_queued_message("pending"))
            .unwrap();
        repository
            .record_external_input_error("jsc_stable", "temporary")
            .unwrap();
        let first = sqlite_generation(&root);
        repository
            .record_external_input_error("jsc_stable", "temporary")
            .unwrap();
        assert_eq!(first, sqlite_generation(&root));
        repository
            .record_external_input_error("jsc_stable", "changed")
            .unwrap();
        assert_ne!(first, sqlite_generation(&root));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn job_v2_canonical_freeze_reopen_tamper_and_store_version() {
        use crate::agent_bus::job_completion::{CompletionV2, FrozenProjection, SCHEMA_V2};
        let root = std::env::temp_dir().join(format!(
            "jv{}",
            &uuid::Uuid::new_v4().simple().to_string()[..8]
        ));
        let repository = AgentBusMessageRepository::open(&root).unwrap();
        let mut q = system_queued_message("");
        let request: CompletionV2 = serde_json::from_value(json!({
            "schema":SCHEMA_V2,"eventId":"event-1","jobId":"job-1","jobRevision":1,
            "terminalStatus":"exited","resultSha256":"a".repeat(64),"targetCutexSessionId":q.to_cutex_session_id,
            "facts":{"factsVersion":1,"actionId":"human-job", "stdout":{"retainedBytes":0,"observedBytes":0,"truncated":false},"stderr":{"retainedBytes":0,"observedBytes":0,"truncated":false}},"outputReference":"job-output:job-1"
        })).unwrap();
        let projection = FrozenProjection::new(request).unwrap();
        q.content = serde_json::to_string(&projection).unwrap();
        q.canonical_envelope.content = q.content.clone();
        q.canonical_envelope.control_type = Some(SCHEMA_V2.into());
        q.canonical_envelope.control_payload = Some(serde_json::to_value(&projection).unwrap());
        let params = crate::app_server::bus_bridge::inter_agent_params(
            "",
            &q.to_cutex_session_id,
            &q.to_cutex_session_id,
            &q.canonical_envelope,
        )
        .unwrap();
        q.semantic_sha256 = crate::app_server::bus_bridge::inter_agent_semantic_sha256(&params);
        let owner = q.to_cutex_session_id.clone();
        assert!(repository.record_queued_isolated(q.clone()).unwrap());
        assert!(!repository.record_queued_isolated(q.clone()).unwrap());
        let binding = crate::launch::stock::ExternalInputBinding {
            version: 1,
            owner_id: owner.clone(),
            thread_id: "native-test".into(),
            runtime_generation: 1,
            canonical_byte_limit: Default::default(),
        };
        let envelope = repository
            .freeze_external_input(&owner, "jsc_stable", |m| {
                crate::app_server::bus_bridge::projected_external_envelope(m, &binding)
            })
            .unwrap();
        assert_eq!(envelope.version, 2);
        assert_eq!(envelope.message.text.matches("job-1").count(), 2);
        assert!(envelope.message.text.contains("outputReference: job-output:job-1"));
        assert_eq!(envelope.view.as_ref().unwrap(), &projection.view);
        #[cfg(unix)]
        {
            // Real transport to a fake consumer; not native A4/model proof.
            use crate::app_server::client::{
                AppServerClient, AppServerClientOptions, AppServerEndpoint,
            };
            use std::os::unix::net::UnixListener;
            let path = root.join("rpc");
            assert!(path.as_os_str().len() < 104, "private socket preflight");
            let listener = UnixListener::bind(&path).unwrap();
            let expected = serde_json::to_value(&envelope).unwrap();
            let server = std::thread::spawn(move || {
                let (stream, _) = listener.accept().unwrap();
                stream
                    .set_read_timeout(Some(std::time::Duration::from_secs(5)))
                    .unwrap();
                let mut ws = tungstenite::accept(stream).unwrap();
                let read =
                    |ws: &mut tungstenite::WebSocket<std::os::unix::net::UnixStream>| -> Value {
                        serde_json::from_str(ws.read().unwrap().to_text().unwrap()).unwrap()
                    };
                let init = read(&mut ws);
                assert_eq!(init["method"], "initialize");
                ws.send(tungstenite::Message::Text(json!({"id":init["id"],"result":{"userAgent":"private-fake-consumer","externalInputVersions":[1,2]}}).to_string().into())).unwrap();
                assert_eq!(read(&mut ws)["method"], "initialized");
                let request = read(&mut ws);
                assert_eq!(request["method"], "thread/externalInput/submit");
                assert_eq!(request["params"], expected);
                assert!(request["params"]["message"].get("view").is_none());
                assert!(request["params"]["message"]["text"]
                    .as_str()
                    .unwrap()
                    .contains("job-output:"));
                ws.send(tungstenite::Message::Text(
                    json!({"id":request["id"],"result":{"observed":true}})
                        .to_string()
                        .into(),
                ))
                .unwrap();
            });
            let mut options =
                AppServerClientOptions::new(AppServerEndpoint::UnixSocket { socket_path: path });
            options.request_timeout = std::time::Duration::from_secs(5);
            let client = AppServerClient::connect(options).unwrap();
            assert_eq!(
                client
                    .handle()
                    .request(
                        "thread/externalInput/submit",
                        serde_json::to_value(&envelope).unwrap()
                    )
                    .unwrap()["observed"],
                true
            );
            drop(client);
            server.join().unwrap();
        }
        let reopened = AgentBusMessageRepository::open(&root).unwrap();
        assert_eq!(
            reopened
                .freeze_external_input(&owner, "jsc_stable", |_| panic!(
                    "must not reproject on recovery"
                ))
                .unwrap(),
            envelope
        );
        let mut forged = q.canonical_envelope.clone();
        forged.from_cutex_session_id = Some(owner.clone());
        let mut wrong_owner = binding.clone();
        wrong_owner.owner_id = "cutex.22222222-2222-4222-8222-222222222222".into();
        assert!(crate::app_server::bus_bridge::projected_external_envelope(
            &q.canonical_envelope,
            &wrong_owner
        )
        .is_err());
        let mut changed_projection = q.canonical_envelope.clone();
        changed_projection.control_payload.as_mut().unwrap()["modelText"] =
            "changed after acceptance".into();
        assert!(crate::app_server::bus_bridge::projected_external_envelope(
            &changed_projection,
            &binding
        )
        .is_err());
        assert!(
            crate::app_server::bus_bridge::projected_external_envelope(&forged, &binding).is_err()
        );
        for template in [
            crate::app_server::presentation::JobTemplate::Suppress,
            crate::app_server::presentation::JobTemplate::ServiceSummary,
        ] {
            let policy = crate::app_server::presentation::PrivateJobPolicy {
                version: 2,
                recipients: vec![owner.clone()],
                template: Some(template),
            };
            assert!(policy
                .obligation(&q.canonical_envelope, &q.semantic_sha256)
                .unwrap()
                .is_none());
        }
        let mut stored = persisted_store(&root);
        assert_eq!(stored.version, 6);
        stored.version = 5;
        assert!(validate_store(stored).is_err());
        fs::remove_dir_all(root).unwrap();
    }
    fn fixture_a4(repository: &AgentBusMessageRepository, owner: &str) {
        use crate::app_server::external_input::*;
        let e = repository
            .freeze_external_input(owner, "jsc_stable", |m| {
                let mut e = Envelope {
                    version: 1,
                    view: None,
                    owner_id: owner.into(),
                    thread_id: "native-test".into(),
                    runtime_generation: 1,
                    message: Message { images:vec![],
                        id: m.id.clone(),
                        source: Source {
                            kind: SourceKind::Service,
                            id: "cutex-job-service".into(),
                        },
                        event_type: "job_completion".into(),
                        delivery: Delivery::AfterTurn,
                        text: m.content.clone(),
                    },
                    semantic_sha256: String::new(),
                };
                e.semantic_sha256 = e.digest();
                Ok(e)
            })
            .unwrap();
        let mut r = Receipt {
            schema: "codex.external-input-receipt.v1".into(),
            receipt_id: String::new(),
            owner_id: owner.into(),
            thread_id: e.thread_id.clone(),
            message_id: e.message.id.clone(),
            semantic_sha256: e.semantic_sha256.clone(),
            response_item_id: e.message.id.clone(),
            turn_id: "fixture-turn".into(),
            ordinal: 1,
        };
        r.receipt_id = r.digest_id();
        repository
            .record_external_input_delivered(owner, "jsc_stable", &e, &r, 1)
            .unwrap();
    }
    #[test]
    fn presentation_v2_suppression_is_frozen_and_ack_independent() {
        use crate::app_server::presentation::{JobTemplate, PrivateJobPolicy};
        let root = std::env::temp_dir().join(format!("presentation-v2-{}", uuid::Uuid::new_v4()));
        let repo = AgentBusMessageRepository::open(&root).unwrap();
        let q = presentation_job();
        let owner = q.to_cutex_session_id.clone();
        let mut policy = PrivateJobPolicy {
            version: 2,
            recipients: vec![owner.clone()],
            template: None,
        };
        assert!(repo
            .record_queued_private_job(q.clone(), Some(&policy))
            .unwrap());
        fixture_a4(&repo, &owner);
        let before = repo.snapshot_by_message_id("jsc_stable").unwrap().unwrap();
        assert_eq!(before.state, "delivered");
        assert!(before.presentation.is_none());
        policy.template = Some(JobTemplate::ServiceSummary);
        assert!(!repo.record_queued_private_job(q, Some(&policy)).unwrap());
        assert_eq!(
            repo.snapshot_by_message_id("jsc_stable").unwrap().unwrap(),
            before
        );
        assert!(repo.due_presentations(&owner, i64::MAX).unwrap().is_empty());
        super::super::hot_store::clear_cached_generation();
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn presentation_v2_summary_preserves_exact_data_receipt_and_old_versions() {
        use crate::app_server::presentation::{JobTemplate, Obligation, PrivateJobPolicy};
        let root =
            std::env::temp_dir().join(format!("presentation-v2-summary-{}", uuid::Uuid::new_v4()));
        let repo = AgentBusMessageRepository::open(&root).unwrap();
        let q = presentation_job();
        let owner = q.to_cutex_session_id.clone();
        let mut policy = PrivateJobPolicy {
            version: 2,
            recipients: vec![owner.clone()],
            template: Some(JobTemplate::ServiceSummary),
        };
        repo.record_queued_private_job(q.clone(), Some(&policy))
            .unwrap();
        fixture_a4(&repo, &owner);
        let frozen = repo
            .freeze_presentation(&owner, "jsc_stable", "native-test")
            .unwrap();
        assert_eq!(frozen.presentation.title, "Job summary");
        assert_eq!(frozen.presentation.body, "bounded result data");
        assert_eq!(frozen.presentation.references[0].id, "jsc_stable");
        let legacy = Obligation::job(&q.canonical_envelope, &q.semantic_sha256).unwrap();
        assert_ne!(frozen.presentation.id, legacy.presentation.id);
        assert!(legacy.presentation.body.contains("输出读取状态：未观测。"));
        let before = repo.snapshot_by_message_id("jsc_stable").unwrap().unwrap();
        assert_eq!(before.presentation.as_ref().unwrap().version, 2);
        // Old v5 writer's template predicate rejects v2, never relabels it v1.
        assert_ne!(before.presentation.as_ref().unwrap().version, 1);
        policy.template = Some(JobTemplate::Suppress);
        assert!(!repo
            .record_queued_private_job(q.clone(), Some(&policy))
            .unwrap());
        assert_eq!(
            repo.snapshot_by_message_id("jsc_stable").unwrap().unwrap(),
            before
        );
        drop(repo);
        let repo = AgentBusMessageRepository::open(&root).unwrap();
        assert_eq!(
            repo.freeze_presentation(&owner, "jsc_stable", "native-test")
                .unwrap(),
            frozen
        );
        repo.commit_presentation(&owner, "jsc_stable", &frozen, &frozen, 1, || Ok(()))
            .unwrap();
        repo.commit_presentation(&owner, "jsc_stable", &frozen, &frozen, 2, || Ok(()))
            .unwrap();
        let after = repo.snapshot_by_message_id("jsc_stable").unwrap().unwrap();
        assert_eq!(after.external_input_receipt, before.external_input_receipt);
        assert_eq!(after.state, "delivered");
        assert_eq!(
            after.presentation.as_ref().unwrap().commit_generation,
            Some(1)
        );
        let mut store = persisted_store(&root);
        store
            .messages
            .get_mut("jsc_stable")
            .unwrap()
            .snapshot
            .presentation
            .as_mut()
            .unwrap()
            .version = 1;
        assert!(validate_store(store).is_err());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn presentation_v2_missing_summary_does_not_invent_status_or_query() {
        use crate::app_server::presentation::{JobTemplate, PrivateJobPolicy};
        let mut q = presentation_job();
        let policy = PrivateJobPolicy {
            version: 2,
            recipients: vec![q.to_cutex_session_id.clone()],
            template: Some(JobTemplate::ServiceSummary),
        };
        for summary in [
            serde_json::Value::Null,
            serde_json::json!(""),
            serde_json::json!(" \n\t"),
        ] {
            q.canonical_envelope.control_payload.as_mut().unwrap()["summary"] = summary;
            assert!(policy
                .obligation(&q.canonical_envelope, &q.semantic_sha256)
                .unwrap()
                .is_none());
        }
        q.canonical_envelope.control_payload.as_mut().unwrap()["summary"] =
            serde_json::json!("  Exact summary\n第二行  ");
        assert_eq!(
            policy
                .obligation(&q.canonical_envelope, &q.semantic_sha256)
                .unwrap()
                .unwrap()
                .presentation
                .body,
            "  Exact summary\n第二行  "
        );
        q.canonical_envelope.from = "forged".into();
        assert!(policy
            .obligation(&q.canonical_envelope, &q.semantic_sha256)
            .is_err());
    }

    #[test]
    fn presentation_obligation_survives_input_ack_reopen_and_exact_receipt_cas() {
        use crate::app_server::presentation::PrivateJobPolicy;
        let root =
            std::env::temp_dir().join(format!("presentation-store-{}", uuid::Uuid::new_v4()));
        let repo = AgentBusMessageRepository::open(&root).unwrap();
        let q = presentation_job();
        let owner = q.to_cutex_session_id.clone();
        let policy = PrivateJobPolicy {
            version: 1,
            recipients: vec![owner.clone()],
            template: None,
        };
        assert!(repo
            .record_queued_private_job(q.clone(), Some(&policy))
            .unwrap());
        assert!(repo
            .freeze_presentation(&owner, "jsc_stable", "native-test")
            .is_err());
        fixture_a4(&repo, &owner); // Synthetic A4; this test proves repository semantics only.
        let before = repo.snapshot_by_message_id("jsc_stable").unwrap().unwrap();
        assert_eq!(before.state, "delivered");
        drop(repo);
        let repo = AgentBusMessageRepository::open(&root).unwrap();
        assert_eq!(
            repo.due_presentations(&owner, 100).unwrap(),
            vec!["jsc_stable"]
        );
        repo.begin_presentation_attempt(&owner, "jsc_stable", 100)
            .unwrap();
        assert!(repo.due_presentations(&owner, 100).unwrap().is_empty());
        let frozen = repo
            .freeze_presentation(&owner, "jsc_stable", "native-test")
            .unwrap();
        assert_ne!(frozen.presentation.body, q.content);
        assert_eq!(frozen.presentation.title, "Job 终态通知");
        assert_eq!(frozen.presentation.body, "Job: job-1\n状态：exited\n输出读取状态：未观测。\n摘要（外部数据）：bounded result data");
        assert!(!frozen.presentation.body.contains("退出码 0"));
        assert!(repo
            .freeze_presentation(&owner, "jsc_stable", "foreign-native")
            .is_err());
        // Lost append reply/local CAS: same persisted frozen fact after reopening.
        drop(repo);
        let repo = AgentBusMessageRepository::open(&root).unwrap();
        assert_eq!(
            repo.freeze_presentation(&owner, "jsc_stable", "native-test")
                .unwrap(),
            frozen
        );
        let mut changed = frozen.clone();
        changed.presentation.body.push('!');
        assert!(repo
            .commit_presentation(&owner, "jsc_stable", &frozen, &changed, 2, || Ok(()))
            .is_err());
        assert!(repo
            .commit_presentation("foreign", "jsc_stable", &frozen, &frozen, 2, || Ok(()))
            .is_err());
        // Simulate a stale occurrence discovered after staging. The durable
        // frozen receipt must still be recoverable, with no local success.
        let rejected = || -> anyhow::Result<()> { anyhow::bail!("stale presentation occurrence") };
        let error = repo.commit_presentation(&owner, "jsc_stable", &frozen, &frozen, 2, rejected).unwrap_err();
        assert!(format!("{error:#}").contains("stale presentation occurrence"));
        let pending = repo.snapshot_by_message_id("jsc_stable").unwrap().unwrap().presentation.unwrap();
        assert_eq!(pending.frozen.as_ref(), Some(&frozen));
        assert!(pending.receipt.is_none() && pending.commit_generation.is_none());
        repo.commit_presentation(&owner, "jsc_stable", &frozen, &frozen, 2, || Ok(()))
            .unwrap();
        repo.commit_presentation(&owner, "jsc_stable", &frozen, &frozen, 3, || Ok(()))
            .unwrap();
        // Replays must check the fence too, even on the no-op path.
        assert!(repo.commit_presentation(&owner, "jsc_stable", &frozen, &frozen, 4, rejected).is_err());
        let after = repo.snapshot_by_message_id("jsc_stable").unwrap().unwrap();
        assert_eq!(after.external_input_receipt, before.external_input_receipt);
        assert_eq!(after.state, before.state);
        assert_eq!(after.presentation.unwrap().commit_generation, Some(2));
        assert!(repo.due_presentations(&owner, 200).unwrap().is_empty());
        assert!(!repo.record_queued_private_job(q, None).unwrap());
        assert_eq!(
            persisted_store(&root).version,
            5
        );
        super::super::hot_store::clear_cached_generation();
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn presentation_no_backfill_default_none_or_downgrade() {
        use crate::app_server::presentation::PrivateJobPolicy;
        let root =
            std::env::temp_dir().join(format!("presentation-legacy-{}", uuid::Uuid::new_v4()));
        let repo = AgentBusMessageRepository::open(&root).unwrap();
        let q = presentation_job();
        let owner = q.to_cutex_session_id.clone();
        repo.record_queued_private_job(q.clone(), None).unwrap();
        fixture_a4(&repo, &owner);
        let policy = PrivateJobPolicy {
            version: 1,
            recipients: vec![owner.clone()],
            template: None,
        };
        assert!(!repo.record_queued_private_job(q, Some(&policy)).unwrap());
        assert!(repo
            .snapshot_by_message_id("jsc_stable")
            .unwrap()
            .unwrap()
            .presentation
            .is_none());
        let mut q = presentation_job();
        q.message_id = "new-job".into();
        q.canonical_envelope.id = q.message_id.clone();
        repo.record_queued_private_job(q, Some(&policy)).unwrap();
        let mut state = persisted_store(&root);
        assert_eq!(state.version, 5);
        // Exact old reader version predicate rejects v5, rather than dropping new fields.
        assert!(!matches!(state.version, 2 | 3 | 4));
        state.version = 4;
        assert!(validate_store(state).is_err());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn presentation_empty_store_skips_history_and_sees_first_peer_commit() {
        use super::super::hot_store;
        use crate::app_server::presentation::PrivateJobPolicy;
        const PEER: &str = "CUTEX_TEST_PRESENTATION_PEER";
        let owner = presentation_job().to_cutex_session_id;
        if let Some(dir) = crate::config::env::var_os(PEER) {
            let path = std::path::PathBuf::from(dir);
            assert_eq!(path.parent(), Some(std::env::temp_dir().as_path()));
            assert!(path.file_name().unwrap().to_string_lossy().starts_with("presentation-peer-"));
            let repo = AgentBusMessageRepository::open(&path).unwrap();
            let policy = PrivateJobPolicy { version: 1, recipients: vec![owner], template: None };
            repo.record_queued_private_job(presentation_job(), Some(&policy)).unwrap();
            return;
        }
        let root = std::env::temp_dir().join(format!("presentation-peer-{}", uuid::Uuid::new_v4()));
        let repo = AgentBusMessageRepository::open(&root).unwrap();
        hot_store::prepare(&root.join(hot_store::DATABASE_FILE)).unwrap();
        let mut schedule = PresentationSchedule::default();
        let due = |schedule: &mut PresentationSchedule| repo.due_presentations_scheduled(&owner, 100, schedule);
        assert!(!schedule.confirmed_idle(100));
        for _ in 0..3 {
            assert!(due(&mut schedule).unwrap().is_empty());
            assert!(schedule.confirmed_idle(100));
        }
        assert!(!root.join(AGENT_BUS_LOCK_FILE).exists(), "empty poll took history lock");
        // A newly appeared legacy file must be read, including errors.
        fs::write(root.join(AGENT_BUS_STATE_FILE), b"{").unwrap();
        assert!(!schedule.confirmed_idle(100));
        assert!(due(&mut schedule).is_err());
        fs::remove_file(root.join(AGENT_BUS_STATE_FILE)).unwrap();
        assert!(due(&mut schedule).unwrap().is_empty());
        assert!(schedule.confirmed_idle(100));
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "management::v2::agent_bus_state::tests::presentation_empty_store_skips_history_and_sees_first_peer_commit", "--test-threads=1"])
            .env_remove(crate::config::env::current_name(PEER).as_ref())
            .env(PEER, &root).status().unwrap();
        assert!(status.success());
        assert!(!schedule.confirmed_idle(100));
        assert_eq!(due(&mut schedule).unwrap(), [presentation_job().message_id]);
        hot_store::clear_cached_generation();
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn presentation_idle_poll_searches_only_after_store_change_or_due_attempt() {
        use crate::app_server::presentation::PrivateJobPolicy;
        let root =
            std::env::temp_dir().join(format!("presentation-idle-{}", uuid::Uuid::new_v4()));
        let repo = AgentBusMessageRepository::open(&root).unwrap();
        let owner = presentation_job().to_cutex_session_id;
        let policy = PrivateJobPolicy {
            version: 1,
            recipients: vec![owner.clone()],
            template: None,
        };
        let record = |repo: &AgentBusMessageRepository, id: &str, policy| {
            let mut q = presentation_job();
            q.message_id = id.into();
            q.canonical_envelope.id = q.message_id.clone();
            repo.record_queued_private_job(q, policy).unwrap();
        };
        for n in 0..40 {
            record(&repo, &format!("hist-{n}"), None);
        }
        record(&repo, "job-0", Some(&policy));
        record(&repo, "job-1", Some(&policy));
        let searches = || super::super::hot_store::PRESENTATION_SEARCHES.with(|n| n.get());
        let mut schedule = PresentationSchedule::default();
        let mut due = |now| repo.due_presentations_scheduled(&owner, now, &mut schedule).unwrap();
        assert_eq!(due(100), ["job-0", "job-1"]);
        for id in ["job-0", "job-1"] {
            repo.begin_presentation_attempt(&owner, id, 100).unwrap();
            repo.presentation_error(id, "recipient offline").unwrap();
        }
        let before = searches();
        assert!(due(100).is_empty());
        assert_eq!(searches(), before + 1, "a store change is searched once");
        for now in [100, 101, 129] {
            assert!(due(now).is_empty());
        }
        assert_eq!(searches(), before + 1, "idle polls probe the generation only");
        // The retry comes due with no store change and no signal.
        drop(due);
        assert!(schedule.confirmed_idle(129));
        assert!(!schedule.confirmed_idle(130));
        let mut due = |now| repo.due_presentations_scheduled(&owner, now, &mut schedule).unwrap();
        assert_eq!(due(130), ["job-0", "job-1"]);
        assert_eq!(searches(), before + 2);
        // Unprocessed due work is searched again on the next poll.
        assert_eq!(due(130), ["job-0", "job-1"]);
        // Another writer (as another process) adds work: the cursor sees it.
        let other = AgentBusMessageRepository::open(&root).unwrap();
        record(&other, "job-2", Some(&policy));
        assert_eq!(due(100), ["job-2"]);
        drop(due);
        // Restart: a new worker recovers from the persisted index alone.
        let restarted = AgentBusMessageRepository::open(&root).unwrap();
        assert_eq!(restarted.due_presentations(&owner, 100).unwrap(), ["job-2"]);
        assert!(restarted.due_presentations("foreign", 200).unwrap().is_empty());

        let db = rusqlite::Connection::open(root.join(super::super::hot_store::DATABASE_FILE)).unwrap();
        let plan = db
            .prepare(&format!("EXPLAIN QUERY PLAN SELECT row_key FROM hot_store_rows INDEXED BY agent_bus_presentation_due WHERE store='agent_bus' AND collection='message'
                AND json_extract(CAST(value_json AS TEXT), '$.snapshot.presentation.version') IS NOT NULL
                AND json_extract(CAST(value_json AS TEXT), '$.snapshot.presentation.receipt') IS NULL
                AND json_extract(CAST(value_json AS TEXT), '$.snapshot.toCutexSessionId') = ?1"))
            .is_ok();
        assert!(plan, "presentation index usable");
        // Rows are not decoded: an unrelated undecodable payload does not
        // matter, and an obligation persisted without nextAttemptAt is due.
        db.execute(r#"UPDATE hot_store_rows SET value_json=CAST(json_set(CAST(value_json AS TEXT),'$.ownerCutexSessionId',42) AS BLOB)
            WHERE store='agent_bus' AND collection='message' AND row_key='hist-0'"#, []).unwrap();
        db.execute(r#"UPDATE hot_store_rows SET value_json=CAST(json_remove(CAST(value_json AS TEXT),'$.snapshot.presentation.nextAttemptAt') AS BLOB)
            WHERE store='agent_bus' AND collection='message' AND row_key='job-0'"#, []).unwrap();
        drop(db);
        assert_eq!(
            restarted
                .due_presentations_scheduled(&owner, 100, &mut PresentationSchedule::default())
                .unwrap(),
            ["job-0", "job-2"]
        );
        super::super::hot_store::clear_cached_generation();
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn presentation_bounded_round_robin_preserves_waiting_work_and_rejects_forged_source() {
        use crate::app_server::presentation::PrivateJobPolicy;
        let root =
            std::env::temp_dir().join(format!("presentation-schedule-{}", uuid::Uuid::new_v4()));
        let repo = AgentBusMessageRepository::open(&root).unwrap();
        let owner = presentation_job().to_cutex_session_id;
        let policy = PrivateJobPolicy {
            version: 1,
            recipients: vec![owner.clone()],
            template: None,
        };
        for n in 0..6 {
            let mut q = presentation_job();
            q.message_id = format!("job-{n}");
            q.canonical_envelope.id = q.message_id.clone();
            repo.record_queued_private_job(q, Some(&policy)).unwrap();
        }
        let first = repo.due_presentations(&owner, 100).unwrap();
        assert_eq!(first.len(), 4);
        for id in &first {
            repo.begin_presentation_attempt(&owner, id, 100).unwrap();
            repo.presentation_error(id, "recipient offline; not accepted by native")
                .unwrap();
        }
        let next = repo.due_presentations(&owner, 100).unwrap();
        assert_eq!(next.len(), 2);
        assert!(next.iter().all(|id| !first.contains(id)));
        assert!(repo.due_presentations("foreign", 100).unwrap().is_empty());
        assert_eq!(repo.due_presentations(&owner, 130).unwrap().len(), 4);
        let mut forged = presentation_job();
        forged.canonical_envelope.sender_kind = crate::agent_bus::model::AgentMessageKind::Agent;
        assert!(repo
            .record_queued_private_job(forged, Some(&policy))
            .is_err());
        assert_eq!(
            persisted_store(&root).messages.len(),
            6
        );
        super::super::hot_store::clear_cached_generation();
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn system_source_persists_before_redrive_and_changed_replay_conflicts() {
        let root = std::env::temp_dir().join(format!("cutex-js3a-state-{}", uuid::Uuid::new_v4()));
        let repository = AgentBusMessageRepository::open(&root).unwrap();
        let queued = system_queued_message("terminal result");
        repository.record_queued_isolated(queued.clone()).unwrap();
        repository.record_queued_isolated(queued).unwrap();
        let reopened = AgentBusMessageRepository::open(&root).unwrap();
        let pending = reopened.pending_v2().unwrap();
        assert_eq!(pending.len(), 1);
        assert!(pending[0]
            .canonical_envelope
            .from_cutex_session_id
            .is_none());
        let changed = system_queued_message("changed terminal result");
        assert!(reopened.record_queued_isolated(changed).is_err());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn queued_and_delivered_updates_one_bootstrap_message() {
        let root =
            std::env::temp_dir().join(format!("cutex-v2-agent-bus-{}", uuid::Uuid::new_v4()));
        let repository = AgentBusMessageRepository::open(&root).expect("open state repository");
        // State behavior is exercised independently from the process-global event repository.
        repository
            .mutate(|store| {
                store.messages.insert(
                    "message-1".to_string(),
                    StoredAgentBusMessage {
                        notice: None,
                        native_timeline: None,
                        frozen_recipient_label:None,
                        owner_cutex_session_id: "cutex.target".to_string(),
                        owner_carry: None,
                        accepted_note_batch: None,
                        owner_hold: false,
                        owner_skip_wait_at: None,
                        from_runtime_agent_id: Some("runtime-from".to_string()),
                        to_runtime_agent_id: Some("runtime-to".to_string()),
                        canonical_envelope: None,
                        queued_at: None,
                        admission_started_idle: false,
                        snapshot: AgentBusMessageSnapshot {
                            message_id: "message-1".to_string(),
                            from_cutex_session_id: Some("cutex.source".to_string()),
                            to_cutex_session_id: "cutex.target".to_string(),
                            delivery_mode: "after_turn".to_string(),
                            content: "hello".to_string(),
                            state: "queued".to_string(),
                            stale_release_authorized: false,
                            semantic_sha256: None,
                            a2_submission_id: None,
                            a4_receipt: None,
                        local_inbox_receipt: None,
                            external_input: None,
                            external_input_receipt: None,
                            external_input_last_observed: None,
                            external_input_commit_generation: None,
                            presentation: None,
                            error: None,
                        },
                        updated_at: Utc::now().to_rfc3339(),
                        inbox_accepted_at: None,
                        meta: None,
                        settlement: None,
                        observed_settlement: None,
                    },
                );
                Ok(())
            })
            .expect("seed state");
        let snapshot = repository.snapshot("cutex.target").expect("snapshot");
        assert_eq!(snapshot.len(), 1);
        assert_eq!(snapshot[0]["state"], "queued");
        // An agent message keeps its agent fields, no system-sender ones.
        assert!(snapshot[0].get("senderKind").is_none());
        drop(repository);
        fs::remove_dir_all(root).expect("remove state repository");
    }

    #[test]
    fn bootstrap_names_the_system_sender_of_a_service_message() {
        let root = std::env::temp_dir().join(format!("cutex-v2-system-sender-{}", uuid::Uuid::new_v4()));
        let repository = AgentBusMessageRepository::open(&root).unwrap();
        let job = system_queued_message("job done");
        let target = job.owner_cutex_session_id.clone();
        repository.record_queued_isolated(job).unwrap();
        let mut alarm = system_queued_message("wake up");
        alarm.message_id = "alarm-1".into();
        alarm.canonical_envelope.id = "alarm-1".into();
        alarm.canonical_envelope.from = crate::agent_bus::alarms::ALARM_SYSTEM_SENDER.into();
        alarm.canonical_envelope.sender_kind = crate::agent_bus::model::AgentMessageKind::AlarmSystem;
        alarm.canonical_envelope.control_type = None;
        alarm.canonical_envelope.created_at_epoch_secs = 1_791_676_830;
        repository.record_queued_isolated(alarm).unwrap();
        let snapshot = repository.snapshot(&target).unwrap();
        let by_id = |id: &str| snapshot.iter().find(|m| m["messageId"] == id).unwrap().clone();
        let job = by_id("jsc_stable");
        assert_eq!(job["sender"]["id"], "cutex-job-service");
        assert_eq!(job["senderKind"], "job_service");
        assert!(job.get("afterTurnOnly").is_none());
        assert!(job["fromCutexSessionId"].is_null());
        let alarm = by_id("alarm-1");
        assert_eq!(alarm["sender"]["id"], "Cutex Alarm");
        assert_eq!(alarm["senderKind"], "alarm_service");
        assert!(alarm.get("afterTurnOnly").is_none(), "alarms use the common busy-wake policy");
        assert_eq!(alarm["queuedAt"], "2026-10-11T00:00:30+00:00");
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn legacy_v1_undelivered_message_is_durably_quarantined() {
        let root =
            std::env::temp_dir().join(format!("cutex-v1-agent-bus-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&root).unwrap();
        let path = root.join(AGENT_BUS_STATE_FILE);
        fs::write(
            &path,
            serde_json::to_vec_pretty(&json!({
                "version": 1,
                "messages": {
                    "legacy-1": {
                        "ownerCutexSessionId": "cutex.target",
                        "fromRuntimeAgentId": "runtime-old",
                        "toRuntimeAgentId": "runtime-target-old",
                        "snapshot": {
                            "messageId": "legacy-1",
                            "fromCutexSessionId": "cutex.source",
                            "toCutexSessionId": "cutex.target",
                            "deliveryMode": "soon",
                            "content": "legacy",
                            "state": "queued"
                        },
                        "updatedAt": "2026-08-30T00:00:00Z"
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();

        let repository = AgentBusMessageRepository::open(&root).unwrap();
        repository.migrate_legacy_v1().unwrap();
        let snapshot = repository.snapshot("cutex.target").unwrap();
        assert_eq!(snapshot[0]["state"], "quarantined");
        assert_eq!(
            snapshot[0]["error"]["code"],
            "legacy_v1_canonical_envelope_unavailable"
        );
        let backup: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        assert_eq!(backup["version"], 1, "migration keeps the r256 JSON backup unchanged");
        assert_eq!(persisted_store(&root).version, 2);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn corrupt_legacy_fails_closed_and_rollback_export_contains_latest_rows() {
        let corrupt_root = std::env::temp_dir().join(format!("cutex-bus-corrupt-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&corrupt_root).unwrap();
        fs::write(corrupt_root.join(AGENT_BUS_STATE_FILE), b"{\"messages\":").unwrap();
        let corrupt = AgentBusMessageRepository::open(&corrupt_root).unwrap();
        assert!(corrupt.snapshot("cutex.target").is_err());
        assert_eq!(
            super::super::hot_store::generation(&corrupt_root.join(super::super::hot_store::DATABASE_FILE), "agent_bus").unwrap(),
            None,
        );
        fs::remove_dir_all(corrupt_root).unwrap();

        let root = std::env::temp_dir().join(format!("cutex-bus-export-{}", uuid::Uuid::new_v4()));
        let repository = AgentBusMessageRepository::open(&root).unwrap();
        let queued = system_queued_message("rollback body");
        let owner = queued.owner_cutex_session_id.clone();
        repository.record_queued_isolated(queued).unwrap();
        repository.record_external_input_error("jsc_stable", "latest error").unwrap();
        assert!(!root.join(AGENT_BUS_STATE_FILE).exists());
        repository.export_legacy_json().unwrap();
        assert_eq!(
            super::super::hot_store::generation(
                &root.join(super::super::hot_store::DATABASE_FILE),
                "agent_bus",
            )
            .unwrap(),
            None,
            "rollback handoff makes the old JSON authoritative",
        );
        let mut exported = load_store(&root.join(AGENT_BUS_STATE_FILE)).unwrap();
        assert_eq!(exported.messages["jsc_stable"].snapshot.error.as_ref().unwrap()["message"], "latest error");
        exported.messages.get_mut("jsc_stable").unwrap().snapshot.content = "r256 changed body".into();
        crate::config::atomic::write_private_pretty_json_atomic(
            &root.join(AGENT_BUS_STATE_FILE),
            &exported,
            "simulated r256 bus write",
        )
        .unwrap();
        let reopened = AgentBusMessageRepository::open(&root).unwrap();
        assert_eq!(reopened.snapshot(&owner).unwrap()[0]["content"], "r256 changed body");
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn stale_hold_release_and_discard_are_exact_auditable_transitions() {
        let root = std::env::temp_dir().join(format!(
            "cutex-stale-backlog-{}",
            uuid::Uuid::new_v4()
        ));
        let repository = AgentBusMessageRepository::open(&root).unwrap();
        let mut queued = system_queued_message("old ordinary message");
        queued.message_id = "ordinary-old".into();
        queued.canonical_envelope.id = queued.message_id.clone();
        queued.canonical_envelope.sender_kind =
            crate::agent_bus::model::AgentMessageKind::Agent;
        queued.canonical_envelope.control_type = None;
        queued.canonical_envelope.external_action_id = None;
        queued.canonical_envelope.external_message_id = None;
        queued.semantic_sha256 = "a".repeat(64);
        let owner = queued.owner_cutex_session_id.clone();
        repository.record_queued_isolated(queued).unwrap();

        let analysis = repository.analyze_backlog(&owner, 3_600, 7_201).unwrap();
        assert_eq!(analysis.len(), 1);
        assert_eq!(analysis[0].classification, "stale_pending");
        assert!(!analysis[0].protected_control);
        assert!(!analysis[0].native_submission_present);

        assert!(repository
            .hold_stale_pending(&owner, "ordinary-old", &"a".repeat(64), 3_600, Utc::now())
            .unwrap());
        assert!(repository.pending_v2().unwrap().is_empty());
        assert!(repository.suppress_native_delivery(&owner, "ordinary-old").unwrap());
        assert_eq!(
            repository.analyze_backlog(&owner, 3_600, 7_201).unwrap()[0].classification,
            "review_held"
        );

        assert!(repository
            .release_stale_held(&owner, "ordinary-old", &"a".repeat(64), Utc::now())
            .unwrap());
        let pending = repository.pending_v2().unwrap();
        assert_eq!(pending.len(), 1);
        assert!(pending[0].stale_release_authorized);

        assert!(repository
            .hold_stale_pending(&owner, "ordinary-old", &"a".repeat(64), 3_600, Utc::now())
            .unwrap());
        assert!(repository
            .discard_stale_held(
                &owner,
                "ordinary-old",
                &"a".repeat(64),
                "obsolete after repair",
                Utc::now(),
            )
            .unwrap());
        let snapshot = repository
            .snapshot_by_message_id("ordinary-old")
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.state, "discarded");
        assert_eq!(snapshot.error.unwrap()["code"], "stale_message_discarded");
        assert!(repository.pending_v2().unwrap().is_empty());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn backlog_analysis_protects_control_and_refuses_native_frozen_discard() {
        let root = std::env::temp_dir().join(format!(
            "cutex-stale-protected-{}",
            uuid::Uuid::new_v4()
        ));
        let repository = AgentBusMessageRepository::open(&root).unwrap();
        let protected = system_queued_message("durable job completion");
        let owner = protected.owner_cutex_session_id.clone();
        repository.record_queued_isolated(protected).unwrap();
        let analysis = repository.analyze_backlog(&owner, 1, 7_201).unwrap();
        assert_eq!(analysis[0].classification, "protected_control");
        assert!(analysis[0].protected_control);

        let frozen = repository
            .freeze_external_input(&owner, "jsc_stable", |message| {
                let mut envelope = crate::app_server::external_input::Envelope {
                    version: 1,
                    owner_id: owner.clone(),
                    thread_id: "11111111-1111-4111-8111-111111111111".into(),
                    runtime_generation: 1,
                    message: crate::app_server::external_input::Message { images:vec![],
                        id: message.id.clone(),
                        source: crate::app_server::external_input::Source {
                            kind: crate::app_server::external_input::SourceKind::Service,
                            id: "cutex-job-service".into(),
                        },
                        event_type: "task_notification".into(),
                        delivery: crate::app_server::external_input::Delivery::AfterTurn,
                        text: message.content.clone(),
                    },
                    view: None,
                    semantic_sha256: String::new(),
                };
                envelope.semantic_sha256 = envelope.digest();
                Ok(envelope)
            })
            .unwrap();
        assert_eq!(frozen.message.id, "jsc_stable");
        assert!(repository
            .hold_stale_pending(
                &owner,
                "jsc_stable",
                crate::role_revision::sha256_bytes(b"durable job completion").as_str(),
                1,
                Utc::now(),
            )
            .is_err());
        assert_eq!(
            repository.analyze_backlog(&owner, 1, 7_201).unwrap()[0].classification,
            "not_retractable"
        );
        fs::remove_dir_all(root).unwrap();
    }

    /// Input overflow, spill at delivery (r215): a message frozen over the
    /// receiver's budget before Phase 2 (r214 quarantined such messages as
    /// event_too_large) is replaced once by its overlength notice; the
    /// document is stored once and reused; a stale replace is refused.
    #[test]
    fn frozen_oversized_message_spills_at_delivery_once() {
        use crate::app_server::external_input::size::{envelope_item_bytes, ReceiverLimit};
        let root = std::env::temp_dir().join(format!("cutex-spill-at-delivery-{}", uuid::Uuid::new_v4()));
        let repository = AgentBusMessageRepository::open(&root).unwrap();
        let content = "Assignment line with \"quotes\" and 中文\n".repeat(900);
        let queued = system_queued_message(&content);
        let owner = queued.owner_cutex_session_id.clone();
        repository.record_queued_isolated(queued).unwrap();
        let frozen = repository
            .freeze_external_input(&owner, "jsc_stable", |message| {
                let mut envelope = crate::app_server::external_input::Envelope {
                    version: 1,
                    owner_id: owner.clone(),
                    thread_id: "11111111-1111-4111-8111-111111111111".into(),
                    runtime_generation: 1,
                    message: crate::app_server::external_input::Message { images:vec![],
                        id: message.id.clone(),
                        source: crate::app_server::external_input::Source {
                            kind: crate::app_server::external_input::SourceKind::Service,
                            id: "cutex-alarm".into(),
                        },
                        event_type: "alarm".into(),
                        delivery: crate::app_server::external_input::Delivery::AfterTurn,
                        text: message.content.clone(),
                    },
                    view: None,
                    semantic_sha256: String::new(),
                };
                envelope.semantic_sha256 = envelope.digest();
                Ok(envelope)
            })
            .unwrap();
        assert!(envelope_item_bytes(&frozen) > 30_000);
        let message = repository.canonical_message("jsc_stable").unwrap();
        let documents_dir = root.join("documents");
        let store = || crate::documents::DocumentStore::at(&documents_dir);
        let limit = ReceiverLimit::Default;
        let spill = |envelope: &crate::app_server::external_input::Envelope| {
            crate::app_server::bus_bridge::spill_frozen_external(&repository, envelope, &message, limit, store(), false)
        };
        let spilled = spill(&frozen).unwrap().expect("spilled");
        assert!(envelope_item_bytes(&spilled) <= 9_000, "{}", envelope_item_bytes(&spilled));
        let text = &spilled.message.text;
        assert!(text.starts_with("[overlength alarm] Too long to show here in full; the complete text is stored.\nfrom: cutex-alarm (service)\n"), "{text}");
        assert!(text.contains("read full text: call the MCP tool read_overlength_content (cutex server) with id=\"doc-"), "{text}");
        assert!(text.contains("Assignment line with \"quotes\" and 中文"), "{text}");
        assert_ne!(spilled.semantic_sha256, frozen.semantic_sha256);
        assert_eq!(spilled.version, frozen.version);
        assert_eq!(spilled.view, frozen.view);
        let (_, facts, _) = repository.input_ledger_view("jsc_stable").unwrap().unwrap();
        let notice = facts.notice.unwrap();
        assert_eq!(notice["code"], "overlength");
        assert_eq!(notice["bytes"], content.len());
        assert_eq!(notice["what"], "alarm");
        // Stored as the frozen envelope: later sweeps deliver it as is.
        let again = repository.freeze_external_input(&owner, "jsc_stable", |_| panic!("already frozen")).unwrap();
        assert_eq!(again, spilled);
        assert!(spill(&again).unwrap().is_none(), "fits now");
        // One document (readers: the recipient; the sender is a service).
        let records = store().of_source("message", "jsc_stable").unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].readers, vec![owner.clone()]);
        let (_, bytes) = store().read(&records[0].document_id, Some(&owner)).unwrap().unwrap();
        assert_eq!(String::from_utf8(bytes).unwrap(), content);
        // A replace against a stale frozen envelope is refused; the document
        // is reused, not stored again.
        let stale = spill(&frozen).unwrap_err();
        assert!(format!("{stale:#}").contains("not replaced"), "{stale:#}");
        assert_eq!(store().of_source("message", "jsc_stable").unwrap().len(), 1);
        fs::remove_dir_all(root).unwrap();
    }

    /// r240 idle CPU: a passive message the native holds for the recipient's
    /// next turn stays pending, and every bridge sweep (5 s) freezes and
    /// observes it again. Those repeats change nothing and must not serialize
    /// the whole store (47 MB, ~50 ms each on the Linux host); only a real
    /// change does.
    #[test]
    fn notice_failure_does_not_abort_native_observation_or_change_receipts() {
        use crate::app_server::external_input as ei;
        let root = std::env::temp_dir().join(format!("cutex-notice-observation-{}", uuid::Uuid::new_v4()));
        let repository = AgentBusMessageRepository::open(&root).unwrap();
        let queued = system_queued_message("held source");
        let owner = queued.owner_cutex_session_id.clone();
        repository.record_queued_isolated(queued).unwrap();
        let frozen = repository.freeze_external_input(&owner, "jsc_stable", |message| {
            let mut envelope = ei::Envelope {
                version: 1, owner_id: owner.clone(), thread_id: "thread".into(), runtime_generation: 1,
                message: ei::Message { images:vec![],
                    id: message.id.clone(), source: ei::Source { kind: ei::SourceKind::Service, id: "cutex-alarm".into() },
                    event_type: "alarm".into(), delivery: ei::Delivery::Passive, text: message.content.clone(),
                }, view: None, semantic_sha256: String::new(),
            };
            envelope.semantic_sha256 = envelope.digest();
            Ok(envelope)
        }).unwrap();
        let held = ei::Status {
            message_id: frozen.message.id.clone(), semantic_sha256: frozen.semantic_sha256.clone(),
            delivery_state: ei::DeliveryState::Unknown, receipt: None,
            processing: ei::ProcessingStatus { state: ei::ProcessingState::Held, attempt_id: Some("failed-turn".into()), reason: Some(ei::HoldReason::Interrupted) },
        };
        crate::agent_bus::runtime_gate_notice::with_notice_failure(|| {
            repository.observe_external_input("jsc_stable", &frozen, &held).unwrap();
        });
        let snapshot = repository.snapshot_by_message_id("jsc_stable").unwrap().unwrap();
        assert_eq!(snapshot.external_input_last_observed, Some(held));
        assert_eq!(snapshot.state, "pending");
        assert!(snapshot.a4_receipt.is_none() && snapshot.external_input_receipt.is_none());
        drop(repository);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn repeated_freeze_and_same_observation_do_not_serialize_the_store() {
        use crate::app_server::external_input as ei;
        let root = std::env::temp_dir().join(format!("cutex-sweep-serialize-{}", uuid::Uuid::new_v4()));
        let repository = AgentBusMessageRepository::open(&root).unwrap();
        let queued = system_queued_message("passive note");
        let owner = queued.owner_cutex_session_id.clone();
        repository.record_queued_isolated(queued).unwrap();
        let make = |message: &AgentBusMessage| {
            let mut envelope = ei::Envelope {
                version: 1,
                owner_id: owner.clone(),
                thread_id: "11111111-1111-4111-8111-111111111111".into(),
                runtime_generation: 1,
                message: ei::Message { images:vec![],
                    id: message.id.clone(),
                    source: ei::Source { kind: ei::SourceKind::Service, id: "cutex-alarm".into() },
                    event_type: "alarm".into(),
                    delivery: ei::Delivery::Passive,
                    text: message.content.clone(),
                },
                view: None,
                semantic_sha256: String::new(),
            };
            envelope.semantic_sha256 = envelope.digest();
            Ok(envelope)
        };
        let before = whole_state_serializations_on_this_thread();
        let frozen = repository.freeze_external_input(&owner, "jsc_stable", make).unwrap();
        assert_eq!(whole_state_serializations_on_this_thread() - before, 0, "row writes never serialize the whole store");
        let pending = ei::Status {
            message_id: frozen.message.id.clone(),
            semantic_sha256: frozen.semantic_sha256.clone(),
            delivery_state: ei::DeliveryState::Pending,
            receipt: None,
            processing: ei::ProcessingStatus { state: ei::ProcessingState::None, attempt_id: None, reason: None },
        };
        repository.observe_external_input("jsc_stable", &frozen, &pending).unwrap();
        repository.record_external_input_error("jsc_stable", "native pending: Pending/None/None").unwrap();
        let settled = whole_state_serializations_on_this_thread();
        for _ in 0..3 {
            // One bridge sweep of the retained-pending message.
            let again = repository.freeze_external_input(&owner, "jsc_stable", |_| panic!("already frozen")).unwrap();
            assert_eq!(again, frozen);
            repository.observe_external_input("jsc_stable", &frozen, &pending).unwrap();
            repository.record_external_input_error("jsc_stable", "native pending: Pending/None/None").unwrap();
        }
        assert_eq!(whole_state_serializations_on_this_thread(), settled, "an unchanged sweep serializes nothing");
        // A changed observation is still recorded.
        let claimed = ei::Status {
            processing: ei::ProcessingStatus { state: ei::ProcessingState::Claimed, attempt_id: Some("a1".into()), reason: None },
            ..pending.clone()
        };
        repository.observe_external_input("jsc_stable", &frozen, &claimed).unwrap();
        assert_eq!(whole_state_serializations_on_this_thread(), settled);
        assert_eq!(
            repository.snapshot_by_message_id("jsc_stable").unwrap().unwrap().external_input_last_observed,
            Some(claimed)
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn process_global_repository_guard_rejects_ambient_or_mismatched_home() {
        assert!(validate_private_test_home("/home/user", "").is_err());
        assert!(validate_private_test_home("/home/user", "/tmp/private").is_err());
        assert!(validate_private_test_home("/", "/").is_err());
        assert!(validate_private_test_home("/tmp/private", "/tmp/private").is_ok());
    }

    /// A cross-host tell (`agent_bus::peer_tell`) has no local sender session;
    /// the recipient's owner still sees it pending (bootstrap snapshot and the
    /// live `messageQueued` event) under `name@host` with a `remote` marker, and
    /// it leaves the pending list when read in (`messageDelivered`).
    #[test]
    fn pending_peer_tell_is_visible_to_the_recipient_owner() {
        use crate::agent_bus::model::AgentMessageKind;
        let root = std::env::temp_dir().join(format!("cutex-bus-peer-tell-{}", uuid::Uuid::new_v4()));
        let repository = AgentBusMessageRepository::open(&root).unwrap();
        let mut peer = system_queued_message("see /tmp/x on alpha");
        let to = peer.to_cutex_session_id.clone();
        peer.message_id = "ptell-abc".into();
        peer.delivery_mode = "passive".into();
        let c = &mut peer.canonical_envelope;
        c.id = "ptell-abc".into();
        c.from = "worker@alpha".into();
        c.sender_kind = AgentMessageKind::Agent;
        c.display_source = None;
        c.delivery_mode = crate::agent_bus::delivery::AgentDeliveryMode::Passive;
        c.trigger_turn = false;
        c.external_action_id = None;
        c.external_message_id = Some("ptell-abc".into());
        c.created_at_epoch_secs = 1_760_000_000;
        c.control_type = Some(crate::agent_bus::peer_tell::CONTROL_TYPE.into());
        c.control_payload = Some(json!({"peerId":"ci-0123456789abcdef0123456789abcdef","host":"alpha","senderId":"cutex.remote","senderName":"worker","tellId":"ptl-1"}));
        let meta = AgentBusMessageMeta {
            recipient: Some(AgentParty { id: to.clone(), name: Some("Helper".into()), runtime: Some("codex".into()) }),
            ..Default::default()
        };
        let remote = json!({"host": "alpha", "peerId": "ci-0123456789abcdef0123456789abcdef", "senderId": "cutex.remote"});
        let sender = json!({"id": "worker@alpha", "name": "worker@alpha", "runtime": null});

        let (queued, events) = capture_events(|| repository.record_queued_with_meta(peer, meta));
        assert!(queued.unwrap());
        assert_eq!(events.len(), 1, "one messageQueued to the recipient: {events:?}");
        let (stream, method, params) = &events[0];
        assert_eq!((stream.as_str(), method.as_str()), (to.as_str(), "cutex/agentBus/messageQueued"));
        assert_eq!(params["fromCutexSessionId"], Value::Null);
        assert_eq!(params["body"], "see /tmp/x on alpha");
        assert_eq!(params["deliveryKind"], "note");
        assert_eq!(params["sender"], sender);
        assert_eq!(params["remote"], remote);
        assert_eq!(params["recipient"]["name"], "Helper");
        crate::management::v2::contract_validation::validate_cutex_event_message(
            &json!({"method": method, "params": params}),
        )
        .unwrap();

        let snapshot = repository.snapshot(&to).unwrap();
        let entry = &snapshot[0];
        assert_eq!(entry["state"], "pending");
        assert_eq!(entry["body"], "see /tmp/x on alpha");
        assert_eq!(entry["deliveryKind"], "note");
        assert_eq!(entry["sender"], sender);
        assert_eq!(entry["remote"], remote);
        assert_eq!(entry["queuedAt"], "2025-10-09T08:53:20+00:00");
        assert_eq!(repository.pending_note_count(&to).unwrap(), 1);

        let (delivered, events) =
            capture_events(|| repository.record_context_injected(&to, "ptell-abc", "turn-7"));
        assert!(delivered.unwrap());
        assert_eq!(events.len(), 1, "messageDelivered to the recipient only: {events:?}");
        let (stream, method, params) = &events[0];
        assert_eq!((stream.as_str(), method.as_str()), (to.as_str(), "cutex/agentBus/messageDelivered"));
        assert_eq!(params["turnId"], "turn-7");
        assert_eq!(params["remote"], remote);
        crate::management::v2::contract_validation::validate_cutex_event_message(
            &json!({"method": method, "params": params}),
        )
        .unwrap();
        let entry = &repository.snapshot(&to).unwrap()[0];
        assert_eq!((entry["state"].as_str(), entry["contextTurnId"].as_str()), (Some("delivered"), Some("turn-7")));
        assert_eq!(repository.pending_note_count(&to).unwrap(), 0);
    }

    /// A cross-host wake (`cutex.peer.tell.v2`, after_turn) shows as
    /// deliveryKind "wake" with the same `remote`; it is not a pending note.
    /// A wake past the receiver's hourly cap is a note with wakeDowngraded.
    #[test]
    fn peer_wake_shows_as_a_wake_and_a_downgraded_one_as_a_note() {
        use crate::agent_bus::model::AgentMessageKind;
        let root = std::env::temp_dir().join(format!("cutex-bus-peer-wake-{}", uuid::Uuid::new_v4()));
        let repository = AgentBusMessageRepository::open(&root).unwrap();
        let facts = json!({"peerId":"ci-0123456789abcdef0123456789abcdef","host":"alpha","senderId":"cutex.remote","senderName":"worker","tellId":"ptl-1"});
        let peer = |id: &str, wake: bool, facts: Value| {
            let mut peer = system_queued_message("look at the build");
            peer.message_id = id.into();
            peer.delivery_mode = if wake { "after_turn" } else { "passive" }.into();
            let c = &mut peer.canonical_envelope;
            c.id = id.into();
            c.from = "worker@alpha".into();
            c.sender_kind = AgentMessageKind::Agent;
            c.display_source = None;
            c.delivery_mode = if wake {
                crate::agent_bus::delivery::AgentDeliveryMode::AfterTurn
            } else {
                crate::agent_bus::delivery::AgentDeliveryMode::Passive
            };
            c.trigger_turn = wake;
            c.external_action_id = None;
            c.external_message_id = Some(id.into());
            c.control_type = Some(if wake { crate::agent_bus::peer_tell::CONTROL_TYPE_V2 } else { crate::agent_bus::peer_tell::CONTROL_TYPE }.into());
            c.control_payload = Some(facts);
            peer
        };
        let to = peer("x", true, facts.clone()).to_cutex_session_id;
        let (queued, events) = capture_events(|| repository.record_queued_with_meta(peer("ptell-wake", true, facts.clone()), AgentBusMessageMeta::default()));
        assert!(queued.unwrap());
        let (_, method, params) = &events[0];
        assert_eq!(params["deliveryKind"], "wake");
        assert_eq!(params["remote"]["host"], "alpha");
        assert_eq!(params["sender"]["id"], "worker@alpha");
        assert!(params.get("wakeDowngraded").is_none());
        crate::management::v2::contract_validation::validate_cutex_event_message(&json!({"method": method, "params": params})).unwrap();
        assert_eq!(repository.pending_note_count(&to).unwrap(), 0, "a wake is not a pending note");

        let mut downgraded_facts = facts;
        downgraded_facts["wakeDowngraded"] = json!("rate_limited");
        let (queued, events) = capture_events(|| repository.record_queued_with_meta(peer("ptell-note", false, downgraded_facts), AgentBusMessageMeta::default()));
        assert!(queued.unwrap());
        let (_, method, params) = &events[0];
        assert_eq!(params["deliveryKind"], "note");
        assert_eq!(params["wakeDowngraded"], true);
        assert!(params.get("wakeDowngradedReason").is_none());
        crate::management::v2::contract_validation::validate_cutex_event_message(&json!({"method": method, "params": params})).unwrap();
        let snapshot = repository.snapshot(&to).unwrap();
        let note = snapshot.iter().find(|entry| entry["messageId"] == "ptell-note").unwrap();
        assert_eq!(note["wakeDowngradedReason"], "rate_limited");
        let kinds: std::collections::BTreeMap<_, _> = snapshot.iter()
            .map(|entry| (entry["messageId"].as_str().unwrap().to_string(), entry["deliveryKind"].clone())).collect();
        assert_eq!(kinds["ptell-wake"], "wake");
        assert_eq!(kinds["ptell-note"], "note");
        assert_eq!(repository.pending_note_count(&to).unwrap(), 1);
    }
}

static WHOLE_STATE_SERIALIZATIONS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[cfg(test)]
thread_local! {
    static THREAD_WHOLE_STATE_SERIALIZATIONS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

fn note_whole_state_serialization() {
    WHOLE_STATE_SERIALIZATIONS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    #[cfg(test)]
    THREAD_WHOLE_STATE_SERIALIZATIONS.with(|count| count.set(count.get() + 1));
}

/// Whole agent-bus state serializations on the calling thread (tests run in
/// parallel, so assertions use this instead of the process-wide count).
#[cfg(test)]
pub(crate) fn whole_state_serializations_on_this_thread() -> u64 {
    THREAD_WHOLE_STATE_SERIALIZATIONS.with(|count| count.get())
}

/// How many times this process serialized the whole agent-bus state (to
/// write it, or to learn a write changed nothing). A cheap diagnostic counter
/// for performance tests: a repeated delivery sweep must not serialize.
pub fn whole_state_serialization_count() -> u64 {
    WHOLE_STATE_SERIALIZATIONS.load(std::sync::atomic::Ordering::Relaxed)
}

/// A finished agent bus message past retention (archive input).
#[derive(Debug, Clone)]
pub struct FinishedAgentBusMessage {
    pub message_id: String,
    pub from_cutex_session_id: Option<String>,
    pub to_cutex_session_id: String,
    pub state: String,
    pub updated_at: chrono::DateTime<chrono::Utc>,
    /// The stored record as JSON (snapshot, canonical envelope, display facts).
    pub record: Value,
}

const FINISHED_MESSAGE_STATES: &[&str] = &["delivered", "inbox_accepted", "quarantined", "discarded", "failed", "continuation_handoff"];

fn finished(stored: &StoredAgentBusMessage, cutoff: chrono::DateTime<chrono::Utc>) -> Option<FinishedAgentBusMessage> {
    // Closure audit and request-key history are never aged out or reopened.
    if stored.settlement.is_some() { return None; }
    if !FINISHED_MESSAGE_STATES.contains(&stored.snapshot.state.as_str()) {
        return None;
    }
    if stored.snapshot.presentation.as_ref().is_some_and(|presentation| presentation.receipt.is_none()) {
        return None;
    }
    let updated_at = chrono::DateTime::parse_from_rfc3339(&stored.updated_at).ok()?.with_timezone(&chrono::Utc);
    (updated_at < cutoff).then(|| FinishedAgentBusMessage {
        message_id: stored.snapshot.message_id.clone(),
        from_cutex_session_id: stored.snapshot.from_cutex_session_id.clone(),
        to_cutex_session_id: stored.snapshot.to_cutex_session_id.clone(),
        state: stored.snapshot.state.clone(),
        updated_at,
        record: serde_json::to_value(stored).unwrap_or(Value::Null),
    })
}

#[cfg(test)]
mod owner_discard_tests {
    use super::*;
    use crate::agent_bus::queue::QueuedAgentBusMessage;
    use crate::management::v2::agent_bus_stuck::{self, DiscardRequest, LiveBus};
    use std::cell::RefCell;

    const TO: &str = "cutex.11111111-1111-4111-8111-111111111111";
    const FROM: &str = "cutex.22222222-2222-4222-8222-222222222222";
    const NOW: u64 = 1_000_000;

    #[test]
    fn owner_content_read_preserves_full_unicode_and_durable_state() {
        struct Live;
        impl LiveBus for Live {
            fn queued(&self) -> anyhow::Result<Vec<QueuedAgentBusMessage>> { panic!("content read must not list all queues") }
            fn withdraw(&self, _: &[String], _: &str) -> anyhow::Result<Vec<(String, String)>> { panic!("read cannot withdraw") }
            fn content(&self, id: &str) -> anyhow::Result<Option<String>> {
                assert_ne!(id, "durable", "durable text does not need a live bus");
                Ok((id == "live-only").then(|| "live full text 世界".repeat(100)))
            }
        }
        let (repository, root) = repo("content-read");
        let text = "complete durable text 世界 🦀\n".repeat(100);
        repository.record_queued_isolated(message("durable", &text, 10,
            crate::agent_bus::model::AgentMessageKind::Agent, None)).unwrap();
        let before = repository.message_state("durable").unwrap();
        let durable = agent_bus_stuck::content_view(&repository, &Live, "durable").unwrap().unwrap();
        assert_eq!(durable["text"], text);
        assert_eq!(durable["durable"], true);
        let live = agent_bus_stuck::content_view(&repository, &Live, "live-only").unwrap().unwrap();
        assert_eq!(live["text"], "live full text 世界".repeat(100));
        assert_eq!(live["durable"], false);
        assert!(agent_bus_stuck::content_view(&repository, &Live, "missing").unwrap().is_none());
        assert_eq!(repository.message_state("durable").unwrap(), before);
        drop(repository);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn accepted_native_control_can_be_explicitly_quarantined_without_faking_delivery() {
        let (repository, root) = repo("accepted-control");
        let control = message("accepted", "task ended", 10,
            crate::agent_bus::model::AgentMessageKind::JobServiceSystem,
            Some(crate::agent_bus::claude_task::CONTROL_TYPE));
        repository.record_queued_isolated(control).unwrap();
        freeze(&repository, "accepted");
        repository.mutate_message("accepted", |store| {
            let stored = store.messages.get_mut("accepted").unwrap();
            stored.snapshot.state = "inbox_accepted".into();
            stored.snapshot.local_inbox_receipt = Some(json!({"durable":true,"contextPersisted":false}));
            Ok(())
        }).unwrap();
        let before = repository.snapshot_by_message_id("accepted").unwrap().unwrap();
        let rows = repository.stuck_messages(0, NOW).unwrap();
        assert_eq!(rows.len(), 1);
        assert!(rows[0].native_submission_present);
        assert_eq!(repository.owner_discard("accepted", None, "obsolete", false, Utc::now())
            .unwrap().unwrap_err(), OwnerDiscardError::ProtectedControl);
        assert!(repository.owner_discard("accepted", Some(&"0".repeat(64)), "obsolete", true, Utc::now())
            .unwrap().is_err());
        let _ = capture_events(|| repository.owner_discard("accepted", before.semantic_sha256.as_deref(),
            "owner inspected interrupted task", true, Utc::now()).unwrap().unwrap());
        let after = repository.snapshot_by_message_id("accepted").unwrap().unwrap();
        assert_eq!(after.state, "quarantined");
        assert_eq!(after.external_input, before.external_input);
        assert_eq!(after.local_inbox_receipt, before.local_inbox_receipt);
        assert!(after.external_input_receipt.is_none());
        assert!(repository.stuck_messages(0, NOW).unwrap().is_empty());
        assert!(repository.suppress_native_delivery(TO, "accepted").unwrap());
        fs::remove_dir_all(root).unwrap();
    }

    fn repo(name: &str) -> (AgentBusMessageRepository, PathBuf) {
        let root = std::env::temp_dir().join(format!(
            "cutex-owner-discard-{name}-{}",
            uuid::Uuid::new_v4()
        ));
        (AgentBusMessageRepository::open(&root).unwrap(), root)
    }

    fn message(
        id: &str,
        content: &str,
        created: u64,
        kind: crate::agent_bus::model::AgentMessageKind,
        control: Option<&str>,
    ) -> AgentBusQueuedMessage {
        let agent = kind == crate::agent_bus::model::AgentMessageKind::Agent;
        let envelope = AgentBusMessage {
            id: id.to_string(),
            kind: crate::agent_bus::model::AgentBusEnvelopeKind::Message,
            from: if agent {
                "sender-agent".into()
            } else {
                "cutex-job-service".into()
            },
            to: TO.to_string(),
            from_cutex_session_id: agent.then(|| FROM.to_string()),
            to_cutex_session_id: Some(TO.to_string()),
            content: content.to_string(),
            delivery_mode: crate::agent_bus::delivery::AgentDeliveryMode::AfterTurn,
            trigger_turn: true,
            created_at_epoch_secs: created,
            sender_kind: kind,
            display_source: None,
            submit_mode: None,
            control_type: control.map(str::to_string),
            control_payload: None,
            external_action_id: None,
            external_message_id: None,
        };
        AgentBusQueuedMessage {
            owner_cutex_session_id: TO.to_string(),
            message_id: id.to_string(),
            from_cutex_session_id: agent.then(|| FROM.to_string()),
            to_cutex_session_id: TO.to_string(),
            from_runtime_agent_id: agent.then(|| "rt-from".to_string()),
            to_runtime_agent_id: Some("rt-to".to_string()),
            delivery_mode: "after_turn".to_string(),
            content: content.to_string(),
            queued_at: Utc::now(),
            canonical_envelope: envelope,
            semantic_sha256: crate::role_revision::sha256_bytes(content.as_bytes())
                .as_str()
                .to_string(),
        }
    }

    fn agent_message(id: &str, created: u64) -> AgentBusQueuedMessage {
        message(
            id,
            &format!("content of {id}"),
            created,
            crate::agent_bus::model::AgentMessageKind::Agent,
            None,
        )
    }

    fn loop_guard_note() -> (AgentBusQueuedMessage, AgentBusMessageMeta) {
        use crate::agent_bus::delivery::AgentDeliveryMode;
        let mut note = agent_message("rollback-loop-guard", 1);
        note.delivery_mode = "passive".into();
        note.canonical_envelope.delivery_mode = AgentDeliveryMode::Passive;
        note.canonical_envelope.trigger_turn = false;
        let facts = crate::asks::tools::tests::exercise_loop_guard();
        (note, AgentBusMessageMeta { facts, ..Default::default() })
    }

    #[test]
    fn loop_guard_event_has_strict_legacy_schema_and_history_keeps_reason() {
        let root = std::env::temp_dir().join(format!("cutex-loop-guard-{}", uuid::Uuid::new_v4()));
        let repository = AgentBusMessageRepository::open(&root).unwrap();
        let (note, meta) = loop_guard_note();
        let to = note.to_cutex_session_id.clone();
        let (result, events) = capture_events(|| repository.record_queued_with_meta(note, meta));
        assert!(result.unwrap());
        assert_eq!(events.len(), 1);
        let (_, method, params) = &events[0];
        assert_eq!(params["wakeDowngraded"], true);
        assert_eq!(params["deliveryKind"], "note");
        assert!(params.get("wakeDowngradedReason").is_none());
        crate::management::v2::contract_validation::validate_cutex_event_message(&json!({"method":method,"params":params})).unwrap();
        assert_eq!(repository.snapshot(&to).unwrap()[0]["wakeDowngradedReason"], "loop_guard");
        drop(repository);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    #[ignore = "writes an isolated downgrade journal for the r331 rollback harness"]
    fn write_wake_downgrade_rollback_fixture() {
        use crate::agent_bus::{delivery::AgentDeliveryMode, peer_tell};
        use crate::management::v2::repository::{EventRepository, RepositoryOptions};

        let root = std::path::PathBuf::from(crate::config::env::var_os("CUTEX_TEST_PRIVATE_HOME").unwrap());
        assert!(root.is_absolute() && root.join(crate::config::paths::PRIVATE_HOME_MARKER).is_file());
        let runtime = root.join(".cutex/runtime/management-v2");
        assert!(!runtime.exists(), "rollback rehearsal needs a fresh private instance");
        let messages = AgentBusMessageRepository::open(&runtime).unwrap();
        let (local, local_meta) = loop_guard_note();
        let facts = crate::peers::tells_tests::exercise_peer_wake_limit();
        let mut peer = message("rollback-peer-limit", "cross-host wake above hourly cap", 1,
            crate::agent_bus::model::AgentMessageKind::JobServiceSystem, None);
        peer.delivery_mode = "passive".into();
        let envelope = &mut peer.canonical_envelope;
        envelope.id = peer.message_id.clone();
        envelope.from = facts.sender_label();
        envelope.sender_kind = crate::agent_bus::model::AgentMessageKind::Agent;
        envelope.delivery_mode = AgentDeliveryMode::Passive;
        envelope.trigger_turn = false;
        envelope.display_source = None;
        envelope.control_type = Some(peer_tell::CONTROL_TYPE.into());
        envelope.control_payload = Some(json!(facts));
        envelope.external_action_id = None;
        envelope.external_message_id = Some(peer.message_id.clone());
        let (stored, events) = capture_events(|| {
            messages.record_queued_with_meta(local, local_meta).unwrap()
                && messages.record_queued(peer).unwrap()
        });
        assert!(stored);
        assert_eq!(events.len(), 2);
        let host = current_host_name();
        let repository = EventRepository::open_with_options(&runtime, &host, RepositoryOptions {
            rotate_bytes: 1, ..Default::default()
        }).unwrap();
        let append = |session: String, method: String, params: Value, correlation| repository.append(PendingEvent {
            cutex_session_id: session, host_id: host.clone(), source: EventSource::Cutex, schema: None,
            correlation, native: None, cutex: Some(CutexMessage { method, params }),
        }).unwrap();
        let filler = |n| append(TO.into(), "cutex/test/event".into(), json!({"value":n}), EventCorrelation::default());
        let before = filler(0);
        for (session, method, params) in events {
            assert_eq!(params["wakeDowngraded"], true);
            assert!(params.get("wakeDowngradedReason").is_none());
            let id = params["messageId"].as_str().unwrap().to_string();
            append(session, method, params, EventCorrelation { agent_bus_message_id: Some(id), ..Default::default() });
        }
        for n in 1..=6 {
            filler(n);
        }
        assert!(runtime.join("events.jsonl.6").is_file() && runtime.join("events.jsonl.7").is_file());
        std::fs::write(root.join("rollback-cursor.json"), json!({
            "streamId":before.stream_id, "after":before.cursor,
        }).to_string()).unwrap();
    }

    fn freeze(repository: &AgentBusMessageRepository, id: &str) {
        repository
            .freeze_external_input(TO, id, |message| {
                let mut envelope = crate::app_server::external_input::Envelope {
                    version: 1,
                    owner_id: TO.to_string(),
                    thread_id: "11111111-1111-4111-8111-111111111111".into(),
                    runtime_generation: 1,
                    message: crate::app_server::external_input::Message { images:vec![],
                        id: message.id.clone(),
                        source: crate::app_server::external_input::Source {
                            kind: crate::app_server::external_input::SourceKind::Service,
                            id: "cutex-job-service".into(),
                        },
                        event_type: "task_notification".into(),
                        delivery: crate::app_server::external_input::Delivery::AfterTurn,
                        text: message.content.clone(),
                    },
                    view: None,
                    semantic_sha256: String::new(),
                };
                envelope.semantic_sha256 = envelope.digest();
                Ok(envelope)
            })
            .unwrap();
    }

    #[test]
    fn indexed_reads_ignore_unselected_payloads_and_follow_external_state_changes() {
        let (writer, root) = repo("indexed-reads");
        writer
            .record_queued_isolated(agent_message("wanted", 10))
            .unwrap();
        writer
            .record_queued_isolated(agent_message("cold", 20))
            .unwrap();
        let database = root.join(super::super::hot_store::DATABASE_FILE);
        let db = rusqlite::Connection::open(&database).unwrap();
        // Valid JSON with an unsupported payload type: whole-store Rust
        // deserialization would fail, while state/key readers never load it.
        db.execute(r#"UPDATE hot_store_rows SET value_json=CAST('{"snapshot":{"state":"delivered"},"ownerCutexSessionId":42}' AS BLOB)
            WHERE store='agent_bus' AND collection='message' AND row_key='cold'"#, []).unwrap();
        let reader = AgentBusMessageRepository::open_read_only(&root);
        assert_eq!(
            reader
                .snapshot_by_message_id("wanted")
                .unwrap()
                .unwrap()
                .message_id,
            "wanted"
        );
        assert_eq!(
            reader
                .stuck_messages(0, NOW)
                .unwrap()
                .iter()
                .map(|m| m.message_id.as_str())
                .collect::<Vec<_>>(),
            ["wanted"]
        );
        assert_eq!(
            reader
                .receipt_read_inputs(&["wanted".into()])
                .unwrap()
                .len(),
            1
        );
        assert!(reader.snapshot_by_message_id("cold").is_err());
        db.execute("UPDATE hot_store_rows SET value_json=CAST(json_set(CAST(value_json AS TEXT),'$.snapshot.state','delivered') AS BLOB)
            WHERE store='agent_bus' AND collection='message' AND row_key='wanted'", []).unwrap();
        assert!(reader.stuck_messages(0, NOW).unwrap().is_empty());
        assert_eq!(
            reader
                .snapshot_by_message_id("wanted")
                .unwrap()
                .unwrap()
                .state,
            "delivered"
        );
        let query = super::super::hot_store::bus_state_query(&db).unwrap();
        let plan: String = db
            .query_row(&format!("EXPLAIN QUERY PLAN {query}"), [], |row| row.get(3))
            .unwrap();
        assert!(plan.contains("agent_bus_message_state"), "{plan}");
        drop(db);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn stuck_list_and_owner_discard_are_exact_idempotent_and_suppress_delivery() {
        let (repository, root) = repo("repo");
        repository.record_queued_isolated(agent_message("old", 10)).unwrap();
        repository
            .record_queued_isolated(agent_message("fresh", NOW - 60))
            .unwrap();
        let job = message(
            "job-1",
            "job done",
            20,
            crate::agent_bus::model::AgentMessageKind::JobServiceSystem,
            Some(crate::agent_bus::model::JOB_SERVICE_COMPLETION_SCHEMA),
        );
        repository.record_queued_isolated(job).unwrap();
        freeze(&repository, "job-1");

        let stuck = repository.stuck_messages(3600, NOW).unwrap();
        assert_eq!(
            stuck.iter().map(|m| m.message_id.as_str()).collect::<Vec<_>>(),
            vec!["old", "job-1"]
        );
        assert_eq!(stuck[0].age_secs, Some(NOW - 10));
        assert!(!stuck[0].native_submission_present && !stuck[0].protected_control);
        assert!(stuck[1].native_submission_present && stuck[1].protected_control);
        assert!(stuck[1]
            .reasons
            .iter()
            .any(|r| r.contains("frozen for the native runtime")));
        assert_eq!(repository.stuck_messages(0, NOW).unwrap().len(), 3);

        let at = Utc::now();
        assert_eq!(
            repository.owner_discard("absent", None, "x", false, at).unwrap().unwrap_err(),
            OwnerDiscardError::NotFound
        );
        assert_eq!(
            repository.owner_discard_for_recipient("old", "cutex.other", "obsolete", at)
                .unwrap().unwrap_err(),
            OwnerDiscardError::NotFound
        );
        assert_eq!(repository.snapshot_by_message_id("old").unwrap().unwrap().state, "pending");
        assert_eq!(
            repository.owner_discard("old", None, "  ", false, at).unwrap().unwrap_err(),
            OwnerDiscardError::InvalidReason
        );
        assert_eq!(
            repository
                .owner_discard("old", Some(&"0".repeat(64)), "obsolete", false, at)
                .unwrap()
                .unwrap_err(),
            OwnerDiscardError::DigestMismatch
        );
        let sha = repository.semantic_sha256("old").unwrap().unwrap();
        let (outcome, events) =
            capture_events(|| repository.owner_discard("old", Some(&sha), "obsolete", false, at));
        let outcome = outcome.unwrap().unwrap();
        assert!(outcome.changed);
        assert_eq!(outcome.previous_state, "pending");
        assert_eq!(outcome.snapshot.state, "discarded");
        let error = outcome.snapshot.error.clone().unwrap();
        assert_eq!(error["code"], OWNER_DISCARD_CODE);
        assert_eq!(error["source"], "human");
        assert_eq!(error["details"]["previousState"], "pending");
        assert_eq!(events.len(), 2, "messageFailed to recipient and sender: {events:?}");
        assert!(events.iter().all(|(_, method, params)| method
            == "cutex/agentBus/messageFailed"
            && params["error"]["code"] == OWNER_DISCARD_CODE));
        assert!(repository
            .pending_v2()
            .unwrap()
            .iter()
            .all(|m| m.canonical_envelope.id != "old"));
        assert!(repository.suppress_native_delivery(TO, "old").unwrap());
        // Idempotent: no change, no second event.
        let (again, events) =
            capture_events(|| repository.owner_discard("old", None, "other reason", false, at));
        let again = again.unwrap().unwrap();
        assert!(!again.changed);
        assert_eq!(again.previous_state, "pending");
        assert!(events.is_empty());

        // Protected + native evidence: needs allowProtected, ends quarantined,
        // and the bridge suppresses it although it was frozen.
        assert_eq!(
            repository.owner_discard("job-1", None, "job gone", false, at).unwrap().unwrap_err(),
            OwnerDiscardError::ProtectedControl
        );
        let (job, events) =
            capture_events(|| repository.owner_discard("job-1", None, "job gone", true, at));
        let job = job.unwrap().unwrap();
        assert_eq!(job.snapshot.state, "quarantined");
        assert!(events.is_empty(), "no agent sender, no messageFailed");
        assert!(repository.suppress_native_delivery(TO, "job-1").unwrap());
        assert_eq!(repository.stuck_messages(0, NOW).unwrap().len(), 1);

        // Quarantined by the r214 owner script: counts as owner-discarded.
        repository.record_queued_isolated(agent_message("scripted", 10)).unwrap();
        freeze(&repository, "scripted");
        let _ = capture_events(|| {
            repository
                .record_quarantined(
                    TO,
                    "scripted",
                    json!({"source": "human", "code": "stale_message_discarded", "message": "old"}),
                    Utc::now(),
                )
                .unwrap()
        });
        assert!(repository.suppress_native_delivery(TO, "scripted").unwrap());
        assert!(!repository.owner_discard("scripted", None, "again", false, at).unwrap().unwrap().changed);

        // Terminal states are refused.
        let _ = capture_events(|| {
            repository
                .record_failed(TO, "fresh", json!({"code": "x"}), Utc::now())
                .unwrap()
        });
        assert_eq!(
            repository.owner_discard("fresh", None, "late", false, at).unwrap().unwrap_err(),
            OwnerDiscardError::NotDiscardable {
                state: "failed".into()
            }
        );
        let _ = fs::remove_dir_all(root);
    }

    struct FakeBus {
        queued: RefCell<Vec<QueuedAgentBusMessage>>,
        available: bool,
        withdraw_error: std::cell::Cell<Option<&'static str>>,
        withdrawn: RefCell<Vec<String>>,
    }

    impl LiveBus for FakeBus {
        fn queued(&self) -> anyhow::Result<Vec<QueuedAgentBusMessage>> {
            anyhow::ensure!(self.available, "bus down");
            Ok(self.queued.borrow().clone())
        }

        fn withdraw(
            &self,
            ids: &[String],
            _reason: &str,
        ) -> anyhow::Result<Vec<(String, String)>> {
            anyhow::ensure!(self.available, "bus down");
            if let Some(error) = self.withdraw_error.get() {
                return Err(anyhow::anyhow!(error));
            }
            self.withdrawn.borrow_mut().extend(ids.iter().cloned());
            let mut queued = self.queued.borrow_mut();
            let removed = queued
                .iter()
                .filter(|q| ids.contains(&q.message_id))
                .map(|q| (q.agent_id.clone(), q.message_id.clone()))
                .collect::<Vec<_>>();
            queued.retain(|q| !ids.contains(&q.message_id));
            Ok(removed)
        }
    }

    fn live(id: &str, created: u64, control: Option<&str>, kind: &str) -> QueuedAgentBusMessage {
        QueuedAgentBusMessage {
            message_id: id.into(),
            agent_id: "rt-to".into(),
            agent_name: Some("target".into()),
            to_cutex_session_id: Some(TO.into()),
            created_at_epoch_secs: created,
            sender: "someone".into(),
            sender_kind: kind.into(),
            control_type: control.map(str::to_string),
            content_preview: format!("preview {id}"),
        }
    }

    fn request(id: &str, allow: bool) -> DiscardRequest {
        DiscardRequest {
            message_id: id.into(),
            reason: "owner cleanup".into(),
            expected_semantic_sha256: None,
            allow_protected: allow,
        }
    }

    #[test]
    fn management_list_merges_live_queue_and_discard_withdraws_and_audits() {
        let (repository, root) = repo("route");
        repository
            .record_queued_isolated(agent_message("durable-old", 10))
            .unwrap();
        let bus = FakeBus {
            queued: RefCell::new(vec![
                live("durable-old", 10, None, "cutex"),
                live("ghost", 30, None, "cutex"),
                live(
                    "ghost-task",
                    40,
                    Some("cutex.task_service.completion.v1"),
                    "task_service",
                ),
                live("young", NOW - 5, None, "cutex"),
            ]),
            available: true,
            withdraw_error: Default::default(),
            withdrawn: RefCell::new(Vec::new()),
        };
        let names = |id: &str| (id == TO).then(|| "Target Agent".to_string());
        let view =
            agent_bus_stuck::list_view(&repository, &bus, 3600, None, 100, NOW, &names).unwrap();
        let rows = view["messages"].as_array().unwrap();
        assert_eq!(
            rows.iter()
                .map(|r| r["messageId"].as_str().unwrap())
                .collect::<Vec<_>>(),
            vec!["durable-old", "ghost", "ghost-task"]
        );
        assert_eq!(rows[0]["durable"], true);
        assert_eq!(rows[0]["to"]["name"], "Target Agent");
        assert_eq!(rows[0]["liveQueues"][0]["agentId"], "rt-to");
        assert!(rows[0]["reasons"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r.as_str().unwrap().contains("without ACK")));
        assert_eq!(rows[1]["durable"], false);
        assert_eq!(rows[1]["state"], "live_only");
        assert_eq!(rows[2]["protectedControl"], true);
        assert_eq!(view["liveQueue"]["available"], true);
        let filtered =
            agent_bus_stuck::list_view(&repository, &bus, 3600, Some(FROM), 100, NOW, &names)
                .unwrap();
        assert_eq!(
            filtered["messages"].as_array().unwrap().len(),
            1,
            "only the agent message has FROM"
        );
        let limited =
            agent_bus_stuck::list_view(&repository, &bus, 3600, None, 1, NOW, &names).unwrap();
        assert_eq!(limited["total"], 3);
        assert_eq!(limited["messages"].as_array().unwrap().len(), 1);

        let facts = RefCell::new(Vec::new());
        let audit = |fact: Value| facts.borrow_mut().push(fact);
        let (result, _) = capture_events(|| {
            agent_bus_stuck::discard(&repository, &bus, &request("durable-old", false), Utc::now(), &audit)
        });
        let result = result.unwrap().unwrap();
        assert_eq!(result["changed"], true);
        assert_eq!(result["durable"]["state"], "discarded");
        assert_eq!(result["liveWithdrawn"][0]["agentId"], "rt-to");
        assert_eq!(facts.borrow()[0]["event"], "owner_discarded");
        assert_eq!(facts.borrow()[0]["message_id"], "durable-old");
        // Again: idempotent, still answers 200 and retries the withdrawal.
        let again = agent_bus_stuck::discard(
            &repository,
            &bus,
            &request("durable-old", false),
            Utc::now(),
            &audit,
        )
        .unwrap()
        .unwrap();
        assert_eq!(again["changed"], false);
        assert_eq!(bus.withdrawn.borrow().len(), 2);

        // Live-only: withdrawn; protected needs allowProtected.
        let ghost =
            agent_bus_stuck::discard(&repository, &bus, &request("ghost", false), Utc::now(), &audit)
                .unwrap()
                .unwrap();
        assert_eq!(ghost["durable"]["liveOnly"], true);
        assert!(repository.live_discarded("ghost").unwrap());
        assert_eq!(ghost["changed"], true);
        let refused = agent_bus_stuck::discard(
            &repository,
            &bus,
            &request("ghost-task", false),
            Utc::now(),
            &audit,
        )
        .unwrap()
        .unwrap_err();
        assert_eq!((refused.status, refused.code.as_str()), (409, "message_protected"));
        assert!(agent_bus_stuck::discard(
            &repository,
            &bus,
            &request("ghost-task", true),
            Utc::now(),
            &audit
        )
        .unwrap()
        .is_ok());
        let missing = agent_bus_stuck::discard(
            &repository,
            &bus,
            &request("nowhere", true),
            Utc::now(),
            &audit,
        )
        .unwrap()
        .unwrap_err();
        assert_eq!((missing.status, missing.code.as_str()), (404, "message_not_found"));

        // Bus down: the list says so; a durable discard still lands.
        repository
            .record_queued_isolated(agent_message("durable-2", 10))
            .unwrap();
        let down = FakeBus {
            queued: RefCell::new(Vec::new()),
            available: false,
            withdraw_error: Default::default(),
            withdrawn: RefCell::new(Vec::new()),
        };
        let view =
            agent_bus_stuck::list_view(&repository, &down, 3600, None, 100, NOW, &names).unwrap();
        assert_eq!(view["liveQueue"]["available"], false);
        assert_eq!(view["messages"].as_array().unwrap().len(), 1);
        let (result, _) = capture_events(|| {
            agent_bus_stuck::discard(&repository, &down, &request("durable-2", false), Utc::now(), &audit)
        });
        let result = result.unwrap().unwrap();
        assert_eq!(result["durable"]["changed"], true);
        assert_eq!(result["discarded"], true);
        assert_eq!(result["withdrawUnconfirmed"], false);
        assert!(result["liveWithdrawError"]
            .as_str()
            .unwrap()
            .contains("bus down"));
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn live_only_discard_stays_unconfirmed_until_withdrawal_succeeds() {
        let (repository, root) = repo("withdraw-unconfirmed");
        let bus = FakeBus {
            queued: RefCell::new(vec![live("ghost", 30, None, "cutex")]),
            available: true,
            withdraw_error: std::cell::Cell::new(Some("withdrawal timed out")),
            withdrawn: RefCell::new(Vec::new()),
        };
        let facts = RefCell::new(Vec::new());
        let attempt = || {
            agent_bus_stuck::discard(
                &repository,
                &bus,
                &request("ghost", false),
                Utc::now(),
                &|fact| facts.borrow_mut().push(fact),
            )
            .unwrap()
            .unwrap()
        };

        for changed in [true, false] {
            let result = attempt();
            assert_eq!(result["discarded"], false);
            assert_eq!(result["withdrawUnconfirmed"], true);
            assert_eq!(result["changed"], changed);
            assert_eq!(result["durable"]["liveOnly"], true);
            assert_eq!(result["liveWithdrawn"], json!([]));
            assert_eq!(result["liveWithdrawError"], "withdrawal timed out");
            assert_eq!(bus.queued.borrow().len(), 1);
        }
        assert!(repository.live_discarded("ghost").unwrap());
        assert_eq!(facts.borrow()[0]["discarded"], false);
        assert_eq!(facts.borrow()[0]["withdraw_unconfirmed"], true);

        bus.withdraw_error.set(None);
        let result = attempt();
        assert_eq!(result["discarded"], true);
        assert_eq!(result["withdrawUnconfirmed"], false);
        assert_eq!(result["liveWithdrawn"], json!([{"agentId":"rt-to"}]));
        assert!(result.get("liveWithdrawError").is_none());
        assert!(bus.queued.borrow().is_empty());
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn discard_request_parsing_is_strict() {
        let sha = format!("ABCDEF{}", "0".repeat(58));
        let body = json!({
            "messageId": "m",
            "reason": " r ",
            "allowProtected": true,
            "expectedSemanticSha256": sha,
        });
        let ok = DiscardRequest::parse(body.to_string().as_bytes()).unwrap();
        assert_eq!(ok.reason, "r");
        assert!(ok.allow_protected);
        assert_eq!(ok.expected_semantic_sha256.unwrap(), sha.to_ascii_lowercase());
        for bad in [
            json!({"reason": "r"}),
            json!({"messageId": "m"}),
            json!({"messageId": "m", "reason": "r", "extra": 1}),
            json!({"messageId": "m", "reason": "r", "expectedSemanticSha256": "xyz"}),
            json!({"messageId": "m", "reason": "r", "allowProtected": "yes"}),
            json!([]),
        ] {
            assert_eq!(
                DiscardRequest::parse(bad.to_string().as_bytes()).unwrap_err().code,
                "invalid_request",
                "{bad}"
            );
        }
        assert!(agent_bus_stuck::is_path("/v2/agent-bus/stuck-messages?minAgeSecs=1"));
        assert!(agent_bus_stuck::is_path("/v2/agent-bus/stuck-messages/discard"));
        assert!(!agent_bus_stuck::is_path("/v2/agent-bus/stuck-messages/x"));
    }
}

#[cfg(test)]
#[path = "bus_write_tests.rs"]
mod write_tests;
